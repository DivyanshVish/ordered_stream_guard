/// Example consumer: one asynchronous recovery loop per symbol around the
/// synchronous guard. This is reference code, not part of the package API.
library;

import 'dart:math';

import 'package:ordered_stream_guard/ordered_stream_guard.dart';

/// One incremental update. A missed [delta] would corrupt every later price.
typedef Tick = ({int session, String symbol, int seq, int delta});

/// State plus the last sequence it includes, read together by the server.
typedef Snapshot = ({int price, int watermark});

/// What a screen may show. While [stale], price is only the last known value.
/// [exhausted] means automatic retries stopped and the user must retry.
typedef Quote = ({
  int? price,
  int? seq,
  bool stale,
  bool exhausted,
  Object? error
});

class _Lane {
  int? price;
  int? committed;

  /// Highest sequence observed in a tick or an installed snapshot. Below it, the lane is never called current.
  int seen = -1;

  /// Whether the guard holds a baseline for this symbol.
  bool seeded = false;
  Recovery<String>? recovery;

  /// Ticks received while no baseline exists.
  final held = <Tick>[];
  bool loading = false;
  bool exhausted = false;
  Object? error;

  bool get stale => !seeded || recovery != null;
}

class FeedRunner {
  FeedRunner(
      {required this.fetch,
      required this.publish,
      required this.reduce,
      required this.backoff,
      this.maxAttempts = 3,
      this.maxBuffered = 128});

  /// Must complete eventually: apply the client's own request timeout.
  final Future<Snapshot> Function(int session, String symbol) fetch;

  /// Must not throw. It may call back into this runner.
  final void Function(String symbol, Quote quote) publish;
  final int Function(int price, Tick tick) reduce;

  /// Waits before the attempt that follows failed attempt number `attempt`.
  final Future<void> Function(int attempt) backoff;

  /// Fetches per stale episode, including those that recover only partly.
  final int maxAttempts;
  final int maxBuffered;

  final _lanes = <String, _Lane>{};
  late OrderedStreamGuard<String, Tick> _guard = _newGuard();
  int? _session;
  bool _disposed = false;

  OrderedStreamGuard<String, Tick> _newGuard() => OrderedStreamGuard(
      keyOf: (t) => t.symbol,
      sequenceOf: (t) => t.seq,
      maxBufferedPerKey: maxBuffered);

  /// Start a new transport session. Every earlier subscription is cancelled.
  void connect(int session) {
    _checkActive();
    _session = session;
    _lanes.clear();
    _guard = _newGuard();
  }

  /// Beyond the guard's default of 256 keys, a symbol ends up exhausted.
  void subscribe(String symbol) {
    _checkActive();
    if (_session == null) throw StateError('Call connect first');
    if (_lanes.containsKey(symbol)) return;
    final lane = _lanes[symbol] = _Lane();
    _publish(symbol, lane);
    _load(symbol, lane);
  }

  void unsubscribe(String symbol) {
    _lanes.remove(symbol);
    _guard.remove(symbol);
  }

  void dispose() {
    _disposed = true;
    _lanes.clear();
  }

  /// Manual retry after [Quote.exhausted].
  void retry(String symbol) {
    final lane = _lanes[symbol];
    if (lane == null || !lane.exhausted) return;
    lane.exhausted = false;
    lane.error = null;
    _publish(symbol, lane);
    _load(symbol, lane);
  }

  void onTick(Tick tick) {
    final lane = _lanes[tick.symbol];
    if (lane == null || tick.session != _session) return;
    if (!lane.seeded) {
      // Out of the guard's range: seen could never be covered again.
      if (tick.seq < 0 || tick.seq > 9007199254740990) return;
      // Dropping held ticks is safe: seen still demands a covering snapshot.
      if (lane.held.length >= maxBuffered) lane.held.clear();
      lane.held.add(tick);
      lane.seen = max(lane.seen, tick.seq);
      return;
    }
    final wasStale = lane.stale;
    try {
      final update = _guard.add(tick);
      lane.seen = max(lane.seen, tick.seq);
      _apply(lane, update, lane.price!);
      if (update.ready.isEmpty && lane.stale == wasStale) return;
    } catch (error) {
      _quarantine(tick.symbol, lane, error);
    }
    _publish(tick.symbol, lane);
    if (lane.stale && !lane.exhausted) _load(tick.symbol, lane);
  }

  /// The only fetch loop for a lane, so at most one request is in flight.
  Future<void> _load(String symbol, _Lane lane) async {
    // Unsubscribe, a new session and dispose all drop the lane object.
    bool cancelled() => !identical(_lanes[symbol], lane);
    if (lane.loading || cancelled()) return;
    lane.loading = true;
    for (var attempt = 1; attempt <= maxAttempts; attempt++) {
      final Recovery<String>? token;
      final Snapshot snapshot;
      try {
        if (attempt > 1) {
          await backoff(attempt - 1);
          if (cancelled()) return;
        }
        token = lane.recovery;
        snapshot = await fetch(_session!, symbol);
      } catch (error) {
        if (cancelled()) return;
        lane.error = error;
        continue;
      }
      if (cancelled()) return;
      // From here to publish is one synchronous turn.
      final before = lane.committed;
      try {
        _install(symbol, lane, token, snapshot);
      } catch (error) {
        _quarantine(symbol, lane, error);
      }
      if (!lane.stale) {
        lane.loading = false;
        lane.error = null;
        _publish(symbol, lane);
        return;
      }
      if (lane.committed != before) _publish(symbol, lane);
      if (cancelled()) return;
    }
    lane.loading = false;
    lane.exhausted = true;
    _publish(symbol, lane);
  }

  void _install(
      String symbol, _Lane lane, Recovery<String>? token, Snapshot snapshot) {
    if (token != null) {
      final update = _guard.reconcile(token, snapshot.watermark);
      if (update == null || update.decision == Decision.staleSnapshot) return;
      _apply(lane, update, snapshot.price);
    } else {
      _guard.seed(symbol, snapshot.watermark);
      var price = snapshot.price;
      var committed = snapshot.watermark;
      Recovery<String>? recovery;
      for (final tick in lane.held..sort((a, b) => a.seq.compareTo(b.seq))) {
        final update = _guard.add(tick);
        price = update.ready.fold(price, reduce);
        committed = update.committed;
        recovery = update.recovery;
      }
      if (recovery != null || committed >= lane.seen) {
        lane
          ..price = price
          ..committed = committed
          ..recovery = recovery
          ..seeded = true
          ..held.clear();
      }
    }
    lane.seen = max(lane.seen, lane.committed ?? -1);
    // Recovered, yet older than something already seen: get a new baseline.
    if (lane.recovery == null && (lane.committed ?? -1) < lane.seen) {
      lane.seeded = false;
      _guard.remove(symbol);
    }
  }

  /// Fold before assigning, so a throwing reducer leaves the lane untouched.
  void _apply(_Lane lane, Update<String, Tick> update, int price) {
    final next = update.ready.fold(price, reduce);
    lane
      ..price = next
      ..committed = update.committed
      ..recovery = update.recovery;
  }

  /// Keep the last good price, distrust the lane, demand a covering baseline.
  void _quarantine(String symbol, _Lane lane, Object error) {
    _guard.remove(symbol);
    lane
      ..seeded = false
      ..recovery = null
      ..held.clear()
      ..error = error;
  }

  void _publish(String symbol, _Lane lane) => publish(symbol, (
        price: lane.price,
        seq: lane.committed,
        stale: lane.stale,
        exhausted: lane.exhausted,
        error: lane.error
      ));

  void _checkActive() {
    if (_disposed) throw StateError('FeedRunner is disposed');
  }
}
