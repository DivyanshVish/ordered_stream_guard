import 'dart:async';

import 'package:test/test.dart';

import '../example/feed_runner.dart';

typedef Call = ({int session, String symbol, Completer<Snapshot> reply});

/// Lets every already-completed future run its continuations.
Future<void> settle() => Future<void>.delayed(Duration.zero);

class Harness {
  Harness(
      {int maxAttempts = 3,
      int maxBuffered = 8,
      Future<void> Function(int)? backoff,
      int Function(int, Tick)? reduce}) {
    runner = FeedRunner(
        fetch: (session, symbol) {
          final call =
              (session: session, symbol: symbol, reply: Completer<Snapshot>());
          calls.add(call);
          return call.reply.future;
        },
        publish: (symbol, quote) {
          published.add((symbol, quote));
          onPublish?.call(symbol, quote);
        },
        reduce: reduce ?? (price, tick) => price + tick.delta,
        backoff: backoff ?? (_) async {},
        maxAttempts: maxAttempts,
        maxBuffered: maxBuffered);
  }
  late final FeedRunner runner;
  void Function(String, Quote)? onPublish;
  final calls = <Call>[];
  final published = <(String, Quote)>[];

  Quote last(String symbol) => published.lastWhere((p) => p.$1 == symbol).$2;
  void tick(String symbol, int seq, {int delta = 1, int session = 1}) =>
      runner.onTick((session: session, symbol: symbol, seq: seq, delta: delta));
  Future<void> reply(int call, int price, int watermark) async {
    calls[call].reply.complete((price: price, watermark: watermark));
    await settle();
  }

  Future<void> fail(int call) async {
    calls[call].reply.completeError(StateError('offline'));
    await settle();
  }

  /// A at price 100, sequence 10. Uses call 0.
  Future<void> startA() async {
    runner.connect(1);
    runner.subscribe('A');
    await reply(0, 100, 10);
    expect(last('A'), quote(100, 10));
  }
}

Quote quote(int? price, int? seq,
        {bool stale = false, bool exhausted = false, Object? error}) =>
    (price: price, seq: seq, stale: stale, exhausted: exhausted, error: error);

void main() {
  test('ticks arriving during the initial snapshot are replayed', () async {
    final h = Harness()..runner.connect(1);
    h.runner.subscribe('A');
    expect(h.last('A'), quote(null, null, stale: true));
    h.tick('A', 12);
    h.tick('A', 11);
    h.tick('A', 9);
    await h.reply(0, 100, 10);
    expect(h.last('A'), quote(102, 12));
    expect(h.calls, hasLength(1));
  });

  test('ticks dropped while loading still demand a covering snapshot',
      () async {
    final h = Harness(maxBuffered: 1)..runner.connect(1);
    h.runner.subscribe('A');
    h.tick('A', 50);
    h.tick('A', 11); // evicts 50
    await h.reply(0, 100, 10);
    expect(h.last('A').stale, isTrue);
    await h.reply(1, 140, 50);
    expect(h.last('A'), quote(140, 50));
  });

  test('repeated partial recoveries stay within the fetch budget', () async {
    final h = Harness(maxAttempts: 2);
    await h.startA();
    for (final seq in [12, 14, 16, 18]) {
      h.tick('A', seq);
    }
    await h.reply(1, 101, 11);
    await h.reply(2, 103, 13);
    expect(h.last('A'), quote(104, 14, stale: true, exhausted: true));
    expect(h.calls, hasLength(3));
  });

  test('B progresses while A waits, and A fetches once', () async {
    final h = Harness();
    await h.startA();
    h.runner.subscribe('B');
    await h.reply(1, 50, 7);
    h.tick('A', 12);
    h.tick('A', 13);
    h.tick('A', 11);
    expect(h.last('A'), quote(100, 10, stale: true));
    expect(h.calls, hasLength(3));
    h.tick('B', 8);
    h.tick('B', 9);
    expect(h.last('B'), quote(52, 9));
    await h.reply(2, 101, 11);
    expect(h.last('A'), quote(103, 13));
    expect(h.last('B'), quote(52, 9));
  });

  test('insufficient snapshot is retried and never displayed', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', 12);
    await h.reply(1, 999, 9);
    expect(h.last('A'), quote(100, 10, stale: true));
    await h.reply(2, 101, 11);
    expect(h.last('A'), quote(102, 12));
  });

  test('partial recovery stays stale and fetches again', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', 12);
    h.tick('A', 15);
    await h.reply(1, 101, 11);
    expect(h.last('A'), quote(102, 12, stale: true));
    await h.reply(2, 104, 14);
    expect(h.last('A'), quote(105, 15));
  });

  test('overflow during a fetch discards that response', () async {
    final h = Harness(maxBuffered: 1);
    await h.startA();
    h.tick('A', 12);
    h.tick('A', 13); // overflow: 12 is gone and the token rotates
    // 12 meets the new floor, so only the superseded token can reject it.
    await h.reply(1, 102, 12);
    expect(h.last('A'), quote(100, 10, stale: true));
    await h.reply(2, 102, 12);
    expect(h.last('A'), quote(103, 13));
  });

  test('retry limit exposes failure and waits for a manual retry', () async {
    final waits = <int>[];
    final h = Harness(maxAttempts: 2, backoff: (n) async => waits.add(n));
    await h.startA();
    h.tick('A', 12);
    await h.fail(1);
    await h.fail(2);
    expect(waits, [1]);
    expect(h.last('A'),
        quote(100, 10, stale: true, exhausted: true, error: isStateErrorOf(h)));
    h.tick('A', 13);
    await settle();
    expect(h.calls, hasLength(3), reason: 'no fetch after exhaustion');
    h.runner.retry('A');
    h.runner.retry('A');
    expect(h.calls, hasLength(4));
    await h.reply(3, 101, 11);
    expect(h.last('A'), quote(103, 13));
  });

  test('unsubscribe cancels an outstanding fetch', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', 12);
    h.runner.unsubscribe('A');
    final before = h.published.length;
    await h.reply(1, 101, 11);
    h.tick('A', 12);
    expect(h.published, hasLength(before));
    expect(h.calls, hasLength(2));
  });

  test('unsubscribe during backoff prevents the next fetch', () async {
    final gate = Completer<void>();
    final h = Harness(backoff: (_) => gate.future);
    await h.startA();
    h.tick('A', 12);
    await h.fail(1);
    h.runner.unsubscribe('A');
    gate.complete();
    await settle();
    expect(h.calls, hasLength(2));
  });

  test('a new session rejects old completions and old ticks', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', 12);
    h.runner.connect(2);
    h.runner.subscribe('A');
    expect(h.calls.last.session, 2);
    final before = h.published.length;
    await h.reply(1, 999, 500); // session 1 response
    h.tick('A', 501); // session 1 frame
    expect(h.published, hasLength(before));
    await h.reply(2, 10, 1);
    h.tick('A', 2, session: 2);
    expect(h.last('A'), quote(11, 2));
  });

  test('a failing reducer quarantines only its lane', () async {
    final h = Harness(
        reduce: (price, tick) =>
            tick.delta == 0 ? throw const FormatException() : price + 1);
    await h.startA();
    h.runner.subscribe('B');
    await h.reply(1, 50, 7);
    h.tick('A', 11, delta: 0);
    expect(h.last('A').stale, isTrue);
    expect(h.last('A').price, 100);
    expect(h.last('A').error, isFormatException);
    h.tick('B', 8);
    expect(h.last('B'), quote(51, 8));
    // A baseline that predates the failed event cannot be called current.
    await h.reply(2, 100, 10);
    expect(h.last('A').stale, isTrue);
    await h.reply(3, 105, 11);
    expect(h.last('A'), quote(105, 11));
  });

  test('a reducer failure mid-replay publishes no half-applied state',
      () async {
    final h = Harness(
        reduce: (price, tick) =>
            tick.delta == 0 ? throw const FormatException() : price + 1);
    await h.startA();
    h.tick('A', 12);
    h.tick('A', 13, delta: 0);
    h.tick('A', 20); // buffered in the guard when the lane is quarantined
    await h.reply(1, 101, 11);
    expect(h.last('A').price, 100);
    expect(h.last('A').seq, 10);
    expect(h.last('A').stale, isTrue);
    await h.reply(2, 113, 13); // 20 was already seen, so 13 is not current
    expect(h.last('A').stale, isTrue);
    await h.reply(3, 120, 20);
    expect(h.last('A'), quote(120, 20));
  });

  test('an out-of-range sequence fails closed without throwing', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', -1);
    expect(h.last('A').stale, isTrue);
    expect(h.last('A').error, isRangeError);
    await h.reply(1, 100, 10);
    expect(h.last('A'), quote(100, 10));
  });

  test('a snapshot older than the installed state is never current', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', -1); // quarantines the lane
    await h.reply(1, 95, 5);
    expect(h.last('A').stale, isTrue);
    expect(h.last('A').price, 100);
    await h.reply(2, 103, 13);
    expect(h.last('A'), quote(103, 13));
  });

  test('an out-of-range sequence while loading does not block recovery',
      () async {
    final h = Harness()..runner.connect(1);
    h.runner.subscribe('A');
    h.tick('A', 9007199254740991);
    h.tick('A', 11);
    await h.reply(0, 100, 10);
    expect(h.last('A'), quote(101, 11));
  });

  test('a lane failure during a fetch does not start a second fetch', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', 12);
    h.tick('A', -1);
    expect(h.calls, hasLength(2));
  });

  test('a throwing backoff uses up attempts instead of blocking the lane',
      () async {
    final h = Harness(backoff: (_) async => throw const FormatException());
    await h.startA();
    h.tick('A', 12);
    await h.fail(1);
    expect(h.last('A').exhausted, isTrue);
    h.runner.retry('A');
    await h.reply(2, 101, 11);
    expect(h.last('A'), quote(102, 12));
  });

  test('unsubscribe before the last attempt fails publishes nothing', () async {
    final h = Harness(maxAttempts: 1);
    await h.startA();
    h.tick('A', 12);
    h.runner.unsubscribe('A');
    final before = h.published.length;
    await h.fail(1);
    expect(h.published, hasLength(before));
  });

  test('publish may unsubscribe on a partial recovery', () async {
    final h = Harness(maxAttempts: 1);
    await h.startA();
    h.tick('A', 12);
    h.tick('A', 15);
    h.onPublish = (_, __) => h.runner.unsubscribe('A');
    final before = h.published.length;
    await h.reply(1, 101, 11);
    expect(h.published, hasLength(before + 1));
  });

  test('publish may deliver a tick that opens a new gap', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', 12);
    h.onPublish = (_, __) {
      h.onPublish = null;
      h.tick('A', 14);
    };
    await h.reply(1, 101, 11);
    expect(h.calls, hasLength(3));
    await h.reply(2, 103, 13);
    expect(h.last('A'), quote(104, 14));
  });

  test('nothing is published or fetched after dispose', () async {
    final h = Harness();
    await h.startA();
    h.tick('A', 12);
    h.runner.dispose();
    final before = h.published.length;
    await h.reply(1, 101, 11);
    h.tick('A', 13);
    h.runner.retry('A');
    expect(() => h.runner.connect(2), throwsStateError);
    expect(() => h.runner.subscribe('A'), throwsStateError);
    expect(h.published, hasLength(before));
    expect(h.calls, hasLength(2));
  });
}

/// The exact error instance last surfaced, checked for type.
Object? isStateErrorOf(Harness h) {
  final error = h.last('A').error;
  expect(error, isStateError);
  return error;
}
