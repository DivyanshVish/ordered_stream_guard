/// Synchronous, per-key reconciliation for contiguous integer sequences.
library;

/// Result of one input or snapshot.
enum Decision {
  /// The event was next in sequence, or the first for an unseeded key.
  accepted,

  /// The sequence equals the committed one or is already buffered.
  duplicate,

  /// The sequence is older than the committed one, or was discarded by an
  /// overflow and must now come from a snapshot.
  late,

  /// The event skipped ahead. The lane is now stale and holds the event.
  gap,

  /// The lane was already stale and holds the event.
  buffered,

  /// The buffer was full. Held events were discarded, the minimum usable
  /// watermark rose to cover them, and the recovery identity changed.
  overflow,

  /// The snapshot is too old. Nothing changed; retry with the same recovery.
  staleSnapshot,

  /// The snapshot was usable and the lane is current again.
  recovered,

  /// The snapshot was usable but another gap follows. The lane is still stale
  /// and has a new recovery identity.
  partial
}

/// Opaque identity for one recovery attempt. Never reuse after reset.
final class Recovery<K extends Object> {
  Recovery._(this.key, this.expected);

  /// The stale key.
  final K key;

  /// First uncommitted sequence. This is not the minimum usable watermark; see
  /// [OrderedStreamGuard.minimumWatermark].
  final int expected;
}

/// Only [ready] may be applied to the consumer state, in order.
final class Update<K extends Object, T> {
  Update._(this.decision, this.committed, this.recovery, List<T> events)
      : ready = List.unmodifiable(events);

  /// What happened to the input.
  final Decision decision;

  /// Last sequence covered by a snapshot or released in [ready].
  final int committed;

  /// The current recovery request, or null when the lane is not stale.
  final Recovery<K>? recovery;

  /// Unmodifiable events to apply now, in sequence order. Often empty.
  final List<T> ready;
}

final class _Lane<K extends Object, T> {
  _Lane(this.last) : floor = last;
  int last;
  int floor;
  Recovery<K>? token;
  final pending = <int, T>{};
  Update<K, T> result(Decision d, [List<T>? items]) =>
      Update._(d, last, token, items ?? <T>[]);
}

/// One instance per feed. Use [seed] for an authoritative initial watermark.
/// Unknown keys trust their first event. Reset keys explicitly across epochs.
final class OrderedStreamGuard<K extends Object, T> {
  /// Throws [ArgumentError] unless both limits are positive.
  OrderedStreamGuard(
      {required this.keyOf,
      required this.sequenceOf,
      this.maxBufferedPerKey = 128,
      this.maxKeys = 256}) {
    if (maxBufferedPerKey < 1 || maxKeys < 1) {
      throw ArgumentError('Limits must be positive');
    }
  }

  /// Returns the partition key. Its equality and hash code must be stable.
  final K Function(T) keyOf;

  /// Returns the contiguous sequence number, from 0 to 9007199254740990.
  final int Function(T) sequenceOf;

  /// Most events held for one stale key. This limits count, not bytes.
  final int maxBufferedPerKey;

  /// Most keys tracked at once. Call [remove] to free one.
  final int maxKeys;
  final _lanes = <K, _Lane<K, T>>{};
  static void _check(int n) {
    if (n < 0 || n > 9007199254740990) {
      throw RangeError.range(n, 0, 9007199254740990);
    }
  }

  void _capacity(K k) {
    if (!_lanes.containsKey(k) && _lanes.length >= maxKeys) {
      throw StateError('Key capacity exhausted');
    }
  }

  /// Replace the lane with an authoritative baseline, invalidating old requests.
  ///
  /// Throws [RangeError] for an unsupported [watermark] and [StateError] for a
  /// new key at capacity. Neither changes any state.
  void seed(K key, int watermark) {
    _check(watermark);
    _capacity(key);
    _lanes[key] = _Lane(watermark);
  }

  /// Forget a completed subscription, including any outstanding recovery.
  void remove(K key) => _lanes.remove(key);

  /// Consume one immutable delta. A gap blocks this key until snapshot recovery.
  ///
  /// Throws [RangeError] for an unsupported sequence and [StateError] for a new
  /// key at capacity. Neither changes any state.
  Update<K, T> add(T event) {
    final key = keyOf(event);
    final n = sequenceOf(event);
    _check(n);
    _capacity(key);
    final l = _lanes.putIfAbsent(key, () => _Lane(n - 1));
    if (n == l.last || l.pending.containsKey(n)) {
      return l.result(Decision.duplicate);
    }
    if (n < l.last || n <= l.floor) return l.result(Decision.late);
    if (l.token == null && n == l.last + 1) {
      l.last = n;
      return l.result(Decision.accepted, [event]);
    }
    final first = l.token == null;
    if (l.pending.length >= maxBufferedPerKey) {
      for (final i in l.pending.keys) {
        if (i > l.floor) l.floor = i;
      }
      l.pending.clear();
      if (n > l.floor) l.pending[n] = event;
      l.token = Recovery._(key, l.last + 1);
      return l.result(Decision.overflow);
    }
    l.pending[n] = event;
    l.token ??= Recovery._(key, l.last + 1);
    return l.result(first ? Decision.gap : Decision.buffered);
  }

  /// Minimum usable watermark after discarded deltas. Null for obsolete requests.
  int? minimumWatermark(Recovery<K> request) {
    final l = _lanes[request.key];
    return l != null && identical(l.token, request)
        ? (l.floor > l.last ? l.floor : l.last)
        : null;
  }

  /// Return null for a superseded request. Install the snapshot only on partial
  /// or recovered, then apply ready deltas synchronously before the next input.
  ///
  /// Throws [RangeError] for an unsupported [watermark], changing no state.
  Update<K, T>? reconcile(Recovery<K> request, int watermark) {
    _check(watermark);
    final min = minimumWatermark(request);
    if (min == null) return null;
    final l = _lanes[request.key]!;
    if (watermark < min) return l.result(Decision.staleSnapshot);
    l.last = watermark;
    l.floor = watermark;
    l.pending.removeWhere((n, _) => n <= watermark);
    final out = <T>[];
    while (l.pending.containsKey(l.last + 1)) {
      out.add(l.pending.remove(++l.last) as T);
    }
    l.token = l.pending.isEmpty ? null : Recovery._(request.key, l.last + 1);
    return l.result(
        l.token == null ? Decision.recovered : Decision.partial, out);
  }
}
