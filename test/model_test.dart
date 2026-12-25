import 'dart:math';

import 'package:ordered_stream_guard/ordered_stream_guard.dart';
import 'package:test/test.dart';

/// The id makes payloads distinguishable when a sequence repeats.
typedef Event = ({String key, int seq, int id});

const capacity = 4;
const keyLimit = 3;

/// Reference lane: a sorted list instead of the guard's hash map and drain.
class ModelLane {
  ModelLane(this.committed) : required = committed;
  int committed;
  int required; // lowest usable snapshot
  bool stale = false;
  List<Event> held = [];

  (Decision, List<Event>) add(Event e) {
    if (e.seq == committed || held.any((h) => h.seq == e.seq)) {
      return (Decision.duplicate, []);
    }
    if (e.seq < max(committed, required) || (stale && e.seq == required)) {
      return (Decision.late, []);
    }
    if (!stale && e.seq == committed + 1) {
      committed = required = e.seq;
      return (Decision.accepted, [e]);
    }
    if (held.length == capacity) {
      required = max(required, held.last.seq);
      held = [if (e.seq > required) e];
      return (Decision.overflow, []);
    }
    held = [...held, e]..sort((a, b) => a.seq.compareTo(b.seq));
    final decision = stale ? Decision.buffered : Decision.gap;
    stale = true;
    return (decision, []);
  }

  (Decision, List<Event>) snapshot(int watermark) {
    if (watermark < required) return (Decision.staleSnapshot, []);
    final rest = held.where((h) => h.seq > watermark).toList();
    var run = 0;
    while (run < rest.length && rest[run].seq == watermark + 1 + run) {
      run++;
    }
    committed = required = watermark + run;
    held = rest.sublist(run);
    stale = held.isNotEmpty;
    return (
      stale ? Decision.partial : Decision.recovered,
      rest.sublist(0, run)
    );
  }
}

void runTrace(int seed, Map<Decision, int> seen) {
  final random = Random(seed);
  final guard = OrderedStreamGuard<String, Event>(
      keyOf: (e) => e.key,
      sequenceOf: (e) => e.seq,
      maxBufferedPerKey: capacity,
      maxKeys: keyLimit);
  final model = <String, ModelLane>{};
  final tokens = <String, Recovery<String>>{};
  final retired = <Recovery<String>>[];
  var id = 0;

  void retire(String key) {
    final old = tokens.remove(key);
    if (old != null) retired.add(old);
  }

  void check(String key, Update<String, Event> actual,
      (Decision, List<Event>) expected, String at) {
    final lane = model[key]!;
    expect(actual.decision, expected.$1, reason: at);
    expect(actual.ready, expected.$2, reason: at);
    expect(actual.committed, lane.committed, reason: at);
    expect(actual.recovery != null, lane.stale, reason: at);
    seen.update(actual.decision, (n) => n + 1, ifAbsent: () => 1);
    final rotates = switch (actual.decision) {
      Decision.gap ||
      Decision.overflow ||
      Decision.partial ||
      Decision.recovered =>
        true,
      _ => false,
    };
    if (rotates) {
      expect(actual.recovery, isNot(same(tokens[key])), reason: at);
      retire(key);
      if (actual.recovery case final fresh?) tokens[key] = fresh;
    } else {
      expect(actual.recovery, same(tokens[key]), reason: at);
    }
    if (actual.recovery case final token?) {
      expect(token.key, key, reason: at);
      expect(token.expected, lane.committed + 1, reason: at);
    }
  }

  for (var step = 0; step < 60; step++) {
    final key = 'abcd'[random.nextInt(4)];
    final lane = model[key];
    final base = lane?.committed ?? random.nextInt(5);
    final roll = random.nextInt(100);
    final at = 'seed=$seed step=$step key=$key roll=$roll';
    if (roll < 65) {
      final seq = max(0, base + random.nextInt(11) - 2);
      final event = (key: key, seq: seq, id: id++);
      if (lane == null && model.length == keyLimit) {
        expect(() => guard.add(event), throwsStateError, reason: at);
      } else if (lane == null) {
        model[key] = ModelLane(seq);
        check(key, guard.add(event), (Decision.accepted, [event]), at);
      } else {
        check(key, guard.add(event), lane.add(event), at);
      }
    } else if (roll < 85) {
      final token = tokens[key];
      if (token != null) {
        final w = max(0, lane!.required + random.nextInt(8) - 2);
        check(key, guard.reconcile(token, w)!, lane.snapshot(w), at);
      }
    } else if (roll < 91) {
      if (retired.isNotEmpty) {
        final old = retired[random.nextInt(retired.length)];
        expect(guard.reconcile(old, 1000), isNull, reason: at);
        expect(guard.minimumWatermark(old), isNull, reason: at);
      }
    } else if (roll < 95) {
      guard.remove(key);
      model.remove(key);
      retire(key);
    } else if (lane != null || model.length < keyLimit) {
      final w = random.nextInt(20);
      guard.seed(key, w);
      model[key] = ModelLane(w);
      retire(key);
    }
    // Re-adding the committed sequence reads a lane without changing it.
    for (final MapEntry(key: k, value: m) in model.entries) {
      final probe = guard.add((key: k, seq: m.committed, id: -1));
      expect(probe.decision, Decision.duplicate, reason: '$at probe=$k');
      expect(probe.committed, m.committed, reason: '$at probe=$k');
      expect(probe.recovery, same(tokens[k]), reason: '$at probe=$k');
      if (tokens[k] case final token?) {
        expect(guard.minimumWatermark(token), m.required,
            reason: '$at probe=$k');
      }
    }
  }
}

void main() {
  test('1000 mixed traces match the sorted reference model', () {
    final seen = <Decision, int>{};
    for (var seed = 0; seed < 1000; seed++) {
      runTrace(seed, seen);
    }
    // Guards against a generator that silently stops reaching a branch.
    for (final decision in Decision.values) {
      expect(seen[decision] ?? 0, greaterThan(100), reason: decision.name);
    }
  });
}
