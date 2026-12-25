import 'package:ordered_stream_guard/ordered_stream_guard.dart';
import 'package:test/test.dart';

import 'guard_test.dart' show E, make;

const maxSequence = 9007199254740990;

/// Re-adding the committed sequence reports lane state without changing it.
void expectLane(OrderedStreamGuard<String, E> g, String key, int committed,
    {Recovery<String>? token}) {
  final probe = g.add((key, committed));
  expect(probe.decision, Decision.duplicate);
  expect(probe.committed, committed);
  expect(probe.recovery, same(token));
}

void main() {
  group('sequence endpoints', () {
    test('zero is accepted as a first event and as a seed', () {
      final g = make()..seed('b', 0);
      expect(g.add(('a', 0)).ready, [('a', 0)]);
      expect(g.add(('a', 1)).decision, Decision.accepted);
      expect(g.add(('b', 0)).decision, Decision.duplicate);
      expect(g.add(('b', 1)).decision, Decision.accepted);
    });
    test('maximum is accepted by add, seed and reconcile', () {
      final g = make()..seed('a', maxSequence - 1);
      expect(g.add(('a', maxSequence)).committed, maxSequence);
      g.seed('a', maxSequence);
      expectLane(g, 'a', maxSequence);
      g.seed('b', 0);
      final token = g.add(('b', maxSequence)).recovery!;
      final r = g.reconcile(token, maxSequence - 1)!;
      expect(r.decision, Decision.recovered);
      expect(r.ready, [('b', maxSequence)]);
      g.seed('b', 0);
      final again = g.add(('b', 5)).recovery!;
      expect(g.reconcile(again, maxSequence)!.committed, maxSequence);
    });
  });

  group('invalid input leaves state unchanged', () {
    for (final bad in [-1, maxSequence + 1]) {
      test('sequence $bad', () {
        final g = make()..seed('a', 10);
        final token = g.add(('a', 12)).recovery!;
        expect(() => g.add(('a', bad)), throwsRangeError);
        expect(() => g.seed('a', bad), throwsRangeError);
        expect(() => g.reconcile(token, bad), throwsRangeError);
        // An invalid new key must not consume the second and last slot.
        expect(() => g.add(('b', bad)), throwsRangeError);
        expect(() => g.seed('b', bad), throwsRangeError);
        expectLane(g, 'a', 10, token: token);
        expect(g.minimumWatermark(token), 10);
        g.seed('c', 0);
        expect(g.reconcile(token, 11)!.ready, [('a', 12)]);
      });
    }
    test('key capacity refuses seed and add but still allows reseeding', () {
      final g = make()
        ..seed('a', 1)
        ..seed('b', 1);
      expect(() => g.seed('c', 1), throwsStateError);
      expect(() => g.add(('c', 1)), throwsStateError);
      expectLane(g, 'a', 1);
      expectLane(g, 'b', 1);
      g.seed('a', 7);
      expectLane(g, 'a', 7);
    });
    test('both limits must be positive', () {
      for (final (buffer, keys) in [(0, 1), (-1, 1), (1, 0), (1, -1)]) {
        expect(
            () => OrderedStreamGuard<String, E>(
                keyOf: (e) => e.$1,
                sequenceOf: (e) => e.$2,
                maxBufferedPerKey: buffer,
                maxKeys: keys),
            throwsArgumentError);
      }
    });
  });

  test('a token from another instance or lane never matches', () {
    final g = make()
      ..seed('a', 1)
      ..seed('b', 1);
    final other = make()..seed('a', 1);
    final a = g.add(('a', 3)).recovery!;
    final foreign = other.add(('a', 3)).recovery!;
    expect(g.reconcile(foreign, 9), isNull);
    expect(g.minimumWatermark(foreign), isNull);
    final b = g.add(('b', 3)).recovery!;
    expect(g.reconcile(b, 9)!.committed, 9);
    expectLane(g, 'a', 1, token: a);
  });

  test('repeated overflow only raises the floor and rotates every time', () {
    final g = make(2)..seed('a', 0);
    final tokens = [g.add(('a', 10)).recovery!];
    g.add(('a', 20));
    var u = g.add(('a', 15)); // discards 10 and 20; 15 is below the floor
    expect(u.decision, Decision.overflow);
    tokens.add(u.recovery!);
    expect(g.minimumWatermark(tokens.last), 20);
    expect(g.add(('a', 15)).decision, Decision.late);
    g.add(('a', 21));
    g.add(('a', 22));
    u = g.add(('a', 23)); // discards 21 and 22; keeps 23
    expect(u.decision, Decision.overflow);
    tokens.add(u.recovery!);
    expect(tokens.toSet(), hasLength(3));
    for (final old in tokens.take(2)) {
      expect(g.reconcile(old, 100), isNull);
    }
    expect(g.minimumWatermark(tokens.last), 22);
    expect(g.reconcile(tokens.last, 21)!.decision, Decision.staleSnapshot);
    expect(g.reconcile(tokens.last, 22)!.ready, [('a', 23)]);
  });

  test('stale responses can be retried on one token without mutation', () {
    final g = make()..seed('a', 10);
    final token = g.add(('a', 12)).recovery!;
    for (final w in [0, 9, 9]) {
      final r = g.reconcile(token, w)!;
      expect(r.decision, Decision.staleSnapshot);
      expect(r.ready, isEmpty);
      expect(r.recovery, same(token));
      expect(r.committed, 10);
    }
    // Equal to the watermark is usable: it installs, but the hole remains.
    final p = g.reconcile(token, 10)!;
    expect(p.decision, Decision.partial);
    expect(p.recovery, isNot(same(token)));
    expect(g.reconcile(p.recovery!, 11)!.ready, [('a', 12)]);
  });

  test('first pending payload wins for a repeated sequence', () {
    final g = OrderedStreamGuard<String, (int, String)>(
        keyOf: (_) => 'a', sequenceOf: (e) => e.$1)
      ..seed('a', 0);
    final token = g.add((2, 'first')).recovery!;
    expect(g.add((2, 'second')).decision, Decision.duplicate);
    expect(g.reconcile(token, 1)!.ready, [(2, 'first')]);
  });
}
