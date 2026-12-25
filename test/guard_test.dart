import 'dart:math';
import 'package:ordered_stream_guard/ordered_stream_guard.dart';
import 'package:test/test.dart';

typedef E = (String, int);
OrderedStreamGuard<String, E> make([int cap = 128]) => OrderedStreamGuard(
    keyOf: (e) => e.$1,
    sequenceOf: (e) => e.$2,
    maxBufferedPerKey: cap,
    maxKeys: 2);
void main() {
  test('bootstrap, duplicate, late, immutable', () {
    final g = make();
    final a = g.add(('a', 3));
    expect(a.committed, 3);
    expect(() => a.ready.clear(), throwsUnsupportedError);
    expect(g.add(('a', 3)).decision, Decision.duplicate);
    expect(g.add(('a', 2)).decision, Decision.late);
  });
  test('gap isolates keys and replay is ordered', () {
    final g = make()..seed('a', 100);
    final token = g.add(('a', 104)).recovery!;
    expect(g.add(('a', 104)).decision, Decision.duplicate);
    expect(g.add(('b', 5)).ready, [('b', 5)]);
    expect(g.add(('a', 103)).ready, isEmpty);
    expect(g.reconcile(token, 99)!.decision, Decision.staleSnapshot);
    expect(g.reconcile(token, 102)!.ready, [('a', 103), ('a', 104)]);
    expect(g.reconcile(token, 110), isNull);
  });
  test('second hole rotates recovery', () {
    final g = make()..seed('a', 2);
    final t = g.add(('a', 4)).recovery!;
    g.add(('a', 7));
    final p = g.reconcile(t, 3)!;
    expect(p.decision, Decision.partial);
    expect(p.committed, 4);
    expect(g.reconcile(t, 7), isNull);
    expect(g.reconcile(p.recovery!, 7)!.ready, isEmpty);
  });
  test('overflow requires snapshot covering discarded events', () {
    final g = make(1)..seed('a', 1);
    final old = g.add(('a', 4)).recovery!;
    final a = g.add(('a', 5));
    expect(a.decision, Decision.overflow);
    expect(g.minimumWatermark(a.recovery!), 4);
    expect(g.reconcile(old, 6), isNull);
    expect(g.reconcile(a.recovery!, 3)!.decision, Decision.staleSnapshot);
    expect(g.reconcile(a.recovery!, 4)!.ready, [('a', 5)]);
  });
  test('backfilled event at overflow cannot bypass high watermark', () {
    final g = make(1)..seed('a', 1);
    g.add(('a', 8));
    final a = g.add(('a', 2));
    expect(g.reconcile(a.recovery!, 7)!.decision, Decision.staleSnapshot);
    expect(g.reconcile(a.recovery!, 8)!.committed, 8);
  });
  test('reset and removal invalidate tokens', () {
    final g = make()..seed('a', 1);
    final t = g.add(('a', 3)).recovery!;
    g.seed('a', 0);
    expect(g.reconcile(t, 5), isNull);
    final u = g.add(('a', 3)).recovery!;
    g.remove('a');
    expect(g.reconcile(u, 9), isNull);
  });
  test('limits and invalid sequence', () {
    expect(() => make(0), throwsArgumentError);
    final g = make()
      ..seed('a', 0)
      ..seed('b', 0);
    expect(() => g.add(('c', 2)), throwsStateError);
    expect(() => g.add(('a', -1)), throwsRangeError);
    g.remove('b');
    expect(g.add(('c', 0)).committed, 0);
  });
  test('100 shuffled replays', () {
    for (var i = 0; i < 100; i++) {
      final g = make()..seed('a', 0);
      final t = g.add(('a', 50)).recovery!;
      final nums = List.generate(49, (i) => i + 1)..shuffle(Random(i));
      for (final n in nums) {
        expect(g.add(('a', n)).ready, isEmpty);
      }
      expect(g.reconcile(t, 0)!.ready.map((e) => e.$2),
          orderedEquals(List.generate(50, (i) => i + 1)));
    }
  });
}
