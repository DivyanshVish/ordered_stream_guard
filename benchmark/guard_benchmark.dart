import 'dart:io';

import 'package:ordered_stream_guard/ordered_stream_guard.dart';

/// Three 64-bit fields. The guard stores references and never copies events.
final class Event {
  const Event(this.key, this.seq, this.price);
  final int key;
  final int seq;
  final int price;
}

const keys = 16;
const buffer = 128;
const warmups = 5;
const samples = 15;

OrderedStreamGuard<int, Event> newGuard() {
  final g = OrderedStreamGuard<int, Event>(
      keyOf: (e) => e.key,
      sequenceOf: (e) => e.seq,
      maxBufferedPerKey: buffer,
      maxKeys: keys);
  for (var k = 0; k < keys; k++) {
    g.seed(k, 0);
  }
  return g;
}

/// In-order events, round-robin over all keys.
int steady(List<Event> events) {
  final g = newGuard();
  var emitted = 0;
  for (final e in events) {
    emitted += g.add(e).ready.length;
  }
  if (emitted != events.length) throw StateError('steady emitted $emitted');
  return events.length;
}

/// One hole, a full buffer, then a snapshot that releases all of it.
int recovery(List<Event> burst) {
  const cycles = 2000;
  for (var c = 0; c < cycles; c++) {
    final g = OrderedStreamGuard<int, Event>(
        keyOf: (e) => e.key, sequenceOf: (e) => e.seq)
      ..seed(0, 0);
    late Recovery<int> token;
    for (final e in burst) {
      token = g.add(e).recovery!;
    }
    final n = g.reconcile(token, 1)!.ready.length;
    if (n != burst.length) throw StateError('recovery emitted $n');
  }
  return cycles * burst.length;
}

/// A lane that never recovers, so every [buffer] events discard the buffer.
int overflow(List<Event> events) {
  final g = newGuard();
  var overflows = 0;
  for (final e in events) {
    if (g.add(e).decision == Decision.overflow) overflows++;
  }
  if (overflows != (events.length - 1) ~/ buffer) {
    throw StateError('overflowed $overflows times');
  }
  return events.length;
}

void measure(String name, int Function() run) {
  for (var i = 0; i < warmups; i++) {
    run();
  }
  final ns = <double>[];
  for (var i = 0; i < samples; i++) {
    final watch = Stopwatch()..start();
    final events = run();
    ns.add(watch.elapsedMicroseconds * 1000 / events);
  }
  ns.sort();
  String f(double v) => v.toStringAsFixed(1).padLeft(7);
  print('${name.padRight(9)} ns/event  min ${f(ns.first)}  '
      'median ${f(ns[samples ~/ 2])}  max ${f(ns.last)}');
}

void main() {
  print('Dart ${Platform.version}');
  print('$keys keys, buffer $buffer, $warmups warmups, $samples samples');
  final ordered = [
    for (var s = 1; s <= 20000; s++)
      for (var k = 0; k < keys; k++) Event(k, s, s)
  ];
  final burst = [for (var s = 2; s < 2 + buffer; s++) Event(0, s, s)];
  final gapped = [for (var s = 2; s < 320002; s++) Event(0, s, s)];
  measure('steady', () => steady(ordered));
  measure('recovery', () => recovery(burst));
  measure('overflow', () => overflow(gapped));
}
