# Benchmark record

These are measurements from one machine, not a performance promise. Reproduce with:

~~~sh
dart compile exe benchmark/guard_benchmark.dart -o build/guard_benchmark
build/guard_benchmark
~~~

- Date: 2026-12-25
- Hardware: Apple M5, 16 GB memory, macOS 27.3
- SDK: Dart 3.13.7 stable, macos_arm64
- Event: an object with three integer fields, allocated before timing. The guard stores references only.
- Method: 5 warmup runs, then 15 timed runs per scenario. Guard creation and seeding are included.

| Scenario | Workload per run | AOT min / median / max, ns per event | JIT median |
|---|---|---|---|
| Steady | 320,000 in-order events, round-robin over 16 keys | 54.4 / 55.4 / 56.3 | 53.3 |
| Recovery | 2,000 cycles: one gap, 128 buffered events, one releasing snapshot | 84.8 / 85.6 / 86.8 | 83.8 |
| Overflow | 320,000 events into one lane that never recovers, buffer 128 | 67.7 / 68.8 / 70.4 | 76.5 |

A second AOT run gave medians of 54.8, 87.2 and 68.4. Overflow cost is averaged over all events; the single event that discards a full buffer costs more. Decoding, reducers, web and mobile devices were not measured.
