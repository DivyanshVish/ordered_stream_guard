# Implementation checklist

## Starter delivered

- [x] 1. Implement baseline, duplicate, late and gap decisions (R1–R3).
- [x] 2. Implement per-key isolation, opaque request identity and replay (R4–R5).
- [x] 3. Enforce limits, discarded-event floor and immutable ready lists (R6–R8).
- [x] 4. Add local price example, deterministic unit tests and seeded permutations.

## v0.1 hardening for Claude Code

- [x] 5. Test both sequence endpoints, invalid seed and snapshot, same-key tokens from different instances, repeated overflow and stale response retries. Verify invalid input leaves state unchanged (R1, R4, R6, R7).
- [x] 6. Build an independent sorted reference model. Generate 1,000 reproducible mixed traces with removals and snapshots. Compare outputs, committed watermark and stale status after every step. Print seed on mismatch (R2–R6).
- [x] 7. Add a fake per-key feed runner using controlled Completers. Demonstrate independent B progress while A waits. Test session reset, old completion, retry limit, cancellation and reducer failure. Verify no updates after disposal (R3–R5, R8).
- [x] 8. Document the adapter and Cubit consumption. Explain why throttling must occur after reconciliation. Add public API comments and changelog.
- [x] 9. Benchmark steady state, recovery and overflow separately with disclosed SDK, hardware, event size and warmups. Record actual results only.
- [ ] 10. Run format, analyzer, tests and examples. Check Dart minimum and stable in CI and compile an example for web before promising web support. Confirm dependency constraints. Record unsupported platforms and remaining risks.

### Observed results, 2026-12-25

Run on macOS 27.3 arm64 with Dart 3.13.7 stable and with the minimum, Dart 3.6.0.

- Task 5: test/hardening_test.dart, 10 tests. No defect found in the guard; its code is unchanged apart from comments.
- Task 6: test/model_test.dart, 1,000 seeded traces of 60 steps. Every decision type was reached more than 100 times.
- Task 7: example/feed_runner.dart and example/fake_feed.dart, 22 tests in test/feed_runner_test.dart. Independent review found that the runner could show an older snapshot as current after a lane failure. Fixed with a regression test.
- Task 8: doc/adapter.md, API comments and CHANGELOG.md. The Cubit snippet passed analysis against bloc 9.2.2.
- Task 9: doc/benchmarks.md.
- Task 10, done locally on both SDKs: format, analyzer, 41 tests on the VM, the same 41 compiled to JavaScript on Node, and both examples. No runtime dependencies; `test` is the only dev dependency.
- Task 10, still open: .github/workflows/ci.yml has never run, because this folder has no Git repository or remote. Check the task off after the first green run.

Not verified: real browsers, WebAssembly execution (the example only compiled), Flutter, iOS, Android, Windows and Linux. JavaScript support is therefore not advertised yet.

Remaining risks: the protocol assumptions in doc/adapter.md are unconfirmed for any real server, and the two-feed trial required by the PRD before wider release has not been done.

## Deferred

- [ ] v0.5. Evaluate opt-in stream adapters and explicit pause, resume, error and cancellation semantics.
- [ ] v1.0. Review naming, package availability, ownership, licensing and version policy. Verify publication contents separately with maintainer approval.
