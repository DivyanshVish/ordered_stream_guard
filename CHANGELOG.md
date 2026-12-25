# Changelog

## 0.1.0

- First stable release. No code changes since 0.1.0-dev.1.

## 0.1.0-dev.1

- Add the synchronous per-key guard: gap detection, bounded buffering, snapshot reconciliation and recovery identities.
- Document every public member. No behaviour or default changed during hardening.
- Add tests for sequence limits, invalid input, foreign tokens and repeated overflow, and 1,000 traces checked against a sorted reference model.
- Add a fake-feed example with a per-symbol recovery loop, and a guide to using it from a Cubit.
- Add the MIT license.
- Add a benchmark, recorded results and a CI workflow.
