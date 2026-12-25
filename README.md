# ordered_stream_guard

A pure Dart starter for contiguous, per-key delta streams. It keeps one missing quote update from silently corrupting later state. It never opens a socket or fetches data.

## Run

Open this folder in Claude Code and paste PROMPT.md. For local use run:

~~~sh
dart pub get
dart analyze
dart test
dart run example/main.dart
dart run example/fake_feed.dart
~~~

The first example starts at 102, holds 105 and 106, then installs a snapshot at 104 and replays the two deltas. Expected output:

~~~text
gap: expected 103
price=103, committed=106, stale=false
~~~

The second example drives example/feed_runner.dart, a per-symbol recovery loop, through concurrent symbols, snapshot retry, cancellation and a session change. It uses scripted replies only. See doc/adapter.md for how it works and how a Cubit consumes it.

## Integrate with a WebSocket or Cubit

1. Decode the transport message into an immutable event. Choose a key that matches the server's sequencing domain. If all symbols share a global counter, use one global key and process all messages before filtering.
2. Prefer seed(key, watermark) from an authoritative snapshot. Without a seed, the first event is accepted and missing history cannot be detected. Buffer messages during initial snapshot loading in the application.
3. Pass each event to add. Apply only ready events, synchronously. Mark the lane stale whenever recovery is present. Coalesce snapshot fetches by token identity. Do not await a network call in the loop that ingests all keys.
4. Fetch state plus its inclusive watermark for the same key and session. On completion call reconcile with the original token. Ignore null responses. Retry staleSnapshot with bounded backoff. On partial or recovered, install snapshot state and fold ready events in order before publishing one new state. A partial result is still stale and has a fresh token.
5. Cancel old work on remove or seed. Reject late transport frames from previous sessions before passing them to the guard. If applying state fails, stop that lane and reload an authoritative baseline. The guard cannot undo external writes.

Use nonnegative integer sequences up to 9007199254740990. No wraparound, range events, durable queues, exactly-once delivery or order placement. A reconnect with no new frames produces no gap signal. Verify freshness independently on resume. Test against your actual protocol before live use.

Never throttle, sample or conflate before add: every dropped delta is a gap. Throttle the published state instead.

See doc/ for the product scope, contract, design and roadmap. Publication is disabled in this development build.
