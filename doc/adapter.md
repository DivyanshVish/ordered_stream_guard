# Consumer adapter and Cubit

`example/feed_runner.dart` is reference code to copy and adapt. It is not exported by the package. An optional adapter in lib/ remains a v0.5 decision.

## What the runner does

- One lane and at most one snapshot request per subscription. Rapid unsubscribe and subscribe can leave older requests running; their results are ignored. Ingestion never awaits, so a waiting symbol does not delay others.
- Ticks that arrive before the first snapshot are held, up to `maxBuffered`, then replayed.
- Installing a snapshot, folding ready ticks and publishing happen in one synchronous turn. A partial recovery is published as stale.
- `maxAttempts` limits fetches for one stale episode. It covers errors, old snapshots, superseded responses and partial recoveries. Afterwards the quote has `exhausted: true` and only `retry` fetches again.
- `unsubscribe`, `connect` and `dispose` drop the lane. Late completions and backoff waits then end without publishing. The request itself is not aborted.
- If the reducer throws, the last good price stays visible as stale. The lane reloads and is not current until a baseline covers the highest sequence it has seen or installed. Each new failure starts a new episode, so a reducer that keeps failing can cause about one fetch per tick.
- `publish` must not throw. The guard's default limit of 256 symbols applies.

## Protocol assumptions to confirm

- Sequences are contiguous for each symbol, and the counter's scope matches the key.
- A snapshot returns its state and inclusive watermark atomically, for the requested session.
- Every tick carries a session identity, or the client can attach one per connection.
- `fetch` always completes. Add a request timeout: a request that never completes blocks that symbol's recovery.
- One corrupt, very large sequence within the supported range leaves a lane stale, because no snapshot can cover it. Unsubscribe and subscribe again to reset it.
- Silence is not health. A lost final tick with nothing after it produces no gap, so check freshness separately.

## Cubit

This uses package:bloc in the application, never in this package.

~~~dart
class QuoteCubit extends Cubit<Map<String, Quote>> {
  QuoteCubit(Future<Snapshot> Function(int session, String symbol) fetch)
      : super(const {}) {
    runner = FeedRunner(
        fetch: fetch,
        publish: (symbol, quote) => emit({...state, symbol: quote}),
        reduce: (price, tick) => price + tick.delta,
        backoff: (attempt) =>
            Future.delayed(Duration(milliseconds: 250 << attempt)));
  }

  late final FeedRunner runner;

  @override
  Future<void> close() {
    runner.dispose(); // before super.close: emit after close throws
    return super.close();
  }
}
~~~

Connect the socket's messages to `runner.onTick` and call `runner.connect` with a new session on every reconnect. Show `stale` and `exhausted` in the UI; do not present the price as live.

## Throttle after reconciliation

The guard cannot tell a tick dropped by a throttle from one lost by the network. Throttling, sampling or conflating before `add` therefore creates gaps, snapshot fetches and possibly overflow. With incremental deltas the lost amounts would also be missing from the price.

Pass every tick to `onTick`. If the UI repaints too often, throttle the published quotes: each is a complete state, so skipping intermediate ones is safe. Always deliver the latest one, and deliver changes to `stale` immediately.
