/// Scripted feed: concurrent symbols, snapshot retry, cancellation and
/// old-session rejection. No network, timers or real market data.
library;

import 'dart:async';

import 'feed_runner.dart';

Future<void> main() async {
  final requests = <Completer<Snapshot>>[];
  final runner = FeedRunner(
      fetch: (session, symbol) {
        print('  fetch #${requests.length} $symbol (session $session)');
        requests.add(Completer());
        return requests.last.future;
      },
      publish: (symbol, q) => print('  $symbol price=${q.price} seq=${q.seq} '
          '${q.stale ? 'STALE' : 'current'}'),
      reduce: (price, tick) => price + tick.delta,
      backoff: (_) async {});

  Future<void> reply(int request, int price, int watermark) {
    print('reply #$request price=$price watermark=$watermark');
    requests[request].complete((price: price, watermark: watermark));
    return Future.delayed(Duration.zero); // let the runner continue
  }

  void tick(int session, String symbol, int seq) {
    print('tick $symbol$seq (session $session)');
    runner.onTick((session: session, symbol: symbol, seq: seq, delta: 1));
  }

  print('== Concurrent symbols');
  runner
    ..connect(1)
    ..subscribe('A')
    ..subscribe('B');
  await reply(0, 100, 102);
  await reply(1, 50, 8);
  tick(1, 'A', 105);
  tick(1, 'B', 9);

  print('== Snapshot retry');
  await reply(2, 100, 101);
  tick(1, 'A', 106);
  await reply(3, 102, 104);

  print('== Cancellation');
  tick(1, 'B', 12);
  runner.unsubscribe('B');
  await reply(4, 999, 11);

  print('== Old session');
  tick(1, 'A', 110);
  runner
    ..connect(2)
    ..subscribe('A');
  await reply(5, 999, 109);
  tick(1, 'A', 111);
  await reply(6, 10, 1);
  tick(2, 'A', 2);
  runner.dispose();
}
