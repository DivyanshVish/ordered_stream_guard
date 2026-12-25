import 'package:ordered_stream_guard/ordered_stream_guard.dart';

typedef Tick = ({String symbol, int seq, int price});
void main() {
  final guard = OrderedStreamGuard<String, Tick>(
      keyOf: (e) => e.symbol, sequenceOf: (e) => e.seq);
  guard.seed('ABC', 102);
  final gap = guard.add((symbol: 'ABC', seq: 105, price: 101));
  print('${gap.decision.name}: expected ${gap.recovery!.expected}');
  guard.add((symbol: 'ABC', seq: 106, price: 103));
  // A real client fetches price and watermark together for this key and epoch.
  final snapshot = (price: 100, seq: 104);
  final result = guard.reconcile(gap.recovery!, snapshot.seq);
  if (result == null || result.decision == Decision.staleSnapshot) return;
  var price = snapshot.price;
  for (final tick in result.ready) {
    price = tick.price;
  }
  print(
      'price=$price, committed=${result.committed}, stale=${result.recovery != null}');
}
