# Design decisions

Each key maps to a lane containing the last committed sequence, a recovery identity, a pending map and a floor for discarded data. Active lanes have no token. Stale lanes have exactly one current token. The map is keyed by integer sequence, so recovery never needs to sort the full buffer.

## State transitions

| Current | Input | Action |
|---|---|---|
| Active | Next | Advance and emit |
| Active | Forward jump | Buffer, create token |
| Stale | New unique delta | Buffer without emitting |
| Stale | Full buffer plus unique delta | Raise floor to largest discarded sequence, retain incoming only above floor, rotate token |
| Stale | Superseded response | Return null |
| Stale | Watermark below max(last, floor) | Return staleSnapshot with same token |
| Stale | Sufficient watermark | Drop covered entries, drain consecutive successors, return recovered or partial |
| Either | Seed or remove | Discard lane and invalidate outstanding work |

Expected is the first uncommitted sequence, not the minimum snapshot. Query minimumWatermark with a current token to determine the latter. A token is an in-memory object and is not serialized.

## Complexity and limits

Expected O(1) normal lookup and insertion. Overflow and reconciliation cost O(B) per lane for buffer limit B. Up to K × B event references for K keys plus per-key metadata. This is not a byte limit. Configure limits from event size, throughput and tolerated recovery delay. Defaults are 256 keys and 128 pending events per key.

## Consumer concurrency

Keep the guard on one isolate. Complete reconcile, snapshot installation and application of returned deltas in a single synchronous turn. Publish UI state only after reduction. Catch reducer failures at the consumer boundary, quarantine the lane and restart from a fresh baseline. Use one current fetch per token, a separate session identifier and finite retry limits. On exhaustion expose stale state and explicit manual retry. Do not silently assume an absent subscription is healthy.

## Example verification vectors

- Seed 10, add 13, 12, 12, reconcile 11 → emit 12 and 13 once.
- Seed 10, add 14, 17, reconcile 13 → emit 14, request 15. Reconcile new token at 16 → emit 17.
- Capacity one, seed 1, add 8 then 2 → require watermark at least 8.
- Remove A while fetching, reseed A at 1 → old token returns null even if its watermark is higher.
