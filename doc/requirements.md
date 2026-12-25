# Observable requirements

| ID | Trigger and required behavior | Verification |
|---|---|---|
| R1 | When a new key is seeded, the next expected sequence shall be watermark + 1. Without a seed, the first valid event shall establish the baseline and emit once. | Bootstrap and zero sequence |
| R2 | When an event repeats the committed or pending sequence, it shall emit nothing and return duplicate. Older committed sequences shall return late. | Repeat and reorder |
| R3 | When a forward gap appears, the lane shall buffer and expose expected sequence and a recovery identity. All arrivals for that lane shall remain blocked until reconciliation, even if the hole fills. | Shuffled replay |
| R4 | While A is stale, consecutive B events shall still emit immediately. A stale token from another lane, reset or completed attempt shall never change current state. | Independent keys and reset |
| R5 | When a valid inclusive snapshot arrives, discard covered events and release the longest contiguous suffix starting at watermark + 1. If another gap remains, return partial with a fresh token. | Multiple holes and snapshot ahead |
| R6 | When a new unique event would exceed capacity, discard pending events, raise the minimum acceptable snapshot to cover them and rotate the token. Reject insufficient snapshots without mutation. | Both increasing and decreasing overflow inputs |
| R7 | If limits are nonpositive or sequence is outside the supported domain, throw before mutation. At key capacity refuse new keys until explicit removal. | Limits and removal |
| R8 | Every ready list shall be immutable. The core shall have no background activity or runtime dependencies. Consumer examples shall use synthetic data. | Mutation test and dependency review |

The caller must ensure stable equality for keys, immutable event payloads and identical content for a repeated sequence. If two payloads share a sequence, the first pending value wins. Conflicting payload detection is outside v0.1.
