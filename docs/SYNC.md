# Sync

How the indexing service gets data from the chain and commits it: the processes and their roles, the fetch plan, RPC
agreement, finality and reorgs, chain reads, the batch commit, the follower, start, shutdown, the planned handover and
operations, and the live mode that follows the head block by block (10). EVENTS.md says what each log does;
SCHEMA.md what is written; STATE.md what is held in memory and in a snapshot.

## 1. Processes and roles

- A **service instance** is one configuration (a file or `OLOBOOK_CONFIG`, CONFIG.md): a set of deployments, each one
  chain's book with its optional sources (EVENTS.md 1.1), and one PostgreSQL database.
- Any number of processes may run one instance. Exactly one is the **writer**: it holds the instance's advisory lock
  (7.2), runs one pipeline per deployment against the RPC providers, commits to PostgreSQL, and runs the operators'
  commands (7.4). Every other process is a **follower** (7.5): it holds the same in-memory state by following the
  writer's event stream, writes nothing (but its part of a planned handover's row, 7.8), and takes over when the writer
  goes away. A writer stopped with `SIGTERM` hands over: one follower prepares while the writer goes on writing, then
  takes over between two of its blocks and goes on in the live mode (7.8).
- Writer and followers serve the same API (API.md). A production deployment runs at least two processes: a writer and
  a follower.
- Inside the writer, each deployment's pipeline is independent: one task fetching, one applying and committing; a
  failure or a pause of one deployment never stops another. Nor does a restart: a process is restarted only when its
  liveness check fails (`/v1/live`, API.md 2.2), which no deployment's status and no provider affects.
- A pipeline runs in one of two modes (10.1): the **catch-up mode**, the rounds of 2 to 6, and, once
  `live`, the **live mode**, event-driven, where each new block is fetched, committed and published on its own. In the
  live mode its other parts (the head trigger, the per-block fetch, the rollback handler) run beside the deployment's
  task and change nothing themselves: they send it instructions, each naming the block hashes it rests on, and the
  task, the deployment's only writer, runs them in order and drops those whose hashes no longer hold (10.2).

## 2. Fetching

### 2.1 Ranges

A deployment's pipeline fetches block ranges `[from, to]` and applies them in order. With `c` the cursor block:

- the next range starts at `c + 1`;
- its end is `min(c + rangeSize, H)`, `H` the round's head (3.3);
- in backfill, up to `fetch.concurrency` ranges after the one being applied are fetched ahead, each starting after the
  previous range's end and ending at the round's `Fz` at the latest; they are applied strictly in order. Only final
  ranges are fetched ahead: a tail part rests on the header of the block before it (2.3), so it is read once that block
  is the cursor. A read ahead that fails ends the round: the reads still in flight are discarded with the creations they
  found, and the next round reads from its cursor. A range's clone and strategy filters wait for the **discovery
  watermark**: its request Q2 (2.3) is sent only once Q1 of every earlier range is agreed and the creations it found are
  added to the address lists, so a clone created in an earlier range is never missed by a later one. A range's own
  creations are taken from its agreed Q1 with those lists too (EVENTS.md 2.1, "Creations of a read": a strategy counts
  only when its broker is a clone of the lists or of the same Q1), so they are known once every earlier range's are;
- in `live` status (5.1) nothing is fetched ahead: one range at a time. When a reorg rolls the state back (4.3), every
  read already made for blocks above the fork point is discarded, with the creations it found;
- when `c = H`, the pipeline waits for a new head: the next WebSocket `newHeads` notification from `rpc_ws` or
  `fetch.poll_ms`, whichever comes first. In `live` status a round that ends at `H` hands over to the
  live mode instead (10.1), which fetches each new block on its own (10.4); these ranges remain the catch-up mode's.

### 2.2 Range size

One range sizer per deployment, shared by every filter and provider:

- `rangeSize` starts at `fetch.range_initial` (5,000), never goes below 1 nor above `fetch.range_max` (100,000);
  `targetLogs` is 5,000.
- **Too big.** When a provider answers a range with an error of class `split` (2.5): record `ceiling = min(ceiling,
  span, hint + 1)` (span the refused range's length, hint the span the error names, if any: 2.5); set `rangeSize =
  max(1, min(rangeSize, hint < span ? hint : (good > 0 ? good : floor(span / 2)), ceiling − 1))`; refetch the range as
  consecutive ranges of `hint` blocks when a hint below the span was given, else as its two halves `[from, mid]` and
  `[mid + 1, to]`, `mid = from + floor((to − from) / 2)`. `good` is the largest span any provider answered; when `good
  ≥ ceiling`, `good = ceiling − 1`. One block alone cannot be split: a provider that refuses it is read by the block's
  receipts instead (2.3, "A block refused as too big").
- **Many logs.** When one filter of a range returns more than `targetLogs` logs, `rangeSize = max(1,
  floor(rangeSize / 2))`.
- **Growth.** After a range of span ≥ `rangeSize` answered with fewer than `targetLogs / 4` logs in under 3 s:
  `next = min(range_max, 2 × rangeSize)`; once a ceiling is known, `next = min(next, max(rangeSize, floor((good +
  ceiling) / 2)))`. When `next` cannot grow (`next ≤ rangeSize < range_max`) for 64 such ranges in a row, the ceiling
  is probed once: `probing = ceiling; ceiling = ceil(1.5 × ceiling)`; a refusal of a span ≥ `probing` restores
  `ceiling = probing`; an answer of such a span clears `probing`. `rangeSize = max(1, next)`.

### 2.3 What a range reads

The filters of EVENTS.md 2 are sent as four requests:

| Request | Filters | Filter object |
| --- | --- | --- |
| Q1 | F4, F6 | `address: [every BrokerFactory, every FlipStrategyFactory]`, `topics: [[BrokerCreated, StrategyCreated]]` |
| Q2 | F1, F2, F5, F7 | `address: [book, every router, every registered clone and strategy]`, no topics (each of these emits only events of EVENTS.md 3, so the topics F2 names are all it logs) |
| Q3 | F8 | `topics: [Transfer, null, book]` |
| Q4 | F9 | `topics: [Transfer, book]` |

The routers and factories are the listed ones (EVENTS.md 1.1; 7.9). A request whose address list is longer than 1,000
addresses (a common provider limit) is sent as several of at most 1,000, merged before agreement. Q1 is not sent without
a BrokerFactory listed, Q3 and Q4 not without a router or a BrokerFactory.

A range is split at the agreed finalized block `Fz` (3.4) into a **final part** `[from, min(to, Fz)]` and a **tail
part** `[max(from, Fz + 1), to]`; either may be empty. Backfill ranges read ahead are final parts (2.1 caps them at
`H`, and in backfill `H` is far above `Fz` only near the end).

**Final part.** Its blocks can no longer change, so it is read by block number:

1. Q1 over the part (`fromBlock`, `toBlock`), agreed (3); its creations indexed by transaction (EVENTS.md 2.1).
2. Q2 to Q4 over the part, Q2 with the address lists as of the discovery watermark (2.1) plus step 1's creations,
   agreed as one read.
3. Headers (`eth_getBlockByNumber(n, false)`, agreed): the part's last block, and every block with a log whose time is
   not in the logs (`blockTimestamp`, when every agreeing provider returned it with the same value).
4. Transaction senders (`eth_getTransactionByHash`, JSON-RPC batch of up to 100, agreed): every transaction with a
   router take without an event (EVENTS.md 7.1), and the transaction of the book's first log (2.4).

Checks: all logs of one block carry the same `blockHash`; the part's last block's logs carry its agreed header's hash.

**Tail part.** Its blocks can still be replaced, so every value is anchored to one chain of headers. Each step reads
every block of the part at once: one read per block, the step's reads asked together and each agreed on its own (3.3,
"Reads asked together"), so a step is one round trip per provider asked (2.5, Batches), whatever the part's length.

1. Headers of every block `t0 .. to` (`eth_getBlockByNumber(n, false)`, one read per block). They MUST form one chain:
   `parentHash(n) = hash(n − 1)` for each `n > t0`, and `parentHash(t0)` = the hash of block `t0 − 1` as this range
   has it (the cursor's, or the final part's last block's). When they do not, or a block's agreed header is none (the
   chain no longer reaches it), the chain moved during the round: the round starts again; when `t0 − 1` is the cursor
   block and its hash is not `parentHash(t0)`, the tail reorged (4.2).
2. Each block's logs by its hash (EIP-234: `eth_getLogs({ blockHash: hash(n), address, topics })`), in two steps: Q1
   of every block, one read per block; then Q2 to Q4 of every block, one read per block (its requests agreed together,
   as one read), Q2 with every creation that the part's Q1 found added, as in the final part (a contract logs nothing
   before the block that creates it). Every log of an answer MUST name the block it was asked for, by number and hash,
   else the round starts again. A provider that answers that it does not know a hash no longer has that block on its
   chain: the call is asked again as 2.5 says ("Not found"), then that provider's answer to the block's read counts as
   failed and the read is asked of the next healthy provider (3.3); when the round cannot agree, it starts again from
   step 1.
3. Transaction senders as in the final part; each answer's `blockHash` MUST equal the anchored `hash(n)` of its block,
   else the round starts again.

Every log, time and sender of a tail part thus comes from the chain those headers form. A tail part costs at most four
round trips per provider asked (the headers, Q1, Q2 to Q4, the senders), whatever its length. The balance and metadata
reads of 5 are pinned the same way (3.3). A range is ready to apply when both parts are.

**A single block** of the live mode is read differently (10.4): its header from the providers' notifications, or by
number; Q1 and Q2 as one request by its hash; and, in place of Q3 and Q4, the receipts of the transactions that logged
in it. Both paths yield the same applied input for a block: the logs of every transaction that has one other than a
`Transfer`, its `Transfer`s that Q3 or Q4 match included, and the same senders. A transaction whose only logs are
`Transfer`s, which only Q3 and Q4 return, changes nothing and is never applied or published (API.md 4.3, EVENTS.md 6).
With `live.logs_bloom`, a block whose header's `logsBloom` rules out every log of Q1 and Q2 has none of them, and none
are asked for (10.4, "The logs bloom"): the same input, an empty one, as reading them would give.

**A block refused as too big.** An `eth_getLogs` of one block alone, by its number or by its hash, that a provider
refuses as too big (2.5, class `split`) has no smaller part to ask for. In any of the reads above that provider is
then asked for the whole block instead: its transactions, `eth_getBlockByNumber(n, false)`, and the receipt of every one
of them, `eth_getTransactionReceipt`, in the batches of 2.5. The block's hash MUST be the one the read names, when it
names one. Each receipt MUST be of the transaction asked for and name that block, by number and hash; and the
receipts' logs, taken in the order of the transactions, MUST each name their transaction, its index and that block, and
have the log indices 0, 1, 2, ... with no gap. Anything else is a failed answer (3.3): receipts with a log missing among
the others are never taken for the block. The read's requests are then answered from those logs as `eth_getLogs`
matches them (addresses, and topics by position), so the answer has the bytes of one read by logs (3.5), and is agreed
as any other (3.3): providers that answered in different ways vote together, and none is trusted on its own.

A receipt refused as too big too, by a refusal that names a size (2.5), leaves that provider no way to answer once the
receipt's attempts are spent: it gives no answer, which is not a failed one (3.2), the next healthy provider is asked
(3.3 step 4), and 3.6 says what follows when too few are left. A receipt refused for any other reason is a failed
answer (3.2), as any call's failure is.

### 2.4 One-time reads

Read once per deployment, at its first start (7.1), agreed, and stored:

| Read | Call | Stored in |
| --- | --- | --- |
| The chain id | `eth_chainId` of every provider, checked against the config at every start | (checked only) |
| The book's deployer (with `snapshot_import = "none"` only) | `eth_getLogs` of the book at `book_start_block`: its first log, the constructor's `FeeRecipientSet`; then the `from` of that log's transaction (`eth_getTransactionByHash`). Read in 7.1 phase 1, before any log is applied | `book_settings.owner`, written by 7.1 phase 2, until an `OwnerSet` |
| The start block's parent | `eth_getBlockByNumber(book_start_block − 1)` | `chain_cursor` (its hash and time) |

### 2.5 Errors of one request

Every JSON-RPC request is classified when it fails, on the HTTP status and the error text (message, data, and the
causes' messages):

| Class | When |
| --- | --- |
| `split` | HTTP 413; or the text matches "too big" (block range, range too large or wide, too many results or logs or blocks, more than N results, result window, response size, response too large, exceeds the max or limit, max block range, query timeout, payload too large, request entity too large, limited to a N, returned more than, query returned, range limit, block limit, log limit); or a client-side timeout of an `eth_getLogs` |
| `retry` | HTTP 429 or ≥ 500; rate limit, too many requests, throttled, capacity, quota or compute units exceeded, backoff; past the head (beyond the current head, extends beyond, out of range, after the latest block, greater than the head); transient (timeout, network, socket, ECONNRESET, ECONNREFUSED, ENOTFOUND, EAI_AGAIN, gateway, unavailable, internal error, header not found, unknown block, missing trie node, try again, temporary); anything else not `fatal` |
| `fatal` | JSON-RPC code −32601 (method not found) or −32602 (invalid params), when no rule above matched |

The rules are tried in this order: the HTTP status (413 splits; 429 and ≥ 500 retry); a rate limit or
past the head (retry); too big (split); a client-side timeout of an `eth_getLogs` (split); transient (retry); the fatal
codes; anything else retries. So "block range extends beyond the head" is past the head, not too big.

A `split` error of an `eth_getLogs` is handled by the range sizer (2.2) or, of one block alone, by reading the block's
receipts (2.3, "A block refused as too big"); of any other request, it is retried as a `retry` error. Any other request
is **refused as too big** only by a `split` error that names a size: HTTP 413, or a text that says that the response is
too large or too big, names the response size, or says that the payload or the request entity is too large. A limit on
the rate, the plan or the time of requests can have the words of the class ("exceeded the limit of your plan", "query
timeout"), but says nothing of the answer's size and may pass by itself.

A `retry` error is retried against the same provider after a backoff of `min(15 s, 250 ms × 2^n) × uniform[0.5, 1)`
before attempt `n + 1` (n from 0), up to 8 attempts. A `fatal` error, or the 8th failure, makes that provider's answer
**failed** for the round (3.3); so does an answer that does not decode, at once, never taken for a block not found. The
hint of a `split` error is the span it names: `data.from`/`data.to` (`to − from + 1`); a `[0x.., 0x..]` pair in the
text; or "limited to a N", "max block range N", "block range limit N", "up to a N", with a `k` suffix meaning × 1,000.

Every request has a client-side timeout of 30 s.

**Batches.** Calls sent to one provider together (the steps of a tail part, 2.3; the steps of 10.4, the headers of
10.5) go as one JSON-RPC batch, an array of calls with distinct ids, and count as one request against the timeout and
one round trip. A batch holds at most 100 calls, below providers' own limits (commonly 1,000): more calls go as
several batches, sent at once, at most 10 in flight to one provider.
Each call of the batch counts on its own in `olobook_rpc_requests_total` (9). A call that fails is classified as
above, on its own: `retry`, the whole batch is sent to that provider again after the backoff (the attempts counted per
batch); `fatal`, that provider's answer to the call's read is failed (a batch may hold several reads, 3.3); `split`, as
above, but once a call other than an `eth_getLogs` is refused as too big, the batch's calls are sent again as single
requests, since it may be their answers together that are too big; a call the answer lacks fails as a `retry` error. A
provider that refuses a batch (an answer that is not an array, such as an error object, or an HTTP status 4xx other than
429: a 413 is most likely a batch too big, which single requests avoid) is sent the calls of that batch, and of every
later one for a wait of 10 minutes, as single requests, concurrently. Then one batch is tried again, the other calls
still going as single requests while it is in flight: answered, batches go on, and the next refusal's wait is 10 minutes
again; refused, the wait doubles, up to 1 hour; any other end (HTTP 429 or 5xx, a timeout, the network, a call
abandoned) leaves the wait as it was and lets the next batch be tried again. Each refusal is logged with the provider
and the batch's number of calls, one that starts a wait saying when a batch is tried again, and so are batches going on
again; each batch sent as single requests, refused, sent while a wait runs or sent again after a call refused as too
big, is counted (`olobook_rpc_batch_fallbacks_total`, 9). HTTP 429 and 5xx are temporary: the batch is retried as a
whole after the backoff, and batches go on.

**Not found.** In the live mode a provider can be asked for a block that another provider's head named
before its own backend has it. An answer of `null` for a block asked by number or hash, or an error of class
`retry` whose text says the block or header is not found or unknown, is then asked again of the same provider after
50 ms, up to 10 times, before it counts as failed (and 3.3 step 4 asks the next provider). This replaces the backoff
for these answers only, and not for those to the `eth_call`s of 5.1, which keep it. In a read of the live mode with
hedged asks (10.4, "Hedged asks"), the first answer that the provider lacks the block also asks, at once, a provider
that has named the block and was not asked yet, while its retries go on beside it. Each such answer counts as
`not_found` in `olobook_rpc_requests_total` (9), neither `ok` nor `error`; so does a not-found error that a read
retries with the backoff (a JSON-RPC error; the request's own errors count as `error`).

## 3. RPC agreement

### 3.1 Providers

Each deployment has an ordered provider list (`rpc_http`) and a threshold `T` (`rpc_threshold`, 1 to the list's
length). A read is used only when `T` providers returned the same value for it. With `T = 1` the first healthy
provider's answer is used as is.

Provider `i` is entry `i` of `rpc_http` together with entry `i` of `rpc_ws` (CONFIG.md 3.4), its
WebSocket endpoint, which may be absent. Its WebSocket gives the head trigger its notifications (10.3), and through them
a block's header, proven by its hash (10.4, "Pushed headers"); never any other data.

### 3.2 Health

A provider is **healthy** unless quarantined. It is quarantined for `quarantine_secs` (and an alert fires) when:

- its `eth_chainId` is not the configured chain id (checked at start and at each reconnect): quarantined until the
  process restarts;
- its latest block's timestamp is more than `max_head_age_secs` behind the wall clock when its answer arrives (checked
  at each round, and nowhere in the live mode);
- its latest block number is more than `max_head_lag_blocks` behind the highest latest block among the healthy
  providers (checked at each round);
- its answers have been **failed** (2.5) for 10 s by the wall clock, at least 3 of them, with none that was not failed
  in between, in either mode (the live mode has no rounds to count); an answer outvoted on a read of unfinalized blocks
  only is a failed one (3.3 step 5), and no answer to a token's metadata call counts either way (5.3);
- it was outvoted (3.3) on a read that touches a finalized block, a token's metadata excepted (5.3);
- in the live mode with a `finality` tag, which reads no latest block over HTTP while a WebSocket is up: its finalized
  block, at a read of 3.4, is more than `max_head_lag_blocks` below the highest among the providers asked for that read
  (a provider that lags would hold `Fz`, and with it `fc`, back); the head poll's latest blocks (10.3) are compared the
  same way, among the providers it asked.

In the live mode a latest block is thus held against other blocks, those of the providers asked with it or the
deployment's cursor (below), and never against the clock: on a chain that gives no block for a while every provider's
latest is old, and all of those asked would be quarantined at once.

**Another's delay.** A provider's health never depends on how long another takes to answer, its retries (2.5) included.
Each answer is judged when it arrives: the age of its latest block is taken then, and an answer that failed counts from
then; one that did not, once its read knows whether it agreed. The numbers a lag is taken from may be read some time
apart, and the chain grows in between: a provider that seems to lag is asked again once every number has arrived, and is
quarantined when its new number is still more than `max_head_lag_blocks` below the highest of them. Otherwise its new
number stands for the first one; an answer that fails then is failed, as any other.

**A provider nothing else asks.** In the live mode most blocks are taken from the providers' notifications, and a
provider late in the list may be asked for nothing for days, so its HTTP side could be down unseen until a read needs
it. So once a minute each healthy provider none of whose HTTP answers, failed ones included, was judged since the last
look is asked for its latest block, once, with no retry. Its failure is a failed answer, and a block more than
`max_head_lag_blocks` below the deployment's cursor, as it was when the provider was asked, quarantines it.

After its quarantine a provider is healthy again and is tried at its place in the list. The wall clock is used here
and nowhere in the state (ALGORITHMS.md 1).

**Two sides.** One provider's WebSocket and HTTP endpoints may be served by different backends, so each side
is judged on its own, and a quarantine of one leaves the other in use. The rules above are the HTTP side's. The
WebSocket side's are its connection's (10.3): an `eth_chainId` other than the configured one, read at each connect,
closes it until the process restarts; a connection silent for `live.ws_silence_ms` is closed and reconnected.

### 3.3 A round

A round agrees on one **read**: a set of requests that must give the same answer, such as "Q2 to Q4 over a final part
[from, to]", "Q1 of tail block n by its hash" or "the headers of blocks n1 ... nk".

1. **Head.** At the start of a fetch, each healthy provider is asked `eth_blockNumber`. `H` = the lowest of the first
   `T` healthy providers' answers. The range's end is capped at `H` (2.1). (Providers are always a few blocks apart; a
   range up to each one's own head would never agree.)
2. **Ask.** The first `T` healthy providers in list order are asked the read concurrently.
3. **Compare.** Each answer is normalized (3.5) and hashed (keccak256 of the normalized bytes). A value is accepted
   when `T` answers have its hash.
4. **More.** When an answer failed, timed out or has another hash, the next healthy provider in the list is asked,
   until a hash has `T` votes or the list is exhausted.
5. **Outvoted.** A provider whose answer differs from the accepted value (on any read but a token's metadata's, 5.3) is
   quarantined (3.2) and an alert names it and the read when the read touches a finalized block (3.6: its lowest block
   number at or below the latest `Fz` agreed when it began, or a read whose blocks are not known, such as one pinned by
   a block's hash, or one before any `Fz`): its answer is wrong. On a read of unfinalized blocks only, its answer counts
   as a failed answer (3.2) instead: such a provider is usually on another fork near the head, or a moment behind one
   the others have taken, such as a block just replaced. Either way, one line is logged with the block in dispute and
   the hash each side gives for it, or that one side has no such block.
6. **No agreement** (3.6).

**Hedged asks.** A read of the live mode's per-block fetch, or of the balances before one of its commits (5.1), asks the
providers that have named the block before the others, and one more of them, without waiting for the asks in flight,
when an ask says that its provider lacks the block or is slow (10.4, "Hedged asks"). Each provider is still asked once
per read and the value still needs `T` votes from distinct providers. Such a read ends as soon as the asks in flight can
no longer change what it comes to: at the accepted value; or, once the list is exhausted, with no agreement (3.6), when
fewer than `T` providers can still answer (and none in flight can still make the block too big for them), or `T` have
and no value can still have `T` votes. A provider that keeps a request waiting, or goes on failing it (2.5), thus holds
no read that has nothing to gain from it. An ask still in flight at the end is abandoned, and counts as no answer at
all: neither a vote, nor a failed answer (3.2), nor an outvoted one (step 5).

**Reads asked together.** The reads of one step of a tail part (2.3), one per block, are asked together, and each is
agreed on its own by steps 3 to 5. Each provider asked gets every read the step still needs, in the batches of 2.5, and
answers each read as a single request would: a call that fails fails that provider's answer to its read, and a batch
that fails as a whole (its attempts spent, or a `fatal` error of the request) fails its answers to every read in it. The
first `T` healthy providers are asked every read; a read is accepted once `T` answers have its hash; the reads not yet
accepted are asked of the next healthy provider, together, until each is accepted or the list is exhausted. A provider
whose answer to a read differs from that read's accepted value is outvoted (step 5); its answers to the other reads
count as any other's. A read that has no agreement is the step's (3.6), and nothing of the step is used.

**Pinning.** A read of a block's state names the block by its agreed hash, never by number or tag: `eth_call` takes
the EIP-1898 block parameter `{ "blockHash": "0x…", "requireCanonical": true }` (a provider that no longer has the block
on its canonical chain answers with an error, which counts as a failed answer); a tail block's logs are read with the
EIP-234 filter `{ "blockHash": "0x…", ... }` (2.3). Final blocks are read by number: they cannot change. Answers are
compared like any other.

### 3.4 Finalized block

Each round's providers are asked `eth_getBlockByNumber("finalized", false)` (or `"safe"`, per `finality`). The agreed
finalized block `Fz` is the lowest number among the agreeing providers, and its hash is checked by asking each of
them `eth_getBlockByNumber(Fz)`: they MUST return the same hash, else the read did not agree. A provider that does not
support the tag (an error of class `fatal`) is asked for its latest block instead and its finalized block is `latest −
d`, `d` the configured depth, or 64 when `finality` is a tag. With `finality` a number `d`, `Fz = H − d` for every
provider. `Fz` never moves back: a lower value than the last one agreed is ignored. On an Arbitrum Nitro chain
(Robinhood Chain) the tags follow Ethereum's: `safe` is the latest block whose batch is posted in a block Ethereum's
`safe` covers, `finalized` the latest whose batch's Ethereum block is finalized, about 13 and 20 minutes behind the
head, so such a chain is configured with a depth (CONFIG.md 3.5). On an OP Stack chain (Base) `safe` is the latest
block whose batch is posted to Ethereum and `finalized` the latest whose batch's Ethereum block is finalized, about 14
to 97 s and 18 to 25 minutes behind the head, so it is configured with a depth too.

**In the live mode** no round runs: `Fz` is taken on its own every `live.finalized_poll_ms` (CONFIG.md 3.4; by default
3 s on BSC, 1 s on Robinhood Chain and Base, 60 s on Ethereum, whose finality moves once an epoch), and is used only to
move `fc` (4.1):

- With `finality` a number `d`, it is the block `d` below the cursor, its hash the journal's (4.1), with no request: `T`
  providers agreed on every block up to the cursor, and each rests on the one before it.
- With a tag, the first `T` healthy providers are asked for it at once, one that fails or lags giving way to the next
  healthy one (3.3 step 4). Each names a block, its number and its hash. When the journal has the hash each of them
  named at its number, the lowest of these blocks is an ancestor of the others, so all of them have it as final, and it
  is `Fz` with no other request. Otherwise its hash is agreed as a block's.

An `Fz` that is above `fc` and at or below the cursor (4.1), with the hash the journal holds at its number, moves `fc`
to it in a commit of its own (no block: the cursor's compare-and-set and the `tail_blocks` delete), published as a
`finalized` message (6.3): every block up to it is on the chain `Fz` is on. One above the cursor moves it once the
cursor has reached its block; one with another hash moves nothing. Only an `Fz` that moves wakes the task (10.2).

**`Fz`'s hash.** Each time an `Fz` agreed by a tag moves to a block at or below the cursor, its hash is compared with
the deployment's at that number (its journal, 4.1). A difference is a fork that nothing else saw (one that came and
went while every WebSocket was down, or a defect of the rollback handler): it goes to the rollback handler (10.5), and
a fork point below `fc` is 4.4's.

### 3.5 Normalization

| Read | Normalized bytes |
| --- | --- |
| Logs of a set of requests | For each request in order (Q1 to Q4, 2.3; the parts of a split address list merged), its count of logs `u32`, then its logs sorted by `(blockNumber, logIndex)`, each as `address 20 \| topic count u8 \| topics 32 each \| data length u32 \| data \| blockNumber u64 \| blockHash 32 \| logIndex u32 \| transactionHash 32 \| transactionIndex u32`. Logs with `removed = true` are dropped before. Fields providers add (`blockTimestamp`, `removed`) are not part of it |
| Block header | `number u64 \| hash 32 \| parentHash 32 \| timestamp u64` |
| Transaction sender | `hash 32 \| from 20` |
| `eth_call` result | the returned bytes |
| `eth_chainId`, `eth_blockNumber` | not compared (3.2, 3.3 step 1) |
| Headers of several blocks (10.5) | each block's header, as above, in ascending block order |
| One block's logs, read on their own by its hash (10.4) | the count of its logs `u32`, then its logs (10.4 steps 2 and 3: the factories' logs that Q1 matches, the other contracts' logs, the `Transfer`s from receipts), deduplicated by `(blockHash, logIndex)` and sorted by `logIndex`, each as a log of the first row; its sender count `u32`, then its senders sorted by transaction hash, each as a transaction sender |

### 3.6 Disagreement

When no value reaches `T` votes:

Whether the read touches a finalized block goes by the latest `Fz` agreed when it began, in the live mode never below
`fc`, and as a planned handover's successor prepares the `fc` it holds (7.8): some of its answers may be from before an
`Fz` that moved to its block meanwhile.

- **The read touches only unfinalized blocks** (every block number in it is above `Fz`): usually a fork near the head,
  and with `finality` a depth every block the live mode still has to take, as `Fz` then follows the cursor (3.4).
  The round is retried after the backoff of 2.5 (n counting the retries of this read). Only when the disagreement has
  lasted `max_disagreement_secs` does the deployment pause (6.4) with reason `rpc_disagreement`.
- **The read touches a finalized block**: a faulty or malicious provider, or corrupted data. The deployment pauses at
  once with reason `rpc_disagreement_finalized`.
- **The block is too big** (fewer than `T` answered, and fewer than `T` of the deployment's providers are left without
  those that refused both the logs and a receipt of one block as too big, 2.3): asking again would be refused again, so
  the deployment pauses at once with reason `block_too_big`, at that block (6.4). It needs a provider that answers for
  the block.
- **The list ran out** (otherwise too few healthy providers answered): the deployment pauses with reason
  `rpc_unavailable`, and the writer retries every 60 s; the first round that agrees resumes it (6.4).

Other deployments of the instance are not affected. A read of the live mode (10.4, 10.5) that does not
agree follows the same rules; its retries are the live mode's own, and a pause it makes ends the live mode (10.1).

## 4. Finality and reorgs

### 4.1 The tail and the confirmed block

The **confirmed block** `fc` is `chain_cursor.finalized_number` (with `finalized_hash`): the highest block the writer
declares will never roll back. Blocks above it are the **tail**. Each applied tail block has a `tail_blocks` row (hash,
parent hash, time, the undo record of every state change it made: STATE.md 6.2) and an in-memory journal entry with
the same undo record. A commit that moves `fc` drops the rows and journal entries of the blocks at or below the new
`fc`. A final block thus never keeps an undo record: the daily export takes its state from the tail alone (STATE.md
8.2).

`fc` moves only forward and only in a commit (6.2), by the same rule in either mode: a commit whose last block is `L`
sets it to `min(Fz, L)` when that is above it, where `Fz` is the latest finalized block agreed (3.4) before the writer
took `L`'s header: in a catch-up round, the round's own, read before its ranges; in the live mode, the latest agreed
when the task starts to take `L`, as long as it is at or below the cursor on the journal's chain, which `L` rests on,
else `fc` itself. That header chained to the block before it when it was taken, so every block up to `min(Fz, L)` was
then on the chain `Fz` is on, which the chain's finality keeps.

Between two blocks of the live mode, `fc` also moves in a commit of its own, with no block: to an `Fz` the timer read
when it moved (3.4), above `fc`, at or below the cursor and on the journal's chain. An `Fz` with another hash than the
journal's at its number goes to the rollback handler instead (3.4, "`Fz`'s hash").

A catch-up round that follows the live mode (10.1) goes by the same rule. Its blocks above `Fz` are read as its tail
part (2.3), with their headers: each is a tail block, with its parent hash and undo record, and its block message has
its parent hash (API.md 4.3). `fc` is what `chain_cursor.finalized_*`, the `finalized` message (6.3), the depth of a
reorg (4.2 to 4.4), the export's target (8) and the verification against the chain (STATE.md 9.2) go by.

### 4.2 Detecting a reorg

A reorg can only replace blocks that were in the chain's tail when they were applied. Whether a block was applied as
final is the writer's own record, `chain_cursor.finalized_number` (`fc`, with `finalized_hash`), not the chain's
current `Fz`. A cursor block `c` applied while in the tail can be replaced, and the replacing branch can then be
finalized past `c` before the writer looks again, for instance while it was behind or stopped. Comparing `c` with the
new `Fz` would then skip the check, and the next final part, read by number, would append the new branch's logs to the
old branch's state.

So, **at the start of every round**, before it accepts a range, moves `Fz` or drops any undo:

1. it reads the agreed header of the cursor block `c` (one header, in the round's first request batch) and compares
   its hash with `chain_cursor.block_hash`, **whatever `c` is relative to `Fz`**;
2. when they are equal, `c` is on the chain, and so is every block below it: a header's hash commits to its parent's.
   That includes `fc`, so the round goes on;
3. when they differ:
   - if `c > fc`, the cursor was applied in the tail: it rolls back (4.3);
   - if `c ≤ fc`, a block the writer applied as final was replaced: a reorg deeper than finality (4.4).

The writer also finds a reorg when a tail part's first header does not chain to the cursor block (2.3, tail step 1).
A final part needs no further check: its first block follows `c`, which step 1 checked in the same round, and its
blocks are final.

**In the live mode** no round runs, so the check is made block by block instead. A block's header is taken (from its
pushes, or by number and agreed, 10.4) only when its parent hash is the hash of the block before it as the deployment
has it or has accepted it; anything else goes to the rollback handler (10.5), and so does a head at or below the cursor
that any provider names with another hash (10.3). `Fz`'s hash is compared at each of its moves (3.4). The commit rule of
4.1 keeps `fc` on the chain meanwhile.

### 4.3 Rolling back

1. Find the fork point. Walk the `tail_blocks` rows above `fc` from the newest down, reading each block's agreed
   header, until the chain's hash at a number equals the row's; that number is `to`. When no row matches, compare the
   chain's hash at `fc` with `chain_cursor.finalized_hash`: its own `tail_blocks` row is usually dropped by then
   (4.1).
   - Equal: `to = fc`, and the whole tail rolls back.
   - Different: the reorg is deeper than finality (4.4).

   When the newest row is the cursor block itself, with the hash the writer holds for it in memory (a short reorg the
   chain undid between the round's check, 4.2, and the walk), nothing rolls back: nothing is written, no message is
   published, and the next round, after `fetch.poll_ms`, starts over from 4.2; after 10 such rounds in a row it logs a
   warning, its providers switching between two branches. A row the chain still has with nothing above it to roll back
   is otherwise a defect of the journal, as is a tail block without its undo record.

   In the live mode the rollback handler finds it, reading the headers in batches (10.5), and sends the
   task a rollback to `to`, which runs steps 2 to 5.
2. In one transaction (SCHEMA.md 6): the fencing update moves the cursor to `to`, its hash and its time (the `cursor`
   of the undo record of the lowest block above `to`, STATE.md 6.2; the finalized block is kept); the `rows` lists of
   the undo records of every tail block above `to` are applied, newest block first (STATE.md 6.3: every physical row
   those blocks wrote, `book_accounts` and `wallet_hourly` included, restored or deleted by its full primary key);
   history rows with `block_number > to` are deleted (in the partitioned tables, bounded below by the earliest time of
   the blocks rolled back, SCHEMA.md 6); `tail_blocks` rows above `to` are deleted. An export in
   progress is unaffected: its target is final, below any rollback (STATE.md 8.2).
3. The `memory` and `windows` lists of the same records, and their `cursor`, are applied to the in-memory state
   (STATE.md 6.3), and the events window drops the blocks above `to`. A `book_accounts` pair touched only in the undone
   blocks is gone again; one whose balance was read in an undone batch has its earlier read back, and step 2 of 5.1
   reads again any pair whose `read_block` is below its `touched_block`.
4. A `rollback` message `{toBlock: to, toHash}` is published (API.md 4.3).
5. Fetching resumes at `to + 1`: in the live mode, every block input already taken for a block above `to` (10.2) is
   discarded with the creations it found, the fetches in flight stopped before the queue is emptied, and the next block
   taken is `to + 1`. In either mode, no header a provider pushed for a block above `to` stands any more (10.4, "Pushed
   headers").

### 4.4 A reorg deeper than finality

The deployment pauses with reason `deep_reorg` and an alert. An operator resyncs it (7.4).

## 5. Chain reads before a commit

### 5.1 Balances

The status of a deployment is `backfill` from its first start until a range ends at the agreed head `H`; it is `live`
after (and `chain_cursor.live_since_block` is set by that batch; a running resync of the deployment ends at the
executor's next poll, 7.4), until a resync.

1. **Touched pairs**, in either status: `olobook-core`, as it applies each block, sets `touched_block` = that block on
   each of the block's `touched` pairs (EVENTS.md 1.6) in `DeploymentState.accounts` (`balance` and `read_block`
   kept; a new pair gets both null), each a change of that block (STATE.md 6.1). The batch's commit upserts their
   `book_accounts` rows. A follower's core does the same as it applies the block (7.5); the service reads nothing for
   it.

The service's part is the reads, before each batch commits, in `live` only (in `backfill` no balance is read, unless
`reconcile_in_backfill`, 5.4):

2. The pairs to read are the batch's `touched` set, plus up to 5,000 pairs whose `read_block` is null or below their
   `touched_block` (left from backfill or a failed earlier read: oldest `touched_block` first).
3. They are read with Multicall3 `aggregate3` (`0xcA11bde05977b3631167028862bE2a173976CA11`, `allowFailure` true) of
   the book's `balanceOf(uint256 tokenId, address owner)`, 500 calls per `eth_call`, at the batch's last block pinned
   by its agreed hash, agreed (3.3).
4. Each pair's `balance` and `read_block` (the batch's last block) are written in the batch's transaction, as changes
   of the batch's last block (STATE.md 6.1).

A transport failure of the read fails the batch, which is retried; an individual call that failed in `aggregate3`
leaves that pair unread (`read_block` unchanged, so below its `touched_block`: its balance is reported unknown until a
read succeeds, SCHEMA.md 3.7) and it is read again by step 2. During backfill the pairs are only touched (step 1);
once `live`, step 2 reads them 5,000 per batch, so the catch-up spreads over the first batches.

In the live mode a batch is the blocks one commit holds (10.6), usually one block, so these reads stay
before the commit and add one round trip to a block that touches a pair, and none to one that touches none (whose
step 2 set is empty once the catch-up of the first batches is done). There each `eth_call` of step 3 is a read with
hedged asks (10.4, "Hedged asks"), so that one provider that holds its answer does not hold the block; a catch-up
round's is agreed as any read (3.3).

### 5.2 Fee pots

Not read: the reducer computes them exactly for a deployment indexed from the book's deployment (OI 5.5). A deployment
imported from a snapshot has them in the snapshot.

### 5.3 Token metadata

For each token a batch registers: `symbol()`, `name()`, `decimals()` with `eth_call` at the round's agreed head, agreed.
In the live mode, which has no round, at the registering block itself, pinned by its hash (3.3). Each call names its
gas, 30,000,000, beside `to` and `data`: a provider's default gas for an `eth_call` is its own, and a token's answer may
depend on the gas it runs with, so every provider runs the call with the same. Once read they are never refreshed.

- **What a provider answers.** A provider answers a field with the call's bytes, or with the call's failure in
  execution: a JSON-RPC error of code 3, or one whose message says the call reverted or halted, a revert (with data or
  without), running out of gas, an invalid or undefined opcode, a stack underflow, overflow or limit, an invalid jump,
  a write in a static call (write protection), return data out of bounds, the call depth, or an `EVM error` (a halt as
  some nodes write it). Both are answers of the token's code, and a failure counts as null. Any other JSON-RPC error
  (a block the provider lacks, a limit, its own timeout) is no answer, as a transport failure is: that provider's
  answer to the read failed (2.5), and the next provider is asked (3.3 step 4).
- **How much of a response is read.** At most 16 KiB, many times what a text that decodes needs: a longer response is
  not read further, and is an answer of the token's code that counts as null. A request that fails, an HTTP status other
  than 2xx among them, is a failure whatever the length of its response.
- **Each field agreed on its own.** The three calls are three reads (3.3), asked at once. A field whose answers reach no
  value with `T` votes, at least `T` providers having answered (3.6), stores null and pauses nothing: a token's metadata
  is not the book's state (it is in no hash, STATE.md 9.1). A field with fewer than `T` answers in the time its read has
  (below) is **open**: null until it is read. No answer to it, and no lack of one, fails a batch or pauses the
  deployment.
- **A field's answers judge no provider.** What a field's call returns, and how long it takes, is the token's code's to
  decide, not a provider's fault, so its answers say nothing of the providers: an answer unlike the accepted value
  quarantines no provider, a failed one is no failed answer of 3.2, one that did not fail ends no row of them, and a
  field no value agrees on counts in no disagreement (`olobook_rpc_disagreements_total`, 9). Every other read keeps the
  rules of 3.3.
- **Decoding.** A call that fails in execution or whose response is too long (above), or that returns bytes that do not
  decode, stores null (SCHEMA.md 3.3). `decimals` is one word below 256. A text, `symbol` or `name`, is an ABI `string`,
  or a 32-byte answer read up to its first zero byte, and decodes only when it is valid UTF-8, holds no zero byte and
  has at most 256 bytes: any other is null. PostgreSQL's `text` holds no zero byte, and the text goes with the token
  into its block's message, every snapshot and every read that names it (API.md 4.3).

**Before the commit.** The writer reads the metadata of the batch's tokens after it applied the batch's logs and before
the commit (6.1 step 3), 10 tokens at a time, within **1 s for the whole batch**, whatever the number of its tokens; the
agreement on the head's hash, in catch-up mode, is part of it. Nothing is asked once the second is over. A token whose
three fields are agreed by then has them, and the block they were read at, `metadata_block`. A token with an open field
keeps the fields agreed and has `metadata_block` 0: it is **pending**.

**Pending tokens.** A deployment reads its pending tokens again beside its pipeline, 4 at a time, of those due the one
tried least first: 1 s after a token became pending, then 2 s, 4 s, ... up to 1 h after its last try ended, **16 tries**
in all, about 5 h. A try has 5 s for the token's open fields together, and keeps each field agreed by then. It reads at
the cursor's block, pinned by its hash: the last commit's, whose state a provider still has. While a catch-up round's
batch ends below the round's head, it reads at that head instead, whose hash it agrees on first within its 5 s. A token
with no field open, or whose tries are used, is **settled**: it has what was agreed, null for the rest, and
`metadata_block` is the block of its last try. No try starts while the deployment is paused. Which tokens are pending is
the state's to say, `metadata_block` 0, so a restart, a takeover and a rollback go on from it, each token's tries
counted from the first again.

They are state like any other field of the token, a change of a block, and they reach every holder of the state through
the stream, not by a read of their own:

- the writer sets them in the token's entity as a change of the block that registered it (its undo records the token as
  `Absent` there anyway), pending or not; a settled token's as a change of the **last block of the next batch**, which
  has a message always (6.1). That block's undo record has the token as it was before, so a rollback of the block makes
  the token pending again. A block is changed so only in the batch that applies it, before its commit: a committed
  block's rows, undo record and message are written, and a change of it would reach none of them;
- what a try read is for the token it was asked for: its id, its address and the number of the block that registered it.
  A rollback can take that token while it is read or settled, and give its id to another, or to the same one registered
  at another height. What was read is then dropped before the next batch sets it, with no error, and the token the state
  holds is pending as any new one. For the same token registered again at the same height it stands: it is the same
  contract's own text;
- the message of the block they are a change of carries them (`tokens`, API.md 4.3); a follower or a thick client sets
  them from it when it applies the block, with no RPC;
- they are **not** in the state hashes (STATE.md 9.1). They are read at a block that depends on when the writer came to
  the token, and may come blocks later, so two replays made at different times can read different values from a token
  whose metadata changes, or set them in other blocks. The hashes must be the same for the same logs, so they leave the
  metadata out; the token keeps the block it was read at (`tokens.metadata_block`, SCHEMA.md 3.3), and the stream and
  snapshots carry both as they are.

### 5.4 Account reconciliation

Three independent readings describe the money of a registered clone and of a router:

- the book balance read from the chain (5.1);
- what each of the account's own book calls owes or pays it, which the reducer computes from the book's logs;
- the Transfers the epilogue assigned to the account (EVENTS.md 7.3, 7.4).

They must agree exactly. This check runs with the balance reads of every batch, so a wrong attribution is found in
the batch that makes it, before any number built on it is trusted. It changes no state: its findings are for
operators (a row, a metric and an alert, below), so the state stays a function of the logs alone.

**Why it holds.** The book credits and debits only its caller's account (VERIFICATION.md 1, A6), so only the account's
own calls change its balance. Each call has a **gross flow** in each token: what it owes or pays its caller, before the
settle decides where the money comes from or goes. A settle takes a debit from the account, or pulls part or all of it
from a wallet, and puts a credit in the account or pushes it to a wallet. So, over any window:

```
balance after − balance before = G + X
G = Σ gross flows of the account's calls
X = Σ pulled from wallets for it − Σ pushed to wallets for it      (its external flow)
```

X rests on Transfer logs (EVENTS.md 7.3, 7.4), so the equation holds for a token that logs every transfer it
makes. A token that moves money without a Transfer log shows as a `mismatch`, which is what the alert is for.

**Accounts and windows.** Every registered clone and every listed router, each on its own, per token `t`. The window is
one batch. A pair `(a, t)` is checked in a batch when all of these hold:

- the batch touched it (EVENTS.md 1.6);
- its previous read is current, so that read `A0` is its balance at the batch's start: `read_block ≥ touched_block`
  as both stood before the batch;
- the batch's own read of it succeeded (`A1`).

**Gross flow `G(a, t)`.** While the batch is applied, each book call whose caller (EVENTS.md 7.4) is a checked account
adds to it:

| The call's log | Adds to G of its caller |
| --- | --- |
| Placed, Ops PLACE (a new pool record) | − the escrow in the side's escrow token: an ask's stored amount in base, a bid's `quoteUp(stored, tick)` in quote |
| Take (`taker = a`) | − `paid` in its input token, + `got` in its output token (EVENTS.md 7.3); a take-then-rest's rest is its Placed |
| each `order_events` row of a's records (claim, cancel, modify, Ops CLAIM, CANCEL, MODIFY, every batch kind) | + `proceeds` (an ask's in quote, a bid's in base: of the side before), + `maker_part` in quote, + `refund` in the side before's escrow token, + `give_back` in quote, − `escrow` in the side after's escrow token |
| Deposit, Withdraw, Ops DEPOSIT and WITHDRAW | nothing: they move money across the book's edge, so they are part of X |

A Flash whose borrower is a checked account cannot happen with the deployed contracts: neither a clone nor a router
has an entry that borrows. If one is seen, the pair is not checked in that batch (`skipped_unexpected`).

**External flow `X(a, t)`**, from the epilogue's attribution:

- a clone: Σ `amount` of its `broker_transfers` rows of `t` in the batch with `attributed = true`, deposits counted
  +, withdrawals −;
- a router: Σ `paid` of its own takes with `in_from` set whose input token is `t`, − Σ `got` of its own takes with
  `out_to` set whose output token is `t`, − Σ `amount` of `Withdraw(user = a)` of `t` (output that waited, what a route
  left over, sweeps: EVENTS.md 7.3). What an executor trades moves past the book, and past the router's account.

**Who computes what.** `olobook-core` computes `G` and `X` of every pair as it applies the batch's blocks, from the
calls it applies and the typed rows it outputs for them (ARCHITECTURE.md), together with whether `X` is determined and
whether a call outside the table above was seen (the conditions of `skipped_unknown` and `skipped_unexpected`). The
rules of this section are thus written once, beside the rows they sum. The service does the I/O: it reads `A0` and
`A1` (5.1), applies the check, and writes its outcome.

**The check.** `A1 − A0 = G(a, t) + X(a, t)`, exact. Each checked pair has one outcome, counted by the metric
`olobook_reconcile_total{account, outcome}` (9):

| Outcome | When | Effect |
| --- | --- | --- |
| `ok` | the equation holds | none |
| `mismatch` | it does not | an `account_mismatches` row (SCHEMA.md 4.8) with `A0`, `A1`, `G`, `X` and the window, a warning log and an alert. No state changes; reads that rest on the pair's flows report them unknown: a Hosting's PnL (ALGORITHMS.md 11.3) and a swap without an event (10.1). A mismatch means an attribution rule is wrong (the fix is a code change and a replay) or a token moved money without a Transfer log (Why it holds). The chain does not pause: attribution is periphery data (EVENTS.md 1.5) |
| `skipped_unread` | `A0` or `A1` is unknown: no earlier read, a failed read, the first batch after an import | none |
| `skipped_unknown` | the batch holds a row of `(a, t)` with `attributed = false` (a clone), or a take of `a` with `flows_known = false` whose input or output token is `t` (a router): X is not determined. Or one of the pair's four sums, the credits and the debits of G and the inflow and the outflow of X, passes 256 bits, and is held at `2^256 − 1` (EVENTS.md 1.5) | the residual `A1 − A0 − G − X` is logged. It shows which candidate the unknown Transfers belonged to; v1 changes no row with it |
| `skipped_unexpected` | a call the table above does not cover | a warning log |

A batch's mismatches are found before it commits, and their rows are written in its transaction. They are history
rows: a rollback deletes those above its target (4.3), and the replayed batches check again.

**In backfill.** No balance is read in backfill (5.1), so nothing is checked there, unless the chain sets
`reconcile_in_backfill` (CONFIG.md). Then 5.1's reads, and this check, run for every batch from the first one. The
reads are at old blocks, so every provider must serve `eth_call` at any block since `book.start_block` (archive
state). This mode is for a diagnostic replay run by hand (VERIFICATION.md 3).

## 6. Batches and commits

### 6.1 A batch

A batch is one agreed range; in the live mode, the blocks one commit holds (10.6), each fetched on its own.
Its **applied blocks** are every block of its tail part, and, of its final part, every block with a fetched log and the
part's last block (in the live mode, every block). A catch-up round's final part ends at `Fz` (2.3), so every block a
batch leaves above `fc` is of its tail part. A final block with no log that is not last is skipped: nothing in
it changes the state, and what time alone drives (the hourly values and the take windows' trims) comes out the same
when the next applied block runs it, because the state those use has not changed in between and an hour's value judges
its flip-pending legs at the hour itself, not at a block's time (ALGORITHMS.md 9.2).

Applying a batch, in memory, applied block by applied block: the block prologue (EVENTS.md 8), its logs in position
order (EVENTS.md 4 to 6), each transaction's epilogue (EVENTS.md 7), the take windows' trims (STATE.md 4.1). Every
state change is recorded in the block's undo record (STATE.md 6). Then, in this order:

1. the chain reads of 5.1;
2. the reconciliation of 5.4, which changes no state;
3. the token metadata of 5.3: the registered tokens', read within 1 s and set in their registering blocks, and the
   settled tokens', set in the batch's last block;
4. each block's hashes fixed (STATE.md 9.1);
5. the commit.

Every input a block's state rests on that is not in its logs (transaction senders, token metadata, the sources it sets:
7.9) is in its block message (API.md 4.3), so a follower that applies the message reaches the same hashes.

A batch that fails before the commit (an RPC failure of 5, a database error other than one that refuses its data,
6.2) is undone in memory with its undo records and retried from the fetch, with the backoff of 2.5 counted per batch
(in the live mode, from its blocks' inputs, which stay valid while their hashes do: 10.6).

### 6.2 The commit

One PostgreSQL transaction, `READ COMMITTED`, in the order of SCHEMA.md 6:

1. the fencing compare-and-set of `chain_cursor` (epoch, previous block, previous hash) to the batch's last block,
   hash, time, `fc` (4.1), status; zero rows updated: the transaction is rolled back and the process exits with code 3
   (it is no longer the writer);
2. history rows by `COPY`;
3. state upserts and deletes;
4. `book_accounts`;
5. `wallet_hourly`;
6. `tail_blocks`;
7. `COMMIT`.

The batch's partitions are ensured before the transaction (SCHEMA.md 5; once a month per process, the months already
ensured being remembered). Each deployment's task holds one connection of the pool for its
commits as long as it runs, in either mode, so no commit waits for a connection or tests one first (CONFIG.md 3.2).

**The outcome of a commit.** `COMMIT` returned success: the batch is durable. An error in steps 1 to 6, before `COMMIT`
was sent: the transaction is rolled back, the batch is undone in memory (STATE.md 6.3) and retried, unless the error
refuses data. That is an error of SQLSTATE class 22 (data exception), 23 (integrity constraint violation) or 54
(program limit exceeded), or a value that does not fit its column, one to be written or one read back: the same work
would be refused each time it is retried, so the deployment pauses with `commit_refused` instead (6.4). The rule is the
round's, not the transaction's alone: any database error a round ends with that refuses data pauses so, whatever step
gave it, among them a batch's commit, the DDL of its partitions (SCHEMA.md 5), a rollback's transaction (4.3) and a
read of the cursor's or a row's column; the name stays `commit_refused`. An error from
`COMMIT` itself, or a connection lost while it was in flight, leaves the outcome **unknown**: the server may have
committed. The writer then reads `chain_cursor` on a fresh connection (retrying with the backoff of 2.5 until it can)
and decides by the durable cursor, never by the error:

| Durable cursor | Meaning | Action |
| --- | --- | --- |
| the batch's last block and hash, and its `fc`, this writer's epoch | committed | keep the batch (no undo); publish it (6.3) |
| the previous block and hash, this writer's epoch | not committed | undo the batch in memory; retry it |
| any other epoch | another writer took over | exit with code 3, publishing nothing |

No other row can hold this writer's epoch, so the first two rows cover every case under it. A commit of `fc` alone
(3.4) moves no block: it is committed when the durable `fc` and its hash are the new ones, not committed when they are
the previous ones.

### 6.3 Publishing

Only once the batch is known committed (6.2: `COMMIT` returned success, or the durable cursor shows it), the batch's
applied blocks (6.1) are published, in order, to the deployment's subscribers and appended to its events window
(STATE.md 4): one `block` message per applied block with every log applied in it (every source), the senders read for it
and the state hashes after it (API.md 4.3); then a `finalized` message when `fc` moved (4.1). Every published block has
its number, hash and time; its parent hash is published for tail blocks and for final blocks whose header was read
(2.3), and is null otherwise. A follower or a thick client applies exactly these blocks, so it reaches the same state. A
client never sees a block the database does not hold. In the live mode each commit is published as soon as
it is known committed (10.6).

**Two states.** The writer holds two copies of the deployment's state. The pipeline's working state applies a batch
before it is known committed and is undone in memory when the batch fails (6.2). The served state, which the API and
the stream read, advances only by the published blocks, applied as a follower applies them (7.5), so it never holds a
block the database does not. Between two batches the two are equal. An export (STATE.md 8.2, "The target", step 2) and
a verify pass (STATE.md 9.2) work on a full copy of the served state, so while one runs a writer holds three copies of
the state. The answer to a snapshot request, and that of an owner's history or rebates (API.md 1.3, 4.1), holds a copy of
its own while it is made.

### 6.4 Pausing

A deployment pauses on a decode error or an inconsistent log of the book (EVENTS.md 1.5; a periphery log only records an
anomaly), an RPC disagreement (3.6), a block too big for its providers (3.6), a deep reorg (4.4), a verification
mismatch (STATE.md 9.2; also `verify_mismatch`, a block with logs its bloom rules out, 10.4) or a database error that
refuses data (6.2). A pause:

1. the failing batch is rolled back in memory and in the database (it was not committed);
2. `chain_cursor.status = 2`, `paused_reason`, `paused_at_block`, `paused_at_log` are written in a transaction of
   their own (a block the core refuses, at the log's position when there is one: `decode_error` for a book log that
   does not decode and `inconsistent_log` for one that breaks a consistency check or takes an amount the book holds too
   past 256 bits, both data of the chain, EVENTS.md 1.5; `reducer_defect` for a state the reducer cannot hold or that
   breaks an invariant of STATE.md 2, a defect of this code, so `/v1/health` tells an operator which side to look at; a
   block input the core refuses as malformed pauses nothing: the batch fails; `commit_refused` for a database error
   that refuses data, 6.2, at no position, since the error names no block: data this service did not keep within what
   its tables hold, so an operator looks at this code, not at the chain; `block_too_big` at its block), with the
   fencing check and only `WHERE status <> 3` (a `resyncing` deployment is never paused over, 7.4);
3. an alert fires; `/v1/health` reports the deployment as paused; its stream sends heartbeats only, with status
   `paused` (API.md 4.3): the published view's status is set once the row is written, and set back to the
   pipeline's status when an `rpc_unavailable` pause is lifted (3.6). A writer that starts a deployment paused with
   `rpc_unavailable` (a restart, a takeover, a planned handover's successor, 7.3) serves it `paused` too until a round
   lifts the pause.

A pause ends the live mode; the pipeline that runs again after it starts in catch-up mode (10.1).

A deployment paused by `rpc_unavailable` resumes by itself (3.6). Every other pause needs an operator's command (7.4):
`unpause` (after a fix, to try again) or `resync-chain`. The other deployments run on throughout.

## 7. Lifecycle

### 7.1 First start of a deployment

When the config names a deployment that has no `deployments` row, it is initialized in two phases, so that a stop at
any point leaves either nothing or a whole deployment:

1. **Reads, writing nothing.** The one-time reads of 2.4 (the chain id, the start block's parent, and with
   `snapshot_import = "none"` the book's deployer). A `book_start_block` whose first book log is not a `FeeRecipientSet`
   is not the book's deployment block (CONFIG.md 3.4): the start fails with an error. So it does, with `snapshot_import
   = "none"`, when the current router, BrokerFactory or FlipStrategyFactory of the configuration does not answer as
   7.9's table asks of one that is to become current. With a `snapshot_import` URL, also STATE.md 8.3 steps 1 to 4: the
   manifest, the download and its checks, the header and the full hash.
2. **One transaction** writes everything, after taking the partitions lock (`pg_advisory_xact_lock`, SCHEMA.md 5), so
   that no deployment begins while a `drop-history-month` runs (7.4):
   - the `deployments` row (SCHEMA.md 2.1);
   - with `snapshot_import = "none"`, `chain_cursor` at `book_start_block − 1` (its hash and time from phase 1), status
     `backfill`, epoch 1, and the rows of the state before the book's first log: `row_images()` of `olobook-core`'s
     `DeploymentState::new(config, sources, deployer, cursor)`, which are the `book_settings` row, with the deployer as
     `owner` and every other field 0 (`pending_owner` null; EVENTS.md 4.16), and the `sources` rows, the configuration's
     lists (SCHEMA.md 3.11). Every other state table is empty. The pipeline starts at `book_start_block`;
   - with a URL, STATE.md 8.3 step 5's rows and `chain_cursor` at the snapshot's block, status `backfill`.

A stop before the commit leaves no row, and the next start begins at phase 1 again. A `deployments` row thus always has
its `chain_cursor`.

A new deployment has no epoch to raise (7.2 step 1): its `chain_cursor` carries epoch 1, which the writer that
first-started it holds. Two writers cannot both commit a first start, since `deployments` is unique by chain and book
(SCHEMA.md 2.1): a phase 2 that fails on that uniqueness, because another writer committed first, ends the attempt, and
the next start finds the row and raises its epoch as for any deployment.

The constructor's `book_settings` row and the `sources` rows belong to the first start, not to the book's first block.
That block's undo record therefore holds the settings' as the row's previous value (STATE.md 6.1), not `Absent`: a
rollback of the first block (4.3) writes it back, and the row stays.

### 7.2 Becoming the writer

Every process, at start, opens one dedicated PostgreSQL connection and calls `pg_try_advisory_lock(k)` every second
until it returns true, `k = hashtextextended('olobook-indexer:' || <service.instance>, 0)` (`service.instance` in
CONFIG.md, default `default`). Until then it is a follower (7.5). The successor of a planned handover waits for the
lock on that connection instead, queued, so that it is granted the lock the moment the writer releases it (7.8, the
successor's step 1).

**What each mechanism guarantees.**

- **The lock elects.** It decides which process tries to write. It does not fence: it lives on its own connection, so
  when that connection drops, a batch transaction the old writer has in flight on another connection can still
  commit.
- **The epoch fences.** Every batch commits with a compare-and-set that names the writer's epoch (6.2 step 1). A new
  writer raises the epoch in a transaction of its own before it reads any state. That `UPDATE` takes the
  `chain_cursor` row's lock, which an old writer's batch transaction holds from its step 1 to its end, so the two are
  ordered: an old batch that commits first is in the database the new writer then loads; an old batch that has not
  reached step 1 fails its compare-and-set after the raise. No batch commits under an old epoch after the raise.
- **The durable cursor is the truth.** Whatever committed is the state, under whichever epoch it committed. A writer
  publishes a batch only once the cursor shows it committed (6.2, 6.3).

With the lock, in this order:

1. for each deployment that has a `deployments` row, in one transaction: `UPDATE chain_cursor SET epoch = epoch + 1
   WHERE dep = $1 RETURNING block_number, block_hash, epoch`; the returned epoch is this writer's for the deployment;
2. `instance_writer` is upserted with this process's API address (`service.advertise`, CONFIG.md), its `epoch` raised by
   one (this writer's, for the commands it runs) and its `heartbeat_at`, which it sets every 5 s from then on (SCHEMA.md
   2.4, 7.4); a planned handover's successor then sets its row's `taken_at` (SCHEMA.md 2.6), beside the next steps;
3. each deployment's state is made current at the cursor the raise returned (7.3), which includes every batch an old
   writer committed; a deployment the config names without a `deployments` row is first-started instead (7.1), on its
   own, so a first start that fails stops no other deployment (1); meanwhile `/v1/live` answers as 7.3 ("Liveness
   while loading") says;
4. its pipeline is started (a paused deployment's waits for its pause to end, 6.4), unless the deployment is
   `resyncing`; in the live mode at once for a deployment a planned handover prepared (7.8, the successor's step 4),
   in catch-up mode otherwise (10.1). Before it creates any partition (SCHEMA.md 5), the writer checks `commands` for a
   running `drop-history-month`: while there is one, the executor continues it (step 5) and no partition is created
   until it has ended;
5. the command executor is started (7.4). It first claims the commands still running under an older epoch and
   continues them (7.4, "Lifecycle" step 7).

If the dedicated connection drops, the lock is lost: the process stops its pipelines at once and exits with code 3; a
commit it had in flight either landed before a new writer's raise (and is kept) or fails its compare-and-set. An old
writer that has not noticed yet may still publish blocks it committed: they are in the database, so they are true. Its
next commit fails its compare-and-set and it exits, closing its streams with code 1012; followers then read the new
`instance_writer.endpoint` (7.5).

### 7.3 Loading the state

For each deployment, after its epoch raise (7.2), and after the reducer version check of 7.7:

- **A process that holds the deployment's `BookState` at exactly the cursor's block and hash, under the same
  generation** (`deployments.generation`) keeps that `BookState`: a former follower, whose `BookState` was checked block
  by block against the writer's full hash, or the writer itself when the deployment is started again in the same process
  (an `unpause`, 7.4), whose `BookState` is the one it served. It loads the rest from the database, always: the journal
  (every `tail_blocks` row: a follower's own journal starts at the snapshot it began from and lacks the blocks before
  it), `DeploymentState.accounts` (`book_accounts`: a follower knows the pairs, not the balances or read blocks) and
  `DeploymentState.hourly` (`wallet_hourly`).
- **Any other process** loads everything from the database (STATE.md 7).
- **A deployment that is `resyncing`** is not loaded, and its endpoints answer `503 syncing` (API.md 1.5). When a
  `resync-chain` of it is running, the executor continues it (7.4). When none is (an earlier one failed in its steps 3
  or 4), it stays `resyncing`, with an alert, until an operator queues `resync-chain` for it again.
- **A deployment whose sources in the config differ from its state's** is loaded as any other; 7.9 says what its
  pipeline's start makes of the difference.

**Liveness while loading.** A process that has answered `/v1/live` with `200` before, a follower taking over, keeps
answering it while it loads, with its loading progress, for at most `service.takeover_grace_secs` (CONFIG.md 3.1) from
the moment it took the lock; past that it answers `503` (API.md 2.2), and the container health check restarts it. A
process that has never answered `200` (a first start) answers `503` while it loads; its health check's start period
covers that load.

**The events window at a takeover.** A former follower's events window (STATE.md 4.2) ends at the last block it applied
from the old writer's stream. When that block is not exactly the loaded cursor's (block and hash, and the follower's
generation the deployment's), the old writer committed something it never published: it stopped between 6.2 and 6.3,
after a batch or a rollback. No client has seen it, and the new writer cannot publish it, because the database holds no
logs. So, before publishing anything:

1. it empties its events window. The window then begins after the cursor block `N`: a resume from `N` with N's hash
   is API.md 4.2's case 1, and one from any other block is case 2 (`410 reload_snapshot`);
2. it closes every stream with code 4410 and reason `reload_snapshot` (API.md 4.3).

Clients then load a snapshot at `N` or later and resume from there. When the follower's last block is the cursor's,
nothing was missed: its window and streams are kept. A process that was not a follower starts with an empty window
anyway (STATE.md 4.2). A planned handover's successor, which is granted the lock the moment the writer releases it,
first waits for the writer's last messages to reach it (7.8, the successor's step 4), then compares.

Then, before fetching anything, it runs 4.2's check of the cursor block; a mismatch rolls back as 4.3, or pauses as
4.4. Its pipeline starts in catch-up mode (10.1). A deployment a planned handover prepared, whose state is kept here
and which is `live` and not paused, skips both: its pipeline starts in the live mode at once, where the first block
taken checks the cursor (4.2, "In the live mode"; 7.8, the successor's step 4).

### 7.4 Operations

`unpause`, `resync-chain`, `drop-history-month`, `export-snapshot` and `retire-chain` are **commands**: the writer runs them while it
goes on serving and syncing, so no operation stops the instance, and a command for one chain leaves every other chain
running. A command's CLI (`olobook-indexer <command>`, run as a one-off task of the same image or by any process with
the config) takes no lock: it inserts a row into `commands` (SCHEMA.md 2.5) and waits for the result the writer writes
back. A follower never runs a command. `verify` is not one: it only reads (below).

| Command | Effect |
| --- | --- |
| `unpause --chain <chain>` | `status` back to `live` when `live_since_block` is set, else `backfill`; `paused_*` cleared (below) |
| `resync-chain --chain <chain> (--snapshot <url> \| --from-start)` | rebuilds that deployment alone: checks, deletes every row of it in the background, then first-starts it (7.1) from the snapshot or from its start; succeeds once it is `live` again |
| `drop-history-month --month YYYY-MM` | drops the oldest month of history, and only it, with its coverage moved first; it acts on every deployment of the instance |
| `export-snapshot --chain <chain>` | the daily export (STATE.md 8.2), now |
| `retire-chain --chain <chainId>:<book>` | removes a deployment the config no longer names: every row of it, its cursor and its `deployments` row |
| `verify --chain <chain> [--api <url>]` | not a command: reads the service's snapshot over its API and compares it with the chain at the snapshot's own `(block, hash)` (STATE.md 9.2); reports differences, changes nothing, queues nothing and takes no lock; exits 0 when the state agrees, 1 with differences, 2 with no verdict |
| `publish-stack` | not a command: hands each deployment's published snapshot pointer to this stack at a rebuild's switch (7.7 step 4); queues nothing, takes no lock and reads no database |

`<chain>` is API.md 1.7's `{chain}`: the chain id, or `{chainId}:{book}` when the instance has more than one deployment
on that chain. The CLI resolves it with the config and queues `(chain_id, book)`. It refuses, queuing nothing, a
`<chain>` the config does not name (`unknown_deployment`) and a malformed command, `resync-chain` with neither or both
of `--snapshot` and `--from-start` included (`usage`). `retire-chain` is the exception: its `<chain>` is a deployment
the config does not name, so it is always `{chainId}:{book}`, which the CLI queues as it is; it refuses a bare chain
id (`usage`) and a deployment the config names (`named_deployment`).

Every command's CLI also takes `--wait <secs>` (default 600; 0 returns once the command is queued), `--idempotency-key
<key>` (default a random UUID) and `--by <text>` (who or what asks; default the user and host it runs as). An
automated caller can pass a stable run id that a retry keeps as the key: a retry then attaches to the same command
(Lifecycle step 1), waiting for it to end or reading its result, instead of queuing the same command again. So a first
attempt that exited 3 (still running) while its resync went on does not queue that resync a second time. A command that
failed is retried by a new run, which brings a new key. Two more subcommands act on the table only: `command-status --id
<n>` prints a command's row; `cancel --id <n>` cancels a command that is still queued (`UPDATE commands SET status =
cancelled, finished_at = now() WHERE id = $1 AND status = queued`) and refuses any other (`not_queued`). A running
command is never cancelled: one stopped between its steps (a resync that has deleted half a deployment) must be
finished, not left.

**Lifecycle.**

1. **Queued.** The CLI inserts the row with `status` queued, `INSERT ... ON CONFLICT (instance, idempotency_key) DO
   NOTHING`. When a row with that key exists, the CLI follows it if its command and parameters are the same (a retried
   workflow step queues nothing twice), and exits with `idempotency_conflict` otherwise.
2. **Claimed.** The writer's **command executor**, a task beside its pipelines, reads the instance's queued and
   running commands every second, in `id` order, and claims each one the exclusion rules below let start:

   ```sql
   UPDATE commands SET status = 1, started_at = coalesce(started_at, now()), epoch = $mine,
          attempts = attempts + (CASE WHEN released THEN 0 ELSE 1 END), released = false
    WHERE id = $1 AND (status = 0 OR (status = 1 AND epoch < $mine))
      AND $mine = (SELECT epoch FROM instance_writer WHERE instance = $2)
   ```

   `$mine` is the writer's `instance_writer.epoch` (7.2). A resync records the deployment's generation in `progress`
   with its first write after the claim, step 1's `checking`. From a planned handover's announcement on (7.8), the
   executor claims no command: it goes on polling, and the commands it runs go on until the writer stops, which releases
   them (step 6); a command queued meanwhile waits for the next writer. A poll whose read of the commands fails with a
   database error is tried again at the next poll; the executor reports to `/v1/live` (API.md 2.2) only after a poll
   whose reads went through, so reads that fail for more than 60 s get the process restarted. A claim whose `UPDATE`
   fails may have committed, its outcome unknown: the writer exits with code 3, and the writer that takes over
   continues the command (step 7). Of a poll's failures, only these make the writer exit: a fencing failure (step 3),
   and a claim or an end the poll writes (`too_many_attempts`, step 7) of unknown outcome.
3. **Fencing.** Every transaction a command writes checks two epochs: the executor's (`commands.epoch` and
   `instance_writer.epoch` both `$mine`) and, for every deployment it changes, the deployment's (`chain_cursor.epoch`,
   the writer's for it, 7.2). A command's effect and the update of its row (its `progress`, or its end) are written in
   the same transaction, so neither is ever without the other. A check that fails rolls the transaction back, and the
   writer exits with code 3 (7.2): it is no longer the writer, and it never writes `failed`, nor anything else, for a
   command it may no longer hold. The batch commit that sets a deployment's `live_since_block` (5.1) and a pause's
   transaction (6.4) write no `commands` row: a resync waiting for either is ended by the executor's poll
   (`resync-chain`, step 5, below).
4. **Running.** A command acts on a deployment only between two of the deployment's batches (each command below says
   how). A long one runs in the background, and its `progress` holds the step it has reached (SCHEMA.md 2.5, the
   shapes below).
5. **Ended.** `status` succeeded or failed, `result` and `finished_at`, in the transaction of its last effect, or in
   one of its own when that effect is not in the database (a refusal, an export's S3 writes), fenced as step 3.
6. **Released.** A writer that stops cleanly (7.6) sets `released` on every command it is running, fenced, and leaves
   them running for the next writer.
7. **Resumed.** A writer that takes over (7.2) claims every command still running under an older epoch, and continues
   it from where the database says it is: each command below says how it reads that, and none repeats an effect that
   was made. `attempts` counts only the claims that follow a stop that did not release the command (a crash, a kill, a
   lost lock): a rolling deploy's clean stops never count. A claim that would make `attempts` 4 ends the command
   failed (`too_many_attempts`, with an alert) instead: three writers in a row died while it ran.

**Failures.** A command that fails (a refusal; an RPC, database or S3 error past the retries of 2.5 or STATE.md 8.2)
ends failed, with its error in `result`, and is not retried: an operator queues it again with a new idempotency key.
Only a takeover continues a command (step 7). The end the executor writes in a transaction of its own (step 5, and
`too_many_attempts`, step 7) is no effect's: a database error on it leaves its outcome unknown, the writer exits with
code 3, and the writer that takes over continues the command (step 7). An end written in the transaction of the
command's effect is that transaction's: a database error on it ends the command failed (`database_error`), as above, and
if it committed after all, the executor's end matches no row, a fencing failure (step 3). A transaction that records
only the command's `progress` with its effect is no end: a database error before its `COMMIT` leaves nothing
committed and ends the command failed as above; a `COMMIT` that fails leaves its outcome unknown, and where the run's
next move depends on it (a resync's steps 2 and 4, below) the writer exits with code 3 and the writer that takes over
continues the command (step 7).

**Without a writer.** From 7.2 step 2 on, the writer sets `instance_writer.heartbeat_at = now()` every 5 s, fenced
(`WHERE instance = $1 AND epoch = $mine`; a write that matches no row: exit code 3), so the heartbeat stands for a
writer holding the lock, while it loads too. The CLI reads its row every second. When the row is still queued after
60 s and the heartbeat is more than 30 s old by the database's clock (`now() - heartbeat_at`), or there is no
`instance_writer` row, no writer is running: the CLI cancels the command as `cancel` does and exits with `no_writer`. If
that update finds the command claimed in between, the CLI goes on waiting. A command still queued behind others, or
still running, when `--wait` runs out is left as it is: the CLI exits, and `command-status` or `/v1/info` (API.md 2.1)
follows it from there. Exit codes: 0 succeeded; 1 failed (`result` printed); 2 cancelled or `no_writer`; 3 still
queued or running at the end of `--wait`; 4 a refusal of the CLI itself (`usage`, `unknown_deployment`,
`named_deployment`, `idempotency_conflict`, `not_queued`).

**Exclusion.** Two commands conflict when they name the same deployment, or when one is `drop-history-month` and the
other is anything but a `resync-chain` in its replay (step 5 below: the drop's refusal by cursor time already keeps it
off a deployment that is replaying its history). A command starts only when no command it conflicts with is running and
no earlier one (a lower `id`) it conflicts with is still queued. So a deployment runs its commands one at a time, in
the order they were queued, and deployments run theirs side by side; `drop-history-month` starts once every command
queued before it has ended or is a replaying resync, and every command queued after it that it conflicts with waits
for it. Against the batches:

- a per-chain command acts on its deployment between two of that deployment's batches; no other deployment's
  pipeline ever waits for it;
- `drop-history-month` stops no pipeline: its anchors are one short transaction, and its detaches take no lock that
  the batches' writes wait for. The DDL of partitions is serialized by one advisory lock for the whole database,
  `hashtextextended('olobook-indexer:partitions', 0)` (SCHEMA.md 5): the drop holds it, on a connection of its own,
  from its first step to its last drop, and a writer takes it before it creates a partition or a deployment's first
  start commits (7.1), so only those wait for a drop to end.

**Shared databases.** Several instances may share a database (CONFIG.md 3.1), and partitions belong to the whole
database. So `drop-history-month` is refused (`foreign_deployments`) while the database holds a `deployments` row
that this instance's config does not name: dropping a month of every deployment is only safe when all of them are
this instance's. A deployment that left the config is removed by `retire-chain` (below), which an operator runs
only for a deployment no instance names.

**Errors, progress and results.** `result` is `{ "error": code, "message", ... }` for a failure, the fields below for a
success; `progress` is as below while the command runs.

| Code | Command | When |
| --- | --- | --- |
| `usage`, `unknown_deployment`, `named_deployment`, `idempotency_conflict`, `not_queued`, `no_writer` | the CLI | above; nothing is queued, or the queued command is cancelled (`no_writer`) |
| `unknown_deployment` | per-chain | the writer's config does not name the deployment (a config that changed after the CLI read its own) |
| `not_started` | per-chain | the config names the deployment but it has no `deployments` row yet (its first start has not committed); the claim ends it, fenced by the executor's epoch alone |
| `resyncing` | `unpause` | the deployment is `resyncing` (only `resync-chain` moves it on) |
| `pause_changed` | `unpause` | the deployment's pause is no longer the one recorded when the command was claimed |
| `export_not_configured` | `export-snapshot` | the config has no `[snapshots.export]` |
| `not_live` | `export-snapshot` | the deployment is not `live` |
| `paused` | `export-snapshot`, `resync-chain` | the deployment paused before the export's target was taken, or during the resync's replay; `reason` |
| `generation_changed` | `export-snapshot` | before the manifest was written, the deployment's generation changed or it became `resyncing` |
| `snapshot_refused` | `resync-chain` | a check of STATE.md 8.3 steps 1 to 4 failed; `check` names it |
| `foreign_deployments` | `drop-history-month` | the database holds a deployment the config does not name; `deployments` lists them |
| `not_oldest_month` | `drop-history-month` | `M` is not the oldest month with attached partitions; `oldest` |
| `cut_too_recent` | `drop-history-month` | the cut is less than 31 days before a deployment's cursor time; `deployments` lists them |
| `named_deployment` | `retire-chain` | the writer's config names the deployment (a config that changed after the CLI read its own) |
| `unknown_deployment` | `retire-chain` | no `deployments` row is the deployment |
| `in_use` | `retire-chain` | its cursor was written within the last hour, or another writer raised its epoch while its rows were deleted |
| `too_many_attempts` | any | step 7 |
| `rpc_error`, `s3_error`, `kms_error`, `database_error` | any | past their retries (`kms_error`: the manifest's signature) |

| Command | `progress` | `result` on success |
| --- | --- | --- |
| `unpause` | `{ "pause": { "reason", "block", "log" } }`, the pause it is to lift | `{ "status" }`, or `{ "noop": true }` for a deployment that was not paused |
| `export-snapshot` | `{ "step": "target" \| "building" \| "naming", "block" }` | `{ "block", "blockHash", "object", "sha256" }` |
| `drop-history-month` | `{ "step": "cleanup" \| "anchored" \| "detaching", "tablesDone": [table] }` | `{ "month", "coverage": [{ "chainId", "book", "historyFromBlock", "historyFromTime" }] }` |
| `resync-chain` | `{ "generation", "step": "checking" \| "stopping" \| "deleting" \| "starting" \| "replaying", "rowsLeft", "syncedBlock", "targetBlock" }`, `generation` being the deployment's at the run's step 1, kept in every update | `{ "generation", "liveSinceBlock" }`, the new life's |
| `retire-chain` | `{ "step": "taking" \| "deleting", "rowsLeft" }` | `{ "chainId", "book", "dep" }`, the deployment removed |

**`unpause`.** The claim records in `progress` the pause it is to lift (`paused_reason`, `paused_at_block`,
`paused_at_log`); a deployment that is not paused ends the command succeeded (`noop`). Between two batches (a paused
deployment runs none), one transaction, fenced by both epochs, checks that the deployment's pause is still that one
(`status = 2` and the same `paused_*`), writes its status and clears `paused_*`, and ends the command; then its pipeline
goes on. So the effect and the end commit together: a run after a stop finds either both done or neither, and a pause
that came after the claim, whatever its reason, is never lifted by it (`pause_changed`). Refused: `resyncing`.

**`export-snapshot`.** Refused when the config has no `[snapshots.export]` (`export_not_configured`) and unless the
deployment is `live` (`not_live`). Its target is taken between two of the deployment's batches, at once, with no commit
awaited: `X` is the deployment's finalized block (`fc`, 4.1) at that moment, and the clone is a full copy of its served
state (6.3), taken back to `X` with the journal (STATE.md 8.2, "The target", step 2). That clone is a valid state at `X`
whether or not a block follows, so an idle deployment exports at once. A deployment that is paused when the target would
be taken ends the command failed (`paused`). Then the build, the upload, the manifest and the pointer (STATE.md 8.2),
all inside the command; the carries are read, and the manifest written, only while the deployment's generation is still
the clone's and it is not `resyncing` (`generation_changed`; STATE.md 8.2). A deployment runs one export at a time, so a
daily export in progress is waited for first. The command succeeds once the stack's manifest names its object, and the
published pointer owes it nothing (STATE.md 8.2, "Publishing": it names it, or it is another stack's, or there is none
and `publish` is not set). A run after a stop takes a new target and does it all again: an upload again is
harmless, and the manifest never moves back (STATE.md 8.2). The deployment's status does not change.

**`drop-history-month --month M`** keeps the history a contiguous range ending at the head, and never lets a number or
a list claim rows it no longer has, nor give back coverage. Every deployment's status stays as it is. Its steps:

The drop takes the partitions lock (above) on its own connection before step 1 and holds it to the end of step 4. A
first start, a resync's included, takes the same lock in its 7.1 phase 2 transaction, so no deployment can begin
writing rows between the drop's checks and its last drop.

1. **Clean up.** In each of the four tables, a partition left detach pending by an earlier drop is finalized
   (`FINALIZE`), and one detached but not dropped is dropped (SCHEMA.md 5).
2. **Refusals.** Skipped by a run whose `progress` is already `anchored` or `detaching` (a run after a stop: its checks
   passed, and the state they checked is partly gone). Otherwise it ends failed, changing nothing more, unless:
   - every deployment in the database is one of this instance's (`foreign_deployments`, above);
   - `M` is the oldest month with attached partitions (SCHEMA.md 5), so what remains stays contiguous; on a run after
     a stop, a month whose partitions are partly detached already counts as it (`not_oldest_month`);
   - M's end, the **cut**, is at least 31 days before every deployment's cursor time (`cut_too_recent`). Every window
     a number uses (24 hours, the Rebates cells, APR) then lies after the cut, and every block before the cut is final.
3. **Anchors**, in one transaction fenced by the executor's epoch and by each anchored deployment's, which also sets
   `progress` = `anchored`; for each deployment with a row in month `M` in any of the four tables (another keeps its
   coverage as it is):
   - per market, its latest take before the cut (from `takes` or the seeds) goes into `take_window_seeds` (SCHEMA.md
     3.10), whatever takes came after it: a window's `before` can be such a take while the window has newer ones (a
     take in `M`, none for 31 days, one in the last 24 hours). A start rebuilds windows from `takes` and the seeds
     (STATE.md 7), so every market keeps its window's `before`, and an idle one its last price;
   - `history_from_time` = the later of its value and the cut; `history_from_block` = the higher of its value and the
     smallest `block_number` among the deployment's rows left in the four partitioned tables (the cursor block + 1
     when there are none). No row lies between the cut and that block, so lists from it are complete from the cut on,
     and coverage never moves back.

   A batch that commits meanwhile only adds rows after the cut, so it changes no market's latest take before it.
4. **Detach and drop**, for each of the four tables, each statement on its own, outside any
   transaction block (SCHEMA.md 5): a partition of `M` still attached is detached `CONCURRENTLY`; one left detach
   pending is finalized; one detached but not dropped is dropped; one already gone is skipped. Before each statement
   the executor checks its epoch (a deposed writer stops: exit code 3), and after each table it records the table in
   `progress`, fenced.
5. **Done**: succeeded, with the new coverage of each deployment in `result`.

A stop leaves one of these states, and the next run, which starts from step 1, finishes it: before step 3, nothing
changed but leftovers cleaned; after it, the coverage moved and the rows still there, which only hides them; a
partition detach pending, which no new query reads and which step 1 or 4 finalizes; a partition detached and not
dropped, a table on its own that nothing reads, which step 1 or 4 drops. The partitions lock goes with the connection
that held it.

Every list reads rows at or after `history_from_block` only (API.md 1.6), in the unpartitioned history tables too, so
the coverage it reports is the coverage it has. Lifetime sums never read history rows (STATE.md 8.6), so they do not
change.

**`resync-chain`** rebuilds one deployment while every other one runs on. Its steps:

1. **Check**, changing nothing (`checking`): the reads of 7.1 phase 1; with `--snapshot`, also STATE.md 8.3 steps 1
   to 4 (the manifest's signature and versions, its book equal to the config's, the download, its size and hash,
   the block's header, the full hash). A failure ends the command failed (`snapshot_refused` with the check, or
   `rpc_error`, `s3_error`) and leaves the deployment as it was. The checked snapshot is kept, on local disk, for
   step 4.
2. **Stop** (`stopping`). After the deployment's current batch commits (at once when it is paused), its pipeline stops;
   its running verification pass (STATE.md 9.2) and daily export are abandoned, and the step waits until both have
   ended, so neither can publish anything afterwards; its streams close with 4410 `reload_snapshot` (API.md 4.3), its
   events window empties, and its state leaves memory. Then one transaction, fenced, sets `chain_cursor.status` =
   `resyncing` and `progress` = `deleting`. When that transaction fails before its `COMMIT`, the deployment is loaded
   again as 7.3 does and its pipeline restarted before the command ends failed: as a refusal in step 1, a failure here
   leaves the deployment as it was. When its `COMMIT` fails (its outcome unknown) or its fencing check does, the
   writer exits with code 3 and restarts nothing: a deposed writer's start would raise the epoch another writer
   holds, and the writer that takes over finds the deployment `resyncing` or not and goes on by the rules for a
   resumed run (below).
3. **Delete** (`deleting`). Every row of the deployment (history, state, `book_accounts`, `wallet_hourly`,
   `tail_blocks`, seeds and carries) is deleted in the background, in chunks of at most 50,000 rows, each chunk one
   transaction, fenced, that also sets `progress.rowsLeft`; the history tables first. The database never holds one
   long transaction for it, so the other deployments' commits are not slowed by one.
4. **Start again** (`starting`). One transaction, fenced, deletes the deployment's `chain_cursor` row (`WHERE dep = $1
   AND epoch = $e`, `$e` the epoch the writer holds for it) and its `deployments` row, writes the new ones as 7.1 phase
   2 does (taking the partitions lock, above; a new generation, SCHEMA.md 2.1; status `backfill`; the sources the config
   names now; with `--snapshot`, the checked snapshot's rows, STATE.md 8.3 step 5), and sets `progress` = `replaying`.
   The new `chain_cursor` row carries `epoch = $e`, so the writer's later commits are fenced as before. The deployment
   always has a row, so the API never answers it with `404`. Its pipeline starts once the transaction has committed; a
   `COMMIT` of unknown outcome makes the writer exit with code 3, and the writer that takes over starts the deployment
   or finds it still `resyncing`.
5. **Replay** (`replaying`). Its pipeline runs again from the new cursor; `progress` holds its synced and target blocks
   meanwhile. The executor's poll, every second, ends
   the command: succeeded once the commit that sets the deployment's `live_since_block` (5.1) has committed, failed
   (`paused`) once a pause has (6.4; the deployment stays paused), each in a transaction of its own (Lifecycle step
   5), at most about a second after the deployment's own commit. A writer that stops or dies between that commit and
   the poll leaves the command running; the writer that takes over claims it and ends it at once by the same check
   (a run after a stop, below).

A resync claimed for a deployment that is already `resyncing` (an earlier resync failed in steps 3 or 4) runs its
step 1, then goes on from step 3. A run after a stop reads where it is from `progress.step` and the deployment's
status, both written in the same transactions as the effects they name, never from a generation that differs:

- `checking` or `stopping` with a deployment that is not `resyncing`: step 2 never committed, so it starts again at
  step 1, and records the deployment's current generation;
- a `resyncing` deployment: it runs step 1 again (it changes nothing, and the stopped writer's checked snapshot is
  gone), then goes on from step 3;
- `replaying`, which step 4 writes in the transaction of the new rows: it is in step 5. It ends at once when the
  deployment is already live (succeeded) or paused (failed, `paused`), and waits otherwise.

The deployment's status is `resyncing` in steps 2 to 4, `backfill` in step 5 and `live` at the end. While it is
`resyncing`, every one of its endpoints answers `503 syncing`; in step 5, every one but `anomalies`, as for a first
start (API.md 1.5, 2.1). A deployment left `resyncing` with no resync running (one that failed in step 3 or 4) stays
so, with an alert, until an operator queues `resync-chain` for it again (7.3).

**`retire-chain --chain <chainId>:<book>`** removes a deployment the config no longer names, a chain taken out of the
config, from the database: every row of it, its cursor and its `deployments` row, as if it had never been indexed
there. Until then `drop-history-month` refuses (`foreign_deployments`), and the deployment's cursor, which no longer
moves, would hold every later cut back (`cut_too_recent`). Should the config name it again, it is first-started (7.1).
Its steps:

1. **Check** (`taking`), changing nothing. It ends failed when the writer's config names the deployment
   (`named_deployment`: `resync-chain` rebuilds a named one), when no `deployments` row is it (`unknown_deployment`), or
   when its cursor was written within the last hour (`in_use`, `chain_cursor.updated_at` by the database's clock): a
   writer still commits it, of another instance sharing the database (Shared databases, above). A deployment that left
   the config stopped committing when the last writer that named it stopped.
2. **Take.** One transaction, fenced by the executor's epoch, raises the deployment's epoch as a new writer does (7.2
   step 1: `UPDATE chain_cursor SET epoch = epoch + 1 WHERE dep = $1 RETURNING epoch`) and sets `progress` =
   `deleting`. Any other writer's next commit of it fails its compare-and-set from then on.
3. **Delete** (`deleting`): every row of the deployment, as `resync-chain`'s step 3 deletes them, in chunks of at most
   50,000 rows, each chunk one transaction fenced by the epoch step 2 took, that also sets `progress.rowsLeft`. A chunk
   that finds another epoch (a writer raised it since) ends the command failed (`in_use`); the rows deleted so far stay
   deleted.
4. **Remove.** One transaction, under the partitions lock (above), deletes its `chain_cursor` row (`WHERE dep = $1 AND
   epoch = $e`; none: `in_use`) and its `deployments` row, and ends the command succeeded with `{ "chainId", "book",
   "dep" }`.

A run after a stop starts again from step 1: a new take, and what was deleted stays deleted. It touches no `commands`
row (2.5: no deployment's state) and no snapshot object of the deployment (its stack's prefix keeps its lifecycle,
STATE.md 8.2). As a per-chain command it runs one at a time with any other naming the same deployment, and never
beside `drop-history-month` (Exclusion, above).

### 7.5 Following

A follower holds each deployment's state without RPC or writes, but while it is the successor of a planned handover,
which opens the deployments' providers to prepare and writes its claim and its readiness in the handover's row (7.8):

1. it reads the writer's row, `instance_writer` with the handover of its epoch if there is one (SCHEMA.md 2.4, 2.6),
   every second, and at once when the writer closes its stream with 1012 (7.6, 7.8); with no row (no writer yet), it
   waits. A handover it finds announced goes by 7.8;
2. it loads the writer's snapshot (`GET /v1/{chainId}/snapshot`, API.md 4.1) and subscribes to its stream from
   the snapshot's block (`/v1/{chainId}/stream`), with the snapshot's block, hash and generation (API.md 4.2). Its
   view starts with the status the writer last wrote, `chain_cursor.status`, read once the snapshot is in with the
   cursor's block, never `live` by default; a status it cannot read is a failed load;
3. it applies each `block` message exactly as the writer applied the block (the same prologue, logs, epilogues and
   touched pairs: `olobook-core` applies them all, 5.1 step 1), from the message's logs, senders, token metadata and
   sources, with no RPC: each token of the message is set as a change of the message's block, whichever block registered
   it (5.3), and the sources it carries before its logs (7.9). It checks the state hash against the message's and
   appends the message to its own events window. It applies `rollback` and `finalized` messages as a client does, and
   takes each `heartbeat`'s `chainHead` and `status` for its view (one with a `status` it does not know keeps the
   view's, API.md 1.8), so that its own heartbeats carry the writer's pause and its lift (6.4 step 3). A paused writer
   publishes no block above the block its pause stands at (6.4): for the follower, the cursor's block when it loaded the
   deployment paused (step 2), or the `syncedBlock` of the writer's heartbeat that said `paused`. A `block` message
   above it makes the view `live`, since on a chain whose blocks keep coming no heartbeat comes, so that a lift shows
   with the first block after it; one at or below it, published before the pause and replayed by a resume, after a cold
   start above all, leaves the view paused;
4. a dropped stream resumes from its last applied block (`after`, `hash`, `generation`, API.md 4.2 case 1), with no
   reload, at the endpoint of the row as last read (step 1): at once after a close with 1012 (a writer's announcement or
   stop, 7.8, 7.6, which sends every message it published before ahead of the close; a process that ends otherwise
   closes at once, and the follower resumes from its last applied block all the same), 1 s after any other drop. A
   follower stopped to take over first applies what its stream already holds. It takes frames and messages of up to 128
   MiB (API.md 4.3, "Size"). A state hash mismatch, a `410 reload_snapshot`, a message over that limit, or a second
   failure in reading an open stream while the last applied block is the same (a close with 1009, message too big, is
   one, API.md 4.3; a connection that could not be made, and any other close, are not) reloads from step 1; a stream
   that could not be read is warned of, with the last applied block and the error or the message's size. Every reload
   first empties the follower's events window and closes its own streams with code 4410 and reason `reload_snapshot`, as
   a takeover does (7.3): its clients hold state that its new snapshot does not continue.

A follower reaches the writer at `instance_writer.endpoint`, with the API key when one is configured; the network must
let indexing service processes reach each other on the API port. Each connection to the
writer, HTTP or a stream's WebSocket with its handshake, is made within 5 s, and each part of an HTTP answer, a
snapshot's body included, comes within 30 s; one that does not fails as a dropped stream or a failed load does, and is
tried again at the endpoint the writer's row then names (step 4). Its journal starts at its snapshot's block, and it
does not read balances: what it lacks for writing is loaded when it takes over (7.3). It serves the API from its own
state and the database, and takes over (7.2) when it gets the lock. A deployment's following, once stopped (by a
takeover, 7.2 and 7.8 step 4, or at the follower's shutdown, 7.6), ends at once, whatever it waits on (a connection, a
snapshot, the writer's answer), once it has applied what its stream already holds; it applies nothing after.

A follower runs no command (7.4). A deployment the writer answers with `503 syncing` (a first start or a resync not
yet live, API.md 1.5) or with `404 not_found` (one it does not serve: a release adds its chain, 7.7) is asked again
every 10 s, and the follower answers `503 syncing` for it meanwhile, with the writer's progress (after a `404`, `{
"phase": "starting" }`). It holds up nothing: it counts as loaded for the follower's `/v1/live` (API.md 2.2) and for
the claim of a planned handover (7.8). A stream the writer closes for a resync (7.4) is the same: the follower drops
that deployment's state and waits for it to be live. A snapshot the writer answers with `503 busy` (its view moved
during every attempt, API.md 1.3), a `503` of any other code, or a `404` without that code (not the API's own, a
proxy's) is a failed load, tried again 1 s later.

### 7.6 Shutdown

**Leaving.** A load balancer or a service proxy goes on sending a process requests for some seconds after the process
was asked to stop, until every sender has taken it out of rotation. So from its first `SIGTERM` a process is
**leaving**: for `service.stop_delay_ms` (CONFIG.md 3.1) it goes on as before, a writer writing, publishing and running
commands, a follower following and trying the lock (7.2), each serving the API and its streams and answering `/v1/live`
(API.md 2.2) as it did, and only then stops. One thing changes at the signal: a leaving process claims no planned
handover (7.8), so that when several processes are asked to stop one after another, none hands the writer role to one
about to stop. A handover it claimed before the signal goes on by 7.8, one whose claim was under way as the signal came
included, and a leaving follower still takes a lock no one holds (7.2): a writer about to stop is better than none. It
is then the writer as any other, and hands over once its own delay has passed. With `stop_delay_ms` 0 a process stops at
the signal.

**Stopping.** The delay passed, a writer first hands over (7.8), unless `service.handover_wait_ms` is 0 (CONFIG.md 3.1);
it then stops, and so does one with nothing to hand over: stop fetching (the reads in flight are abandoned, those a
provider takes and never answers included, so a round does not wait out their timeouts and retries, 2.5); finish or
abandon the batch being applied (a batch not yet in its commit is undone; a commit in progress completes); publish; mark
every command it is running `released`, leaving it running for the next writer to continue without counting an attempt
(7.4); close every stream with WebSocket close code 1012 (service restart), each once it has sent every message
published before, refuse new ones, and wait until the closes are sent, at most 1 s, so that every published block is on
its way to the followers, ahead of each stream's close, when the lock is free (a follower that takes over applies what
its stream already holds, 7.5 step 4, and a planned handover's successor waits for the writer's last block, 7.8);
release the advisory lock (close its connection), also when releasing the commands failed; exit 0. The API serves until
then. `SIGINT` is taken as `SIGTERM`; a second signal, during the delay or while a writer hands over, stops the process
at once, by these steps. A follower, the delay passed, stops its following (and a preparation, 7.8) and exits 0. A stop
thus takes `stop_delay_ms`, for a writer up to `handover_wait_ms` more, and a few seconds. A process manager kills a
process that has not stopped by its stop timeout (an orchestrator's stop timeout, commonly at most 120 s, then
`SIGKILL`), which is to be far above `stop_delay_ms` + `handover_wait_ms`; a kill at any point leaves the database at
the last commit (STATE.md 7).

### 7.7 Upgrades

A release is **rolling** or a **rebuild**. Its build decides which, from two numbers the image carries as the labels
`olobook.reducer_version` (olobook-core's `REDUCER_VERSION`) and `olobook.rebuild_epoch` (the number of `rebuild`
migrations; SCHEMA.md, opening section):

| Kind | When | How |
| --- | --- | --- |
| Rolling | both numbers equal the running image's | a rolling deploy: the new processes start as followers of the running writer and pass their health check, then the old processes stop and a new one takes over (7.2, 7.3). The old and new images run side by side on one database and follow each other |
| Rebuild | either number differs: a change of what EVENTS.md, STATE.md or ALGORITHMS.md make of the logs (state, rows, hashes, events, snapshots), or a migration the running image cannot work with | a new stack replays every chain beside the running one, then traffic moves to it (below) |

`REDUCER_VERSION` changes with any change to the reducer's output for the same logs: state, rows, hashes, the event
stream or the snapshot encoding. A batch with a block the reducer refuses (6.4), or with a count past what its column
holds (EVENTS.md 1.5), is in no database, so a change of what the reducer makes of such blocks alone keeps the number:
every committed state is what the running image makes of its logs. A deploy should compare the two labels with the
running service's image and refuse a rolling deploy when they differ: the release is a rebuild.

The image also carries `olobook.switch_fence="1"`: its exports write the published snapshot pointer only while it names
their own stack's manifest, or, with `publish` set, while there is none, and the pointer moves from one stack to another
only by `publish-stack` (STATE.md 8.2, "Publishing"; step 4 below). A rebuild relies on it on both stacks: an image
without it replaces another stack's pointer whenever its `publish` is set, so a rebuild is prepared only once every
running image of the instance carries it (a rolling release first).

**Chains added or dropped.** A rolling release may change which chains the config names. Its new tasks follow the chains
of their own config: one the running writer does not serve holds up nothing (7.5), and the new writer starts it as it
takes over, by 7.1, or by 7.3 when an earlier writer left it a `deployments` row. A chain the release drops is neither
followed nor started: its rows stay as its last writer left them. A rollback of such a release is the same, the other
way.

**Contract migrations.** A rolling release may hold a `contract` migration (SCHEMA.md, opening section), which drops
what the previous release no longer reads or writes. Its first new task applies it at its start while the previous
release's writer still runs, which works because that writer names nothing it drops; an image older than the previous
release would fail its next commit or its start. So such a release should be deployed only once the previous release
runs everywhere the service does, its notes should say which release that is, and a rollback from it goes to that
release, no further.

**Guards in the process.** A wrong deploy that passes the deploy's own check still cannot write old and new rules into
one database:

- **Writer.** Before loading a deployment (7.3), a writer compares `chain_cursor.reducer_version` with its own
  `REDUCER_VERSION`. When they differ, it releases the lock and exits with `reducer_mismatch`. It never applies new
  rules on top of old state, nor old rules on top of new.
- **Follower.** A follower reads the writer's `/v1/info` (API.md 2.1). When `reducerVersion` or `rebuildEpoch`
  differs from its own, it does not follow and keeps failing its health check (`/v1/live`, API.md 2.2). It stops
  calling `pg_try_advisory_lock`, so it never takes over, and logs `reducer_mismatch` with an alert.
- **Migrations.** At start, before migrating, a process refuses with `rebuild_required` to apply a `rebuild`
  migration to a database that holds any `chain_cursor` row. A rebuild migration thus only ever runs on a new, empty
  database. Migrations run with sqlx's `ignore_missing`, so an older image of the same rebuild epoch still starts on a
  database a newer one has migrated; after a `contract` migration, only an image of the release before it or a later
  one works on the database (above).

**The rebuild path.** The running stack is **blue**; the new one is **green**:

1. **Prepare green.**
   - A stack of its own: its own database, and indexing service processes (a writer and a follower) on the new image
     with a `service.instance` of its own. Its advisory lock is then
     in another database, so it never contends with blue's, and its replay never loads blue's database. Commands
     for green (7.4) go to green's database, whose `commands` table is its own.
   - Give it a new `snapshots.export.stack` and `publish = false` (CONFIG.md 3.3): its snapshots go under its own
     prefix, and the published pointer stays blue's: a stack's export never replaces another stack's pointer
     (STATE.md 8.2, "Publishing"). The switch writes it `true` for green's next start (step 4).
   - Give every deployment `snapshot_import = "none"`, or the URL of a manifest an earlier stack of the same
     `REDUCER_VERSION` and rebuild epoch made. Snapshots of another reducer version are refused (STATE.md 8.3).
2. **Catch up.** Green replays every chain from its start while blue keeps serving. Green is ready when:
   - every deployment is `live`, with its lag below the alert threshold;
   - `verify` (7.4) passes for each;
   - the account reconciliation (5.4) has reported no `mismatch` since green went live.
3. **Green's clients.** Each client that serves from blue's indexing service (a backend, a thick SDK's service) has a
   counterpart on green's, built for the new `REDUCER_VERSION`. It is ready once it has loaded green's snapshots and
   streams.
4. **Switch.**
   - Traffic moves from blue's clients to green's: one change.
   - Green's `publish-stack` hands each deployment's published pointer to green: a one-off task of green's image
     and config writes green's manifest there (STATE.md 8.2, "Publishing"); from then on green's exports move it, and
     blue's leave it as it is. It takes no lock and reads no database. It prints one JSON line per deployment,
     `chainId`, `book`, `stack` and `result`: `published` (with the manifest's `block`, its `object` and `from`, the
     stack whose pointer it replaced, null when there was none), `already` (the pointer names this stack's manifest
     of `block`, or a later one: nothing written), `no_manifest` (this stack has no manifest of the deployment yet:
     its pointer is left as it is; `export-snapshot`, 7.4, then the run again) or `error` (`message`). It exits 0
     when every deployment's pointer names this stack's manifest, 1 otherwise, 4 without `[snapshots.export]`. Run
     again, it writes nothing more, so a run that failed or stopped is run again. Two runs for different stacks must
     not overlap (a switch back waits until the switch's run has ended): a run that read the pointer before the other
     wrote it finds its ETag changed and reads again, but one that started before a switch back and ends after it
     hands the pointer back to its stack.
   - The switch also writes each stack's `publish` for its next start, `true` for green and `false` for blue, and
     redeploys neither: `publish` only says whether a stack creates the pointer of a deployment that has none. Green is
     the stack that serves with `publish = true` only from its next start on; until then the pointer of a chain a
     rolling release adds is created by green's `publish-stack`, run again once green has exported that chain.
   - Clients' WebSockets close and reconnect to green. Their list cursors and event resumes carry blue's generation,
     and green's generations never repeat blue's (SCHEMA.md 2.1), so they get `410` and reload (API.md 1.5).
5. **Keep blue for 24 hours** as the rollback target: switching back is the reverse traffic change and blue's
   `publish-stack`. Then, for every deployment, check that the published pointer names green's stack and that the
   object it names reads back with the pointer's size and SHA-256; while one does not, blue stays. Then remove
   blue's stack, its database and processes, and delete its own stack prefix,
   `<chainId>/<book>/stacks/<blue's stack>/`: never the pointer, never green's prefix.

A rebuild costs a full replay of each chain (its RPC volume and time grow with the
chain's history), so reducer changes are best batched into planned releases.

### 7.8 Planned handover

A rolling deploy or a restart stops the writer with `SIGTERM` while a follower runs (7.6, 7.7). Taking over as 7.2 and
7.3 say, the follower would try the lock up to a second later, then start each pipeline with a catch-up round, which
reads every block since the cursor and publishes them only at its end: the chain's blocks wait for it, seconds on a
fast chain. In a **planned handover** one follower, the **successor**, prepares while the writer goes on writing; the
writer then stops between two of its blocks, and the successor, granted the lock at once, goes on in the live mode
with the blocks it has read meanwhile. Clients move to the successor before the writer stops, so none reconnects at the
handover itself. Every rule of 7.2 holds throughout: the lock elects, the epochs fence, the durable cursor is the truth.
A step that fails or runs out of time leaves the rest to 7.2, 7.3 and 7.6 as if there were no handover: never two
writers, never a block lost or published twice.

**The row.** A planned handover is one `handovers` row (SCHEMA.md 2.6), keyed by the instance and the writer's
`instance_writer.epoch`: when the writer announced it, which follower claimed it and when, when that follower was
ready, and when it took over, each time the database's `now()`, so one clock times both processes. The writer of that
epoch inserts it; the follower that claims it updates it, fenced by that epoch. A row of an epoch that is no longer the
instance's is history, which every later writer counts (9, "Planned handovers' outcomes").

**The writer**, once it stops, `service.stop_delay_ms` after its `SIGTERM` (7.6, "Leaving"), with
`service.handover_wait_ms` above 0 (CONFIG.md 3.1):

1. **Announces.** It inserts the row, fenced (`INSERT ... SELECT ... WHERE` its epoch is still `instance_writer.epoch`;
   no row inserted: it is no longer the writer, exit code 3), then closes every stream with 1012 (API.md 4.3), each once
   it has sent every message published before. Its clients reconnect; a load balancer that took this process out of
   rotation while it was leaving (7.6) sends them to a follower, which serves the same blocks and resumes them from
   their last applied block (API.md 4.2 case 1); a client that resumes at once sees no gap in its blocks. The followers
   resume their own streams from it at once (7.5 step 4). It goes on serving the API and every stream opened from then
   on. Its command executor claims no command from then on (7.4 step 2).
2. **Goes on writing.** Its pipelines run on, commit and publish as before. It reads the row every 100 ms.
3. **Waits** for a follower to claim the handover, at most 1 s after the announcement (`handover_wait_ms` when that
   is shorter), and for that successor to be ready, at most `handover_wait_ms` after the announcement. Each read of
   the row waits at most what is left of the wait it serves, and the announcement at most 1 s: one not answered by
   then is given up, and the writer stops as with no planned handover (its row, if made all the same, may be claimed:
   that successor takes over by 7.2 and 7.3).
4. **Stops** (7.6). Once the successor is ready: at the end of its next publish, of any of its deployments, or 1 s
   after it read the ready, whichever is first, so that on the deployment that commits most often the next block is as
   far off as it can be. With no claim or no ready in time: at once. Each deployment stops at a block boundary: a
   commit in progress completes and is published; a block not yet in its commit is abandoned, and the successor reads
   it again. Then, by 7.6, it releases its commands, closes every stream with 1012 after every message published
   before, and waits for the closes to be sent before it releases the lock.

**The successor.** A follower reads the writer's row every second, and at once when the writer closes its stream with
1012 (7.5 step 1). When the row holds a handover of the current epoch that no follower has claimed, it claims it:

```sql
UPDATE handovers SET successor = $me, claimed_at = now()
 WHERE instance = $1 AND epoch = $2 AND successor IS NULL
   AND $2 = (SELECT epoch FROM instance_writer WHERE instance = $1)
```

`$me` is its `service.advertise`. One follower's update finds the row: it is the successor, and every other follower
goes on following and trying the lock every second (7.2). A follower claims only once it has loaded the writer's
snapshot of every deployment it can follow (7.5 step 2; one the writer answers `503 syncing` or `404 not_found` for it
cannot), never when it refuses to follow (7.7), and never once it was asked to stop (7.6, "Leaving"). The successor:

1. **Waits for the lock, queued.** On its lock's connection (7.2) it calls `pg_advisory_lock(k)` with `lock_timeout`
   250 ms, again at once after each timeout. PostgreSQL grants a released lock to the session waiting for it before any
   other can take it, so the successor holds it the moment the writer releases it, ahead of any follower's
   `pg_try_advisory_lock`; a release in the instant between a timeout and the call made again lets a follower's try
   take it first, and the takeover is then 7.2's. A timeout only lets it see its shutdown or an abandoned handover,
   and bounds how long a session a dead successor left waiting goes on waiting.
2. **Prepares** each deployment whose `chain_cursor.status` was `live` when it claimed and whose state it follows
   (7.5). It writes nothing but the row:
   - it opens the deployment's providers (3.1) and the head trigger's connections (10.3): their `eth_chainId` and
     `newHeads`, or the head poll without a WebSocket. It reads the head once, as a round does (3.3 step 1), which
     starts the known head before any notification: a deployment is then prepared as soon as its connections are, its
     stream from the writer is up and its first fetch has answered (a deployment at its head, with no block to fetch,
     at once);
   - it fetches on its own (10.4) every block from the cursor of the state it holds + 1 to the known head, as the live
     mode would (10.3, "Blocks to take": the parent hash its input must rest on, the clones and strategies registered
     below it; its logs whatever its bloom; with its hedged asks, 10.4, which it does not count, 9), at most
     `live.max_lag_blocks` blocks above that cursor. Each input carries the held `fc` as its `Fz` (4.1: an `Fz` no
     higher than `fc` moves nothing, so none needs a read of its own), and its reads go by it too: they are of blocks
     above it, near the head, where a provider that is outvoted gave a failed answer and no more (3.3 step 5). Inputs
     are kept by block number, one per number;
   - as it applies the writer's blocks (7.5), it drops the inputs at or below its new cursor; at a `rollback` message,
     or a reload (a stream closed with 4410, a hash mismatch), every input above the new cursor, and fetches again from
     there, a rollback that came with the block it rolls back between two of its looks included; an input whose fetch
     was asked for before that drop is not kept, though it may rest on the new cursor. No header pushed for a block
     above the new cursor stands after that drop (10.4, "Pushed headers"). An input that no longer rests on the block
     below it is fetched again.

   A deployment is **prepared** while its stream from the writer is up, the head trigger has a known head at most
   `live.max_lag_blocks` above the held cursor, and either its per-block fetch has given an input (agreed, and resting
   on the parent it was asked on) since the follower last loaded its snapshot (a fetch asked for before a rollback or
   that reload included, whether or not its input is kept) or the successor holds the input of every block between the
   cursor and the known head. The inputs it holds, a chain
   from the cursor + 1 that may stop short of the known head, are carried over as they are (step 4), and the live mode
   fetches the blocks above them at once (10.3). On a chain whose blocks come about as fast as the writer publishes them
   (BSC's, 0.45 s apart), the successor's fetch of the newest block races the writer's own, and the writer most often
   publishes the block first: the successor is not required to hold it, since the writer stops at the end of a publish
   and the block after it is the live mode's first read either way.
   Beside the deployments, it builds the export's clients and each prepared deployment's exporter, which reads its
   manifest and pointer (STATE.md 8.2), and reads whether the four partitions of the month of each prepared
   deployment's cursor time exist (SCHEMA.md 5, "The month cache").
3. **Is ready** once every deployment that can be prepared is prepared, and the export's clients, the exporters and the
   months of step 2 are read: the first time every deployment it prepares is prepared at once (at once with none to
   prepare); from 2 s after its claim, the first time at least one is prepared and every one prepared within the last
   2 s is too. The 2 s count from its claim; it remembers which deployments were prepared from its first look on, once
   the deployments are read and their providers opened, and goes on looking while those reads run and across a write
   made again. A deployment not prepared for 2 s by then cannot be prepared (its providers do not answer its head read
   or its per-block fetch, its fetches do not chain to the state it holds, its stream from the writer stays down or its
   follower is loading a snapshot, it is more than `live.max_lag_blocks` behind its head), and the readiness no longer
   waits for it; when reading the deployments takes 2 s or more, it waits for none of them: it is ready the first time
   one is prepared, and every one not prepared then is left out the same way and starts by 7.3. The deployments prepared
   then are those it carries over (step 4), fixed just before it writes `UPDATE handovers SET ready_at =
   COALESCE(ready_at, now()) WHERE instance = $1 AND epoch = $2 AND successor = $me AND epoch = (SELECT w.epoch FROM
   instance_writer w WHERE w.instance = $1)`, set once, only while the epoch is still the instance's; a takeover between
   the two, or a write whose answer is lost, carries a set the row does not show, which step 4's checks make safe. Once
   the readiness is written, each deployment it did not carry over is logged with what its preparation saw (9, "A
   handover's logs": `left_out`), one whose providers could not be opened with nothing seen. A read of the deployments
   or a write of the row that fails is logged and counts as not ready: it is made again, never taken as nothing to
   prepare. A deployment whose providers cannot be opened is not prepared (the writer's own start of it would fail too),
   and a month that cannot be read is not remembered: its first commit runs its partitions' DDL. It goes on preparing,
   its inputs following the writer's blocks, until it has the lock.
4. **Takes over** once the lock is granted, as 7.2 says, and claims nothing from then on. It carries over the export's
   clients and the months whose partitions it found, and, when it was ready, the deployments it was ready with: each
   one's providers, head trigger, exporter and inputs. For each deployment, once its epoch is raised, it goes on
   following it until the state it follows is at the cursor the raise returned, under the deployment's generation, or 1
   s has passed: the writer published every block it committed before it released the lock, and closed its streams after
   them, but they may still be on their way. It then stops following it, at once whatever the follower awaits, and loads
   it by 7.3; a start made again does not wait again. A deployment it was ready with whose state 7.3 keeps and that is
   `live` and not paused once loaded starts in the live mode at once (10.1), with what it carried over: its inputs are
   the taken inputs of 10.2, applied from the cursor + 1 as any input is (one at or below the cursor, or that does not
   rest on it, dropped and its block fetched again, 10.2), each with reason `prepared` (9). Its inputs are dropped, with
   the headers pushed above the cursor (10.4, "Pushed headers"), and the live mode fetches every block from the cursor +
   1, when the state it follows moved since the preparation last kept them in step: a rollback the follower applied
   before its stop, or another publisher. An input of the branch a rollback left may still rest on the cursor. A message
   that reaches the follower after its stop is not applied: a carried input of a branch it leaves goes by 10.2 and 10.5,
   as at any entry into the live mode. Any other deployment, every one of a successor that was not ready, starts by 7.3.
   One with no `deployments` row, its chain added by the release (7.7), has no cursor to reach: it is followed no longer
   as its first start (7.1) begins.
5. **Abandons** the preparation when `instance_writer.epoch` is no longer the handover's, after `handover_wait_ms`
   + 60 s without the lock (past the writer's longest stay: its wait, its stop at most 1 s later, its pipelines' last
   commits and its streams' closes), or at its own shutdown, `stop_delay_ms` after its signal (7.6): it closes the
   providers and connections it opened, sets their quarantine gauges to 0 (9), and tries the lock every second again
   (7.2).

**What a prepared takeover skips**, and why that is safe: the catch-up round of 7.3, and 4.2's check of the cursor block
before it. In the live mode a block is taken only when its header chains to the block before it (4.2, "In the live
mode"), so the first block taken checks the cursor; a head that names another hash at or below the cursor goes to the
rollback handler (10.3, "Hints"), and so does a first block that does not chain (10.4, 10.5). The first commit runs no
partition DDL when the month is one the successor found, and deletes the `tail_blocks` at or below `fc` as every
writer's first commit does (SCHEMA.md 6 step 6).

**What it covers.** A writer's planned stop (7.6) while a follower that is not leaving follows it, claims the handover
and is prepared within `handover_wait_ms`. Not a crash, a `SIGKILL`, a lost lock connection or a stop by a failed health
check, which 7.2 and 7.3 handle as before: a follower tries the lock every second and starts with a catch-up round. In
particular:

- **A writer killed during the preparation** releases the lock with its connection. The successor, queued, is granted
  it at once and goes on by step 4; when the writer had committed a block it never published, the state the successor
  follows never reaches the cursor, and 7.3 empties its events window and closes its streams with 4410.
- **A successor that dies, or is not ready in time**, leaves the writer to stop at the wait's end. A successor still
  queued is granted the lock and starts its unprepared deployments by 7.3; otherwise the lock goes to a follower by
  7.2.
- **More than one follower**: one claims; the others follow on and, once the successor writes, resume from their last
  applied block at the endpoint the row then names (7.5 step 4).
- **Several processes asked to stop one after another**, as a rolling deploy stops the old ones once the new ones are
  healthy: each claims nothing from its own signal on, and the writer announces only `stop_delay_ms` after its own. So
  when the other old processes' signals come before the writer's or within `stop_delay_ms` of it, only a new process can
  claim, and once one claims in time (the writer's step 3) and takes over there is one handover. When none claims in
  time, the writer stops all the same, and an old follower whose own delay has not passed tries the lock beside the new
  processes (7.2): granted it, it writes until its delay has passed, then hands over in its turn. An old process whose
  signal comes later than the announcement may have claimed by then. It goes on: granted the lock before its own delay
  has passed, it writes until then and hands over in its turn; else it abandons the preparation (the successor's step
  5).
- **A follower behind the writer's stream** catches up by step 4's wait; one still behind after it starts by 7.3,
  its events window emptied. So does one whose stream dropped and whose writer's address no longer answers: its
  following, waiting on a connection, ends at step 4's stop (7.5).
- **A reorg or a rollback during the preparation** reaches the successor as the writer's messages (7.5): the inputs
  above the new cursor are dropped and fetched again, and a reload leaves the deployment unprepared until its snapshot
  is loaded again and its fetch has given an input again. An input on a branch the chain left after the writer stopped
  is the live mode's case: applied when it chains to the cursor, rolled back by the rollback handler (10.5).
- **A command** the writer runs at the announcement goes on until the stop, is released (7.4 step 6) and continued by
  the successor (7.4 step 7), with no attempt counted; a resync's deployment is not prepared.
- **A deployment** that is paused, resyncing, in backfill or not followed is not prepared, and one that cannot be
  prepared (step 3: more than `live.max_lag_blocks` behind its head, its stream from the writer down, its providers not
  answering, its fetches not chaining) is left out of the readiness 2 s after the claim; each starts by 7.3 (by 7.1
  with no `deployments` row, 7.7), and the others still take over prepared. With `handover_wait_ms` below about 3 s, a
  deployment that cannot be prepared can still leave the successor not ready.
- **No claim**: when no follower claims within 1 s of the announcement, every follower leaving included, the writer
  stops then (step 3), and the takeover is 7.2's.

### 7.9 The sources of the state and of the configuration

A deployment goes by the routers, BrokerFactories and FlipStrategyFactories that its **state** lists
(`BookState.sources`, STATE.md 2); the configuration (CONFIG.md 3.4) says what the lists are to become. The writer
compares the two once, when it holds the lock and starts the deployment's pipeline (7.2 step 4). When they are equal it
reads nothing. Otherwise it asks one batch, at the agreed head (3.3 step 1), or at the cursor when that is higher,
pinned by its hash and agreed as any read:

| Entry | Asked | Then |
| --- | --- | --- |
| one whose address the state does not list | `eth_getCode` | without code it is added; with code it is refused |
| one that is to become a current one (CONFIG.md 5) | a router's `book()`, the book, and `weth()`, the present current router's if there is one; a BrokerFactory's `book()`; a FlipStrategyFactory's `brokerFactory()`, the one it is listed with | when one answers otherwise, or not at all, having no code, the lists keep the order the state has, the added addresses in front, and the log says so |

An entry is an address in its list, a FlipStrategyFactory's with its BrokerFactory.

**What is refused** stays out, and the chain runs on without it. The log names it with the reason, and
`olobook_sources_missing` (9) counts it:

- an address that the state does not list and that has code: CONFIG.md 5.1 says what to do in its place;
- one that the state lists otherwise, as another kind of contract or, a FlipStrategyFactory, with another BrokerFactory:
  its entry in the state stays;
- a FlipStrategyFactory whose BrokerFactory is refused.

**The lists** become the entries that the state has and the configuration does not, in the state's order, then the
configured ones in the configuration's, without a refused one. An entry no longer configured stays, since only a replay
can take one out. A list that was empty has no current one to keep: the last of the addresses then added to it is its
current one at once, before it is deployed.

**Why no replay is needed.** A contract keeps its code, so one without code at a block is not deployed yet: up to that
block it has logged nothing and called nothing, the book included. The lists only decide what becomes of an address that
logged or called the book, so a replay with this one listed from the start reads the same logs with the same answers. It
gives the same state, rows and hashes, but for `sources` itself, and the full hash is the replay's from the block that
adds the address on.

**The block that changes the lists.** The pipeline fetches every block by the new lists, and sets them with the next
block it applies whenever the state's differ: with the first, and again after a rollback of that one. They are the first
change of the block (EVENTS.md 8, "The sources"), and its message carries them (`sources`, API.md 4.3). Every holder of
the state takes them from there: a follower and a client go by the state's lists, not by a configuration of their own.

**A planned handover's successor** (7.8) asks once it has the lock. When the lists change, every block it prepared is
fetched again.

## 8. Snapshot export

Daily per deployment, by the writer, while `live`, when `snapshots.export` is configured (STATE.md 8.2): right after the
first commit whose finalized block (`fc`, 4.1) is past the day's export time, the writer clones its state at that block,
from the tail journal it holds anyway, and builds and uploads the snapshot from the clone in the background. Nothing is
written to the database for it. The stack's manifest and the published pointer are written as separate steps, and a
pointer left behind is written again (STATE.md 8.2, "Publishing"). The `export-snapshot` command (7.4) runs the same
export at once; a deployment runs one export at a time. A follower exports nothing.

## 9. Metrics and logs

Per deployment (Prometheus names, label `chain`): `olobook_cursor_block`, `olobook_finalized_block`,
`olobook_head_block`, `olobook_lag_blocks`, `olobook_head_to_api_seconds` (histogram, below), `olobook_batch_seconds`
(histogram), `olobook_batch_logs`, `olobook_rpc_requests_total{provider,method,result}` (each call, a batch's
each on its own, 2.5: `not_found`, an answer of 2.5's "Not found" class, a JSON-RPC error saying the block or header is
not found or unknown, or a `null` its read asks again because the provider lacks the block; `error`, every other
failure, the request's own included (429, 5xx, a timeout, the network); `ok`, any other answer),
`olobook_rpc_batch_fallbacks_total{provider,reason}` (each batch whose calls went as single requests, 2.5: `refused`, a
batch the provider refused, or refused a call of as too big; `waiting`, one sent while a refusal's wait ran),
`olobook_rpc_quarantined{provider}` (1 while the provider is quarantined, 3.2, else 0: set for every provider from the
health its pool holds at each look the pool makes at its providers, which a read or a round makes, 3.3, so within a
round of a quarantine's end while the deployment runs, and over a value another pool of the deployment left; while a
resync's check of 7.4 runs, its pool and the deployment's both look, and the gauge follows whichever looked last, until
the deployment's next look; a planned handover's successor that abandons its preparation sets its providers' to 0, and
none again, below), `olobook_rpc_disagreements_total`, `olobook_reorgs_total`, `olobook_reorg_depth` (histogram),
`olobook_paused` (1 while the deployment is paused, whatever the reason of 6.4 or 3.6, `rpc_unavailable` included: from
the row written, or a start under it, until the first round that agrees for an `rpc_unavailable` pause, whoever lifted
its row (an operator's `unpause` while the providers are still down leaves the gauge and the published view paused until
that round, 7.4), or, for another reason's, until the start that follows its end (an operator's `unpause` or
`resync-chain`); else 0), `olobook_sources_missing` (the configured routers and factories that are refused, 7.9),
`olobook_balance_reads_pending`,
`olobook_tokens_pending` (the tokens whose metadata is not read yet, 5.3, after each commit and rollback),
`olobook_stream_subscribers`, `olobook_snapshot_age_seconds`, `olobook_anomalies_total{kind}`,
`olobook_reconcile_total{account,outcome}` (5.4; `account` is `clone` or `router`, whichever of them, never an
address),
`olobook_attribution_unknown_total{kind}` (`kind`: `transfer`, a `broker_transfers` row with `attributed = false`;
`router_take`, a take with `flows_known = false`), `olobook_command_running{command}` (0 or 1; `drop-history-month`
without `chain`), `olobook_resync_remaining_rows` (rows a resync has still to delete, step 3),
`olobook_resync_remaining_blocks` (a resync's target block minus its synced block, step 5),
`olobook_takeovers_total{path}` (each start of the deployment's pipeline by a writer, 7.2 step 4: `live`, a deployment a
planned handover prepared, started in the live mode, 7.8; `catch_up`, any other). Per instance:
`olobook_commands_total{command,outcome}` (`succeeded`, `failed`: the outcomes the writer writes; a cancellation is the
CLI's, and shows in `commands` and the CLI's own output), `olobook_command_queue_age_seconds` (how long the oldest
queued command has waited; 0 when none), `olobook_planned_handovers_total{outcome}` (the planned handovers of 7.8,
counted by the writer after them: `ready`, `not_ready`, `unclaimed`, below). Per process, the writer's and each
follower's, which all serve the API: `olobook_http_requests_total{route,method,status,role}` and the histogram
`olobook_http_request_seconds{route,method,role}` (buckets from 5 ms to 30 s, API.md 7's timeout; every other
histogram's from 50 ms to 120 s), each request the API answers, from its arrival until its answer's head is ready (a
body's sending is not timed), a refusal for the API key, the rate or the timeout included (API.md 1.9, 7); a request
whose client leaves before its answer is neither counted nor timed, so the high percentiles can read low: `route` is the
template of the route it matched (`/v1/{chain}/snapshot`), never its path, which names owners and hashes, and
`unmatched` when it matched none (a `404`); `method` one of HTTP's own methods, else `other`; `status` the answer's
code; `role` the process's when it answers (API.md 2.1). `/v1/live`, which the container health check asks, and
`/v1/health` count under their own routes: a query of the API's traffic leaves them out by `route`. A stream counts as
its handshake's answer, `101` once upgraded or its refusal (API.md 4.3); the streams open are
`olobook_stream_subscribers`. Each process's series are its own (below), and `role` keeps the writer's requests apart
from the followers': a process that takes over keeps its `role="follower"` series, frozen at their last counts, beside
its `role="writer"` ones until it ends. These series are not exported at 0 (below): their label sets come from the
requests, so a label set's first request in a process is not seen by `increase()`. Alerts: any `mismatch`; an unknown
rate above its baseline (VERIFICATION.md 4); a command that fails; a command queued for more than 5 minutes;
`olobook_sources_missing` above 0: a configured address was refused, which the log names, and the chain runs on without
it (7.9). Logs are JSON lines with `chain`, `block`, `epoch` and, for every pause and alert, the reason and position;
every command's claim, resumption and end is logged with its `id`, `command`, `requested_by` and the writer's epoch.

**Series at 0 from the start.** Each process's series are its own: each process is scraped on its own and every series
labelled with the process, so two processes never fill one series, and a series starts at its first scrape. A counter's
or a histogram's series that appeared only at its first observation would appear at 1, and `increase()` and `rate()`,
which count from a series' first sample, would not see that observation. So the writer exports these series at 0 before
it counts in them. A follower exports none at 0: it counts in them only while it prepares a planned handover. That
successor counts its preparation's requests and notifications, and sets its providers' quarantines and connections, in
its own series of the deployment (7.8: the takeover carries its providers and head trigger over, and it goes on counting
in them as the writer), though none of its hedged asks (10.4); what a series counts before its first scrape is not seen
by `increase()`. One that abandons the preparation without the lock (7.8, the successor's step 5: another follower's try
took it, 7.2, or its wait ran out) stays a follower with those counts frozen and those gauges at 0: its connections
closed, `olobook_ws_connected` 0, and its providers' `olobook_rpc_quarantined` set to 0 as it abandons, none of the
looks of its stopping tasks setting them again. A gauge it left at 1 would count beside the writer's in a `max`, and
keep a provider-quarantine alert firing, until that follower restarts. Each deployment's, as its task starts (7.2 step
4):

- `olobook_reorgs_total`, `olobook_rpc_disagreements_total`, and the histograms `olobook_reorg_depth`,
  `olobook_batch_seconds` and `olobook_head_to_api_seconds`; `olobook_logs_bloom_misses_total` when the chain sets
  `live.logs_bloom`;
- for each of these label values: `olobook_phase_seconds{phase}`; `olobook_anomalies_total{kind}`, each kind of the
  core's (SCHEMA.md 4.6); `olobook_reconcile_total{account,outcome}`, `outcome` `ok`, `mismatch`, `skipped_unread`,
  `skipped_unknown` or `skipped_unexpected` (5.4); `olobook_attribution_unknown_total{kind}`;
  `olobook_live_handovers_total{reason}`; `olobook_takeovers_total{path}`; `olobook_live_blocks_total{reason}`,
  `fetched`, `prepared` and `pushed`;
- per provider of `rpc_http`: `olobook_rpc_requests_total{provider,method,result}`, for each method the service calls
  over HTTP (`eth_blockNumber`, `eth_call`, `eth_chainId`, `eth_getBlockByNumber`, `eth_getCode`, `eth_getLogs`,
  `eth_getTransactionByHash`, `eth_getTransactionReceipt`) and `result` `ok`, `error` or `not_found`;
  `olobook_rpc_batch_fallbacks_total{provider,reason}`, `reason` `refused` or `waiting`;
  `olobook_fetch_hedges_total{provider,trigger,outcome}`, `trigger` `not_found` or `time`, `outcome` `used`,
  `abandoned`, `failed` or `outvoted` (10.4);
- per provider with a WebSocket in `rpc_ws`: `olobook_ws_reconnects_total{provider}`,
  `olobook_head_notices_total{provider}` and the histogram `olobook_head_arrival_seconds{provider}`.

The instance's, as the writer registers (7.2 step 2): `olobook_commands_total{command,outcome}`, for each command of 7.4
and both outcomes, and `olobook_planned_handovers_total{outcome}` (below). A gauge has its value from its first setting
and needs none of this. An observation made before its series' first scrape is not seen by `increase()`, the series
starting at the value it then has: a start's own `olobook_takeovers_total` shows as an increase only when a scrape came
between its series' export at 0 and the start.

**Planned handovers' outcomes.** `olobook_planned_handovers_total{outcome}` counts the planned handovers of 7.8 by what
each one's `handovers` row (SCHEMA.md 2.6) shows once its epoch is no longer the instance's: `ready`, its successor was
ready (`ready_at`); `not_ready`, a follower claimed it and was not ready; `unclaimed`, no follower claimed it. The
writer that hands over counts nothing: its series end with its process, before the next scrape. Each writer, once
registered (7.2 step 2), reads the rows of the instance's earlier epochs and sets each outcome to their count, read
again with the backoff of 2.5 until it answers; no claim or readiness of an earlier epoch can be written any more, so
the rows it counts are final. A handover is counted by the writer after it, whichever process that is, with the outcome
its row shows, whatever the writer that handed over saw within its wait: a claim or a readiness that came after its wait
ran out counts, as the takeover found it. A handover no follower claimed (a writer alone, or no follower had loaded
every deployment) counts `unclaimed`, in the next writer, the same process started again included; one whose successor
was ready but never took the lock (it stopped, or a follower's try took it, 7.2) counts `ready`, the takeover being
7.2's (`olobook_takeovers_total{path="catch_up"}`); one after which no writer registers is counted when one does. Each
writer's series are its process's own (above) and start at the count it sets: the count of the writer before it, and one
more when a planned handover came between them. `increase()` over one series therefore never sees a handover; they are
read across the writers' series, from the highest count over time, `max without (instance)
(olobook_planned_handovers_total)`, which rises by one once the writer after a handover has set its count. Within a
process the count never goes down: it is set once, and a counter is only raised. Rows are never deleted (SCHEMA.md 2.6);
a writer that finds fewer (rows removed by hand, a database restored or rebuilt) exports a lower count than the writer
before it, in its own series: the highest count falls to it once the series of the writers before it have ended.

**A handover's logs.** Metrics are scraped at intervals, each process's at times of its own, and a handover's steps come
seconds or less apart, so a handover is timed from the logs, each line's time the process's own. Each step is logged at
`info` with `step` and `handover` (the handing-over writer's `instance_writer.epoch`, none for a takeover without a
planned handover), and a deployment's step with its `chain` and `block`:

- the writer that hands over (7.8): `announced`, or `fenced` at `error` when its announcement found another writer's
  epoch; `claimed`, with the `successor`; `ready`; `not_ready` or `unclaimed` when its wait ran out; `stopping`, when
  it starts to stop; `stopped`, per deployment, with its last published block and its `epoch`; `released`, the lock;
- the successor (7.8): `claimed`; `prepared`, per deployment, the first time it is prepared, with the held cursor, the
  known head, the inputs held and whether its fetch had `answered`; `ready`, with the deployments it `carried` over of
  the number `of` it prepared; `left_out`, right after `ready`, per deployment it was to prepare and did not carry over,
  with what its preparation saw at its last look: the held cursor (`block`), the known head (`known`), the `inputs`
  held, whether its stream was `up` and, when not, for how long its looks had seen it down (`down_ms`), whether the head
  was read (`head_read`) and its fetch had `answered`, the block whose fetch was in flight or waiting to be made again
  (`fetching`), its fetches that answered (`fetched`), those of a block the writer had already published (`late`) and
  those that `failed`, with the kind of the last failure of a fetch or of the head read (`error`: `not_chained`,
  `disagreement`, `unavailable`, `split` or `too_big`, never the error's text), the `reloads` and the `rollbacks` it
  followed, its `looks` and the `prepared_looks` among them; `abandoned`, with why;
- every writer that takes the lock (7.2, 7.3): `granted`; `registered`; per deployment, `raised`, with the cursor;
  `caught_up` (7.8, the successor's step 4), whether the state it followed reached the cursor, and how long its
  following took to stop (`stopped_ms`); `loaded`, whether the held state was kept; `started`, `live` with the inputs
  taken or `catch_up`; `published`, its first published block, with its `olobook_head_to_api_seconds` when it has one.

**A stop's logs.** A process logs its stop (7.6) at `info`: `leaving`, at its first signal, with its `stop_delay_ms`
(not when that is 0); `shutting down`, once the delay has passed and the stop begins; `stopping at once`, at a second
signal.

`olobook_head_to_api_seconds` is how long a new block takes to reach the API, measured by the writer on its own clock
for each block it applies while `live`: from the moment it first learns that the chain's head has reached the block's
number to the moment the block is published (6.3), which is when the API's published view moves to it. A block number
seen once and replaced by a reorg keeps its first time. It is never part of the state (no wall clock is: STATE.md 1); a
follower does not report it. The first moment is the first notice of the number, before any agreement: a `newHeads`
notification or a head read of a round (3.3). In the live mode, that moment is the first `newHeads` notification of the
block's number from any provider, or the head poll that first reports it (10.3), before any read of the block. The
first notices are kept per chain, the known head per deployment: when one deployment's entry into the live mode forgets
the first notices above its head (10.3), another deployment of the same chain times those blocks from a later notice,
or not at all, in `olobook_head_to_api_seconds`, `olobook_phase_seconds{phase="fetch"}` and
`olobook_head_arrival_seconds`, until notices come again. Only these metrics are affected, and only for a while.

**The live mode's metrics.** Per deployment, label `chain` as above; `provider` is a provider's index in `rpc_http`
(CONFIG.md 1), never its URL. A histogram has the buckets of the others.

| Metric | Kind | Labels | Meaning |
| --- | --- | --- | --- |
| `olobook_live_mode` | gauge | | 1 while the pipeline is in the live mode, 0 in catch-up mode (10.1) |
| `olobook_live_handovers_total` | counter | `reason`: `lag`, `queue`, `failure` | live mode handed over to catch-up mode: the known head too far ahead, the queue full, a read that paused or failed past its retries (10.1) |
| `olobook_live_blocks_total` | counter | `reason`: `fetched`, `prepared`, `pushed` | each block applied in the live mode, by how its input was taken (below) |
| `olobook_phase_seconds` | histogram | `phase`: `fetch`, `apply`, `reads`, `commit`, `publish` | each live commit's parts (10.6): `fetch`, from its last block's first head (above) to that block's input accepted; `apply`, the blocks in memory; `reads`, the reads of 5; `commit`, the transaction; `publish`, the messages and the view |
| `olobook_chain_finalized_block` | gauge | | the latest agreed `Fz` (3.4), beside `olobook_finalized_block`, which is `fc` (4.1) |
| `olobook_writer_queue_blocks` | gauge | | block inputs taken and waiting to be applied (10.2) |
| `olobook_fetch_hedges_total` | counter | `provider`; `trigger`: `not_found`, `time`; `outcome`: `used`, `abandoned`, `failed`, `outvoted` | each hedged ask of the writer's reads in the live mode, the per-block fetch's and the balances' before a commit (10.4, "Hedged asks"; a planned handover's successor counts none of its preparation's, 7.8: it fetches the blocks the writer applies, and the hedged asks are read against the blocks applied, below): the provider asked, what made the read ask it (an ask that lacked the block, or `live.fetch_hedge_ms`; the first of them when both did), and what became of its answer: one of the accepted value's votes, abandoned as the read ended without it (3.3), failed, or another value (outvoted, 3.3 step 5, or an answer to a read that did not agree) |
| `olobook_ws_connected` | gauge | `provider` | 1 while the provider's WebSocket is connected and subscribed, else 0 (10.3); only for a provider with a WebSocket in `rpc_ws`: one whose entry is `""` has no series |
| `olobook_ws_reconnects_total` | counter | `provider` | reconnects, silence included (10.3) |
| `olobook_head_notices_total` | counter | `provider` | `newHeads` notifications received (10.3) |
| `olobook_head_arrival_seconds` | histogram | `provider` | per block, from its first head from any provider (above) to this provider's notification of it |
| `olobook_logs_bloom_misses_total` | counter | | each block with a log its header's `logsBloom` does not hold, found when its logs were read, by each answer, and each block the gate excluded that has a log after all, found when it was checked (10.4, "The logs bloom"): the gate is then off for the chain until the process ends, and the second pauses the deployment; only for a chain that sets `live.logs_bloom` |

`reason` of `olobook_live_blocks_total`: `pushed`, a block taken with no request, its header pushed and its logs
excluded by its bloom (10.4); `fetched`, any other the live mode took, its header or its logs read over HTTP;
`prepared`, a block a planned handover's successor took while it prepared (7.8) and applied from the input it carried
over. A rollback and a fork found by `Fz`'s hash count in `olobook_reorgs_total` and `olobook_reorg_depth`; the
per-block fetch's and the rollback handler's calls in `olobook_rpc_requests_total`, one per call of a batch (2.5).

**Alerts of the live mode** (thresholds other than "any" are set by the operators from what production measures): a
provider's WebSocket not connected for more than 10 minutes (`olobook_ws_connected`); the live mode handing over to
catch-up repeatedly (`olobook_live_handovers_total`); `olobook_head_to_api_seconds` above its threshold; hedged asks
(`olobook_fetch_hedges_total`) above a share of the blocks fetched (`olobook_live_blocks_total{reason="fetched"}`): the
providers asked first are slow or behind (a commit's balance reads count too, so one block can count more than once, and
one taken with no request can count); any increase of `olobook_logs_bloom_misses_total`: a chain's blooms do not hold
its logs, or a contract logs an event the service does not know; its gate is off until a restart, and a block the gate
excluded before may have missed a log, which a resync alone brings back (10.4, "The logs bloom").

## 10. The live mode

### 10.1 Modes

A deployment's pipeline runs in one of two modes, and commits by the same transaction (6.2) and the same rule for `fc`
(4.1) in both:

- **Catch-up mode**: the rounds of 2 to 6, a range at a time. It runs from every start (7.2, 7.3; a takeover
  included, but a planned handover's prepared one, 7.8), through a backfill and a resync's replay, after a pause, and
  whenever the live mode hands over to it.
- **Live mode**, in `live` status only, event-driven: each block is taken on its own as soon as the head reaches it
  (10.3), by the per-block fetch (10.4), and committed and published on its own (10.6). Its parts (the head trigger,
  the per-block fetch, the rollback handler) run beside the deployment's task and reach it only through instructions
  (10.2).

**Switching.**

- **To the live mode.** A catch-up round whose batch ends at its head `H` and leaves the deployment `live` (5.1) hands
  over to the live mode, unless the deployment is paused or `resyncing`; a round whose final ranges reach `H` does so at
  once, with no other round. The live mode starts at the cursor + 1, with the head trigger's known head (10.3), set back
  to `H` when it is more than `live.max_lag_blocks` above it. A planned handover's successor starts a deployment it
  prepared in the live mode at once, with no round (7.8, the successor's step 4): at the cursor + 1, with the known head
  of the head trigger it opened while it prepared (set back to the cursor when more than `live.max_lag_blocks` above it)
  and the inputs it fetched as the queue's first taken inputs (10.2).
- **To catch-up mode.** The live mode hands over when the known head is more than `live.max_lag_blocks` above the
  cursor (`lag`); when more than `live.queue_blocks` block inputs wait in the queue (`queue`, 10.2: the commits do not
  keep up); and when a read of the live mode ends in a pause of 3.6 (`failure`). The handover happens between two
  commits: the block inputs in the queue are dropped, the reads in flight are discarded with the creations they found,
  and the next round starts at the cursor. The reason is counted (`olobook_live_handovers_total`, 9).

The operators' commands (7.4) reach the deployment's task between two commits in either mode: in the live mode, as
instructions (10.2). A paused deployment runs neither mode (6.4).

### 10.2 The writer's instructions

The deployment's task is the only part of the live mode that changes the state, commits or publishes. The other parts
send it **instructions** on one bounded queue, and it runs them one at a time. Each instruction names the hashes it
rests on and is dropped, unrun, when they no longer hold, so the parts never wait for each other or need an order
among themselves:

| Instruction | From | Carries | Dropped, unrun, when |
| --- | --- | --- | --- |
| apply block `N` | the per-block fetch (10.4) | the **block input**: `N`, its hash, parent hash and time; its logs in position order; the senders it needs (10.4), but no token metadata, which the task reads once it has applied the block in memory (5.3); its reason (9); the `Fz` it rests on (4.1) | its parent hash is not the cursor's hash when it is next |
| roll back to `Y` | the rollback handler (10.5) | `Y` and its hash | the deployment's hash at `Y` (its journal, or `fc`'s) is not that hash, or the cursor is not above `Y` |
| pause with `deep_reorg` | the rollback handler (10.5) | `fc` and its hash as the journal had them when the check found another hash on the chain at `fc` | the journal's `fc` or its hash is no longer that |
| pause with `verify_mismatch` | the check of a block whose logs its bloom excluded (10.4, "The logs bloom") | the block and its hash | the deployment's hash at the block (its journal, or `fc`'s) is another, or the cursor is below it |
| a command's request | the executor (7.4) | as in catch-up mode (`Control`) | never |

- **Order.** Block inputs are applied in block order only: the next one applied is always the cursor + 1. Inputs of
  later blocks wait in the queue, at most `live.queue_blocks` of them (10.1). The other instructions run in the order
  they arrive, between two commits.
- **The cursor leads.** Every part asks for the block after the cursor as the task holds it, never for one after a count
  of its own: after a rollback, the next block taken is the cursor + 1, and inputs or reads of blocks above a rollback's
  target are discarded (4.3 step 5).
- **The loop.** The task waits on the queue, the head trigger's known head (10.3), the `Fz` timer (3.4), which wakes it
  only when the agreed `Fz` moves, and shutdown (7.6) at once, and polls nothing; while a commit of `fc` alone waits out
  its backoff (10.6), the timer's reads go on but wake no turn until then, and the retry takes the latest `Fz`. At
  shutdown it finishes or abandons the commit at hand as 7.6 says.

### 10.3 The head trigger

- **Connections.** Each provider with a WebSocket (`rpc_ws`, CONFIG.md 3.4) has one connection. At each connect, its
  `eth_chainId` is checked (3.2) and `eth_subscribe("newHeads")` is sent; the hash each notification gives is kept per
  provider and number, for the 256 most recent numbers (a fork deeper than that is found by the next block, whose header
  does not chain, 10.5), and the headers of those that stand (10.4, "Pushed headers"). A connection is up once its
  subscription is answered: one whose `eth_subscribe` is refused is closed, as is one silent for `live.ws_silence_ms`,
  or whose `eth_subscribe` goes unanswered that long, and a closed connection is reconnected after the backoff of 2.5,
  which starts over only after a connection was up. Its state is `olobook_ws_connected` (9).
- **The known head.** A provider's head is the number its latest notification names, while its connection is up, and the
  highest of the providers' heads is the known head `h`. It is taken anew at each notification, so it falls once they
  have all moved to a lower head, as after a reorg to a shorter branch: no provider then has a block above it, which is
  none to take, and a fetch of one that fails says nothing. At each entry into the live mode, a known head more than
  `live.max_lag_blocks` above the head the round that handed over agreed on (10.1), or above the cursor at a planned
  handover's entry (7.8), is set back to that head, and the providers' heads that far above it, with the first
  notifications above it, are forgotten: a number one provider named in error hands the live mode back once, not at
  every entry. The first notification of a number from any provider starts that block's clock for
  `olobook_head_to_api_seconds` (9), and the 4,096 most recent first notifications are kept, so a block a reorg replaced
  keeps its number's.
- **Blocks to take.** Every block from the cursor + 1 to `h` that is not taken or being taken is fetched on its own
  (10.4), at once. A head more than one above the one before it leaves a **gap**: the blocks between, whose headers no
  notification gave, are fetched on their own too, and their headers MUST chain (10.4).
- **Hints.** A notification for a number at or below the cursor whose hash is not the deployment's at that number
  (the journal) is a hint for the rollback handler (10.5), from whichever provider it comes, once for each provider that
  names the hash: after a reorg at the head they name the new block one after another, and the check the first one
  brings may still find the others' HTTP sides on the block it replaced.
- **No WebSocket.** While no provider has a head as above, none being connected (or configured) or none having named one
  since it was, the trigger reads the latest header, `eth_getBlockByNumber("latest", false)`, of the first `T` healthy
  providers every `fetch.poll_ms`; the lowest number among them is the known head (3.3 step 1), and each provider's hash
  is compared as a notification's is. A head that came after the last such read and before a subscription was answered,
  which no notification names, is thus found by the next one; a notification ends a read in flight, which it makes
  needless. The head poll's answers are held against each other (3.2: `max_head_lag_blocks`); one that failed or was
  quarantined gives way to the next healthy provider (3.3 step 4), as in the live mode's read of `Fz` (3.4).
- A notification gives a block's header when it is proven and `T` providers sent it alike (10.4, "Pushed headers"), and
  it says which providers have the block, which are the ones asked for the rest (10.4, "Hedged asks"). Nothing else is
  taken from it.

### 10.4 The per-block fetch

One component takes one block on its own for every part that needs a block: the live mode, for each block, and a planned
handover's successor, for each block it prepares (7.8). Its input is a block number `N`, the hash expected for `N`'s
parent, when it is known (the deployment's at `N − 1`, or that of the block `N − 1` taken and not yet applied), and the
clones and strategies registered before `N`. It has three steps:

1. **Header.** The one `T` healthy providers pushed alike ("Pushed headers", below), with no request; otherwise the
   agreed answer to `eth_getBlockByNumber(N, false)`. Its parent hash MUST be the expected one, when that is known: a
   pushed header with another is not taken, and the block's is read over HTTP; when that one has another too, the block
   is not taken, and the rollback handler checks the chain from it (10.5).
2. **Logs.** Unless the header's bloom rules them out ("The logs bloom", below), the block's logs by the header's hash
   `h`: `eth_getLogs({ blockHash: h, address: [book, every router, every BrokerFactory, every FlipStrategyFactory, every
   clone and strategy registered before N] })`, with no topics (an address list longer than 1,000 is split as in 2.3). A
   factory's logs are kept only when Q1 matches them (topic 0 `BrokerCreated` or `StrategyCreated`): a factory may log
   other events, which the core would record as anomalies. When the kept logs create clones or strategies (EVENTS.md
   2.1), the same provider is asked, by the same hash and in the next batch, for the logs of the new addresses: they
   hold the new contracts' logs from before their creation log in the creating transaction, and every later call to them
   in the block.
3. **Receipts.** `eth_getTransactionReceipt` of every transaction with a log from step 2, in the batch after its logs;
   with a creation, that is the batch of the new addresses' logs, and a transaction that only those logs name has its
   receipt read in one more batch. Each receipt's `blockHash` MUST be `h`, else the answer is failed. From each receipt
   are taken the logs that Q3 or Q4 match: topic 0 `Transfer` and topic 2 `book`, or topic 0 `Transfer` and topic 1
   `book`, with any number of topics after those, which is how `eth_getLogs` matches topics by position (a four-topic
   ERC-721 `Transfer` matches here as it does there, and EVENTS.md 3.6 drops it later). A receipt holds every log of its
   transaction, so these are exactly the `Transfer`s Q3 and Q4 return for it. The receipt's `from` is the transaction's
   sender, kept for each transaction with a router take without an event (EVENTS.md 7.1). A block
   whose step 2 kept no log has no step 3: it is empty.

A provider that refuses the logs of step 2 as too big is read by the receipts of all the block's transactions, checked
as 2.3 says ("A block refused as too big"), in two round trips: the logs of both steps, the creations and the senders
are taken from them by the same rules, so the answer is the one the logs give.

Steps 2 and 3 are one read: a provider's **answer** is the logs of both and the senders, normalized as "One block's
logs" (3.5). It and the header over HTTP are agreed as any read (3.3 steps 2 to 6), with hedged asks. Everything of a
block thus rests on one hash that `T` providers gave. A block with no log costs one round trip per provider asked, one
with logs two, and one with a creation at most three; a header read over HTTP adds one; a block whose header was pushed
and whose logs its bloom rules out costs no request. A block that registers a token takes one round trip more before its
commit, the metadata's, which the task reads once it has applied the block (5.3). For any block, this fetch and a
catch-up round yield the same applied input (2.3) and therefore the same state hashes (ACCEPTANCE.md 6, L2).

- **Pushed headers.** A notification says what its provider's head was when it came, not what the chain has at that
  number now. After a reorg a node may name its new head alone, not the new branch's blocks below it, so a push of a
  block the reorg replaced is not always followed by one of the block that replaced it. A provider's pushes therefore
  **stand** as one chain only: its latest, and those below it as far as each is the parent of the one above it.
  - A push ends every one of its provider's before it that it does not rest on: those at its number or above, and all of
    them when the one below it is not its parent, or never came (a gap).
  - The end of a provider's connection (10.3) ends all of its pushes: what it would have named since is not known.
  - A rollback to `Y`, in either mode (4.3 step 5), ends every provider's pushes above `Y`: `T` providers said over HTTP
    that the chain has other blocks there, and a provider may be about to name them.

  A header is taken from the pushes that stand and are **proven**: the Keccak-256 of the RLP of its fields, in
  Ethereum's header order, is the hash it states, so each field, its `logsBloom` included, is the block's. One that
  lacks a field, or whose field does not decode, is not proven. The header is `N`'s as soon as the pushes of `T` healthy
  providers give the same one for `N`. The others are waited for until 250 ms after the first, while `T` can still be
  alike: only a healthy provider that is connected, and whose latest push is below `N`, may still push it, so one that
  is quarantined, whose connection is down or that has moved past `N` holds no block. Then, and at once for a number
  with no such push (a gap, or a head read over HTTP, 10.3), the header is read over HTTP. So it is when the pushed one
  does not rest on the expected parent: either the deployment's block or the pushes are of a branch the chain has left,
  and only the chain says which. With `live.push_headers` off (CONFIG.md 3.4), it always is.
- **Hedged asks.** A provider asked for a block that another provider named first may not have it yet. It may say so
  (2.5, "Not found"), or hold the request until its backend has the block, which looks like a slow answer. A provider
  **has named** `N` when its own notifications (10.3: its `newHeads`, or a head poll's header from it) named `N` or a
  higher number. So the first `T` healthy providers that have named `N`, in list order, are asked at once, and one that
  has not only while fewer than `T` have. And the read does not wait on an ask while another provider has the block:
  while no hash has `T` votes, it asks one more healthy provider that has named `N` and was not asked yet, the first in
  list order, without waiting for the asks in flight:
  - at once, when an ask in flight answers that its provider lacks the block (2.5, "Not found"); that provider's own
    retries go on beside it;
  - when `live.fetch_hedge_ms` (CONFIG.md 3.4; 0 turns this trigger off) have passed since the read's last ask, a
    hedged one or one of 3.3 step 4.

  A trigger that finds no such provider is kept: the next healthy provider to name `N` or a higher number is asked as it
  does. Answers are agreed as in 3.3: each provider asked once per read, `T` votes from distinct providers, the outvoted
  quarantined (3.3 step 5). Once the read has ended, with a value or with none (3.3, "Hedged asks"), the asks still in
  flight are **abandoned**: no further batch of theirs is sent, and none counts, neither as a vote, nor as a failed
  answer (3.2), nor as outvoted. Each hedged ask of the writer is counted in `olobook_fetch_hedges_total` (9).

  The balances read before a commit of the live mode (5.1 step 3) are asked by the same rules, `N` the batch's last
  block, whose hash pins them. An ask says that its provider lacks the block by a not-found error (2.5), which that
  provider's own retries go on with after their backoff.
- **A block replaced meanwhile.** A reorg between steps 1 and 2 can leave the providers without the block `h`, and step
  2 with no answer. The header of `N` is then read over HTTP: when it is another block's, the block is taken from it,
  from step 1's check of its parent on; when it is still `h`'s, the failure of step 2 stands, and when it cannot be
  read, that read's does (3.6): providers that part on the header are on two branches, which passes, and are not too
  few.
- **Discovery in flight.** Blocks are read concurrently, so a block can be read before the creations of a block below
  it are known. A block input is taken only when its logs were read with every clone and strategy registered by the
  blocks below it; one read without some of them is read again, from step 1, with the full list.
- **The logs bloom.** With `live.logs_bloom` (CONFIG.md 3.4; off by default, set per chain once its headers' blooms
  are known to hold every log's emitter and topics), the logs of step 2 are asked for only when the block may hold them.
  A block's `logsBloom`, which its hash commits to, holds the emitter and the topics of each of its logs. So the block
  has no log of a kind of contract when its bloom holds no address of that kind, or none of the events that the kind
  logs, by their topic 0 (EVENTS.md 3). When that is so of every kind step 2 reads (the book; the routers, the
  BrokerFactories and the FlipStrategyFactories listed; the clones and the strategies registered below `N`), the bloom
  rules out every log step 2 would read, and with them its creations and step 3. Each kind goes with its own events
  only: of the events of all kinds together, a full bloom nearly always seems to hold one. The bloom is the header's
  only when the header is proven, pushed or read over HTTP; without it the logs are read. A clone created in the block
  puts its factory and `BrokerCreated` in the bloom: such a block is read as above, the new addresses' logs included.
  The contracts log no other event (2.3); the second check below, which asks with no topics, would show one.

  Whether the gate loses no log is checked as it runs, in two ways. Every emitter and topic of step 2's logs MUST be in
  the bloom of the block's header. And one in 1,000 of the blocks taken with no request has its logs read all the same,
  2 s later, delaying nothing. A log that either finds turns the gate off for the chain for the rest of the process,
  logged at `error` and counted (`olobook_logs_bloom_misses_total`, 9); the logs read stand. One of the first check is a
  log that its block's bloom leaves out. One of the second is a log the state lacks, so the deployment pauses with
  `verify_mismatch` (6.4, 10.2), and has one of two causes: the chain's blooms leave logs out, or the contract logs an
  event that EVENTS.md 3 does not have. The line logged names its emitter and its topic 0, which tell the two apart.

  After either check, any block the gate excluded before may lack its logs, and reading the one block found again would
  not find the others. `verify` (7.4) does not show whether one does: it compares the book alone (STATE.md 9.2), not what
  a router, a clone or a strategy logged. So the operators set `live.logs_bloom` off until the cause is known, and
  rebuild the deployment with `resync-chain` (7.4): `--from-start`, or from a snapshot of a block before the first one
  the gate may have excluded wrongly, since a later snapshot lacks the same logs. The gate is the writer's: a planned
  handover's successor reads every block's logs (7.8).
- **Token metadata** of the tokens the block registers is read at the block's hash (5.3) once the task has applied it
  in memory (6.1 step 3), for 1 s at most, and is not part of its input (10.2): the core's registration says which
  tokens need it.
- A block's header and agreed answer are its input: an "apply block `N`" instruction (10.2).

### 10.5 The rollback handler

It runs beside the task and finds forks; the task only runs the rollbacks it sends.

- **Triggers**: a block's header that does not chain (10.4); a hint of the head trigger (10.3); and
  `Fz`'s hash compared at a move (3.4).
- **Check.** One batch per provider asked: the headers, by number, of the cursor block and the 15 blocks below it (none
  at or below `fc`), agreed as one read (3.3; normalized as "Headers of several blocks", 3.5). The blocks above the
  latest `Fz` and those at or below it are never in one read, so a disagreement about the head, which a reorg makes, is
  not taken for one about a finalized block (3.6): while `Fz` is above `fc`, a batch ends above `Fz`, and the next one
  starts at it. Only a header whose hash is not the deployment's at its number (its journal) is evidence of a fork; a
  number the chain has no header for (a provider a block or two behind) is none. From the cursor down, the first header
  that is the deployment's is the fork point `Y` when a header above it was evidence. When none of the batch is, the
  next one below is read, down to `fc + 1`; when none above `fc` is and a header was evidence, the chain's hash at `fc`
  is compared with `chain_cursor.finalized_hash` as in 4.3 step 1: equal, `Y = fc`; different, 4.4. When there is no
  tail block to read (the cursor is `fc`), the chain's hash at `fc` is compared with `chain_cursor.finalized_hash` at
  once: different, 4.4; equal, nothing rolls back. A chain's hash at `fc` that the providers agree is none (the chain no
  longer reaches `fc`) is too few answers, not 4.4. A check whose reads fail goes by 3.6 (a read of headers at or below
  the latest `Fz`, or of `fc`'s, touches a finalized block; too few answers pause with `rpc_unavailable`) and is run
  again after the backoff of 2.5. A provider that has not taken the new branch yet when the check reads (it still has
  the block just replaced, or not yet the new one) is outvoted on unfinalized blocks: a failed answer (3.3 step 5).
- **No fork.** When every header read is the deployment's or missing, the trigger was one provider's alone (its own
  fork, a stale head, a provider behind): nothing rolls back. A chain that did grow shorter is found by the next
  block's fetch, whose header does not chain (10.4).
- **Rollback.** "Roll back to `Y`" goes to the task (10.2), which runs 4.3 steps 2 to 5. The new branch's blocks are
  then taken as any others (10.3, 10.4).

On a fork at the head, the next block's header no longer chains, so the rollback follows in one or two round trips
after the chain switches. While every WebSocket is down, it follows at the next head poll (10.3).

### 10.6 Live commits

- **One block at a time.** A block is committed as soon as it is applied: no commit waits to gather blocks. When
  several consecutive block inputs are ready when the task comes to them, it applies them together and commits them as
  one batch. Sections 5 and 6 hold for such a batch as for a round's: the reads of 5.1 and the reconciliation of 5.4
  at its last block, the token metadata (5.3, 10.4), each block's hashes, one transaction (6.2), publishing once known
  committed (6.3), `fc` (4.1).
- **Failures.** A batch that fails before its commit (an RPC failure of 5, a database error) is undone in memory and
  applied again from the same inputs after the backoff of 2.5; its inputs stay valid while their hashes do (10.2). A
  rollback (10.5) whose commit fails is run again after the backoff in the same way, unless 10.2 drops it by then; one
  waits at a time, a later failure's replacing it. Another rollback that runs meanwhile drops it: the chain the handler
  agreed on has the deployment's block at that rollback's `Y`, and so every block below it; if the chain still needs
  the one waiting, the handler sends it again.
- **The database.** The task holds its own connection for its commits (6.2); a batch's partitions are ensured once a
  month (SCHEMA.md 5); `tail_blocks` rows are deleted only by a commit that moves `fc` (SCHEMA.md 6); a rollback's
  deletes are bounded by time (SCHEMA.md 6). An empty block's commit thus costs four round trips: `BEGIN`, the cursor's
  compare-and-set, the `tail_blocks` insert, `COMMIT`.
- **`fc` between blocks.** When the chain gives no block, the timer's `Fz` still moves `fc` (3.4, 4.1), in a commit of
  four round trips: `BEGIN`, the cursor's compare-and-set, the `tail_blocks` delete, `COMMIT`. A commit of `fc` alone
  that fails is tried again after the backoff of 2.5.
