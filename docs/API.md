# API

The indexing service's API: REST over HTTP and one WebSocket stream, JSON throughout (except a snapshot). Its clients
are the SDK's `IndexerSource` (thick mode), a backend such as OloBook's, a follower of the writer (SYNC.md 7.5), and
anyone running the service.

The API serves only what a client cannot compute itself: the state to start from, the events to follow it, and what
depends on history. Market numbers (books, levels, mids, USD prices, price lines, 24h numbers) are computed by the
client from the snapshot and the stream with the same `olobook-core` code (ALGORITHMS.md 0).

An OpenAPI 3.1 document is generated from the code (`/v1/openapi.json`); this page is what it must say. Its
`info.version` is the process's `version` (2.1).

## 1. Conventions

### 1.1 Transport

HTTP/1.1 and HTTP/2, `Content-Type: application/json; charset=utf-8` (a snapshot: `application/octet-stream`).
Responses are compressed (`br`, `gzip`) when the request accepts it. No CORS headers: the API is not for browsers.
Unknown query parameters are a `400`.

### 1.2 Encoding

| Value | JSON |
| --- | --- |
| token amounts, native wei, uint256 words that are amounts | decimal string, no sign, no leading zeros (`"0"`) |
| signed amounts | decimal string with a leading `-` when negative |
| addresses | lowercase `0x` + 40 hex |
| hashes, 256-bit words (C, K, order ids) | lowercase `0x` + 64 hex |
| market id, token id, version, tick, q, position, slot, index, incarnation, counts, ppm, bps | JSON number (all below 2^53) |
| block numbers, log and sub indices | JSON number |
| times | unix seconds, JSON number |
| ordinals (EVENTS.md 1.2) | decimal string |
| list cursors | opaque string (1.6) |
| rationals (APR) | decimal string, floored to the places stated with the field |
| enumerations | lowercase snake-case strings (SCHEMA.md 1.3's names: `partially_filled`, `batch_post`) |
| unknown | `null` |

Fields are camelCase. A field is never omitted: unknown or not applicable is `null`.

### 1.3 Meta and consistency

Every JSON response is `{ "meta": Meta, ...body }`:

| Field | Type | Meaning |
| --- | --- | --- |
| `chainId` | number | |
| `generation` | number | the deployment's generation (SCHEMA.md 2.1): it changes when the deployment is resynced (SYNC.md 7.4) |
| `book` | address | |
| `syncedBlock` | number | the block every value of the response is read at |
| `syncedHash` | hash | |
| `syncedTime` | number | its timestamp |
| `finalizedBlock` | number | the deployment's confirmed block (SYNC.md 4.1): the service never rolls back a block at or below it (a deeper reorg pauses the deployment, SYNC.md 4.4) |
| `chainHead` | number | the latest agreed head seen by the writer (or the follower's latest message) |
| `status` | `"backfill"`, `"live"`, `"paused"`, `"resyncing"` | SCHEMA.md 1.3 |
| `protocolVersion` | number | this document's version: 1 |
| `reducerVersion` | number | |
| `historyFrom` | `{ block, time }` | the deployment's history coverage (SCHEMA.md 2.1): history rows exist from `block`; for a deployment imported from a snapshot, nothing before it is listed (STATE.md 8.6) |
| `historyComplete` | boolean | `historyFrom.block` is the book's start block: every list reaches back to the book's first log |

A handler reads the in-memory published view (STATE.md; replaced atomically after each commit and publish), which names
its `(generation, block, hash)`, then opens a `REPEATABLE READ, READ ONLY` database transaction and reads
`deployments.generation` and `chain_cursor`'s block, hash and status. When the status is `resyncing` (3), it answers
`503 syncing` (1.5): a resync has begun since the view. When the three are not equal to the view's (a commit or a
rollback landed in between; after a reorg one height can be two blocks, so the hash is compared, not the height alone;
after a resync one height can be two deployments), it waits 50 ms and starts again. Every value of the response comes
from that view and that transaction: a read of the served state for the response checks that it is still at the view's
block and hash (not its generation, which a served state never changes: a new generation comes only with a new
publisher, at a start or a follower's reload, SYNC.md 7.3, 7.5); when a block was published or rolled back since, the
handler drops what it read and starts again from the published view, without the wait. A mismatch of either kind is one
of the 20 attempts; after the 20th, `503 busy`. A client retries a `503 busy` after a backoff. An owner's history and
rebates (6.3, 6.4), whose rows can take longer to read than the chain takes for a block, read the served state once,
before their rows, and keep a full copy of it: a block published or rolled back while they read their rows starts
nothing again, and the answer is of the view its `meta` names.

### 1.4 minBlock

Any request may carry `minBlock=<n>`. When `syncedBlock < n`, the answer is `409 not_synced` with `{ "syncedBlock":
<n'> }`, never older data. A client that sent a transaction passes the block it landed in.

### 1.5 Errors

Body: `{ "meta": Meta | null, "error": { "code": string, "message": string, "details": object | null } }`.

| HTTP | code | When |
| --- | --- | --- |
| 400 | `bad_request` | an unknown, malformed or out-of-range parameter; `details.param` names it |
| 400 | `bad_cursor` | a `before`/`after` cursor that does not decode, or was made by another list, direction or filter (1.6) |
| 401 | `unauthorized` | an API key is configured and missing or wrong |
| 404 | `not_found` | an unknown chain (one the process's config does not name), market, order, clone; an unknown path |
| 409 | `not_synced` | `minBlock` above `syncedBlock` |
| 410 | `gone` | a cursor whose position lies before `meta.historyFrom.block`: its rows were dropped (SYNC.md 7.4, `drop-history-month --month M`), or never indexed here |
| 410 | `reload_snapshot` | an `after`/`hash` the service cannot continue (4.2): load the snapshot again |
| 410 | `cursor_stale` | a list cursor from another generation (1.6): read the list again |
| 429 | `rate_limited` | over the per-key rate (CONFIG.md `service.rate_per_sec`) |
| 503 | `syncing` | the chain is `resyncing`, or has not been `live` yet in its current life: a resync (SYNC.md 7.4) or a first start is deleting or replaying it; or the config names the chain and the process does not hold it yet: a follower whose writer does not serve it (SYNC.md 7.5), or a writer still starting it; `details` is its `progress` (2.1) |
| 503 | `busy` | 1.3's 20 attempts ran out; or a stream refused, `max_stream_connections` open (7) or a writer stopping (4.3) |

While a deployment is `resyncing`, every one of its endpoints answers `503 syncing`; while it has not been `live` yet in
its current life (`chain_cursor.live_since_block` null: a first start, or a resync's replay), every one but `anomalies`
(2.3) does. Its state and history are then a replay still on its way, and nothing in them is complete. `/v1/info` and
`/v1/health` report it. A paused chain that has been live still answers reads (with `meta.status = "paused"`).

### 1.6 Lists

A paged list answers up to `limit` rows (1 to 1,000, default 100) and `"next": cursor | null`. Each list has a **full
sort key**: a tuple of the row's fields, compared field by field, that no two rows of the list share. So a page
boundary never falls between two rows that compare equal, and a strict comparison with a cursor skips no row.

| Id | List | Order | Full key, in comparison order |
| --- | --- | --- | --- |
| 1 | anomalies (2.3) | newest first | `(block, logIndex)`: one anomaly per log |
| 2 | takes (5.1) | newest first; oldest first with `after` or `fromBlock` | `(block, logIndex)`: one Take per log |
| 3 | fills (5.2) | the same | `(block, logIndex, subIndex)`: the record's index in its Take |
| 4 | batch-updates (5.3) | newest first | `(block, logIndex)`: one BatchUpdated per log |
| 5 | orders, `status=open` (6.2) | newest created first | `(createdBlock, createdLogIndex, createdSub)`; `createdSub` is a pool record's `created_sub_index` and a batch sub-order's `idx` |
| 6 | orders, `status=closed` (6.2) | newest closed first | `(closedBlock, closedLogIndex, createdBlock, createdLogIndex, createdSub)` |
| 7 | history (6.3) | newest first | `(block, logIndex, subIndex, seq, rank)` as ALGORITHMS.md 10 defines them per row |
| 8 | rebates `rows` (6.4) | newest first | `(block, logIndex, subIndex, seq)` as 6.4 defines them per row |
| 9 | hosting `transfers` (6.6) | newest first | `(block, logIndex)`: the Transfer's (one row per Transfer and clone) |
| 10 | fills and flips (5.2, `flips=true`) | oldest first | `(block, logIndex, subIndex)`: a fill's as list 3's; a flip's `subIndex` is 0 (its log is no Take) |

**Cursors.** A cursor is opaque to clients. It is base64url, without padding, of the canonical bytes (STATE.md 8.1):

```
version u8 = 1 | list u8 | direction u8 | filter [u8; 8] | generation u64 | key
```

- `list` is the table's id. `direction` is 0 for a newest-first page (`before`) and 1 for an oldest-first page
  (`after`).
- `filter` is the first 8 bytes of SHA-256 over the list's filter parameters in canonical form. That is every parameter
  of the endpoint except `before`, `after`, `fromBlock`, `limit`, `fills`, `flips` (which names the list) and `minBlock`
  (1.4), each with its default when absent (an empty value for a filter without one), plus the path's `{owner}` or
  `{clone}` under that name, written as `name=value`, sorted by name, and joined by `&`. Addresses are lowercase, numbers
  decimal, and the values of `kinds` sorted and deduplicated.
- `generation` is the deployment's generation (1.3).
- `key` is the full key of the row the cursor stands at. `block` fields are u64; every other field is u32.

Every row of a page carries its `cursor`: this list's cursor standing at that row. `next` is the last row's.

**Reading a page.**

1. **No cursor.** The page starts at the newest row. With `fromBlock=n` (oldest-first lists only), it starts at the
   oldest row with `block ≥ n`, oldest first.
2. **Checking the cursor** of `before=c` or `after=c`:
   - It MUST decode, and its list, direction (`before` is 0, `after` is 1) and filter MUST equal this request's. Else
     the answer is `400 bad_cursor`.
   - Its generation MUST equal `meta.generation`. Else the answer is `410 cursor_stale`.
   - Its row's block MUST NOT be below `meta.historyFrom.block`. Else the answer is `410 gone`: history was dropped
     past it (SYNC.md 7.4). This holds for the lists read from history; the orders lists (5 and 6) read state tables,
     which no history drop touches, so their rows and cursors are never bounded by `historyFrom`.
3. **The page** is the rows whose key is below c's (newest first) or above it (oldest first), in key order, up to
   `limit`, and never a row below `meta.historyFrom.block`. An oldest-first page reads up to `meta.syncedBlock`.
4. **`next`.**
   - Newest first: the last row's cursor, or null when no older row exists. A history list ends at `meta.historyFrom`;
     when `meta.historyComplete` is false, older rows exist on chain but not here.
   - Oldest first: the last row's cursor; on an empty page, the request's own cursor (null when it had none).

**Reorgs.** A list reads the rows the database holds at its view. A reorg of the tail changes only rows of tail
blocks, the newest ones, so it can make two pages read around it disagree on those rows; a client that refreshes sees
the chain as it is. A reader that must never see a replaced row reads final blocks only: it stops at
`meta.finalizedBlock`. A backend that builds candles from fills reads them so.

On `410 cursor_stale` a client reads the list again from its first page.

A list read from the state, not from history (open orders, 6.2), lists the records live at each page's view. An order
that closes between two pages is not listed again. One created after the first page sorts above the cursor and
appears only when the list is read again. No order is listed twice, and none is skipped while it stays open.

### 1.7 Paths

`/v1/...` for the service; `/v1/{chain}/...` for one deployment, `{chain}` = the chain id (`56`), or `{chainId}:{book}`
(`56:0x1111…1111`) when the instance has more than one deployment on that chain.

### 1.8 Versioning

**`v1` is not final.** A release may add, change or remove an endpoint, a parameter, a field or a message of the
stream. Every change a client can see is in the changelog, `CHANGELOG.md` at the repository's root, under the release
that brings it; `/v1/info` gives the service's version. A client MUST accept a field and an enumeration value it does
not know, and skips a message of the stream whose `type` it does not know.

A client reads `/v1/info` first and refuses a service whose `protocolVersion` or `reducerVersion` it does not support.
A new `reducerVersion` comes with a rebuilt stack and new generations (SYNC.md 7.7): a client that sees
`meta.generation` change reloads its snapshot and drops its list cursors. A resync (SYNC.md 7.4) changes the
generation too, under the same `reducerVersion`, and the client does the same.

### 1.9 Access

No authentication by default; `service.api_key` (CONFIG.md) requires the header `x-api-key: <key>` on every request
except `/v1/health` and `/v1/live`.

## 2. Service

### 2.1 GET /v1/info

```json
{
  "meta": null,
  "service": { "version": "0.19.0", "protocolVersion": 1, "reducerVersion": 7, "rebuildEpoch": 2, "snapshotFormat": 1, "role": "writer" },
  "chains": [
    {
      "chainId": 56, "book": "0x1111…", "path": "56",
      "sources": {
        "router": "0x5555…", "brokerFactory": "0x3333…", "flipFactory": "0x4444…",
        "routers": ["0x2222…", "0x5555…"],
        "brokerFactories": ["0x3333…"],
        "flipFactories": [ { "address": "0x4444…", "brokerFactory": "0x3333…" } ]
      },
      "startBlock": 1000000,
      "status": "live", "syncedBlock": 2000000, "finalizedBlock": 1999998, "chainHead": 2000001,
      "pausedReason": null, "progress": null, "command": null,
      "providers": [ { "index": 0, "healthy": true, "quarantinedUntil": null }, { "index": 1, "healthy": false, "quarantinedUntil": 1700100600 } ],
      "rpcThreshold": 2
    }
  ]
}
```

`sources` are the routers and factories that the state lists at the published view (SYNC.md 7.9), not the
configuration's: `routers`, `brokerFactories` and `flipFactories` (each with the BrokerFactory whose clones it serves),
in their order, and the current ones (CONFIG.md 5), `router`, `brokerFactory` and `flipFactory`, each null when there is
none. `sources`, `syncedBlock`, `finalizedBlock` and `chainHead` are null while the process holds no state of the
deployment, and `status` is null before its first start commits. The other deployments' rows say what they always do, so
a client reads its own deployment's row and lets the nulls of another be.

`status` is `backfill`, `live`, `paused` or `resyncing` (SCHEMA.md 1.3). `progress` is null when the deployment answers
reads (1.5); else `{ "phase": "starting" }` before its first start commits, while a resync stops it or starts it again
(SYNC.md 7.4 steps 2 and 4), or while the process does not hold the deployment yet (1.5), `{ "phase": "deleting",
"rowsLeft" }` while a resync deletes its rows (step 3), and `{ "phase": "replaying", "syncedBlock", "targetBlock" }`
while a first start or a resync replays toward `targetBlock`, the head the process last saw (null when it does not
hold the deployment). `command` is the deployment's running command (SYNC.md 7.4), `{ "id", "command", "status":
"running", "startedAt" }` (`startedAt` in unix seconds), or null; `drop-history-month`, which acts on every deployment,
is shown on each that runs no command of its own. Both are read from the database, the cursor and the running
command's row (SCHEMA.md 2.2, 2.5), so a follower reports the same as its writer.

`role` is `writer` or `follower`. `rebuildEpoch` is the image's number of `rebuild` migrations (SCHEMA.md); a follower
compares it and `reducerVersion` with its own before following (SYNC.md 7.7). Providers are listed by their index in
`rpc_http`, never by URL.

`version` is the release this process is: the environment variable `OLOBOOK_VERSION`, which the image's build sets in
its last step, so that every deployment of the image by its digest keeps it. A value that is not a version refuses the
start (CONFIG.md 1, "Version"). The binary's `--version` prints the same.

| The process | `version` |
| --- | --- |
| a release's image, tag `vX.Y.Z` or `vX.Y.Z-PRE` | `X.Y.Z` or `X.Y.Z-PRE` |
| an image no release names (built from a branch or `main`) | `0.0.0-dev+` and the commit's first 7 hex digits |
| an image built by hand without the version, or the binary run outside an image (`cargo run`, tests) | `0.0.0-dev` |

### 2.2 GET /v1/health and GET /v1/live

Two checks, for two readers:

- **`/v1/health`** reports the chains, for monitoring and alerts. `200 { "ok": true }` when every deployment is `live`
  (or `backfill` or `resyncing` making progress: its cursor, or its resync's `progress`, moved in the last 60 s) and
  within `health_max_lag_blocks` of its head; else `503 { "ok": false, "lagging": [chainId], "paused": [{ "chainId",
  "reason" }] }`. A follower answers for its own state.
- **`/v1/live`** reports the process, for the container health check that decides whether to restart it. `200 { "ok":
  true, "role" }` when the process has loaded its state (SYNC.md 7.3, or a follower's snapshots, 7.5) and serves the
  API, and its work is moving: a writer's pipeline tasks and command executor (SYNC.md 7.4) have each reported in the
  last 60 s (a paused or syncing deployment's task reports while it waits or replays), or a follower has heard from the
  writer in the last 60 s: a stream message (a block or a heartbeat, 4.3), or an answer when it asks after a deployment
  not live yet (SYNC.md 7.5). Else `503 { "ok": false, "reason" }`: still loading, a task that stopped reporting, a
  follower that lost its stream or refuses to follow (SYNC.md 7.7). It never looks at a chain's status, nor at
  its providers: a paused, lagging or syncing chain, or a provider that does not answer, is not a reason to restart.
  **A takeover's load** does not count as loading for a process that has answered `200` before: while it loads after
  taking the lock (SYNC.md 7.2, 7.3), it answers `200 { "ok": true, "role": "writer", "loading": { "done", "total" } }`
  (deployments loaded) for at most `service.takeover_grace_secs` (CONFIG.md 3.1) from taking the lock, then `503` with
  the reason `takeover_too_long`. So a container health check never restarts a new writer in the middle of a takeover,
  yet one stuck in it is restarted.

**When a pipeline's task reports.** As it starts a round (SYNC.md 2.1) or a turn of the live mode's loop (SYNC.md
10.2), while it waits for the next, and as each request it sends a provider ends: answered, failed or timed out (SYNC.md
2.5). A request ends within 30 s and is sent again within 15 s, so a task that waits for its providers is moving,
however long they do not answer and however long its round; one that is stuck falls silent, and `/v1/live` fails 60 s
later. The requests of the tasks beside it (the head trigger, `Fz`'s timer, the per-block fetches, the verification) say
nothing of it.

Neither needs a key (1.9). Restarts follow `/v1/live`, never `/v1/health`: a paused chain waits for an operator, and
a restart cannot fix it; restarting the process for it would stop every other chain the process serves, and a rolling
deploy, whose new tasks must pass their health check before the old ones stop (SYNC.md 7.7), would never finish while
any chain is paused. A process still loading answers `503`; a health check's start period is set to cover the
load.

The binary's `health` command is `/v1/live` for a container health check (the image is distroless: it has no `curl`).
It reads the config like `run` (CONFIG.md), requests `GET /v1/live` from the process's own `service.listen` (an
unspecified address such as `0.0.0.0` is reached at the loopback address), and exits 0 on a `200`, and 1 on any other
answer, a refused connection, or no answer within 5 seconds.

### 2.3 GET /v1/{chain}/anomalies

The periphery logs that failed to decode or failed a check (EVENTS.md 1.5, SCHEMA.md 4.6), newest first: `{ meta,
"anomalies": [{ cursor, block, logIndex, time, tx, emitter, kind, detail }], "next" }`; `before`, `limit` (1.6). For
operators: an anomaly never stops the chain, so this list and the metric `olobook_anomalies_total` are where they
show.

## 3. Common objects

### 3.1 Order

A pool order or a batch sub-order, one incarnation:

| Field | Type | Meaning |
| --- | --- | --- |
| `kind` | `"pool"`, `"batch"` | |
| `marketId`, `version` | number | |
| `pos` | number or null | pool |
| `slot`, `index` | number or null | batch |
| `incarnation` | number | |
| `orderId` | hash or null | pool: `pos \| tag << 206` (OI 1.4) |
| `maker` | address | as on chain (a clone for a Broker's order) |
| `owner` | address | the attribution |
| `side` | `"bid"`, `"ask"` | |
| `tick`, `q` | number | current |
| `placedTick` | number | |
| `placedAmount`, `open`, `unclaimed`, `filledTotal`, `claimedTotal` | amount | base wei |
| `proceedsTotal` | `{ base, quote }` amounts | proceeds paid so far, per token (an ask's in quote, a bid's in base; a batch sub-order whose modify changed its side can have both) |
| `refundedTotal` | `{ base, quote }` amounts | refunds so far, per token (an ask's in base, a bid's in quote) |
| `rebatePaid` | amount | quote wei (`maker_part_total`) |
| `rebateUnclaimed` | amount | ALGORITHMS.md 6 |
| `status` | enum | SCHEMA.md 1.3 |
| `modifications` | number | |
| `queue` | ordinal or null | |
| `crossing` | boolean or null | |
| `flipPending` | boolean | ALGORITHMS.md 7.3: the order is a leg whose fill a flip of a pair would claim now |
| `savedVsTaking` | SavedVsTaking or null | pool orders with a reference, for `f = filledTotal` |
| `created` | `{ block, logIndex, subIndex, time, tx }` | |
| `closed` | `{ block, logIndex, time, open }` or null | the log that ended it; `open` its open amount just before it ended, base wei: `open_before` of its last `order_events` row, the one that ended it (what a cancel returned; 0 for an order paid once filled); null when that row is not held (before `meta.historyFrom`, or in a dropped month) |
| `pair` | `{ strategy, clone, pairId }` or null | the Flip to Make pair the order was placed for (EVENTS.md 5.6, "An order's pair"), whether the order or the pair is live or not, in a deployment imported from a snapshot too; null for an order of none and for a batch sub-order. The legs of the live pairs are 6.7's |

### 3.2 SavedVsTaking

`{ "spread": signed, "slippage": signed, "fee": signed, "total": signed, "throughBest": boolean, "excluded": boolean }`,
quote wei, ALGORITHMS.md 8.3: the parts floored as shown; `throughBest` and `excluded` decided on the exact per-unit
values (`s < 0`, `t < 0`), the same for every `f`.

### 3.3 Fill

| Field | Type | Meaning |
| --- | --- | --- |
| `cursor` | cursor | |
| `block`, `logIndex`, `subIndex`, `time` | number | |
| `tx` | hash | |
| `marketId`, `version` | number | |
| `kind`, `pos`, `slot`, `index`, `incarnation` | | the order filled |
| `maker`, `owner` | address | the order's |
| `side` | `"bid"`, `"ask"` | the order's |
| `tick`, `q`, `units` | number | |
| `base` | amount | `units × 10^q` |
| `quote` | amount | `quoteDown(base, tick)` |
| `openAfter`, `unclaimedAfter` | amount | |
| `taker`, `takerOwner` | address | the take's |
| `selfTrade` | boolean | |
| `rebate` | amount | per fill, ALGORITHMS.md 6 |
| `pair` | `{ strategy, clone, pairId }` or null | the order's pair (3.1) |

### 3.4 Take

| Field | Type | Meaning |
| --- | --- | --- |
| `cursor`, `block`, `logIndex`, `time`, `tx` | | |
| `marketId`, `version` | number | |
| `taker` | address | as logged |
| `owner` | address | EVENTS.md 7.2 |
| `viaRouter` | boolean | the take is a router take: `taker` is one of the routers the state listed at its block (EVENTS.md 7.3) |
| `side` | `"buy"`, `"sell"` | |
| `base`, `quote`, `fee` | amount | |
| `fillCount`, `firstTick`, `lastTick` | number | |
| `inFrom` | address or null | router takes (EVENTS.md 7.3): the wallet that paid; the take's own router, `taker`, means native ETH in; null: paid from that router's account, or not known |
| `outTo` | address or null | router takes: the address the book delivered to; the take's own router, `taker`, means unwrapped to ETH; null: credited to that router's account, or not known |
| `flowsKnown` | boolean or null | router takes: whether the take's flows are known by the logs (EVENTS.md 7.3), whatever the reconciliation found since; when false, `inFrom` and `outTo` are null; null for other takes |
| `fills` | Fill[] | the first `fills` fills (parameter), in record order; each fill's `cursor` is the take's fill list's (5.2, `take=<block>.<logIndex>`, oldest first), so `after` it pages on through the take's other fills |

### 3.5 Flip

One leg grown by a flip of its pair: one `Flipped` (EVENTS.md 5.6). A flip that grows both legs is two, in one
transaction.

| Field | Type | Meaning |
| --- | --- | --- |
| `cursor` | cursor | |
| `block`, `logIndex`, `time` | number | the `Flipped` |
| `tx` | hash | |
| `pair` | `{ strategy, clone, pairId }` | |
| `owner` | address | the clone's owner |
| `caller` | address | the address that called the strategy: for a flip that a trade through a router ran, the router or the trade's rules |
| `marketId`, `version` | number | the grown leg's |
| `fromVersion` | number | the version the paid fills were in, below `version` when the flip moved the pair to the market's current version |
| `pos`, `incarnation` | number | the grown leg's |
| `side` | `"bid"`, `"ask"` | the grown leg's |
| `tick` | number | the grown leg's |
| `grownBy`, `legAmount` | amount | base wei: what the flip added to the leg, and what the leg holds after it, stored |
| `roundTrip` | boolean | it completed a round trip of the pair (ALGORITHMS.md 11.4) |
| `paid` | `{ side, tick, base }` | the pair's other leg and the fills of it that the flip paid out and grew this leg by, base wei |

`paid` is read from `order_events`: the last row before the `Flipped` in its transaction, of the clone's orders in
`fromVersion` of the market, on the other side, with `filled_paid > 0`. FlipStrategy settles those fills in the call
that grows the leg, just before it logs the growth, so the row is this pair's however many pairs the transaction flips.
Every flip listed has it, since no list reaches below `meta.historyFrom` (1.6). Fills of the grown leg that the same
call pays but that are too small to grow the other leg are in no flip; they are a Claim in the owner's History (6.3).

## 4. State and events

### 4.1 GET /v1/{chain}/snapshot

No parameters. v1 serves the **whole book** only: the stream carries every market's logs, and the hashes a client
checks are over the whole book (STATE.md 9.1), so a client that held some markets could neither apply the stream nor
check it. A market subset needs a filtered stream and per-market hashes, which v1 does not define.

Body: the snapshot file of STATE.md 8.4 at the published view's block, its carries (STATE.md 8.6) read in the
transaction that found the database at the view (1.3), zstd level 3, `application/octet-stream`.
Headers: `x-olobook-generation`, `x-olobook-block`, `x-olobook-block-hash`, `x-olobook-book-hash`,
`x-olobook-full-hash`, `x-olobook-format`, `x-olobook-reducer`, `etag: "<generation>-<block>-<hash>"`; the two hashes
are those of the file's state. Encoded on the first request for a block and cached until the next block is published.
The block is not always finalized: a client applies `rollback` messages to it like any other state.

### 4.2 GET /v1/{chain}/events

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `after` | number | required | the last block the client applied |
| `hash` | hash | required | that block's hash, as the client has it |
| `generation` | number | required | the generation of the state the client applied: its snapshot's `x-olobook-generation` |
| `limit` | number | 100 | blocks, 1 to 1,000 |

Answers `{ meta, "blocks": BlockMessage[], "next": number | null }` from the events window (STATE.md 4.2). A
`generation` other than `meta.generation` is `410 reload_snapshot` at once: another deployment, or
another stack of a rebuild (SYNC.md 7.7), replays the same chain to the same `(block, hash)` pairs, but its state may
differ. Otherwise the service decides by `(after, hash)`:

1. **On its chain**: `after` is the block just before the window's first, or a block in the window, and `hash` is its
   hash there: `blocks` start after `after`.
2. **Anything else** (older than the window, or a block the service published and then rolled back, or a hash it
   never published): `410 reload_snapshot`. A client that was connected when a block was rolled back got the
   `rollback` message live (4.3); one that comes back after it reloads, since the service keeps no record of the
   replaced blocks to tell it where its chain forks.

Then up to `limit` blocks in order; `next` is the last block's number when more follow. Every page is of the response's
view, whatever page of a read it is: when the window's last block at or below the view's block is not the view's block
(a rollback, and another branch's blocks at the same heights, published since the view was read), the read starts
again from the published view, an attempt of 1.3's 20, as a read of the served state that finds it moved does. A page
whose blocks would exceed 7's 16 MiB ends before the first that does not fit, `next` given; it has at least one block,
whatever its size.

### 4.3 WS /v1/{chain}/stream

Query: `after`, `hash`, `generation` as 4.2 (all three or none: without them the stream starts at the next published
block, and the first message is preceded by a `hello` frame `{ type: "hello", generation }`). The
stream carries the **applied blocks** (SYNC.md 6.1): every tail block, and of finalized history the blocks with logs
and each batch's last block; a client applies exactly those, so `after` is always an applied block. Text frames, one
JSON message each:

| `type` | Fields | Client action |
| --- | --- | --- |
| `block` | BlockMessage | apply it (STATE.md: the same as the writer did); compare `bookHash` (or `fullHash`) |
| `rollback` | `toBlock`, `toHash` | undo every block above `toBlock` with the journal, then expect `block` messages; below the client's snapshot block: reload the snapshot |
| `finalized` | `block`, `hash` | drop journal entries at or below it. It names the deployment's confirmed block (SYNC.md 4.1, `meta.finalizedBlock`) |
| `heartbeat` | `chainHead`, `syncedBlock`, `status` | none; every 10 s without another message |

A `BlockMessage`:

| Field | Type | Meaning |
| --- | --- | --- |
| `type` | `"block"` | |
| `number`, `hash`, `time` | | the block |
| `parentHash` | hash or null | null for a finalized block whose header the writer did not read (SYNC.md 6.3) |
| `finalized` | boolean | whether it is at or below the finalized block when published |
| `logs` | Log[] | the block's fetched logs, every source, in position order: every log of each transaction that has at least one log other than a `Transfer`, its F8 and F9 `Transfer`s included (the epilogue reads them, EVENTS.md 7.3, 7.4). A transaction whose only fetched logs are `Transfer`s is left out: it changes nothing (EVENTS.md 6) |
| `senders` | `{ txHash: address }` | the transaction senders the writer read for it (EVENTS.md 7.1) |
| `tokens` | `[{ tokenId, address, symbol, name, decimals, metadataBlock }]` | the tokens whose records this block changed, each with its metadata as it is after the block: those the block registered, and those registered before whose metadata was read since (SYNC.md 5.3). `metadataBlock` is the block the metadata was read at, null until it is, and the token then comes again in a later block's message; `symbol`, `name` and `decimals` are each null when not read yet, unreadable or not agreed. A client sets each token by its `tokenId` as a change of this block, which a `rollback` of the block undoes. Empty in a block that changes none |
| `sources` | `{ routers: [address], brokerFactories: [address], flipFactories: [{ address, brokerFactory }] }` or null | the sources the state lists from this block on, whole and in their order, in a block that changes them (SYNC.md 7.9); null in every other. A client sets them before it applies the block's logs, as a change of this block (EVENTS.md 8), and needs none in a configuration of its own |
| `bookHash`, `fullHash` | hash | STATE.md 9.1, after the block |

A `Log` is the RPC's: `{ address, topics: [hash], data: "0x…", logIndex, txHash, txIndex }`. Clients decode with
`olobook-core`; EVENTS.md 3 is the decoder.

**Size.** Each message is one frame, and a block's message has all the block's logs, so its size grows with the block's
gas: at most about one byte of JSON for every 3.45 gas (the log with the most JSON for its gas is a `Transfer` of two
topics, 326 bytes for 1,125 gas), 17 MB for a block of 60,000,000 gas. A client takes frames and messages of up to
**128 MiB**, a block of about 460,000,000 gas; a WebSocket library's own limits are often lower (16 MiB for a frame, 64
MiB for a message) and must be raised. A client that cannot take a message gets it again from every resume, so it
reloads the snapshot instead, which is at the message's block or past it: at once after a message over the limit, and
after a second failure in reading an open stream while its last applied block is the same. A connection refused, or a
stream closed with a code other than 1009 (message too big, which a party between the two with a limit of its own sends
for the same block each time), is no such failure. The blocks between its last applied one and the snapshot's then come
as no message: a client that needs their fills reads them from the global fill feed (5.2).

Flow control: the server keeps up to 1,000 unsent messages per connection; past that it closes the connection with code
1013 and the client reconnects with `after`/`hash`. A writer that stops (SYNC.md 7.6) closes every stream with 1012,
each once it has sent every message published before, and refuses new streams with `503 busy` until it ends; a writer
that announces a planned handover (SYNC.md 7.8) closes every stream with 1012 the same way, and goes on serving streams
opened after the announcement until it stops. The client resumes from its last applied block (4.2 case 1), at this
process or at any other of the instance, which serves the same blocks once its own stream has them (a follower whose
stream lags can answer a resume made at once with 4410): a client that reconnects through a load balancer that took the
writer out of rotation reaches another process. Any other process, a follower or a deposed writer, closes its streams
with 1012 at once when it ends. A resume follows 4.2's rules (rollback, then blocks, then live); a `410 reload_snapshot`
is sent as a close with code 4410 and reason
`reload_snapshot`. The server always accepts the WebSocket upgrade first, a `generation` other than `meta.generation`
included, and then closes with 4410: it never answers the handshake with an HTTP `410`, which a client takes for a
dropped connection and retries without reloading. A takeover that finds committed blocks no one published closes every
stream with 4410 too (SYNC.md 7.3): without it, a client would skip those blocks unseen. An open stream's generation
never changes: a new generation comes only with a new publisher, at a start or a follower's reload, and both close the
streams open before it with 4410 (SYNC.md 7.3, 7.5). A stream is open from the moment the service takes its handshake:
one whose handshake a new publisher overtakes, or a resync's stop (SYNC.md 7.4) once the handshake took its
subscription, closes with 4410 once upgraded, before any message. The messages' formats do not change.

## 5. History

### 5.1 GET /v1/{chain}/takes

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `market` | number | | filter |
| `owner` | address | | filter (EVENTS.md 7.2) |
| `tx` | hash | | filter |
| `fills` | number | 10 | fills per take, 0 to 100 |
| `before`, `after`, `fromBlock`, `limit` | | | 1.6 |

At most one of `market`, `owner`, `tx`; none: every take. Answers `{ meta, "takes": Take[], "next" }`. Query: `takes`
by the matching index (SCHEMA.md 4.1), then their first fills by `fills_feed` on `(dep, block_number, log_index,
sub_index < fills)`.

### 5.2 GET /v1/{chain}/fills

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `market` | number | | filter |
| `owner` | address | | filter (the maker's attribution) |
| `take` | `<block>.<logIndex>` | | the fills of one take, in record order |
| `flips` | boolean | false | the global fill feed lists the flips too (below); `400 bad_request` on any other request |
| `before`, `after`, `fromBlock`, `limit` | | | 1.6 |

At most one filter. Without a filter and with `after` or `fromBlock`, it is the **global fill feed** in order: a
backend's fills job reads it from its watermark after each block (1.6, "Reorgs").
Answers `{ meta, "fills": Fill[], "flips": Flip[] | null, "next" }`, `flips` null without `flips=true`.

**Fills and flips.** With `flips=true` the feed is one list of the fills and the flips (3.5) in log order (1.6, list
10), for a reader that follows both from one watermark. `limit` counts the rows of both kinds, `fills` and `flips` hold
the page's rows of each, in the list's order, and `next` is the last row's cursor, whichever its kind. An owner's flips
alone are in its History (6.3).

Query: `fills` by the matching index (SCHEMA.md 4.2). With `flips=true`, also `flips` by `flips_feed` (4.4), each from
the cursor's key up to `limit` rows, then merged by the full key; a flip's `paid` by `order_events_owner` (4.3) in the
flip's block. Each fill's `pair` is its order's, `pair_strategy` and `pair_id` of the order's `pool_orders` row by its
primary key (SCHEMA.md 3.5), the clone being the order's `maker`.

### 5.3 GET /v1/{chain}/batch-updates

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `owner` | address | | filter (the maker's attribution) |
| `market` | number | | filter; with `maker` and `slot`, one slot's calls |
| `maker`, `slot` | address, number | | one slot (with `market`; every version of it) |
| `before`, `limit` | | | 1.6 |

At most one of `owner`, `market` (alone), or `market` with `maker` and `slot`. Answers `{ meta, "calls": BatchCall[],
"next" }`, newest first, from `batch_updates` (SCHEMA.md 4.7) and the call's `order_events` rows:

| Field | Type | Meaning |
| --- | --- | --- |
| `cursor`, `block`, `logIndex`, `time`, `tx` | | the `BatchUpdated` |
| `marketId`, `version`, `maker`, `owner`, `slot` | | |
| `kind` | `"post"`, `"replace"`, `"modify"`, `"cancel"`, `"claim"` | |
| `acted` | number | the event's mask |
| `wordBefore`, `setBefore`, `wordAfter`, `setAfter` | hash | the slot's two words before and after |
| `fee`, `makerPart` | amount | the call's exact totals (quote wei); the protocol's part is `fee − makerPart` |
| `subOrders` | `[{ index, incarnation, seq, fee, makerPart, filledPaid, proceeds, refund, escrow, giveBack }]` | the call's `order_events` rows; `makerPart` is the split of ALGORITHMS.md 6.1 |

## 6. Account reads

`{owner}` is a wallet; its Broker clones' rows are included (attribution, EVENTS.md 1.4).

### 6.1 GET /v1/{chain}/accounts/{owner}/balances

Query: `tokens` (comma-separated token ids, optional). Answers `{ meta, "balances": [Balance] }`, one per token that
has a book account, an order or a claimable of the owner (an order names both tokens of its market):

| Field | Type | Meaning |
| --- | --- | --- |
| `tokenId`, `token` | number, address | |
| `book` | amount or null | Σ book balances of the owner and its clones; null when any of them is not current (`accounts[].current` false) |
| `claimable` | amount | ALGORITHMS.md 7.1 |
| `internal` | amount or null | `book + claimable`; null when `book` is |
| `locked` | amount | ALGORITHMS.md 7.2 |
| `flipPending` | amount | ALGORITHMS.md 7.2: what a claim of the flip-pending records would pay (rebate part included) |
| `accounts` | `[{ address, balance, readBlock, touchedBlock, current, claimable }]` | the owner's and each clone's row; `current` = `readBlock ≥ touchedBlock` (SCHEMA.md 3.7); `balance` is null when not current, never an old value, and one read at `readBlock` holds until a later event touches it, so it is the balance at `meta.syncedBlock`; `claimable` is ALGORITHMS.md 7.1 over the account's own records (their `maker`). A record's maker has a row of both tokens of its market (a `Placed`, an Ops PLACE and a `BatchUpdated` touch them, EVENTS.md 4.6, 4.10, 4.12), so the accounts' claimables add up to `claimable` |

### 6.2 GET /v1/{chain}/accounts/{owner}/orders

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `status` | `open`, `closed` | `open` | open: status open, partially_filled, filled; closed: claimed, settled, cancelled |
| `market` | number | | filter |
| `base`, `quote` | address | | a pair filter (both) |
| `before`, `limit` | | | 1.6: open orders newest created first, closed orders newest closed first |

Answers `{ meta, "orders": Order[], "next" }`. Open orders come from the published view (every live record of the
owner, ordered by the key of list 5); closed ones from `pool_orders` and `batch_orders` by the `*_owner_closed`
indexes (SCHEMA.md 3.5, 3.6), merged by the key of list 6. Each pool order's `pair` is its own record's, a live one's
from the published view with the rest of it, a closed one's from its row.

### 6.3 GET /v1/{chain}/accounts/{owner}/history

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `kinds` | comma list of `fill`, `claim`, `cancel`, `market`, `swap`, `flip`, `batch_settle`, `pair_hosted`, `pair_updated`, `pair_moved`, `pair_cancelled` | all | |
| `market` | number | | one market |
| `base`, `quote` | address | | a pair: its markets (both given) |
| `before`, `limit` | | | 1.6 (list 7) |

At most one of `market` and the pair. Answers `{ meta, "rows": HistoryRow[], "next" }`, the rows of ALGORITHMS.md 10,
newest first by their full key:

| Field | Type | Present for |
| --- | --- | --- |
| `kind` | enum | all |
| `cursor`, `block`, `logIndex`, `subIndex`, `seq`, `time`, `tx` | | all |
| `marketId`, `version` | number | all but `swap`; a flip's `version` is its leg's, the market's current one |
| `order` | `{ kind, pos, slot, index, incarnation }` | fill, claim, cancel, flip (the leg grown), batch_settle (`kind` `"batch"` and its `slot`; `pos`, `index` and `incarnation` null) |
| `side` | `"bid"`/`"ask"` (orders), `"buy"`/`"sell"` (market) | fill, claim, cancel, market, flip (the leg's) |
| `tick` | number | fill, claim, cancel, flip (the leg's) |
| `base`, `quote` | amount or null | fill, claim (received), cancel (refunded), market, batch_settle (received: base by its bids, quote by its asks) |
| `fee` | amount | market (taker fee), batch_settle (the call's settled fees) |
| `rebate` | amount | fill (per fill), claim (`maker_part`), batch_settle (the call's `maker_part`) |
| `orders` | number | batch_settle: its sub-orders with fills settled |
| `take` | Take | market, and each part of swap |
| `swap` | `{ sender, flowsKnown, tokenIn, amountIn, payer, nativeIn, tokenOut, amountOut, recipient, nativeOut, kept, channel, executor, takes: Take[] }` (ALGORITHMS.md 10.1: each side's fields null when not determined, `recipient` also for native ETH out of a swap without an event, and `amountOut` `"0"` when all of the output stayed with the router; `kept` an amount of `tokenOut` or null: what of the output stayed in the router's book account by the trade's rules, `"0"` for nothing, null without an event and when the logs do not tell; `channel` 0 for none; `takes` in log order, `[]` for a swap of its executor alone). `executor` is `{ address, fillsLength, fills }`, the contract the trade called and what it answered, its length in bytes and its first 2,048 bytes as `0x…` (EVENTS.md 3.2), or null. Anybody can name an executor of their own: `fills` is for a client that knows the address, and so the form | swap |
| `pair` | `{ strategy, clone, pairId }` or null | fill, claim, cancel (the order's, 3.1), flip, and the four `pair_*` kinds |
| `flip` | `{ caller, fromVersion, grownBy, legAmount, roundTrip }` (EVENTS.md 5.6: `grownBy` what the flip added to the leg, `legAmount` the leg's stored amount after it, base wei; `fromVersion` the version its fills were in) | flip |
| `legs` | `{ bidPos, askPos, bidTick, askTick, bidAmount, askAmount }` (EVENTS.md 5.6: the amounts after a `PairSet`, before the cancels for `pair_cancelled`, base wei) | the four `pair_*` kinds |

A field a row's kind does not list is null (1.2).

The kinds `flip`, `batch_settle` and the four `pair_*` are ALGORITHMS.md 10's Flip, Batch settle and Pair rows;
`pair_hosted`, `pair_updated`, `pair_moved` and `pair_cancelled` are the `flip_pair_events` kinds `hosted`, `updated`,
`moved` and `cancelled` (EVENTS.md 5.6).

**Filters.** A row with a market matches `market` or the pair when its market does. A swap row matches when one of
its takes does, by the markets its row holds, and the pair also when the swap's own two tokens are the pair's, either
way round, shown or hidden by a mismatch (SCHEMA.md 4.10; ALGORITHMS.md 10.1): so a swap without a take, which has no
market, is found by its tokens. `kinds` keeps the rows of the kinds named.

**Query.** Seven sources, each read from the cursor's key down by its index with the filters applied, then merged
by the full key:

| Source | Index | Rows |
| --- | --- | --- |
| `fills` with `owner` = the owner | `fills_owner` | Fill; `tx` from its take (`takes_pos`) |
| `order_events` with `owner` = the owner, kinds 0 and 1, and 2 with `filled_paid > 0` | `order_events_owner_settles` | Claim, Cancel |
| `takes` with `owner` = the owner, `flows_known` null | `takes_owner` | Market order |
| `swaps` with `owner` = the owner | `swaps_owner` | Swap; its takes by `takes_tx`, those of its `swap_log_index`, and, of swaps without an event, the `account_mismatches` rows of their routers whose window meets the page's blocks (ALGORITHMS.md 10.1) |
| `flips` of each strategy of the owner (the published view's strategies whose `owner` is the owner) | `flips_strategy` | Flip |
| `order_events` with `owner` = the owner, kinds 10 to 14, `filled_paid > 0`, one row per `BatchUpdated` | `order_events_owner_batch_settles` | Batch settle; its sub-orders, base and quote from those rows, its slot, fee and maker part from the call's `batch_updates` row (`batch_updates_owner`) |
| `flip_pair_events` with `owner` = the owner | `flip_pair_events_owner` | the four `pair_*` kinds |

A swap row stands at its event, or, without one, at its last take. Its takes are never read as rows of their own, so a
cursor at a swap row continues below the whole swap. A Take in a row (`take`, and each of a swap's `takes`) carries
its first 10 fills, 5.1's default. The `pair` of a fill, claim or cancel row, and of each fill in a Take, is its
order's, read as a fill's in the feed (5.2).

### 6.4 GET /v1/{chain}/accounts/{owner}/rebates

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `base`, `quote` | address | | the pair; or |
| `market` | number | | one market (a proprietary one too) |
| `before`, `limit` | | | 1.6, over `rows` |

Exactly one of the pair or `market`. Answers:

| Field | Type | Meaning |
| --- | --- | --- |
| `apr` | rational (8 places) or null | `rebate24h` × 365 / `L` (ALGORITHMS.md 9.1); null when `L = 0` or the window is not covered |
| `rebate24h` | amount or null | quote wei; null when the last 24 hours are not covered (ALGORITHMS.md 1.5) |
| `covered24h` | boolean | `historyComplete`, or `historyFrom.time ≤ now − 86,400` (ALGORITHMS.md 1.5); when false, `apr`, `rebate24h`, `cells` and `savedVsTaking24h` are null and `uncoveredReason` is `history_incomplete` |
| `avgLiquidity24h` | rational (0 places: quote wei, floored) | `L` of ALGORITHMS.md 9.1, what `apr` divides by: the mean of the values of the owner's book orders and its JIT orders (9.2), and never less than the value of the orders that earned the last 24 hours' rebates, weighted by those rebates; the mean alone without a rebate or when the window is not covered |
| `markets` | `[{ marketId, apr, rebate24h, avgLiquidity24h }]` | per market of the scope, each computed over that market alone: a pair's `avgLiquidity24h` is not the sum of its markets' |
| `cells` | 96 × `{ rebate, fills, volume }` or null | the 15-minute cells, oldest first (ALGORITHMS.md 6) |
| `savedVsTaking24h` | SavedVsTaking or null (sums; `throughBest`, `excluded` false) | over the owner's fills of the last 24 hours, excluded orders left out |
| `openOrders`, `openValue` | number, amount | the owner's live book orders in the scope and `V_now` (ALGORITHMS.md 9.2: their value and that of its JIT orders) |
| `summary` | `{ savedVsTaking, rebate, orders }` | over this answer's `unclaimed` and `rows`; `rebate` held at `2^256 − 1` past it, as the lifetime sums are (ALGORITHMS.md 6) |
| `lifetime` | `{ paid, unclaimed }` | quote wei, ALGORITHMS.md 6: `paid` the rebates the owner's records in the scope were ever paid (`Σ rebatePaid`, ended records included), null for a deployment imported from a snapshot, whose tables lack the records that ended before the import (a dropped month of history leaves it a number); `unclaimed` what claims of its live records in the scope would pay now (`Σ rebateUnclaimed`, the whole unclaimed group, past 7's limit too) |
| `unclaimed` | RebateRow[] or null | the unclaimed group, whole, on the first page only (no `before`); null on later pages |
| `unclaimedComplete` | boolean or null | false when the group has more than 10,000 rows (7) and only its first 10,000 are given; null on later pages |
| `rows` | RebateRow[] | one page of the settled group |
| `next` | cursor or null | over `rows` (1.6, list 8) |

A `RebateRow` is one order's rebate, or one batch call's [product]. The rows fall in two groups, shown unclaimed first
and settled second [product]. Each group has its own order and is read on its own, so no page mixes them:

- **Unclaimed.** One row per order record of the owner in the scope with `unclaimed > 0`, from the published view.
  They are ordered newest last fill first, by the record's `last_fill` (block, log index, sub index) descending
  (SCHEMA.md 3.5, 3.6). That order is unique, since each fill fills one record. The group is state, which moves
  between pages, so it is not paged: the first page gives it whole.
- **Settled.** Newest first by the key of list 8:
  - each `order_events` row of the owner in the scope with kind 0, 1 or 2 and `filled_paid > 0` (`kind = "claim"`).
    Its key is the row's `(block, log_index, sub_index, seq)`;
  - each batch call of the owner in the scope with an `order_events` row of `filled_paid > 0` (kinds 10 to 14), one
    row per call (`kind = "batch_settle"`). Its key is its `BatchUpdated`'s `(block, log_index, 0, 0)`; no pool row
    has a BatchUpdated's log, so keys stay unique.

| Field | Type | Meaning |
| --- | --- | --- |
| `kind` | `"unclaimed"`, `"claim"`, `"batch_settle"` | |
| `cursor` | cursor or null | settled rows: list 8's; unclaimed rows: null |
| `block`, `logIndex`, `subIndex`, `time`, `tx` | | unclaimed: the last fill's, all from the record's `last_fill` (no takes row is read, so a history range dropped or before an import does not matter); settled: the settle's (a batch settle's `BatchUpdated`, `subIndex` 0) |
| `marketId`, `version`, `order` | | |
| `side`, `tick` | | |
| `filled` | amount | unclaimed: `unclaimed`; claim: `filled_paid`; batch settle: Σ over the call's rows of the owner |
| `orders` | number | 1, or a batch settle's sub-order count |
| `rebate` | amount | unclaimed: 6's unclaimed part; a claim: `maker_part`; a batch settle: the call's `makerPart` (a slot's sub-orders are all its maker's) |
| `call` | `{ block, logIndex }` or null | a batch settle's call, readable at 5.3 |
| `savedVsTaking` | SavedVsTaking or null | pool orders with a reference, for `f = filled` |

### 6.5 GET /v1/{chain}/accounts/{owner}/brokers

Answers `{ meta, "brokers": [Broker] }`, the owner's clones: `{ clone, factory, paused, createdBlock, createdTime,
homeMarketId, strategies: [{ address, factory, policy: { enabled, minEligibleFilled } }], delegates:
[{ who, generation, expiry, actions, allMarkets, retired, marketPermissions: { "<id>": bool } }] }`. `factory` is the
BrokerFactory that made the clone, or the FlipStrategyFactory that made the strategy; `strategies` are the clone's, by
address, `[]` for none.

### 6.6 GET /v1/{chain}/hostings/{clone}

`404` for an unknown clone or one without a strategy. Query: `before`, `limit` (1.6) over `transfers`. Answers
`{ meta, "hosting": Hosting, "next" }`, ALGORITHMS.md 11:

| Field | Type | Meaning |
| --- | --- | --- |
| `clone`, `owner` | address | |
| `strategies` | `[{ address, factory, policy, flips, roundTrips }]` | the clone's strategies, at least one, in 6.5's order; `policy` as 6.5; `flips` and `roundTrips` the strategy's own (ALGORITHMS.md 11.4) |
| `homeMarketId` | number or null | EVENTS.md 7.5 |
| `mid` | rational (36 places) or null | the home market's mid now |
| `value` | amount or null | 11.1, home market's quote wei |
| `pnl` | signed or null | 11.3 |
| `deposited`, `withdrawn` | `[{ tokenId, amount, valueQuote }]` | lifetime totals per token, from `hosting_totals` (ALGORITHMS.md 11.2; `valueQuote` null before the home market, for a token not of it, and when it does not fit 256 bits) |
| `unknownTransfers` | number | transfers that may or may not be the clone's (EVENTS.md 7.4); above 0, `pnl` is null |
| `transfers` | `[{ cursor, block, logIndex, time, tx, tokenId, direction, amount, attributed, valueQuote }]` | newest first, paged (1.6, list 9); from `meta.historyFrom` on (the totals cover every transfer, before it too). `valueQuote` is null for a transfer made before the home market (valued in the totals when it was set) and for one not attributed |
| `flips`, `roundTrips` | number | the sums of its strategies': lifetime counts over their pairs, from the state, flips before an import included (ALGORITHMS.md 11.4) |

### 6.7 GET /v1/{chain}/accounts/{owner}/pairs

The owner's live Flip to Make pairs: the live pairs (EVENTS.md 5.6) of every strategy of its clones. Query: `market`
(number, optional: one market's). Answers `{ meta, "pairs": [Pair] }`, by clone, then strategy address, then pair id,
each ascending (a pair id is its strategy's own: two strategies both have a pair 0); not paged (a strategy's live pairs
are state, as its brokers are, 6.5):

| Field | Type | Meaning |
| --- | --- | --- |
| `strategy`, `clone` | address | |
| `pairId` | number | |
| `marketId`, `version` | number | the version the pair lives in |
| `bidPos`, `askPos`, `bidTick`, `askTick` | number | |
| `bid`, `ask` | Order or null | the pair's leg on that side (EVENTS.md 5.6, "Pairs and legs"), an Order (3.1) with one more field, `storedAmount` (amount or null: ALGORITHMS.md 11.5); null when that leg is empty. Its `pair` is the order's own (3.1): null for an order the clone placed itself where the leg would rest, and another pair for one that a second strategy of the clone rested there, which is then listed under both pairs, as each contract takes it for its leg (ALGORITHMS.md 7.3) |
| `flips` | `{ bid, ask }` | its `Flipped` logs that grew its bid leg and its ask leg, over its life (ALGORITHMS.md 11.4) |
| `roundTrips` | number | `min(bid, ask)` of `flips` |
| `roundTrips24h` | number or null | its round trips in the last 24 hours (ALGORITHMS.md 11.4); null unless covered (ALGORITHMS.md 1.5) |
| `hosted` | `{ block, time, tx, bidAmount, askAmount }` or null | its hosting (ALGORITHMS.md 11.5): the `hosted` row's log, and its legs' amounts then, base wei; null when that row is not held |
| `updatedTime` | number or null | its last update (ALGORITHMS.md 11.5): the time of its newest `updated` row, null when none is held |

Query: the strategies, their live pairs and their legs, each leg's `pair` with it, from the published view;
`roundTrips24h` from `flips` by `flips_strategy`; a leg's stored amount from its record's `modify` rows by
`order_events_pool`; `hosted` and `updatedTime` from `flip_pair_events` by `flip_pair_events_pair` (SCHEMA.md 4.3, 4.4,
4.9).

## 7. Limits

| Limit | Value |
| --- | --- |
| request body | none accepted (GET only) |
| response | 16 MiB of JSON; a page that would exceed it is cut and `next` given |
| list page | `limit` rows (1.6) |
| Rebates `unclaimed` | 10,000 rows, the first in its order (6.4) |
| stream connections | 1,000 per process (CONFIG.md) |
| rate | `service.rate_per_sec` per API key or per source IP without one (default unlimited); `/v1/health` and `/v1/live` are not limited, so a health check is never refused (2.2) |
| timeout | 30 s per request; a database query has `statement_timeout` 10 s |
