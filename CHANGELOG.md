# Changelog

What each release of the indexing service changes for an operator and for a client of its API (`docs/API.md` 1.8),
newest first. Each release is the commit its tag names: `vX.Y.Z` for a release, and `vX.Y.Z+N` for the same release
published again with only its `v1-sdk` pin or its public text changed. A version without a tag was not published by
itself: its changes are in the next one that has a tag. A new reducer version
(`olobook.reducer_version`, the image's label) means an existing database is built again from the chains
(`docs/SYNC.md` 7.7).

## v0.19.2

- An owner's History and rebates answer as quickly for an owner that replaces its quotes every few blocks as for any
  other (`docs/API.md` 6.3, 6.4): they read the rows they answer with alone, by four new indexes, where they passed over
  every row the owner had written.
- Both read their rows once, whatever the chain publishes meanwhile: they keep a copy of the served state from before
  their rows, so a block published or rolled back while they read those no longer starts them again, and the answer is of
  the view its `meta` names, as before (1.3). On a chain of several blocks a second this ends their `503 busy`. An answer
  holds its copy, about 1 KB an order of the state, while it is made.
- The migration `0010_owner_settles.sql`, of kind `additive`, builds the indexes as the first process of the release
  starts. The writer's commits wait for it meanwhile: about 1 s for 2.7 million rows of `order_events` already in the
  database's memory, and longer for rows it has to read from its disks.
- The same reducer (version 7), so an existing database is kept and the release is rolling (`docs/SYNC.md` 7.7).

## v0.19.1

- Documents and comments alone: no code changes, the same reducer (version 7) and no migration, so an existing database
  of v0.19.0 is kept and the release is rolling (`docs/SYNC.md` 7.7).
- The fork test says which router it can run against, an earlier build with `swapRoute` (`docs/VERIFICATION.md` 6).

## v0.19.0

- Reducer version 7 (`olobook-core` from `v1-sdk` v0.10.0), so an existing database, one of v0.18.0 too, is built again
  from the chains (`docs/SYNC.md` 7.7). No migration.
- A flip that moves its pair into a newer version of the market counts also when the clone itself cancelled the leg it
  grows earlier in the same transaction: it has its row in the owner's History and in the fill feed with `flips=true`,
  and the flips and round trips of the pair, its strategy and its Hosting count it (`docs/EVENTS.md` 5.6). The leg grew
  by all of its amount then, `grownBy`: the amount says whether the move found the cancelled order in the leg. Nothing
  else that the reducer makes of the logs changes.

## v0.18.0

- Reducer version 6, and the migration `0009_sources.sql`, of kind `rebuild`: an existing database is built again from
  the chains (`docs/SYNC.md` 7.7).
- A deployment reads several routers, BrokerFactories and FlipStrategyFactories at once, old and new, and a clone can
  have several strategies. The keys `routers`, `broker_factories` and `flip_strategy_factories`, lists whose last entry
  is the current one, replace the tables `router`, `broker_factory` and `flip_strategy_factory`, and no contract but the
  book has a start block any more (`docs/CONFIG.md` 3.4, 5).
- A contract is added by configuration alone, with no replay, when it is listed before it is deployed. An address that
  has code already is refused, which the log says and the new gauge `olobook_sources_missing` counts, and the chain runs
  on without it (`docs/CONFIG.md` 5.1, `docs/SYNC.md` 7.9). The pause reason `config_changed` is gone.
- `sources` of `GET /v1/info` is what the state lists: `routers`, `brokerFactories` and `flipFactories` beside the
  current `router`, `brokerFactory` and `flipFactory`, which are addresses as before. A block's message on the stream
  has a new field, `sources`, the lists in a block that changes them and null in any other: a client that applies blocks
  sets them before the block's logs (`docs/API.md` 2.1, 4.3).
- A clone of an owner's brokers has `strategies`, a list, where it had `strategy`, and it and each strategy have the
  `factory` that made them (6.5). A Hosting has `strategies`, each with its policy, flips and round trips, where it had
  `strategy` and `policy` (6.6). An owner's pairs go by clone, strategy address and pair id (6.7).
- The `pair` of an order is the pair it was placed for, in a deployment imported from a snapshot too (3.1). Which orders
  a pair's log binds is told by the clone's book logs directly before it (`docs/EVENTS.md` 5.6).
- A trade through a router that logs an event for it, `TradedOnBook` or `Traded`, is one row of its sender's History,
  whoever sent the transaction. A swap gains `channel`, `executor`, the contract that a trade called for its part over
  other venues with what it answered, and `kept`, what of the output stayed with the router. The takes of a router
  without such an event are one swap a transaction, as before (`docs/API.md` 6.3, `docs/ALGORITHMS.md` 10.1).
- `flowsKnown` of a take says what the logs tell alone, whatever the reconciliation found since (3.4). A History
  filtered by a pair of tokens has the swaps of those two tokens that took nothing from the book, too (6.3).
- With `live.logs_bloom`, a block's logs are asked for only when its bloom may hold a contract that is read and an event
  of that contract's kind (`docs/SYNC.md` 10.4).
- `sources` of a snapshot's manifest names the book alone, and an import compares nothing else of it with the
  configuration: the other contracts are in the snapshot's state (`docs/STATE.md` 8.3, 8.5).
- A first start without a snapshot fails when the configuration's current router, BrokerFactory or FlipStrategyFactory
  does not answer as one (`docs/SYNC.md` 7.1).
- The provider probe has a new check, code by hash, which adding a contract rests on (`docs/VERIFICATION.md` 7).

## v0.17.0

- The live mode takes a block's header from the providers' `newHeads` notifications, `rpc_threshold` of them alike and
  each proven by its hash, and reads it over HTTP only without them. A block then costs no request but its logs, and
  none when `live.logs_bloom` rules those out (`docs/SYNC.md` 10.4).
- `live.push_headers`, on by default, replaces `live.push_empty_blocks`, whose name is still read and which needed
  `live.logs_bloom`. Set it to `false` for a chain whose providers notify blocks that the chain may not keep, such as
  preconfirmations (`docs/CONFIG.md` 3.4). `olobook_push_inconsistencies_total` is gone.
- With `finality` a depth, the finalized block of the live mode is the one that far below the cursor, taken without a
  request; with a tag it is read as before (`docs/SYNC.md` 3.4).
- A provider that nothing else asks is asked for its latest block once a minute, so that an HTTP side that is down is
  seen before a block needs it. In the live mode a latest block is held against other blocks and no longer against the
  clock, so a chain that gives no block for a while has no provider quarantined (3.2, 10.3).
- Until a WebSocket has named a head, the head is read over HTTP every `fetch.poll_ms` (10.3).
- After a reorg, providers that name different blocks at the head for a moment pause the deployment only once
  `max_disagreement_secs` have passed, and a read ends as soon as the answers still to come can change nothing (3.3,
  3.6).
- The provider probe has three new checks, an unknown hash, pushed headers and logs at a push: whether a provider can
  serve the live mode so (`docs/VERIFICATION.md` 7).
- The same reducer (version 5) and no migration, so an existing database is kept and the release is rolling
  (`docs/SYNC.md` 7.7).

## v0.16.1

- The balances read before a commit of the live mode have the hedged asks of the per-block fetch: once a provider has
  held its answer for `live.fetch_hedge_ms`, 1,000 by default, or says that it lacks the block, another provider that
  has named the block is asked too, so that one slow provider does not hold the block. A balance still needs
  `rpc_threshold` providers that agree, and catch-up reads as before (`docs/SYNC.md` 5.1, 10.4; `docs/CONFIG.md` 3.4).
- `olobook_fetch_hedges_total` counts these asks beside the fetch's: a block can count more than once, and one taken
  from a pushed header can count (`docs/SYNC.md` 9). An alert on its share of the fetched blocks may need another
  threshold.
- The same reducer (version 5) and no migration, so an existing database is kept and the release is rolling
  (`docs/SYNC.md` 7.7).

## v0.16.0

- A Fill no longer has `legPair`: read `pair`, which has had the same value since v0.15.0 (`docs/API.md` 3.3).
- A process asked to stop (`SIGTERM`, `SIGINT`) goes on as before for `service.stop_delay_ms`, a new key, 20,000 by
  default, before it stops: a load balancer or a service proxy goes on sending it requests for a while after the signal,
  and they are answered. Meanwhile it claims no planned handover, so that when several processes are stopped one after
  another, the writer hands over to one that stays. A second signal stops it at once, as before, and 0 stops it at the
  signal, as every release before did (`docs/SYNC.md` 7.6, 7.8; `docs/CONFIG.md` 3.1).
- A stop thus takes up to `stop_delay_ms` + `handover_wait_ms` and a few seconds, about 30 s with the defaults: set the
  stop timeout of whatever runs the process far above it.
- The log says when a process was asked to stop, `leaving`; `shutting down` now comes once the delay has passed
  (`docs/SYNC.md` 9).
- The same reducer (version 5) and no migration, so an existing database is kept and the release is rolling
  (`docs/SYNC.md` 7.7).

## v0.15.0

- Every row that concerns an order names its Flip to Make pair, whether the order or the pair is live or not: `pair` on
  every Order, closed ones included (`docs/API.md` 3.1), on every Fill (3.3), and on the `fill`, `claim` and `cancel`
  rows of an owner's History (6.3). It is the pair the order was created for (`docs/EVENTS.md` 5.6, "An order's pair").
  So an order its cancelled pair left behind is still of that pair, and an order the clone placed itself where a pair's
  empty leg would rest is of none.
- A Fill's `legPair` has the value of its `pair` and is removed in the next release: read `pair` (3.3).
- `olobook-core` from `v1-sdk` v0.8.0, the same reducer (version 5). No migration changes, so an existing database is
  kept and the release is rolling (`docs/SYNC.md` 7.7).

## v0.14.0

- `olobook-core` from `v1-sdk` v0.7.0, the same reducer (version 5). No migration changes, so an existing database is
  kept and the release is rolling (`docs/SYNC.md` 7.7).
- `docs/API.md` 1.8: `v1` is not final. A release may change or remove what a client sees, and says so here.
- The API no longer has four fields that repeated another or never varied: `rollback` of `/events`, which was always
  null (4.2); `ordinal` of a fill and of a take, whose `block`, `logIndex` and `subIndex` say the same (3.3, 3.4);
  `asOfBlock` of an owner's balances, which was `meta.syncedBlock` (6.1); and `inflow` of a delegate, which no Broker in
  use sets (6.5). `v1-sdk` before v0.7.0 requires `rollback`: move a reader built on it to v0.7.0 first.
- `GET /v1/{chain}/accounts/{owner}/rebates` computes the 24-hour APR over `L`: the mean of 24 whole hours and now, as
  before, but never less than the value of the orders that earned the rebates, so an order that rested only between
  whole hours counts for what it was worth when it was filled (`docs/ALGORITHMS.md` 9.1). `avgLiquidity24h` is `L`, and
  a pair's is not the sum of its markets' (`docs/API.md` 6.4). No field changes its name or type.
- A batch waits at most 1 s for the metadata of its tokens, all of them together. A token not read by then is served
  with what is known, null for the rest, and `metadataBlock` null; it is read again beside the pipeline, up to 16 times
  over about 5 h, and a later block's `tokens` holds it with what was read. A client sets every token of a block's
  `tokens`, registered in the block or before it (`docs/SYNC.md` 5.3, `docs/API.md` 4.3). Of the response to a token's
  call, 16 KiB are read; a longer one counts as null. The gauge `olobook_tokens_pending` counts the tokens not read yet,
  and a token's calls count for no provider's health (`docs/SYNC.md` 3.2, 9).
- A page of `/events` ends before the block that would take it past 16 MiB, its `next` given. A client of the stream
  takes messages of up to 128 MiB, and reloads the snapshot for one it cannot read, or after a second close with 1009
  at the same block (`docs/API.md` 4.2, 4.3).
- A block whose logs a provider refuses as too big for one answer is read from its transactions' receipts. When fewer
  than `rpc_threshold` providers can give them, the deployment pauses with the reason `block_too_big`, which an
  `unpause` lifts (`docs/SYNC.md` 2.3, 3.6, 6.4).
- Every read goes out in batches of at most 100 calls, the live mode's receipts included (`docs/SYNC.md` 2.5).
- The provider probe has three new checks, `metadata gas`, `execution failures` and `metadata time`: how a provider
  answers a token's metadata call (`docs/VERIFICATION.md` 7).
- `/v1/health` has a new pause reason, `commit_refused` (`docs/SYNC.md` 6.4).
- A token's metadata call names 30,000,000 gas (`docs/SYNC.md` 5.3).
- `rpc_ws` is an array of strings, one entry per provider (`docs/CONFIG.md` 3.4). A single string is refused at the
  start.
- A follower refuses a stream's heartbeat without a `status`, which every release sends (`docs/SYNC.md` 7.5).

## v0.13.0

- `olobook-core` from `v1-sdk` v0.6.0, the same reducer (version 5). One additive migration, `0008_flips_feed.sql`, an
  index on `flips` built at the first start, so an existing database is kept and the release is rolling
  (`docs/SYNC.md` 7.7).
- `GET /v1/{chain}/fills` takes `flips=true`: the global fill feed then lists the flips of Flip to Make pairs with the
  fills, in log order, under one cursor and one `limit`, each kind in its own array (`docs/API.md` 1.6, 3.5, 5.2).
  Its cursors are a list of their own: a cursor of the feed without `flips=true` is refused (`400 bad_cursor`), so a
  reader that adds it starts again from `fromBlock`. Without it `flips` is null, and the feed's cursors are as before.
- A fill gains `legPair`, the Flip to Make pair whose leg last rested at its order's position, or null (3.3).
- The log lines of a verification and of an import carry `chain`, the chain's id (`docs/SYNC.md` 9).

## v0.12.0

- `olobook-core` from `v1-sdk` v0.6.0, the same reducer (version 5). No migration changes, so an existing database is
  kept and the release is rolling (`docs/SYNC.md` 7.7).
- The published snapshot pointer (`latest.json`) is written only by the stack it names: an export replaces a pointer
  only while it names its own stack's manifest, or, with `publish` set, while there is none, and never another stack's,
  whatever its block. `publish` now only says whether a stack creates the pointer of a deployment that has none
  (`docs/CONFIG.md` 3.3, `docs/STATE.md` 8.2). The new `publish-stack` subcommand hands each deployment's pointer to
  its own stack at a rebuild's switch, as a one-off task, and prints one JSON line per deployment (`docs/SYNC.md` 7.7
  step 4); the switch no longer redeploys either stack to move `publish`. The image carries the label
  `olobook.switch_fence="1"`, and a rebuild is prepared only once every running image of the instance has it.
- A follower follows the writer's status: its view takes each heartbeat's status and starts from the status the writer
  last wrote, so its heartbeats and reads show the writer's pause and its lift. A writer that starts a deployment under
  an `rpc_unavailable` pause serves it paused until a round lifts the pause (`docs/SYNC.md` 6.4, 7.5).
- `GET /v1/info` reads each deployment's `progress` and `command` from the database, so a follower reports what its
  writer does. `progress.targetBlock` is null while the process does not hold the deployment (`docs/API.md` 2.1).
- An events page and a snapshot each come from the one view their response names: a page whose window has been replaced
  by a rollback since the view was read starts again from the published view, and 20 attempts end in `503 busy`; a
  snapshot's carries are read in the transaction that found the database at the view (`docs/API.md` 4.1, 4.2).
- A resync whose stop step fails before its `COMMIT` starts the deployment again before the command ends failed. A
  `COMMIT` of unknown outcome in its stop or start step, or a fencing failure, ends the writer role with exit code 3,
  and the writer that takes over continues the command. A waiting resync ends at the executor's poll, at most about a
  second after the deployment's own commit (`docs/SYNC.md` 7.4).
- When the chain has undone a reorg by the time the writer looks for its fork point, nothing rolls back and nothing is
  written; the next round starts after `fetch.poll_ms`. From the tenth such round in a row the writer logs a warning
  that its providers keep switching between two branches (`docs/SYNC.md` 4.3).

## v0.11.0+1

- `olobook-core` from `v1-sdk` v0.5.1, the same reducer (version 5). The README says how the releases are tagged, and
  this changelog is new. Nothing else changes for an operator.

## v0.11.0

- Reducer version 5 (`olobook-core` from `v1-sdk` v0.5.0): the hourly values an owner's APR is computed from count the
  JIT orders of its flip-pending Flip to Make legs, at the other leg's tick (`docs/ALGORITHMS.md` 7.3, 9.2).

## v0.10.0+2

- `olobook-core` from `v1-sdk` v0.4.0, the same reducer (version 4). Nothing else changes for an operator.

## v0.10.0+1

- `olobook-core` from `v1-sdk` v0.3.1, the same reducer (version 4). Nothing else changes for an operator.

## v0.10.0

- Reducer version 4 (`olobook-core` from `v1-sdk` v0.3.0): a Flip to Make pair's life, its hosting, updates, moves and
  cancel, is kept (`flip_pair_events`, `docs/EVENTS.md` 5.6).
- `GET /v1/{chain}/accounts/{owner}/pairs` (`docs/API.md` 6.7): the owner's live Flip to Make pairs.
- An order gains `closed` and `pair` (3.1); an owner's balances gain `accounts` (6.1); its history gains the kinds
  `flip`, `batch_settle`, `pair_hosted`, `pair_updated`, `pair_moved` and `pair_cancelled` (6.3); its rebates gain
  `lifetime` (6.4).
- Two additive migrations: `0006_deployments_imported_block.sql` and `0007_flip_pair_events.sql`.

## v0.9.0+1

- `olobook-core` from `v1-sdk` v0.2.1, the same reducer (version 3). Nothing else changes for an operator.

## v0.9.0

- The first public release: reducer version 3, `olobook-core` from `v1-sdk` v0.2.0.
