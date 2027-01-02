# Architecture

OloBook keeps no order book on chain: it escrows, fills the orders a taker names and pays makers when they settle, and
logs every change. Everything a trader sees (the book, trades, balances owed, rebates, prices) is rebuilt off chain
from those logs. This document describes the system that does that rebuilding and serves it, in place of a
subgraph, and how integrators reach it.

## Goals and non-goals

Goals:

- **One implementation of the state machine** (OLO_INDEXING section 5) and of every derived number, shared by the
  indexer, every SDK and the backend, so all of them agree to the wei.
- **Performance first**: the head of the chain visible through the API with the least delay the RPC allows, the book
  served from memory, Postgres written the fastest way it can be.
- **Self-hostable indexing**: anyone can run the indexing service for their own chains with a commercial RPC endpoint
  and Postgres, without an archive node.
- **The SDK is the single exit** for integrators. It either talks to a self-hosted indexing service or to OloBook's
  backend, and wraps everything that is hard to get right (packed parameters, version tags, take lists, router hops,
  approvals, verification before signing).

Non-goals:

- The backend never submits transactions. Users sign and broadcast every on-chain action themselves.
- No subgraph, neither as an input nor as an output API.
- No wallet balances, native balances, allowances, gas prices or transaction simulation inside the indexing service
  (the backend and the SDK read those from the chain).
- The app's frontend is out of scope.

## System overview

```mermaid
flowchart TB
    chain["Chains: OloBook, OloRouters, BrokerFactories + clones,<br/>FlipStrategyFactories + strategies"]
    rpc["Commercial RPC<br/>(HTTP for logs and reads; WS for new heads)"]
    chain --- rpc

    subgraph IS["v1-indexing-service (one deployment runs N chains)"]
        sync["Sync engine<br/>(per chain: ranges, finality, reorgs)"]
        core1["olobook-core<br/>(decode, reducer, derived algorithms)"]
        pg[("PostgreSQL<br/>state + monthly partitioned history")]
        api["API: info, snapshot, event stream, history, account reads"]
        sync --> core1 --> pg --> api
        core1 --> api
    end
    rpc -->|"live sync, or a full replay from the deployment block with no snapshot"| sync
    s3[("S3: daily snapshots")]
    core1 -- export --> s3
    s3 -->|"optional: cold start from the latest snapshot"| sync

    subgraph SDK["v1-sdk: olobook-core + olobook-sdk"]
        thick["IndexerSource (thick):<br/>local book from snapshot + events"]
        thin["BackendSource (thin):<br/>typed client of the backend API"]
    end
    api --> thick

    subgraph BE["OloBook's backend (one for all chains)"]
        besdk["olobook-sdk in IndexerSource mode, per chain"]
        beapi["API: market data, account reads,<br/>transactions built for users to sign"]
        besdk --> beapi
    end
    api --> besdk
    beapi --> thin

    user["Integrators and apps<br/>(sign and broadcast themselves)"]
    thick --> user
    thin --> user
    beapi -.->|"direct use without the SDK"| user
```

## Repositories

| Repo | Owns | Depends on |
| --- | --- | --- |
| `v1-sdk` | The Rust workspace: `olobook-core` (pure computation) and `olobook-sdk` (the Rust SDK); conformance data held to an independent reference reducer (not published) and to the chain; the backend's specification (`docs/spec/`: TRANSACTIONS.md, BACKEND_API.md) | the contracts' ABIs |
| `v1-indexing-service` | The indexing service: sync engine, persistence, snapshot export, API. These design docs | `olobook-core` (git dependency pinned to a commit) |
| `v1-periphery` | Router, Broker, FlipStrategy, deploy scripts, the devnet, OLO_INDEXING.md and the Solidity reference indexer | `v1-core` |
| `v1-core` | The book: OloBook and its extension OloBookExt | — |

## The Rust workspace in v1-sdk

```text
v1-sdk/
  Cargo.toml            the workspace
  crates/
    olobook-core/       pure computation, no I/O
    olobook-sdk/        core + data-source clients + RPC + signing + the user API
  testdata/             conformance data every implementation runs: vectors, event replays, per-block state hashes
```

`olobook-core` has four layers; nothing in it touches the network, a database or a wallet:

| Layer | Contents | Used by |
| --- | --- | --- |
| Protocol | ABIs, packed parameter words, event decoding, the price grid and its rounding (`quoteUp`, `quoteDown`, `feeDown`, `toUnits`), take lists, multicall streams, calldata decoding and verification | everyone |
| State | The reducer (OLO_INDEXING 5.2): every state effect of EVENTS.md 4 to 8 (book and periphery events, the transaction epilogue, the block prologue), with the history rows they write (SCHEMA.md 4, all but `account_mismatches`) as typed records; crossing classes, queue ordinals, the undo journal, the canonical encoding, the snapshot format, state hashes. `state::formulas`: the pieces of ALGORITHMS.md the reducer applies itself (2's mid, 6.1's split, 7.3's flip-pending rule, 8.2's Saved vs taking reference, 9.2's hourly values, 11.2's Hosting valuation) | the indexing service, thick SDKs |
| Engine | The order book, quotes and take simulation, route search, maker ladders and limit orders | thick SDKs, the backend |
| Derived | The algorithms of ALGORITHMS.md: mid price, USD price, price lines, rebates, Saved vs taking, Hosting value and PnL, APR, internal balance. It reuses `state::formulas` and never re-implements them (the state layer cannot depend on this one) | the indexing service, SDKs, the backend |

`olobook-sdk` adds the I/O: an `IndexerSource` and a `BackendSource`, an RPC client for simulation and sending, signer
integration, local verification before signing, and the user-facing types (`Maker`, `Taker`, `Router`, order book
subscriptions). The indexing service depends on `olobook-core` only; it never needs a client of itself.

The protocol and state layers are held to an independent reference reducer, which is not published, by replaying the
same event streams and comparing state hashes block by block (the SDK's conformance tests).

## The indexing service

```mermaid
flowchart LR
    subgraph perchain["One pipeline per chain (isolated: one chain's failure never stalls another)"]
        fetch["Fetch<br/>getLogs over adaptive ranges;<br/>Transfer logs from/to the book;<br/>tx senders that no log names;<br/>block timestamps"]
        apply["Apply<br/>olobook-core in memory: every state effect<br/>(prologue, logs, epilogues) and the rows it writes;<br/>journal for the unfinalized tail"]
        write["Persist<br/>one transaction per batch:<br/>history, state, balances, undo records, cursor"]
        fetch --> apply --> write
    end
    write --> notify["Publish to API subscribers<br/>(events, reorg, finality)"]
    apply --> balances["Book balances:<br/>multicall balanceOf at the head<br/>for accounts the events touched"]
    balances --> write
```

- **Multi-chain**: one service instance runs the chains its config lists. Each chain has its own pipeline, cursor, RPC
  connections and journal; data is keyed by a deployment key for `(chainId, book)`.
- **One writer, any number of followers**: the process holding the instance's Postgres advisory lock is the writer: it
  fetches, applies and commits, and runs the operators' commands between batches, so an operation never stops the
  instance and one for a chain leaves the others running (SYNC.md 7.4). Every other process is a follower: it loads the
  writer's snapshot, applies the writer's event stream with the same code (no RPC, no writes) and serves the same API;
  when the writer goes away, a follower takes the lock and continues from its own state. A process stopped by `SIGTERM`
  first goes on as before for a few seconds, while whatever routes requests to it stops doing so (SYNC.md 7.6). A writer
  so stopped (a rolling deploy, a restart) then hands over: one follower opens its RPC connections and reads the next
  blocks while the writer goes on writing, then takes the lock between two blocks and goes on in the live mode, so
  clients see no pause (SYNC.md 7.8). Every commit is fenced by the cursor's epoch, so a writer that lost the lock can
  never commit (SYNC.md 1, 7).
- **Finality and reorgs**: blocks up to the finalized one (the RPC's `finalized` tag, else a configured depth) are
  final; the tail after it is applied through the reducer's journal, published with its block hashes, and rolled back
  when a hash changes (subscribers get a rollback message first). The database's undo records are written with each
  unfinalized block, so a rollback works after a restart too.
- **Live mode** (SYNC.md 10): once at the head, each block is taken on its own as soon as the head reaches it, its
  header from the providers' pushes and its logs over HTTP, and committed and published on its own. One task per
  deployment remains the only writer: the other parts send it instructions that name the hashes they rest on.
- **Crash safety**: a stop at any instruction (a crash, a `SIGKILL`, a database failover) leaves the database at the
  last committed batch and nothing published beyond it; the state tables committed with the cursor are the restart
  point, so a restart loads them and syncs on from the cursor (STATE.md 7, SYNC.md 6).
- **Cold start**, two ways the deployer chooses between: from the latest compatible daily snapshot in S3 (verified,
  then synced on from its block), or a full replay from the book's deployment block with no snapshot at all, against an
  RPC that keeps the full block and receipt history (an archive node qualifies; a full node that has not pruned its
  history is enough). The replay needs no historical state: the book's settings at its birth come from its
  constructor's events, and balances are read at the head only.
- **Verification**: after catching up and periodically, the state is compared with the chain at the confirmed block
  `fc` (SYNC.md 4.1), below which no rollback goes (`configOf`, `orderWord`, `batchOf`, fee pots, settings); a
  difference pauses the chain for an operator (STATE.md 9.2). Every block also carries two state hashes, which
  followers and thick SDKs check (STATE.md 9.1).
- **Export**: daily, the state at the first finalized block at or after 00:00 UTC goes to S3, with a manifest signed by
  a KMS key (STATE.md 8).
- **What it serves**: only what a client cannot compute itself: the state to start from (a snapshot), the events to
  follow it, and what depends on history (trades, fills, a user's orders, History, rebates, Saved vs taking, Hosting,
  APR, book balances). The book, levels, prices and 24h numbers are computed by the backend and thick SDKs from the
  snapshot and the stream, with the same core code (API.md).

### Code layout

```text
v1-indexing-service/
  Cargo.toml                  one crate: the `olobook-indexer` binary and a library of the same modules, which the
                              integration tests drive
  migrations/                 SQL migrations (SCHEMA.md), run by sqlx at start: 0002_tail_blocks_input_digest.sql,
                              additive (SCHEMA.md 2.3); 0003_handovers.sql, additive (SCHEMA.md 2.6);
                              0004_drop_tail_blocks_input_digest.sql, contract, drops 0002's column (SCHEMA.md 2.3);
                              0005_retire_chain.sql, additive, allows `retire-chain` in `commands` (SCHEMA.md 2.5);
                              0006_deployments_imported_block.sql, additive, `deployments.imported_block` (SCHEMA.md
                              2.1); 0007_flip_pair_events.sql, additive, the `flip_pair_events` table (SCHEMA.md 4.9);
                              0008_flips_feed.sql, additive, the index `flips_feed` (SCHEMA.md 4.4);
                              0009_sources.sql, rebuild, the table `sources`, the factories of clones and strategies
                              and an order's pair (SCHEMA.md 2.1, 3.5, 3.9, 3.11); 0010_owner_settles.sql, additive,
                              the indexes of an owner's settles and paid orders (SCHEMA.md 3.5, 3.6, 4.3)
  .sqlx/                      the offline data of the compile-time checked queries
  src/
    main.rs                   CLI: `run` (default); `unpause`, `resync-chain`, `drop-history-month`, `export-snapshot`,
                              `retire-chain` (each queues a command and waits for its result, SYNC.md 7.4);
                              `command-status`, `cancel`; `verify`; `health` (API.md 2.2); `publish-stack`, the
                              published pointers handed to this stack (SYNC.md 7.7 step 4)
    config/                   CONFIG.md: the source (`--config` or `OLOBOOK_CONFIG`), `${VAR}` (env.rs), the keys
                              (keys.rs), validation (validate.rs)
    clock.rs, shutdown.rs     the wall clock as a test seam (never in the state, STATE.md 1); stopping (SYNC.md 7.6,
                              7.8): a process's signals, its delay while it is leaving, then a planned stop, before
                              which a writer hands over, or one at once
    test_support.rs           the test seams' doubles (CONTRIBUTING.md R31): a clock a test sets
    backoff.rs                the retry backoff (SYNC.md 2.5)
    fault.rs                  the test-only `fault-injection` hooks (ACCEPTANCE.md 1)
    rpc/
      transport.rs            one endpoint over HTTP: a body out, a body back, the HTTP status and text kept
      provider.rs             one JSON-RPC provider: requests and batches, a batch's per-call errors and the fallback
                              to single requests while a refusal's wait runs, counted, a block not found asked again
                              (SYNC.md 2.5); provider_batched.rs, many calls in batches of at most 100, each call
                              settled on its own (2.5, 3.3)
      classify.rs             error classes and retries (SYNC.md 2.5)
      calls.rs                typed reads: logs, headers, senders, `eth_call` pinned by hash (SYNC.md 2.3, 3.3)
      normalize.rs            the bytes answers are compared by (SYNC.md 3.5)
      agree.rs                rounds, votes, health and quarantine (by time), the head and the finalized block (SYNC.md
                              3); agree_live.rs, the live mode's reads: the head poll (10.3), `Fz` by a tag and a
                              finalized block that lags (3.2, 3.4), a provider nothing else asks (3.2);
                              agree_hedged.rs, a read of the per-block fetch or of a live commit's balances with
                              hedged asks (10.4); agree_each.rs, the reads of a tail
                              part's step asked together, each agreed on its own (3.3); agree_vote.rs, an outvoted
                              answer: its provider's quarantine on a read that touches a finalized block, else a failed
                              answer (3.3 step 5)
      multicall.rs            Multicall3's `aggregate3`, encoded and decoded (SYNC.md 5.1)
      watched.rs              a task's report as each request it sends a provider ends (API.md 2.2)
      seal.rs                 a pushed header proven by its hash (SYNC.md 10.4)
      ws.rs                   one provider's WebSocket connection: its chain id, silence and reconnects, `newHeads`
                              parsed, and subscriptions by their parameters, which the head trigger uses for heads
                              (SYNC.md 10.3, 3.2)
    fetch/
      plan.rs                 which contracts' logs a block needs, by kind, for the requests Q1 to Q4 (EVENTS.md 2,
                              SYNC.md 2.3), a block read on its own and its bloom's gate (10.4)
      sizer.rs                the range sizer (SYNC.md 2.2)
      reads.rs                a range's agreed reads: logs, headers, senders (SYNC.md 2.3, 3.3)
      whole.rs                a block read by all its receipts, for a provider that refuses its logs as too big
                              (SYNC.md 2.3)
      range.rs, tail.rs       one range's final part and tail part (SYNC.md 2.3), read in order (`Reader::range`),
                              and the creations a read adds (EVENTS.md 2.1); range_tests.rs, the senders
                              read for a router's take only (EVENTS.md 7.1) and which strategies a read adds;
                              tail_tests.rs, the tail's steps, their round trips and agreement
      discovery.rs            the clones and strategies Q2 reads, and the discovery watermark (SYNC.md 2.1)
      ahead.rs                a final part read ahead: its Q1 first, its creations and its Q2 at the watermark (SYNC.md
                              2.1); ahead_tests.rs, the creations each read path takes (EVENTS.md 2.1)
      once.rs                 the one-time reads of a first start (SYNC.md 2.4)
    pipeline/
      run.rs                  one deployment's task: rounds, waits, retries, the pauses of SYNC.md 3.6, its end; which
                              mode runs, the rounds handing over to the live mode's loop and taking over from it
                              (SYNC.md 10.1)
      live.rs                 the live mode's loop (instructions, the known head, the `Fz` timer, commands, shutdown)
                              and its handovers to catch-up mode (SYNC.md 10.1, 10.2); live/handling.rs, the
                              instructions and the fetches' ends acted on (10.2, 10.5, 4.3 step 5)
      instructions.rs         the instructions, their bounded queue and staleness checks, and the block input (SYNC.md
                              10.2)
      blocks.rs               live commits, ready blocks applied, read, committed and published as one batch (SYNC.md
                              10.6); `fc` moved alone between blocks (SYNC.md 3.4, 4.1)
      round.rs                one round: head, finalized block, the cursor's check, one batch (SYNC.md 2.1, 3.3, 4.2)
      backfill.rs             backfill up to `Fz` with `fetch.concurrency` ranges read ahead (SYNC.md 2.1)
      batch.rs                one batch: its final and tail parts read, applied, committed with its tail rows
      chain_reads.rs          the reads before a commit: balances and the reconciliation, token metadata (SYNC.md 5)
      publish.rs              a committed batch's messages and view (SYNC.md 6.3)
      reorg.rs                the fork point and the rollback (SYNC.md 4.3, 4.4)
      balances.rs             which pairs a batch reads, and their book balances (SYNC.md 5.1), with hedged asks in the
                              live mode (10.4)
      metadata.rs             token metadata (SYNC.md 5.3): its fields, their agreement, and a batch's within its bound
      pending.rs              the tokens whose metadata is not read yet, tried again beside the pipeline (SYNC.md 5.3)
      reconcile.rs            account reconciliation (SYNC.md 5.4): the check and its rows; the flows it checks are
                              olobook-core's
      pause.rs                the pause reasons (SYNC.md 6.4)
      control.rs              what reaches a deployment's task between two batches: the executor's requests, the
                              daily export's hook (SYNC.md 7.4; STATE.md 8.2)
      first_start.rs          a deployment's first start (SYNC.md 7.1)
      sources.rs              what the configuration makes of the routers and factories that the state lists, settled
                              at the pipeline's start (SYNC.md 7.9); sources/ask.rs, the one batch it asks the chain
    apply.rs                  drives olobook-core over a batch's applied blocks (SYNC.md 6.1): sources (7.9), logs,
                              senders and token metadata in; undo records, typed rows, touched pairs (already set in
                              the state, SYNC.md 5.1) and hashes out. No rule of EVENTS.md 4 to 8 is here
    live/                     the live mode's parts beside the deployment's task (SYNC.md 10)
      heads.rs                the head trigger: every provider's heads, the known head, gaps, hints, the head poll
                              (SYNC.md 10.3)
      block_fetch.rs          the per-block fetch (SYNC.md 10.4): a block's header, pushed or read over HTTP, then its
                              logs by its hash, one provider's answer and the agreed one, with hedged asks
      block_whole.rs          its answer from a provider that refuses the block's logs as too big (SYNC.md 10.4)
      bloom.rs                the logs bloom's gate per chain, its test by address and event, and its two checks
                              (SYNC.md 10.4)
      push.rs                 the providers' pushes that stand, a block's header from them, and the wait for them
                              (SYNC.md 10.4)
      quiet.rs                the minute's read of the providers nothing else asks (SYNC.md 3.2)
      rollbacks.rs            the rollback handler: triggers, the fork point from batched headers (SYNC.md 10.5)
      finality.rs             `Fz` on the live timer and `fc`, at a block's commit or alone (SYNC.md 3.4, 4.1); an `Fz`
                              on another hash handed to the rollback handler
    store/
      mod.rs                  the pool, and a task's own connection for its commits, the `Held` (SYNC.md 6.2)
      columns.rs, copy.rs     column values and the binary `COPY` format (SCHEMA.md 1.1, 6)
      cursor.rs               the cursor: the fencing compare-and-set, the epoch's raise, pauses (SCHEMA.md 2.2, 6)
      writer.rs               the `instance_writer` row and its heartbeat (SCHEMA.md 2.4)
      handovers.rs            the `handovers` row: the announcement, the claim, the readiness (SCHEMA.md 2.6)
      commands.rs             the `commands` table: insert, claim, fenced progress and end, release (SCHEMA.md 2.5)
      undo.rs                 `tail_blocks.undo`: the core's record, zstd-compressed (SCHEMA.md 2.3)
      carries.rs              a snapshot's carries at its block (STATE.md 8.6)
      deployments.rs          the `deployments` row and its first cursor (SCHEMA.md 2.1)
      migrate.rs              migrations, their kinds and the rebuild guard (SCHEMA.md; SYNC.md 7.7)
      write.rs                the batch transaction (SCHEMA.md 6), the `tail_blocks` delete only when `fc` moves
      rollback.rs             the rollback transaction (SCHEMA.md 6), with its time bound
      rows/                   the core's rows as SQL: state rows by table, history rows by `COPY`; the reads of the API's
                              lists, a module a list (read_swaps.rs: an owner's swaps with their takes)
      load.rs                 loading the state (STATE.md 7)
      partitions.rs           SCHEMA.md 5, and the month cache, cleared by `drop-history-month`
    view/                     the published view, the events window and the stream's messages (API.md 1.3, 4;
                              STATE.md 4.2); served.rs: the served state, advanced by the published messages alone
                              (SYNC.md 6.3, 7.5); wire.rs: the messages parsed back (API.md 4.3)
    snapshot/                 export and import (STATE.md 8): manifest.rs (8.5, its canonical JSON and signature),
                              objects.rs (S3, or a local directory in a `fault-injection` build), signer.rs (KMS, or a
                              local key), import.rs (8.3), export.rs (8.2: the build, the manifest, the pointer,
                              retention)
    follow.rs                 the follower (SYNC.md 7.5, 7.7); follow/stream.rs, one session of its stream from the
                              writer; process.rs: one process, a follower until the lock, then the writer (SYNC.md 7.2)
    leader.rs                 the advisory lock, tried every second or, by a planned handover's successor, waited for
                              queued; the writer's heartbeat (SYNC.md 7.2, 7.8)
    handover/                 the planned handover (SYNC.md 7.8): writer.rs, the announcement, the wait and the stop
                              at a block boundary, then 7.6's order (the streams closed after the last publish);
                              successor.rs, the claim, the preparation of each deployment, the readiness and the
                              deployments it carries over; prepare.rs, one deployment's inputs fetched above the cursor
                              it follows, dropped as the writer's blocks, rollbacks and reloads come; mod.rs, what the
                              takeover carries over, a start's wait for the writer's last messages (follow.rs's), and
                              the planned handovers before a writer, counted once it registers (SYNC.md 9)
    writer.rs                 the writer role: the lock, then one task per deployment; its exits (SYNC.md 1, 7.2, 7.6)
    start.rs                  a writer's start of a deployment: first start, epoch, load, the generation compared at a
                              takeover (SYNC.md 7.3)
    task.rs                   a deployment's task in the writer: its start, rounds, the executor's requests between two
                              batches, the daily export, waiting while paused or stopped (SYNC.md 1, 7.3, 7.4); the
                              head trigger started for each run of its pipeline, the live mode's parts for it, the
                              verification and the export after live commits, the connection it holds for its commits
                              (SYNC.md 6.2, 10); the verification at `fc` (STATE.md 9.2)
    advertise.rs              the address followers reach the writer at (CONFIG.md 3.1)
    commands/
      cli.rs                  a CLI's insert and wait, its exit codes, `command-status`, `cancel` (SYNC.md 7.4)
      executor.rs             the writer's executor: claiming, exclusion, resuming after a takeover (SYNC.md 7.4)
      unpause.rs, export.rs, drop_month.rs, resync.rs, retire.rs
                              one module per command (SYNC.md 7.4); drop_month.rs removes the months it drops from
                              the month cache (SCHEMA.md 5); resync.rs resumes by `progress.step`, and its deletion
                              of a deployment's rows is retire.rs's too
    api/                      axum routes of API.md, one module per section: server.rs (routes, the key, compression,
                              timeouts), state.rs (the deployments served, the role, liveness, the streams'
                              admission and close rounds), params.rs (strict parameters), error.rs (1.5), meta.rs
                              (the consistent read, 1.3, 1.4), cursor.rs and list.rs (1.6), service.rs (2),
                              snapshot.rs (4.1), stream.rs (4.2, 4.3), history.rs
                              (5.1, 5.2), calls.rs (2.3, 5.3), accounts.rs (6.1, 6.5), orders.rs (6.2, 3.1),
                              order_pairs.rs (the pair of each order a row names by its key, EVENTS.md 5.6),
                              account_history.rs (6.3), rebates.rs (6.4; rebates_tests.rs, its held sums),
                              hostings.rs (6.6), pairs.rs (6.7), limit.rs (7: the rate), openapi.rs
                              (`/v1/openapi.json`)
    verify.rs                 the verification against the chain: the writer's pass and the `verify` CLI (STATE.md
                              9.2)
    version.rs                the release the process is, from `OLOBOOK_VERSION` (API.md 2.1; CONFIG.md 1)
    metrics.rs                SYNC.md 9: the Prometheus exporter and every metric's recording; metrics/zero.rs, the
                              series a writer exports at 0 from its start; metrics/labels.rs, the label values its
                              recording sites and zero.rs share
  tests/
    integration/              PostgreSQL and end-to-end tests of the service's own paths; support/heads.rs (scripted
                              `newHeads` per provider); live_reorgs.rs and live_reorgs_random.rs, reorgs over three
                              providers that follow one another, chosen and drawn from a seed (VERIFICATION.md 8)
    fixtures/                 frozen inputs, each with its source (tests/fixtures/README.md)
    attribution/              the differential fuzzing harness (VERIFICATION.md 2), its own test binary: chain.rs
                              (the frozen chain's deployment and markets), generator.rs, generator/draws.rs,
                              generator/routes.rs, generator/trades.rs, generator/hosting.rs and generator/batches.rs
                              (the transactions of a seed, their actions drawn one by one, the swaps through the
                              earlier routers, the trades through the one that logs events, the Flip to Make pairs, Flip
                              operations and `createAt`, the batch calls), generator/calls.rs (take-then-rest, a clone's
                              take and Stream, CALLBACK), generator/biased.rs, generator/hooks.rs, generator/owners.rs
                              and generator/s5.rs (the biased sequences and the scenarios, each a tag), sender.rs (a run's transactions sent in
                              two parts, the chain's time moved past the daily export's between, S5's hop traced before
                              it is sent), truth.rs (who moved each Transfer, the router takes' flows, the strategies'
                              flips and pairs and the contract assumptions, from the chain's call trees), pairs.rs (P7:
                              the chain's `legPairOf` and who placed each order, against the service's bindings after
                              every block and its orders' pairs), book_logs.rs (the
                              book's logs decoded from the receipts, a Transfer's candidates of EVENTS.md 7.4), rows.rs (the service's
                              rows), properties.rs (P1 to P4 against the truth), invariance.rs (P5 and P6: the syncs'
                              tables and full hashes, the flips' rows, and their counts through an import),
                              precision.rs (the unknown shares by tag against baseline.json), corpus.rs (runs kept as the transactions they sent,
                              replayed as written; the scenarios' run made), run.rs (a run, drawn or replayed: the
                              reference process, the import, the splits, the checks), report.rs (its counts, its
                              failures, a failing run's corpus candidate), nightly.rs (a shard of the long run);
                              support/
                              the acceptance and integration modules it shares (#[path]); corpus/ (the scenarios and
                              every failing seed's run), fixtures/ (its frozen anvil chain), baseline.json (the
                              precision baselines)
    acceptance/               the acceptance scenarios and their expected results (ACCEPTANCE.md), built with
                              the test-only `fault-injection` feature: scenario_a.rs to scenario_d.rs (2 to 5, the
                              invariances of 2 included, scenario A's batch sizes and kill points in scenario_a/,
                              a test for each range of them), each run as processes of the binary; scenario_h.rs,
                              scenario_h_more.rs, scenario_h_race.rs, scenario_h_chains.rs and scenario_h_leaving.rs
                              (7), the planned handover; scenario_l.rs (6), L1 and L2; the hedged asks of the per-block
                              fetch: scenario_l_hedge.rs, L9; scenario_m.rs (8), several routers, factories and
                              strategies of a clone, its transactions in scenario_m/script.rs and, through the router
                              that logs events, scenario_m/trades.rs, its runs in scenario_m/runs.rs, their processes in
                              scenario_m/processes.rs and what they are held to in scenario_m/agree.rs and, those
                              trades, scenario_m/traded.rs; trades made to be misread, and within a trade, in
                              scenario_m/hostile.rs; the histories page by page in scenario_m/pages.rs; shared_pos.rs,
                              an order's pair where two pairs name its position;
                              live_random.rs, the random test of the two paths (VERIFICATION.md 8)
      support/                the chain (anvil.rs), the processes (service.rs: config, start, SIGKILL, SIGTERM, a
                              fault armed by a file), the comparisons of ACCEPTANCE.md 1 (dump.rs) and against an
                              expected file (expected.rs), a thick client (client.rs), a proxy that cuts a COMMIT
                              off (proxy.rs), a JSON-RPC proxy that fails, holds, answers late or answers `null` to
                              chosen reads (rpc_proxy.rs), the random runs' OLO transactions (actions.rs) drawn from a
                              seed (generator.rs), a recorder of a process's stream (recorder.rs), its metrics
                              (metrics.rs), a WebSocket fault proxy, one per provider (ws_proxy.rs, ACCEPTANCE.md
                              1), the live runs that L9, scenario H and the random test share (live_run.rs), and what a
                              FlipStrategy says of its pairs (strategy.rs, EVENTS.md 5.6)
      fixtures/               the frozen anvil chain, its transactions and its calibrated logs (ACCEPTANCE.md 1)
      expected/               compute.py and the expected results it writes; oracle/: the chains as the SDK's fetch
                              script read them
  tools/chain/                generate.sh: builds the pinned contracts and generates the acceptance fixtures, once;
                              placed.sh: builds the contracts the tests place with anvil_setCode (Aggregate3.sol,
                              Calls.sol, Told.sol, Meddler.sol), once; router.sh: takes the creation code of the
                              OloRouter that logs events and of FlipRules, and Permit2's code, from a built checkout of
                              the periphery, once
  tools/attribution/          generate.sh: builds the contracts of VERIFICATION.md 1 and the harness's test contracts
                              (its tokens, the Sequencer) and generates the harness's frozen chain, once; never part
                              of `scripts/check.sh`
  tools/fork/                 the fork test (VERIFICATION.md 6): it reaches a mainnet
                              provider, so it is never part of `scripts/check.sh`, which runs it only on a fork of the
                              acceptance chain (tests/acceptance/fork_tool.rs)
  tools/probe/                the provider probe, whenever a chain's providers change (VERIFICATION.md 7): it
                              reaches the providers, so it is never part of `scripts/check.sh`, which tests its
                              checks against local providers (tests/integration/probe_tool.rs,
                              support/probe_provider.rs)
```

`olobook-core` holds every rule that a client also runs: decoding (EVENTS.md 3); the reducer, which applies every
state effect of EVENTS.md 4 to 8 (book and periphery events, the transaction epilogue, the block prologue, order
records) and outputs the history rows of SCHEMA.md 4 as typed records; crossing classes, undo, the canonical encoding,
snapshots and state hashes (STATE.md); and the derived numbers (ALGORITHMS.md). The service drives it and persists
what it outputs: fetching, chain reads, the database, the snapshot store and the API are its own; no rule is. The one
history table the service writes itself is `account_mismatches` (SCHEMA.md 4.8): its rows are the outcome of a check
against balances read from the chain (`reconcile.rs`, SYNC.md 5.4), which no client makes.

## The SDK's two modes

| | IndexerSource (thick) | BackendSource (thin) |
| --- | --- | --- |
| Talks to | A self-hosted indexing service | OloBook's backend |
| Local state | The whole book (v1 has no market subset: API.md 4.1): snapshot, then the event stream applied by the same reducer | None |
| Quotes, routes, calldata | Computed locally by the engine layer | Computed by the backend (which runs the same SDK), returned as unsigned transactions |
| Before signing | Simulation (`eth_call`) | Local verification of the returned calldata, then simulation |
| For | Market makers, bots, anyone who wants autonomy and zero quote latency | Apps and light clients |

Before a backend-built transaction reaches the signer, the thin SDK checks it against the user's own intent, held
locally, field by field: the chain and sender, the target (the configured book, a configured router, or the user's own
Broker clone), the value, the exact entry, every parameter and nested operation, every bound the chain enforces against
the user's hard constraints, the recipient, and any approval or permit. Only then does it simulate and sign
(v1-sdk `docs/spec/TRANSACTIONS.md` 5). A compromised backend can at worst serve a worse but valid price inside the
user's bounds; it cannot make an SDK user sign a transaction outside them.

## The backend

OloBook's backend is one service for every chain and a client of this one, through `olobook-sdk` in IndexerSource
mode. It serves market data and account reads from what this service publishes, and builds transactions that it never
sends: the user signs and broadcasts them. Its API and the rules it builds by are v1-sdk's `docs/spec/BACKEND_API.md`
and `docs/spec/TRANSACTIONS.md`.

## Trust and security

- The chain, read through RPC, is the only source of truth, and no single provider is trusted: a read counts only when
  `rpc_threshold` providers from different companies return the same data; a provider that is stale, lags, is
  outvoted on a finalized block or keeps failing is quarantined, and a disagreement that does not resolve pauses the
  chain instead of writing anything (SYNC.md 3).
- S3 snapshots are accepted only with a valid manifest signature and a block hash that the agreeing providers confirm
  is on the canonical chain, and the state is verified against the chain once caught up.
- Private keys never leave the user. Neither the indexing service nor the backend signs anything for a user.
- The SDK's local verification is mandatory in thin mode (above). Direct API users get the decoded summary and the
  published contract addresses to check against.

## Performance principles

- **The book is served from memory.** The reducer's state, the order book levels and the crossing classes live in
  memory: the backend and thick SDKs serve the book from theirs, the indexing service keeps its own to apply blocks
  and serialize snapshots; Postgres holds persistence and history, never the hot path.
- **The CPU is not the bottleneck; I/O is.** A reference reducer, measured on a synthetic book on one
  core, decodes and applies about 420,000 to 450,000 events a second (2.2 to 2.4 µs an event); a thousand events in a
  block cost about 2.4 ms. The design's latency budget goes to RPC round trips and Postgres commits.
- **Postgres the fastest way**: `COPY` for bulk history, `INSERT ... ON CONFLICT` for changed state rows only, monthly
  range partitions on the four large history tables, only the indexes the API reads, no derivable columns, one
  transaction per batch of blocks.
- **RPC**: logs over adaptive block ranges with several requests in flight, and per-transaction reads only where a rule
  needs them (SYNC.md 2.3, EVENTS.md 7). At the head, no request for a block whose header the providers pushed and whose
  bloom rules its logs out; otherwise, per provider asked, one round trip for a block with no log, two with logs, at
  most three with a creation, each one batch (SYNC.md 10.4).

## Technology

| Concern | Choice |
| --- | --- |
| Language (core, SDK, indexing service, backend) | Rust |
| EVM library | alloy |
| Async runtime and HTTP | tokio, axum |
| Database | PostgreSQL 16 or later only; queries checked at compile time (sqlx), no ORM |
| Object storage | S3, for the snapshots (STATE.md 8) |
| Deployment | A container image (`Dockerfile`), built without test hooks |

## Decisions

| Decision | Choice | Why |
| --- | --- | --- |
| Subgraph | None, neither as an input nor as an output | Two implementations of the state machine; archive-node requirement; no push; AssemblyScript cannot share code |
| Core language | Rust, one implementation every client runs | No SDK re-implements the state machine; Rust embeds in other languages and builds for WASM |
| Where the state effects live | `olobook-core` applies every effect of EVENTS.md 4 to 8, the epilogue and the prologue included, and outputs the history rows as typed records (all but `account_mismatches`, which reconciliation writes; with the flows it checks); the service drives it and persists its output | The writer, a follower and a thick SDK apply the same block messages and must reach the same state hashes; each rule is written once, beside the rows it produces |
| Where the Rust workspace lives | `v1-sdk` | The SDK is the single exit; projects that share a Rust core across languages keep it in one repo |
| SDK modes | Thick (IndexerSource) and thin (BackendSource) | Simple choice for users; the sync engine lives in the indexing service alone |
| Backend | Rust, builds transactions only | Stability: no nonce, gas or relay handling; user funds never pass through it |
| Database | PostgreSQL only, written its fastest way | Performance first; no portability layer |
| History | Only what a page or endpoint reads or the product names, kept in full; the four large tables partitioned by month from day one | Old months can be dropped cheaply once growth is known |
| Snapshots | Daily per chain and book in S3 | Fast cold start without an archive node; a reducer change rebuilds them by a full replay |
| Restart point | The state tables committed with the cursor; no separate checkpoints | One copy of the state, always consistent with the cursor |
| Indexing service API | Snapshot, events, history and account reads; no market reads | Clients compute the book and market numbers with the same core code; serving them twice adds nothing |
| Index scope | The book; routers, BrokerFactories and FlipStrategyFactories as optional sources, several of each at once, old and new | The product needs one-click accounts and Hosting, and a new build of a contract joins the old ones rather than ending them; a source not listed leaves its tables empty. An uncross is the caller's own multicall (EVENTS.md 3.3), so there is no Uncross source |
| Where the sources are kept | In the state, as lists that a block can change; the configuration says what they are to become, and a new address is listed before it is deployed (SYNC.md 7.9) | Every replica learns of an address inside the block message that first needs it, and a new contract costs no replay |
| Derived numbers | As the product defines them (ALGORITHMS.md, [product]) | Every client shows the app's numbers, to the wei |
| Deployment | A long-running process that keeps the state in memory, with commercial RPC | A serverless function cannot hold the in-memory state |
| RPC trust | An ordered list of providers per chain and a threshold of agreeing answers; in production, a threshold of 2 of at least three companies | One faulty or malicious provider cannot put wrong data in the database |
| Live sync (SYNC.md 10) | Each block on its own at the head: its header as `rpc_threshold` providers pushed it, proven by its hash, and its logs by that hash, read over HTTP and agreed by as many, from the providers that have the block; one writer per deployment, driven by instructions that name their hashes | A block reaches the API within a round trip or two of the head, everything of it resting on one hash that enough providers gave, and most blocks of a chain with room in its blooms cost no request. Logs taken from the providers' WebSocket subscriptions were measured to gain no latency with two providers, and a push that never comes says nothing, so the logs are read |
| Configuration format | TOML | The Rust norm; no implicit typing (YAML 1.1 reads unquoted `0x` addresses as integers) |
| Operations | Commands queued in PostgreSQL and run by the writer between batches; the CLI takes no lock | An operation runs beside the API without stopping the instance, and one for a chain leaves every other chain running; a takeover resumes a command the old writer left unfinished |
| Second process | A follower of the writer's stream, not a cold standby | Both processes serve reads, a deploy or a crash hands over in seconds, and the follower costs no RPC |
| Snapshot contents | Everything a start from the database loads (order records, Broker and Hosting state, take windows, hourly values) | A deployment started from a snapshot is the same as one restarted at that block, without the history before it |
| Malformed or inconsistent log | A book log pauses the chain (alert, nothing written); a periphery log records an anomaly and the chain goes on | The book's state is what every number rests on; periphery records only add attribution and detail |
| Contracts created in a transaction | Registered when the transaction starts, from the range's agreed creation logs | Factories log the creation after the new contract's own initialization logs |
| State hashes | Sums of per-entity keccak256, updated per change | One hash per block without serializing the whole state |
