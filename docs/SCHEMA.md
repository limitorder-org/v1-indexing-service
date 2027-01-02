# Schema

The PostgreSQL schema of the indexing service: every table, column, type, constraint and index, where each value comes
from, and how the service writes and reads them. EVENTS.md says which event writes which row; STATE.md how the state
tables are loaded into memory; SYNC.md the transaction each batch commits in.

PostgreSQL 16 or later. Migrations are plain SQL files run by `sqlx migrate`
at start, in `v1-indexing-service/migrations/`, numbered `NNNN_name.sql`; the DDL below is migration `0001`'s, with
the columns later migrations add shown where they add them, each marked with its migration (the table below), and
without what later migrations drop.

Every migration file starts with a line naming its kind, and CI rejects a file without one:

- `-- kind: additive`: it only adds tables, columns that are nullable or have a default, and indexes (built
  `CONCURRENTLY`, but on a table the same migration creates, which is empty, on one so small that a plain build holds
  the writer's commits up for a moment only, and on a partitioned one (5), which has no other build: its release's notes
  should say how long that build holds the commits up), and replaces a `CHECK` constraint by one that admits every value
  the old one did, and more. An older image of the same rebuild epoch keeps working on the migrated schema.
- `-- kind: contract`: it only drops tables (`DROP TABLE t`) and columns (`ALTER TABLE t DROP COLUMN c`), one a
  statement, written so (upper-case keywords, unquoted lower-case names without a schema, comments on lines of their
  own), without `CASCADE` or `IF EXISTS`, and only what the previous release (the newest release tag `vX.Y.Z` before
  it; a pre-release tag such as `v1.2.3-rc.1` is not a release) no longer names: neither that release nor this one
  names a dropped table or column, as a whole word in any case, outside `migrations/` and `docs/`.
  `migrations/RELEASED` lists the contract migrations a release has shipped, and the first commit after such a release
  adds it there. `scripts/check.sh` checks the kinds, the statements and the list, and that the tree names nothing a
  contract migration the list does not hold drops; the check of the release tags themselves, which needs the
  repository's history, holds the list to the releases and a new contract migration to its previous release. An
  image of the previous release keeps working on the migrated schema and an older one may not, so a release with a
  contract migration should be deployed only once the previous release runs everywhere the service does, and its notes
  should say so (SYNC.md 7.7). It does not count toward the rebuild epoch.
- `-- kind: rebuild`: anything else. The image's rebuild epoch is the number of these, and such a migration only runs
  on a new, empty database (SYNC.md 7.7).

Migration `0001` is a `rebuild` migration: it is the first one of a new, empty database. `0009` is another, so the
rebuild epoch of an image that has it is at least 2.

| Migration | Kind | What it does |
| --- | --- | --- |
| `0001_initial.sql` | rebuild | the DDL below, but for what later migrations add |
| `0002_tail_blocks_input_digest.sql` | additive | `ALTER TABLE tail_blocks ADD COLUMN input_digest bytea NULL CHECK (octet_length(input_digest) = 32)` (2.3): dropped by `0004` |
| `0003_handovers.sql` | additive | `CREATE TABLE handovers` (2.6) |
| `0004_drop_tail_blocks_input_digest.sql` | contract | `ALTER TABLE tail_blocks DROP COLUMN input_digest` (2.3) |
| `0005_retire_chain.sql` | additive | `commands.command`'s `CHECK` widened to allow `'retire-chain'` (2.5) |
| `0006_deployments_imported_block.sql` | additive | `ALTER TABLE deployments ADD COLUMN imported_block bigint NULL` (2.1) |
| `0007_flip_pair_events.sql` | additive | `CREATE TABLE flip_pair_events` and its indexes (4.9) |
| `0008_flips_feed.sql` | additive | `CREATE INDEX flips_feed` (4.4), a plain build: `flips` is small |
| `0009_sources.sql` | rebuild | `CREATE TABLE sources` (3.11), and the six columns of `deployments` that held one router, one BrokerFactory and one FlipStrategyFactory, each with a start block, dropped (2.1); `pool_orders.pair_strategy` and `pair_id` added (3.5); `brokers.factory` added and `brokers.strategy` dropped, `flip_strategies.factory` added, its `UNIQUE (dep, broker)` dropped and the index `flip_strategies_broker` created (3.9); `takes.swap_log_index` added (4.1), and `CREATE TABLE swaps` with its indexes (4.10) |
| `0010_owner_settles.sql` | additive | four indexes of the rows that an owner's History and rebates read (API.md 6.3, 6.4): `CREATE INDEX order_events_owner_settles` and `order_events_owner_batch_settles` (4.3), `pool_orders_owner_paid` (3.5) and `batch_orders_owner_paid` (3.6), plain builds, each one pass over its table |

## 1. Conventions

### 1.1 Types

| Value | Type | Constraint |
| --- | --- | --- |
| deployment key | `smallint` | `deployments.dep` |
| address | `bytea` | `octet_length(x) = 20` |
| hash, 256-bit word | `bytea` | `octet_length(x) = 32` |
| token amount, unsigned | `numeric(78,0)` | `x >= 0` |
| block number | `bigint` | `>= 0` |
| log index, sub index | `integer` | `>= 0` |
| uint32 ids (market id, token id, position) | `bigint` | `between 0 and 4294967295` |
| tick | `integer` | `between 0 and 66599999` |
| version, slot | `integer` | `between 0 and 65535` |
| q, sub-order index | `smallint` | q `between 0 and 25`, index `between 0 and 3` |
| ppm, bps | `integer` | ppm `<= 1000000`, bps `<= 10000` |
| time | `timestamptz` | the block's timestamp, UTC |
| enumeration | `smallint` | `CHECK (x IN (...))`, codes in 1.3 |

Checks on lengths and ranges are written as table `CHECK` constraints. Every column is `NOT NULL` unless the DDL says
`NULL`.

### 1.2 Rules

- **The deployment key** `dep` leads every key and every index: one database can hold several deployments (a testnet
  redeploy beside the old book, or several chains).
- **No derivable columns.** A value that follows from other columns of the same row is computed on read: a fill's
  base amount (`units × 10^q`), its quote (`quoteDown(base, tick)`), a market version's C (from the market's K and the
  version's fee, share and number), whether a take is a router's (`flows_known IS NOT NULL`, 4.1).
- **No unique keys on history.** A batch commits atomically with a compare-and-set of the cursor and nothing below the
  cursor is ever written again (SYNC.md 6), so a history row cannot be written twice. History tables have no primary
  key. Their rows are identified by `(dep, block_number, log_index, sub_index[, seq])`, except:
  - `broker_transfers`, with one row per Transfer and candidate clone: `(dep, block_number, log_index, clone)`;
  - `account_mismatches`, one row per checked pair and batch: `(dep, block_number, account, token_id)`.
- **Append-only history.** History rows are inserted with `COPY` and deleted only by a rollback (rows above the
  rollback block), by dropping a month, or by `resync-chain` (every row of the deployment it rebuilds, SYNC.md 7.4).
- **State rows are upserted** (`INSERT ... ON CONFLICT (key) DO UPDATE`) only when they changed in the batch, and
  deleted when the state removes them.

### 1.3 Codes

| Column | Codes |
| --- | --- |
| `chain_cursor.status` | 0 backfill, 1 live, 2 paused, 3 resyncing (SYNC.md 7.4) |
| `commands.status` | 0 queued, 1 running, 2 succeeded, 3 failed, 4 cancelled |
| `market_versions.cause` | 0 listing, 1 fee, 2 share |
| `pool_orders.status` | 0 open, 1 partially_filled, 2 filled, 3 claimed, 4 cancelled |
| `batch_orders.status` | 0 open, 1 partially_filled, 2 filled, 3 settled, 4 cancelled |
| `fills.kind` | 0 pool, 1 batch |
| `batch_updates.kind` | 0 post, 1 replace, 2 modify, 3 cancel, 4 claim (the event's kind) |
| `order_events.kind` | 0 claim, 1 cancel, 2 modify, 10 batch_post, 11 batch_replace, 12 batch_modify, 13 batch_cancel, 14 batch_claim |
| `broker_transfers.direction` | 0 deposit (owner → book), 1 withdrawal (book → owner) |
| `sources.role` | 0 router, 1 broker_factory, 2 flip_factory |

The API returns the names, never the codes (API.md 1.2).

## 2. Service tables

### 2.1 deployments

```sql
-- starts at the database's creation time in milliseconds, so a rebuilt stack's generations (SYNC.md 7.7) never
-- repeat an older database's
DO $$ BEGIN
  EXECUTE format('CREATE SEQUENCE deployment_generation START WITH %s',
                 (extract(epoch FROM clock_timestamp()) * 1000)::bigint);
END $$;

CREATE TABLE deployments (
  dep                       smallint PRIMARY KEY,
  generation                bigint   NOT NULL DEFAULT nextval('deployment_generation'),  -- new at every (re)creation
  chain_id                  bigint   NOT NULL,
  book                      bytea    NOT NULL CHECK (octet_length(book) = 20),
  book_start_block          bigint   NOT NULL,
  history_from_block        bigint   NOT NULL,   -- the first block whose history rows exist (STATE.md 8.6)
  history_from_time         timestamptz NOT NULL, -- every block after this time has its history rows
  imported_block            bigint   NULL,       -- 0006: the snapshot's block of an import; null: from the book's start
  created_at                timestamptz NOT NULL DEFAULT now(),
  UNIQUE (chain_id, book)
);
```

Written once, at the first start with a chain's config (SYNC.md 7.1). `dep` is assigned as `max(dep) + 1`. The row
names the deployment, a book on a chain. The other contracts whose logs it reads are state, which a block can change:
`sources` (3.11).

`generation` tells two lives of one `dep` apart: `resync-chain` deletes the row and writes it anew, so `dep` may be
reused but the generation never is. The API compares it with the in-memory view (API.md 1.3) and reports it.

`history_from_block` and `history_from_time` are the deployment's **history coverage** (STATE.md 8.6): a replay from the
book's start sets them to `book_start_block` and that block's parent's time; an import from a snapshot at block S sets
them to `S + 1` and S's time; `drop-history-month` moves them to its cut (SYNC.md 7.4). History rows exist only from
there on.

`imported_block` is the block S of the snapshot the deployment was imported from (STATE.md 8.3; a `resync-chain
--snapshot` too), null for a deployment replayed from the book's start; nothing changes it after. An imported
deployment's `pool_orders` and `batch_orders` hold no record that ended before S (STATE.md 8.6), so a sum over every
record is unknown for it (ALGORITHMS.md 6, lifetime paid), while a replayed one keeps them all, whatever months
`drop-history-month` drops.

### 2.2 chain_cursor

```sql
CREATE TABLE chain_cursor (
  dep               smallint PRIMARY KEY REFERENCES deployments,
  block_number      bigint   NOT NULL,          -- last applied block
  block_hash        bytea    NOT NULL CHECK (octet_length(block_hash) = 32),
  block_time        timestamptz NOT NULL,
  finalized_number  bigint   NOT NULL,          -- last finalized block applied (fc, SYNC.md 4.1)
  finalized_hash    bytea    NOT NULL CHECK (octet_length(finalized_hash) = 32),
  epoch             bigint   NOT NULL,          -- the writer's fencing token
  status            smallint NOT NULL CHECK (status IN (0, 1, 2, 3)),
  paused_reason     text     NULL,              -- set while status = 2
  paused_at_block   bigint   NULL,
  paused_at_log     integer  NULL,
  reducer_version   integer  NOT NULL,          -- olobook-core's REDUCER_VERSION that wrote the state
  live_since_block  bigint   NULL,              -- the first batch that ended at the head (SYNC.md 5.1); null: never live
  updated_at        timestamptz NOT NULL
);
```

Before the first batch of a deployment, the row holds `block_number = book_start_block − 1` with the hash and time of
that block (or the snapshot's block, after an import). Every batch commit updates it with a compare-and-set (SYNC.md
6.2).

`finalized_number` and `finalized_hash` are the deployment's confirmed block `fc` (SYNC.md 4.1): the chain's agreed
finalized block, capped by the commit's last block. They move only forward.

### 2.3 tail_blocks

```sql
CREATE TABLE tail_blocks (
  dep           smallint NOT NULL REFERENCES deployments,
  block_number  bigint   NOT NULL,
  block_hash    bytea    NOT NULL CHECK (octet_length(block_hash) = 32),
  parent_hash   bytea    NOT NULL CHECK (octet_length(parent_hash) = 32),
  block_time    timestamptz NOT NULL,
  undo          bytea    NOT NULL,            -- STATE.md 6.2, zstd-compressed
  PRIMARY KEY (dep, block_number)
);
```

One row per applied block above `chain_cursor.finalized_number`, including blocks without logs (a reorg check needs
every hash). Rows at or below the finalized block are deleted in the batch that finalizes them (SYNC.md 4.1).

**`input_digest`**, added by migration `0002` (additive), is dropped by migration `0004` (contract). It was never part
of the undo record (STATE.md 6.2).

### 2.4 instance_writer

```sql
CREATE TABLE instance_writer (
  instance      text PRIMARY KEY,           -- CONFIG.md service.instance
  endpoint      text NOT NULL,              -- the writer's API base URL (service.advertise)
  since         timestamptz NOT NULL,
  epoch         bigint NOT NULL,            -- raised by every new writer; fences its writes to `commands`
  heartbeat_at  timestamptz NOT NULL        -- set every 5 s by the writer from SYNC.md 7.2 step 2 on (SYNC.md 7.4)
);
```

Upserted by a process when it becomes the writer (SYNC.md 7.2), with `epoch` one more than the row's (1 for a new
row); followers read it every second, with the planned handover of its epoch (2.6), to find the stream they follow and
a handover to claim (SYNC.md 7.5, 7.8), and a command's CLI reads `heartbeat_at` to know whether a writer is running
(SYNC.md 7.4).

### 2.5 commands

The operators' commands (SYNC.md 7.4): a CLI inserts one, the writer runs it and writes back its result.

```sql
CREATE TABLE commands (
  id               bigint   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,   -- also the order commands run in
  instance         text     NOT NULL,           -- CONFIG.md service.instance: whose writer runs it
  idempotency_key  text     NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 200),
  command          text     NOT NULL CHECK (command IN ('unpause', 'resync-chain', 'drop-history-month',
                                                        'export-snapshot', 'retire-chain')),  -- 'retire-chain': 0005
  chain_id         bigint   NULL,               -- the deployment, for a per-chain command; null for drop-history-month
  book             bytea    NULL CHECK (octet_length(book) = 20),
  params           jsonb    NOT NULL,           -- {"snapshot": url} | {"fromStart": true} | {"month": "YYYY-MM"} | {}
  status           smallint NOT NULL CHECK (status IN (0, 1, 2, 3, 4)),
  progress         jsonb    NULL,               -- while running: the step reached and its counts (SYNC.md 7.4)
  result           jsonb    NULL,               -- once ended: {"error": code, "message"} or what it produced
  requested_by     text     NOT NULL,           -- the CLI's --by: who or what asked (a person, a workflow run's URL)
  requested_at     timestamptz NOT NULL DEFAULT now(),
  started_at       timestamptz NULL,
  finished_at      timestamptz NULL,
  epoch            bigint   NULL,               -- instance_writer.epoch of the writer that last claimed it
  attempts         integer  NOT NULL DEFAULT 0, -- 1 at the first claim, plus one per claim after an unclean stop
  released         boolean  NOT NULL DEFAULT false,  -- set by a writer that stopped cleanly while running it
  UNIQUE (instance, idempotency_key),
  CHECK ((command = 'drop-history-month') = (chain_id IS NULL) AND (chain_id IS NULL) = (book IS NULL))
);
CREATE INDEX commands_open ON commands (instance, id) WHERE status IN (0, 1);
```

A deployment is named by `(chain_id, book)`, as in the config, not by `dep`: `resync-chain` deletes and writes anew
the `deployments` row, so `dep` may be reused and the generation changes (2.1). The table is no deployment's state:
it is not in an undo record or a snapshot, and `resync-chain` does not delete it. The writer deletes the rows of
commands that ended more than 90 days ago.

### 2.6 handovers

Planned handovers (SYNC.md 7.8), one row each, migration `0003`:

```sql
CREATE TABLE handovers (
  instance      text        NOT NULL,       -- CONFIG.md service.instance
  epoch         bigint      NOT NULL,       -- instance_writer.epoch of the writer that hands over
  announced_at  timestamptz NOT NULL,       -- its announcement (SYNC.md 7.8, the writer's step 1)
  successor     text        NULL,           -- the follower that claimed it: its service.advertise
  claimed_at    timestamptz NULL,
  ready_at      timestamptz NULL,           -- the successor's readiness (the successor's step 3)
  taken_at      timestamptz NULL,           -- the successor registered as the writer (SYNC.md 7.2 step 2)
  PRIMARY KEY (instance, epoch),
  CHECK ((successor IS NULL) = (claimed_at IS NULL)),
  CHECK (successor IS NOT NULL OR (ready_at IS NULL AND taken_at IS NULL))
);
```

The writer of `epoch` inserts the row, only while `epoch` is still `instance_writer.epoch` (`INSERT ... SELECT ...
WHERE EXISTS`, `ON CONFLICT DO NOTHING`); the follower that claims it sets `successor` and `claimed_at` while no one
has and `epoch` is still the instance's, then `ready_at` while `epoch` is still the instance's, then `taken_at` (under
its own epoch by then), each `WHERE successor` is itself. Every
time is the database's `now()`, so one clock times both processes. A row is read only while its `epoch` is
`instance_writer.epoch`; an older one is history, read only to count the instance's planned handovers by outcome
(SYNC.md 9). Rows are never deleted: one per planned stop of a writer. The table
is no deployment's state.

## 3. Current state

These tables, committed with the cursor, are the state at the cursor. A start loads them into memory (STATE.md 7). They
are not partitioned.

### 3.1 book_settings

```sql
CREATE TABLE book_settings (
  dep                   smallint PRIMARY KEY REFERENCES deployments,
  owner                 bytea    NOT NULL CHECK (octet_length(owner) = 20),
  pending_owner         bytea    NULL CHECK (octet_length(pending_owner) = 20),
  fee_recipient         bytea    NOT NULL CHECK (octet_length(fee_recipient) = 20),
  listing_fee           numeric(78,0) NOT NULL CHECK (listing_fee >= 0),       -- native wei
  global_fee_floor_ppm  integer  NOT NULL CHECK (global_fee_floor_ppm BETWEEN 0 AND 1000000),
  global_maker_bps      integer  NOT NULL CHECK (global_maker_bps BETWEEN 0 AND 10000),
  native_fees           numeric(78,0) NOT NULL CHECK (native_fees >= 0)        -- listing fees not yet collected
);
```

### 3.2 pair_defaults

```sql
CREATE TABLE pair_defaults (
  dep         smallint NOT NULL REFERENCES deployments,
  token0      bytea    NOT NULL CHECK (octet_length(token0) = 20),
  token1      bytea    NOT NULL CHECK (octet_length(token1) = 20),
  floor_ppm   integer  NOT NULL CHECK (floor_ppm BETWEEN 0 AND 1000000),
  floor_set   boolean  NOT NULL,
  maker_bps   integer  NOT NULL CHECK (maker_bps BETWEEN 0 AND 10000),
  share_set   boolean  NOT NULL,
  PRIMARY KEY (dep, token0, token1),
  CHECK (token0 < token1),
  CHECK (floor_set OR share_set),
  CHECK (floor_set OR floor_ppm = 0),
  CHECK (share_set OR maker_bps = 0)
);
```

A row exists while the pair has a floor or a share set (OI 1.7); lifting the last one deletes it. Keyed by the
addresses sorted, so A/B and B/A share it.

### 3.3 tokens

```sql
CREATE TABLE tokens (
  dep           smallint NOT NULL REFERENCES deployments,
  token_id      bigint   NOT NULL CHECK (token_id BETWEEN 1 AND 4294967295),
  address       bytea    NOT NULL CHECK (octet_length(address) = 20),
  symbol        text     NULL,
  name          text     NULL,
  decimals      smallint NULL CHECK (decimals BETWEEN 0 AND 255),
  registered_block bigint NOT NULL,
  metadata_block   bigint NOT NULL,             -- the block the metadata was read at, 0 until it is (SYNC.md 5.3)
  PRIMARY KEY (dep, token_id),
  UNIQUE (dep, address)
);
```

`symbol`, `name` and `decimals` are read once with `eth_call`, at the block `metadata_block` names, and never again:
before the registering batch commits, or later when a field was not agreed within the second it waits (SYNC.md 5.3).
Until then `metadata_block` is 0 and a field not agreed is null. A call that fails in execution, is answered in more
than 16 KiB or returns something that does not decode (SYNC.md 5.3: a string, or a bytes32 read up to its first zero
byte, valid UTF-8 of at most 256 bytes with no zero byte; decimals as a uint8), or whose providers do not agree, stores
null. They are not part of the state hashes (STATE.md 9.1).

### 3.4 markets, market_versions, warm_ranges

```sql
CREATE TABLE markets (
  dep               smallint NOT NULL REFERENCES deployments,
  market_id         bigint   NOT NULL CHECK (market_id BETWEEN 1 AND 4294967295),
  key               bytea    NOT NULL CHECK (octet_length(key) = 32),    -- K
  base_id           bigint   NOT NULL,
  quote_id          bigint   NOT NULL,
  spacing           integer  NOT NULL CHECK (spacing IN (1, 10, 100, 1000)),
  min_quote         numeric(78,0) NOT NULL CHECK (min_quote >= 0),
  proprietary       boolean  NOT NULL,                                     -- K bit 170
  proprietary_lister bytea   NULL CHECK (octet_length(proprietary_lister) = 20),
  proprietary_policy bytea   NULL CHECK (octet_length(proprietary_policy) = 20),
  current_version   integer  NOT NULL CHECK (current_version BETWEEN 1 AND 65535),
  listing_fee_paid  numeric(78,0) NOT NULL CHECK (listing_fee_paid >= 0),  -- native wei, the fee in force at the listing
  listed_block      bigint   NOT NULL,
  listed_log_index  integer  NOT NULL,
  listed_tx         bytea    NOT NULL CHECK (octet_length(listed_tx) = 32),
  listed_time       timestamptz NOT NULL,
  PRIMARY KEY (dep, market_id)
);

CREATE TABLE market_versions (
  dep           smallint NOT NULL REFERENCES deployments,
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL CHECK (version BETWEEN 1 AND 65535),
  fee_ppm       integer  NOT NULL CHECK (fee_ppm BETWEEN 0 AND 1000000),
  maker_bps     integer  NOT NULL CHECK (maker_bps BETWEEN 0 AND 10000),
  cause         smallint NOT NULL CHECK (cause IN (0, 1, 2)),
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,
  tx_hash       bytea    NOT NULL CHECK (octet_length(tx_hash) = 32),
  block_time    timestamptz NOT NULL,
  PRIMARY KEY (dep, market_id, version),
  FOREIGN KEY (dep, market_id) REFERENCES markets
);

CREATE TABLE warm_ranges (
  dep           smallint NOT NULL REFERENCES deployments,
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,
  from_pos      bigint   NOT NULL CHECK (from_pos BETWEEN 0 AND 4294967295),
  n             bigint   NOT NULL CHECK (n >= 1 AND from_pos + n <= 4294967296),
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,
  PRIMARY KEY (dep, market_id, version, from_pos, block_number, log_index),
  FOREIGN KEY (dep, market_id, version) REFERENCES market_versions
);
```

A version's C is `key | maker_bps << 174 | fee_ppm << 188 | version << 208` (OI 1.1). `warm_ranges` keeps every
`PoolWarmed` range; a version's list is its rows by `(block_number, log_index, from_pos)` (STATE.md 2, 7). Two ranges
may overlap (a position warmed twice). A logged `n` above 2^32 is stored as 2^32, and a range that passes the last
position as two rows (EVENTS.md 4.5), so `from_pos + n ≤ 2^32` holds.

### 3.5 pool_orders

One row per pool order incarnation (OI 5.3): the position's word and the order's life.

```sql
CREATE TABLE pool_orders (
  dep               smallint NOT NULL REFERENCES deployments,
  market_id         bigint   NOT NULL,
  version           integer  NOT NULL,
  pos               bigint   NOT NULL CHECK (pos BETWEEN 0 AND 4294967295),
  incarnation       integer  NOT NULL CHECK (incarnation >= 1),
  maker             bytea    NOT NULL CHECK (octet_length(maker) = 20),   -- as logged
  owner             bytea    NOT NULL CHECK (octet_length(owner) = 20),   -- attr(maker), EVENTS.md 1.4
  is_bid            boolean  NOT NULL,
  tick              integer  NOT NULL,                  -- current
  q                 smallint NOT NULL,                  -- current
  placed_tick       integer  NOT NULL,
  placed_amount     numeric(78,0) NOT NULL,             -- base wei stored at the placement
  open              numeric(78,0) NOT NULL,             -- base wei
  unclaimed         numeric(78,0) NOT NULL,             -- base wei filled and not yet paid
  filled_total      numeric(78,0) NOT NULL,
  claimed_total     numeric(78,0) NOT NULL,             -- base wei of fills paid
  proceeds_base_total  numeric(78,0) NOT NULL,          -- per token (EVENTS.md 1.7): a bid's proceeds
  proceeds_quote_total numeric(78,0) NOT NULL,          -- an ask's proceeds
  refunded_base_total  numeric(78,0) NOT NULL,          -- an ask's refunds
  refunded_quote_total numeric(78,0) NOT NULL,          -- a bid's refunds
  maker_part_total  numeric(78,0) NOT NULL,             -- quote wei: rebates paid
  status            smallint NOT NULL CHECK (status IN (0, 1, 2, 3, 4)),
  modifications     integer  NOT NULL,
  queue_block       bigint   NULL,                      -- queue ordinal, three parts (null: unknown, a seed)
  queue_log_index   integer  NULL,
  queue_sub_index   integer  NULL,
  crossing          boolean  NULL,                      -- STATE.md 5; null: unknown (a seed)
  svt_best_tick     integer  NULL,                      -- Saved vs taking reference, ALGORITHMS.md 8
  svt_walk_base     numeric(78,0) NULL,
  svt_walk_quote_num numeric NULL,                      -- exact walk quote as a fraction num / 10^svt_walk_quote_exp
  svt_walk_quote_exp smallint NULL,
  created_block     bigint   NOT NULL,
  created_log_index integer  NOT NULL,
  created_sub_index integer  NOT NULL,
  created_tx        bytea    NOT NULL CHECK (octet_length(created_tx) = 32),
  created_time      timestamptz NOT NULL,
  closed_block      bigint   NULL,
  closed_log_index  integer  NULL,
  closed_time       timestamptz NULL,
  last_fill_block   bigint   NULL,                      -- the record's latest fill: its Take's position and
  last_fill_log_index integer NULL,                     -- the record's index in that Take (EVENTS.md 4.11)
  last_fill_sub_index integer NULL,
  last_fill_time    timestamptz NULL,                   -- that Take's block time and transaction, kept here so no
  last_fill_tx      bytea    NULL CHECK (octet_length(last_fill_tx) = 32),  -- takes row is needed for them
  pair_strategy     bytea    NULL CHECK (octet_length(pair_strategy) = 20),  -- 0009: the Flip to Make pair the order
  pair_id           bigint   NULL,                      -- 0009: was placed for (EVENTS.md 5.6), uint32; null: none
  PRIMARY KEY (dep, market_id, version, pos, incarnation),
  FOREIGN KEY (dep, market_id, version) REFERENCES market_versions,
  CHECK ((queue_block IS NULL) = (queue_log_index IS NULL) AND (queue_block IS NULL) = (queue_sub_index IS NULL)),
  CHECK ((svt_best_tick IS NULL) = (svt_walk_base IS NULL)),
  CHECK ((pair_strategy IS NULL) = (pair_id IS NULL)),
  CHECK ((status IN (3, 4)) = (closed_block IS NOT NULL)),
  CHECK ((filled_total > 0) = (last_fill_block IS NOT NULL)
         AND (last_fill_block IS NULL) = (last_fill_log_index IS NULL)
         AND (last_fill_block IS NULL) = (last_fill_sub_index IS NULL)
         AND (last_fill_block IS NULL) = (last_fill_time IS NULL)
         AND (last_fill_block IS NULL) = (last_fill_tx IS NULL)),
  CHECK (open >= 0 AND unclaimed >= 0 AND filled_total >= unclaimed AND claimed_total + unclaimed = filled_total)
);

CREATE INDEX pool_orders_owner_live ON pool_orders (dep, owner, market_id)
  WHERE status IN (0, 1, 2);
CREATE INDEX pool_orders_owner_closed ON pool_orders (dep, owner, closed_block DESC, closed_log_index DESC,
  created_block DESC, created_log_index DESC, created_sub_index DESC)
  WHERE status IN (3, 4);
CREATE INDEX pool_orders_owner_paid ON pool_orders (dep, owner, market_id) INCLUDE (maker_part_total)
  WHERE status IN (3, 4) AND maker_part_total > 0;                                                  -- 0010
```

- A position's chain word (OI 2, 5.1) is rebuilt from its latest incarnation's row: live when `status IN (0, 1, 2)`
  (tick, q, open and unclaimed units, side, USED, `maker` as the word's owner field); otherwise dead (`is_bid`, USED,
  `maker`, every other field 0). A position only warmed has no row; `warm_ranges` gives its USED bit.
- `svt_walk_quote_num / 10^svt_walk_quote_exp` is the exact walk quote (a decimal fraction: every price is a decimal,
  OI notation); ALGORITHMS.md 8.2 defines it.
- The latest incarnation of a position: `ORDER BY incarnation DESC LIMIT 1` on the primary key.
- `pair_strategy` and `pair_id` name the pair an order was placed for (EVENTS.md 5.6, "An order's pair"). A read of a
  fill, a claim or a cancel finds its order's pair here, by the primary key.

### 3.6 batch_orders

One row per batch sub-order incarnation, and the slot's words.

```sql
CREATE TABLE batch_slots (
  dep           smallint NOT NULL REFERENCES deployments,
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,
  maker         bytea    NOT NULL CHECK (octet_length(maker) = 20),
  slot          integer  NOT NULL CHECK (slot BETWEEN 0 AND 65535),
  word          bytea    NOT NULL CHECK (octet_length(word) = 32),   -- main word W
  set           bytea    NOT NULL CHECK (octet_length(set) = 32),    -- settlement word B
  update_count  integer  NOT NULL,
  PRIMARY KEY (dep, market_id, version, maker, slot),
  FOREIGN KEY (dep, market_id, version) REFERENCES market_versions
);

CREATE TABLE batch_orders (
  dep               smallint NOT NULL REFERENCES deployments,
  market_id         bigint   NOT NULL,
  version           integer  NOT NULL,
  maker             bytea    NOT NULL CHECK (octet_length(maker) = 20),
  slot              integer  NOT NULL,
  idx               smallint NOT NULL CHECK (idx BETWEEN 0 AND 3),
  incarnation       integer  NOT NULL CHECK (incarnation >= 1),
  owner             bytea    NOT NULL CHECK (octet_length(owner) = 20),
  is_bid            boolean  NOT NULL,
  tick              integer  NOT NULL,
  q                 smallint NOT NULL,
  placed_tick       integer  NOT NULL,
  placed_amount     numeric(78,0) NOT NULL,
  open              numeric(78,0) NOT NULL,
  unclaimed         numeric(78,0) NOT NULL,             -- (base_i − open_i) × 10^q
  filled_total      numeric(78,0) NOT NULL,
  claimed_total     numeric(78,0) NOT NULL,
  proceeds_base_total  numeric(78,0) NOT NULL,          -- as pool_orders: a continued modify can change the side
  proceeds_quote_total numeric(78,0) NOT NULL,
  refunded_base_total  numeric(78,0) NOT NULL,
  refunded_quote_total numeric(78,0) NOT NULL,
  maker_part_total  numeric(78,0) NOT NULL,             -- split per EVENTS.md 4.12
  status            smallint NOT NULL CHECK (status IN (0, 1, 2, 3, 4)),
  modifications     integer  NOT NULL,
  queue_block       bigint   NULL,                      -- as pool_orders; also null once the record ends
  queue_log_index   integer  NULL,                      -- (EVENTS.md 1.8)
  queue_sub_index   integer  NULL,
  crossing          boolean  NULL,
  created_block     bigint   NOT NULL,
  created_log_index integer  NOT NULL,
  created_tx        bytea    NOT NULL CHECK (octet_length(created_tx) = 32),
  created_time      timestamptz NOT NULL,
  closed_block      bigint   NULL,
  closed_log_index  integer  NULL,
  closed_time       timestamptz NULL,
  last_fill_block   bigint   NULL,                      -- as pool_orders
  last_fill_log_index integer NULL,
  last_fill_sub_index integer NULL,
  last_fill_time    timestamptz NULL,
  last_fill_tx      bytea    NULL CHECK (octet_length(last_fill_tx) = 32),
  PRIMARY KEY (dep, market_id, version, maker, slot, idx, incarnation),
  FOREIGN KEY (dep, market_id, version, maker, slot) REFERENCES batch_slots,
  CHECK ((status IN (3, 4)) = (closed_block IS NOT NULL)),
  CHECK ((filled_total > 0) = (last_fill_block IS NOT NULL)
         AND (last_fill_block IS NULL) = (last_fill_log_index IS NULL)
         AND (last_fill_block IS NULL) = (last_fill_sub_index IS NULL)
         AND (last_fill_block IS NULL) = (last_fill_time IS NULL)
         AND (last_fill_block IS NULL) = (last_fill_tx IS NULL)),
  CHECK (open >= 0 AND unclaimed >= 0 AND filled_total >= unclaimed AND claimed_total + unclaimed = filled_total)
);

CREATE INDEX batch_orders_owner_live ON batch_orders (dep, owner, market_id)
  WHERE status IN (0, 1, 2);
CREATE INDEX batch_orders_owner_closed ON batch_orders (dep, owner, closed_block DESC, closed_log_index DESC,
  created_block DESC, created_log_index DESC, idx DESC)
  WHERE status IN (3, 4);
CREATE INDEX batch_orders_owner_paid ON batch_orders (dep, owner, market_id) INCLUDE (maker_part_total)
  WHERE status IN (3, 4) AND maker_part_total > 0;                                                  -- 0010
```

`pool_orders_owner_paid` and `batch_orders_owner_paid` hold the ended records that were paid a rebate, which an owner's
`lifetime.paid` sums (API.md 6.4).

`batch_slots` keeps the two words exactly as the chain holds them (the event's `word` and `set`); STATE.md derives the
sub-orders from them. The sub-order index is named `idx` (`index` is reserved in SQL).

### 3.7 book_accounts

```sql
CREATE TABLE book_accounts (
  dep                 smallint NOT NULL REFERENCES deployments,
  owner               bytea    NOT NULL CHECK (octet_length(owner) = 20),   -- the account's address as on chain
  token_id            bigint   NOT NULL,
  balance             numeric(78,0) NULL CHECK (balance >= 0),   -- null: never read
  read_block          bigint   NULL,            -- the block it was read at; null: never read
  touched_block       bigint   NOT NULL,        -- the last block whose events touched it (EVENTS.md 1.6)
  PRIMARY KEY (dep, owner, token_id)
);
```

The account of an address, not of an attribution: a clone has its own rows. Written by SYNC.md 5.

`touched_block` is the last block whose events **touched** the pair (EVENTS.md 1.6), which is not always a block that
changed its balance: a touch only says the balance may have changed. A row's `balance` is **current** when `read_block
≥ touched_block`; otherwise it is stale (never read, or a read that failed or came before the latest touch: SYNC.md
5.1) and every read reports it as unknown (API.md 6.1), whatever value the row still holds.

### 3.8 fee_pots

```sql
CREATE TABLE fee_pots (
  dep       smallint NOT NULL REFERENCES deployments,
  token_id  bigint   NOT NULL,
  amount    numeric(78,0) NOT NULL CHECK (amount > 0),
  PRIMARY KEY (dep, token_id)
);
```

A row exists while the pot is above 0: a `FeesCollected` deletes it (EVENTS.md 4.15), as the state holds no pot of 0
(STATE.md 8.1).

### 3.9 brokers, broker_delegates, hosting_totals, flip_strategies, flip_pairs, flip_leg_bindings

```sql
CREATE TABLE brokers (
  dep             smallint NOT NULL REFERENCES deployments,
  clone           bytea    NOT NULL CHECK (octet_length(clone) = 20),
  owner           bytea    NOT NULL CHECK (octet_length(owner) = 20),
  paused          boolean  NOT NULL,
  home_market_id  bigint   NULL,                 -- EVENTS.md 7.5
  home_tick       integer  NULL,                 -- the home-setting record's placed tick (EVENTS.md 7.5)
  unknown_transfers integer NOT NULL CHECK (unknown_transfers >= 0),  -- rows with attributed = false (EVENTS.md 7.4)
  created_block   bigint   NOT NULL,
  created_time    timestamptz NOT NULL,
  factory         bytea    NOT NULL CHECK (octet_length(factory) = 20),  -- 0009: the BrokerFactory that made it
  PRIMARY KEY (dep, clone)
);
CREATE INDEX brokers_owner ON brokers (dep, owner);

CREATE TABLE broker_delegates (
  dep                 smallint NOT NULL REFERENCES deployments,
  clone               bytea    NOT NULL,
  who                 bytea    NOT NULL CHECK (octet_length(who) = 20),
  generation          numeric(20,0) NOT NULL,     -- uint64
  expiry              numeric(20,0) NOT NULL,     -- uint64, unix seconds
  actions             integer  NOT NULL CHECK (actions BETWEEN 0 AND 65535),
  all_markets         boolean  NOT NULL,
  retired             boolean  NOT NULL,
  market_permissions  jsonb    NOT NULL,          -- {"<marketId>": true|false} of the current generation
  inflow              jsonb    NOT NULL,          -- {"0x<token>": {"remaining": "<dec>", "set": bool}} of the current generation
  PRIMARY KEY (dep, clone, who),
  FOREIGN KEY (dep, clone) REFERENCES brokers
);

CREATE TABLE hosting_totals (
  dep              smallint NOT NULL REFERENCES deployments,
  clone            bytea    NOT NULL,
  token_id         bigint   NOT NULL,
  deposited        numeric(78,0) NOT NULL,   -- Σ amount of attributed deposits (EVENTS.md 7.4)
  withdrawn        numeric(78,0) NOT NULL,   -- Σ amount of attributed withdrawals
  deposited_value  numeric(78,0) NULL,       -- ALGORITHMS.md 11.2: null before the home market, or not valued
  withdrawn_value  numeric(78,0) NULL,
  PRIMARY KEY (dep, clone, token_id),
  FOREIGN KEY (dep, clone) REFERENCES brokers
);

CREATE TABLE flip_strategies (
  dep                   smallint NOT NULL REFERENCES deployments,
  strategy              bytea    NOT NULL CHECK (octet_length(strategy) = 20),
  broker                bytea    NOT NULL,       -- a registered clone (EVENTS.md 5.5)
  owner                 bytea    NOT NULL CHECK (octet_length(owner) = 20),
  enabled               boolean  NOT NULL,       -- the policy (EVENTS.md 5.6)
  min_eligible_filled   numeric(78,0) NOT NULL,  -- uint112, base wei
  retired_flips         bigint   NOT NULL,       -- the flips of its cancelled pairs (ALGORITHMS.md 11.4)
  retired_round_trips   bigint   NOT NULL,       -- and their round trips, each pair's at its PairCancelled
  created_block         bigint   NOT NULL,
  factory               bytea    NOT NULL CHECK (octet_length(factory) = 20),  -- 0009: the FlipStrategyFactory
  PRIMARY KEY (dep, strategy),
  FOREIGN KEY (dep, broker) REFERENCES brokers
);
CREATE INDEX flip_strategies_broker ON flip_strategies (dep, broker);   -- 0009

CREATE TABLE flip_pairs (
  dep           smallint NOT NULL REFERENCES deployments,
  strategy      bytea    NOT NULL,
  pair_id       bigint   NOT NULL,                -- uint32
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,                -- the version it lives in (a move raises it)
  bid_pos       bigint   NOT NULL,
  ask_pos       bigint   NOT NULL,
  bid_tick      integer  NOT NULL,
  ask_tick      integer  NOT NULL,
  bid_flips     bigint   NOT NULL,                -- its Flipped logs that grew the bid leg (ALGORITHMS.md 11.4)
  ask_flips     bigint   NOT NULL,                -- and the ask leg
  PRIMARY KEY (dep, strategy, pair_id),
  FOREIGN KEY (dep, strategy) REFERENCES flip_strategies
);

CREATE TABLE flip_leg_bindings (
  dep        smallint NOT NULL REFERENCES deployments,
  strategy   bytea    NOT NULL,
  market_id  bigint   NOT NULL,
  version    integer  NOT NULL,
  pos        bigint   NOT NULL,
  pair_id    bigint   NOT NULL,                   -- legPairOf: whose leg it last rested here (EVENTS.md 5.6)
  PRIMARY KEY (dep, strategy, market_id, version, pos),
  FOREIGN KEY (dep, strategy) REFERENCES flip_strategies
);
```

`hosting_totals` holds a clone's lifetime Hosting deposits and withdrawals per token, over its whole life (an imported
deployment's included: they are state, so the snapshot carries them). A row exists once the clone has an attributed
transfer of the token. Its values are null until the clone has a home market, and stay null for a token that is
neither the home market's base nor its quote (ALGORITHMS.md 11.2).

A strategy's broker is a registered clone, which may have several strategies (EVENTS.md 5.5); its `owner` is the one
`StrategyCreated` logged. `factory` is the emitter of the log that registered the row (EVENTS.md 2.1). `flip_pairs`
holds a strategy's live pairs; a cancelled pair's row is deleted and its counts go to the strategy's `retired_flips` and
`retired_round_trips`, so no count is lost. `flip_leg_bindings` is the strategy's record of which pair's leg it last
rested in a position, never deleted (EVENTS.md 5.6).

### 3.10 Seeds and carries of an imported deployment

A deployment started from a snapshot (STATE.md 8.3) has no history before the snapshot's block. What the state needs
from that history, and what lifetime numbers sum over it, come with the snapshot and are kept in these tables. A
deployment replayed from the book's start leaves them empty.

```sql
CREATE TABLE take_window_seeds (
  dep           smallint NOT NULL REFERENCES deployments,
  market_id     bigint   NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,
  block_time    timestamptz NOT NULL,
  version       integer  NOT NULL,
  is_buy        boolean  NOT NULL,
  base          numeric(78,0) NOT NULL,
  quote         numeric(78,0) NOT NULL,
  fee           numeric(78,0) NOT NULL,
  first_tick    integer  NOT NULL,
  last_tick     integer  NOT NULL,
  PRIMARY KEY (dep, market_id, block_number, log_index)
);

CREATE TABLE mismatch_carry (
  dep          smallint NOT NULL REFERENCES deployments,
  clone        bytea    NOT NULL,
  PRIMARY KEY (dep, clone)
);
```

- `take_window_seeds`: every take of the snapshot's take windows and each window's `before` (STATE.md 4.1), written at
  the import; and the last take of each market idle since a dropped month (SYNC.md 7.4). Never changed after. A start
  loads the windows from `takes` and these seeds together (STATE.md 7), so a window that reached back before the import
  survives restarts.
- `mismatch_carry`: the clones with an `account_mismatches` row (4.8) before the snapshot's block (ALGORITHMS.md 11.3).
- These tables are written once, at the import, so they are not part of the undo of any block.

### 3.11 sources

The contracts beside the book whose logs the deployment reads and applies, `BookState.sources` (STATE.md 2; EVENTS.md
1.1), migration `0009`:

```sql
CREATE TABLE sources (
  dep             smallint NOT NULL REFERENCES deployments,
  role            smallint NOT NULL CHECK (role IN (0, 1, 2)),    -- 1.3
  place           integer  NOT NULL CHECK (place >= 0),           -- its place in the role's list, from 0; the last is current
  address         bytea    NOT NULL CHECK (octet_length(address) = 20),
  broker_factory  bytea    NULL CHECK (octet_length(broker_factory) = 20),  -- of a FlipStrategyFactory: whose clones it serves
  PRIMARY KEY (dep, role, place),
  CHECK ((role = 2) = (broker_factory IS NOT NULL))
);
```

One row for each entry of the three lists, the places of a role 0, 1, 2, ... with no gap. The first start writes them
(SYNC.md 7.1), or the import (STATE.md 8.3), and a block that changes the lists the rows that differ (STATE.md 6.1). No
unique key holds an address to one row: the upserts of a new order would pass through two rows of one address.

## 4. History

### 4.1 takes

```sql
CREATE TABLE takes (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,
  taker         bytea    NOT NULL,              -- as logged (a router, a clone, a wallet)
  owner         bytea    NOT NULL,              -- EVENTS.md 7.2
  is_buy        boolean  NOT NULL,              -- buyBase
  base          numeric(78,0) NOT NULL,         -- baseAmount
  quote         numeric(78,0) NOT NULL,         -- before the fee
  fee           numeric(78,0) NOT NULL,
  fill_count    integer  NOT NULL,
  first_tick    integer  NOT NULL,
  last_tick     integer  NOT NULL,
  in_from       bytea    NULL,                  -- router takes (EVENTS.md 7.3): the paying wallet; the taker = native ETH in
  out_to        bytea    NULL,                  -- the address delivered to; the taker = unwrapped to ETH
  flows_known   boolean  NULL,                  -- not null exactly on router takes
  swap_log_index integer NULL,                  -- router takes: the log_index of the swap they are a part of (4.10)
  CHECK (flows_known IS NOT FALSE OR (in_from IS NULL AND out_to IS NULL)),
  CHECK ((flows_known IS NULL) = (swap_log_index IS NULL))
) PARTITION BY RANGE (block_time);

CREATE INDEX takes_market ON takes (dep, market_id, block_number DESC, log_index DESC);
CREATE INDEX takes_owner  ON takes (dep, owner, block_number DESC, log_index DESC);
CREATE INDEX takes_tx     ON takes (dep, tx_hash);
CREATE INDEX takes_pos    ON takes (dep, block_number, log_index);
```

**A router's take** is a row whose `flows_known` is not null: queries go by it, not by the routers' addresses, so a row
stays what it was when the list of routers grows.

`takes_pos` serves the unfiltered take lists, a take found by its position (a fill's, an unclaimed rebate row's last
fill) and rollback deletes; it replaces a BRIN index here, as `fills_feed` does for `fills`.

### 4.2 fills

```sql
CREATE TABLE fills (
  dep             smallint NOT NULL,
  block_number    bigint   NOT NULL,
  log_index       integer  NOT NULL,              -- the Take's
  sub_index       integer  NOT NULL,              -- the record's index in the Take
  block_time      timestamptz NOT NULL,
  market_id       bigint   NOT NULL,
  version         integer  NOT NULL,
  kind            smallint NOT NULL CHECK (kind IN (0, 1)),
  pos             bigint   NULL,                  -- pool
  slot            integer  NULL,                  -- batch
  idx             smallint NULL,                  -- batch
  incarnation     integer  NOT NULL,
  maker           bytea    NOT NULL,              -- the position's owner field or the slot's maker
  owner           bytea    NOT NULL,              -- attr(maker)
  is_bid          boolean  NOT NULL,              -- the maker order's side
  tick            integer  NOT NULL,              -- the order's tick at the fill
  q               smallint NOT NULL,
  units           bigint   NOT NULL CHECK (units BETWEEN 1 AND 4294967295),
  open_after      numeric(78,0) NOT NULL,         -- the order's open base wei after this fill
  unclaimed_after numeric(78,0) NOT NULL,         -- its unclaimed base wei after this fill
  self_trade      boolean  NOT NULL,
  CHECK ((kind = 0) = (pos IS NOT NULL) AND (kind = 1) = (slot IS NOT NULL AND idx IS NOT NULL))
) PARTITION BY RANGE (block_time);

CREATE INDEX fills_feed  ON fills (dep, block_number, log_index, sub_index);
CREATE INDEX fills_owner ON fills (dep, owner, block_number DESC, log_index DESC, sub_index DESC);
CREATE INDEX fills_market ON fills (dep, market_id, block_number DESC, log_index DESC, sub_index DESC);
```

`fills_feed` serves the global feed, a take's fills and rollback deletes; it replaces a BRIN index here. A fill's
`base = units × 10^q`; its quote is `quoteDown(base, tick)` (OI 5.6, the display quote); `is_buy` and the taker are the
take's (joined on `(dep, block_number, log_index)`, same partition).

### 4.3 order_events

```sql
CREATE TABLE order_events (
  dep             smallint NOT NULL,
  block_number    bigint   NOT NULL,
  log_index       integer  NOT NULL,
  sub_index       integer  NOT NULL,          -- op index (Ops), sub-order index (BatchUpdated), else 0
  seq             smallint NOT NULL CHECK (seq IN (0, 1)),   -- EVENTS.md 4.10, 4.12
  block_time      timestamptz NOT NULL,
  tx_hash         bytea    NOT NULL,
  call_log_index  integer  NOT NULL,          -- groups one call's rows (EVENTS.md 4.13)
  kind            smallint NOT NULL CHECK (kind IN (0, 1, 2, 10, 11, 12, 13, 14)),
  market_id       bigint   NOT NULL,
  version         integer  NOT NULL,
  pos             bigint   NULL,              -- pool
  slot            integer  NULL,              -- batch
  idx             smallint NULL,              -- batch
  incarnation     integer  NOT NULL,
  maker           bytea    NOT NULL,
  owner           bytea    NOT NULL,
  is_bid_before   boolean  NULL,              -- null: no order before (a new record's row)
  is_bid_after    boolean  NULL,              -- null: no order after (ended)
  tick_before     integer  NULL,
  tick_after      integer  NULL,
  open_before     numeric(78,0) NOT NULL,     -- base wei; 0 for a new record
  open_after      numeric(78,0) NOT NULL,     -- base wei; 0 when ended
  filled_paid     numeric(78,0) NOT NULL,     -- base wei of fills settled
  proceeds        numeric(78,0) NOT NULL,     -- ask: quote; bid: base (of the side before)
  fee             numeric(78,0) NOT NULL,     -- feeDown of the fills settled, quote
  maker_part      numeric(78,0) NOT NULL,     -- quote: the rebate paid
  refund          numeric(78,0) NOT NULL,     -- open escrow returned: side before's escrow token
  escrow          numeric(78,0) NOT NULL,     -- escrow taken: side after's escrow token
  give_back       numeric(78,0) NOT NULL,     -- quote, a kept batch bid's rounding
  CHECK (maker_part <= fee)
) PARTITION BY RANGE (block_time);

CREATE INDEX order_events_owner ON order_events (dep, owner, block_number DESC, log_index DESC, sub_index DESC, seq DESC);
CREATE INDEX order_events_pool  ON order_events (dep, market_id, version, pos, incarnation) WHERE pos IS NOT NULL;
CREATE INDEX order_events_batch ON order_events (dep, market_id, version, maker, slot, idx, incarnation) WHERE slot IS NOT NULL;
CREATE INDEX order_events_block ON order_events USING brin (block_number);
CREATE INDEX order_events_owner_settles ON order_events (dep, owner, block_number DESC, log_index DESC, sub_index DESC,
  seq DESC) WHERE kind < 10 AND (kind < 2 OR filled_paid > 0);                                      -- 0010
CREATE INDEX order_events_owner_batch_settles ON order_events (dep, owner, block_number DESC, log_index DESC)
  WHERE kind >= 10 AND filled_paid > 0;                                                             -- 0010
```

The last two hold the rows that an owner's History and rebates are made of (API.md 6.3, 6.4), few among those of an
owner that replaces its quotes every few blocks: `order_events_owner_settles` its claims, its cancels and the modifies
that paid fills, `order_events_owner_batch_settles` the sub-orders that its batch calls paid fills of.

An escrow token is the base for an ask and the quote for a bid. The protocol's part of a row is `fee − maker_part`
(derivable, not stored).

### 4.4 broker_transfers, flips

```sql
CREATE TABLE broker_transfers (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,            -- the Transfer's
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  clone         bytea    NOT NULL,
  owner         bytea    NOT NULL,
  token_id      bigint   NOT NULL,
  direction     smallint NOT NULL CHECK (direction IN (0, 1)),
  amount        numeric(78,0) NOT NULL,
  attributed    boolean  NOT NULL,           -- false: the Transfer may be another caller's (EVENTS.md 7.4)
  value_quote   numeric(78,0) NULL,          -- ALGORITHMS.md 11.2; null when not valued in its own transaction
  CHECK (attributed OR value_quote IS NULL)
);
CREATE INDEX broker_transfers_clone ON broker_transfers (dep, clone, block_number DESC, log_index DESC);
CREATE INDEX broker_transfers_block ON broker_transfers USING brin (block_number);

CREATE TABLE flips (
  dep               smallint NOT NULL,
  block_number      bigint   NOT NULL,
  log_index         integer  NOT NULL,              -- the Flipped's: one row a leg grown (EVENTS.md 5.6)
  block_time        timestamptz NOT NULL,
  tx_hash           bytea    NOT NULL,
  strategy          bytea    NOT NULL,
  caller            bytea    NOT NULL,
  pair_id           bigint   NOT NULL,
  market_id         bigint   NOT NULL,
  version           integer  NOT NULL,              -- the leg's: the market's current one
  from_version      integer  NOT NULL,              -- the version its fills were in (an older one: a move)
  leg_pos           bigint   NOT NULL,
  leg_incarnation   integer  NOT NULL,
  leg_tick          integer  NOT NULL,
  leg_is_bid        boolean  NOT NULL,
  leg_amount        numeric(78,0) NOT NULL,         -- base wei the leg holds once grown, stored
  grown_by          numeric(78,0) NOT NULL,         -- leg_amount less what it held before the flip (EVENTS.md 5.6)
  round_trip        boolean  NOT NULL               -- raised its pair's min(bid flips, ask flips) (ALGORITHMS.md 11.4)
);
CREATE INDEX flips_strategy ON flips (dep, strategy, block_number);
CREATE INDEX flips_block ON flips USING brin (block_number);
CREATE INDEX flips_feed ON flips (dep, block_number, log_index);   -- migration 0008
```

`flips_feed` serves the global feed of fills and flips (API.md 5.2) and rollback deletes. It leaves `flips_block`
unused, which stays, since no kind of migration drops an index. `flips_strategy` serves a strategy's History rows
(API.md 6.3) and its pairs' round trips (6.7).

### 4.5 wallet_hourly

```sql
CREATE TABLE wallet_hourly (
  dep        smallint NOT NULL,
  owner      bytea    NOT NULL,
  market_id  bigint   NOT NULL,
  hour       timestamptz NOT NULL CHECK (date_trunc('hour', hour) = hour),
  value      numeric(78,0) NOT NULL,        -- quote wei, ALGORITHMS.md 9.2
  PRIMARY KEY (dep, owner, market_id, hour)
);
```

A row exists only for a nonzero value. It holds the 24 whole hours up to the last one passed (EVENTS.md 8).

### 4.6 anomalies

```sql
CREATE TABLE anomalies (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  emitter       bytea    NOT NULL,
  kind          text     NOT NULL,          -- the failed check: decode, unregistered_emitter, registration_mismatch, ...
  detail        jsonb    NOT NULL            -- the decoded fields and what was expected
);
CREATE INDEX anomalies_block ON anomalies (dep, block_number DESC, log_index DESC);
```

One row per periphery log that failed to decode or failed a check (EVENTS.md 1.5). Book logs never write here: they
pause the chain.

### 4.7 batch_updates

```sql
CREATE TABLE batch_updates (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,              -- the BatchUpdated's
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,
  maker         bytea    NOT NULL,
  owner         bytea    NOT NULL,              -- attr(maker)
  slot          integer  NOT NULL,
  kind          smallint NOT NULL CHECK (kind IN (0, 1, 2, 3, 4)),
  acted         smallint NOT NULL CHECK (acted BETWEEN 0 AND 15),
  word_before   bytea    NOT NULL CHECK (octet_length(word_before) = 32),   -- W, as the state held it
  set_before    bytea    NOT NULL CHECK (octet_length(set_before) = 32),    -- B
  word_after    bytea    NOT NULL CHECK (octet_length(word_after) = 32),    -- W', the event's word
  set_after     bytea    NOT NULL CHECK (octet_length(set_after) = 32),     -- B', the event's set
  fee           numeric(78,0) NOT NULL,         -- F: the call's settled fees
  maker_part    numeric(78,0) NOT NULL,         -- part: the call's one maker part, as the chain paid it
  CHECK (maker_part <= fee)
) PARTITION BY RANGE (block_time);

CREATE INDEX batch_updates_slot  ON batch_updates (dep, market_id, version, maker, slot, block_number DESC, log_index DESC);
CREATE INDEX batch_updates_owner ON batch_updates (dep, owner, block_number DESC, log_index DESC);
CREATE INDEX batch_updates_block ON batch_updates USING brin (block_number);
```

One row per `BatchUpdated` (EVENTS.md 4.12), with its words before and after and the settled sub-orders' fees
[product]. A take changes a slot's main word without a `BatchUpdated`, so the words before a call cannot be
read off the previous row: `word_before` is the state's, fills since the last call applied. The per-sub-order fees and
their split maker parts are the call's `order_events` rows (`(dep, block_number, log_index)` is the join key); this row
keeps the chain's exact totals, which those rows split (ALGORITHMS.md 6.1): `Σ order_events.maker_part = maker_part`,
`Σ order_events.fee = fee`, and the pot grew by `fee − maker_part`.

### 4.8 account_mismatches

```sql
CREATE TABLE account_mismatches (
  dep             smallint NOT NULL,
  block_number    bigint   NOT NULL,          -- the batch's last block: its balance read (SYNC.md 5.4)
  block_time      timestamptz NOT NULL,
  batch_from      bigint   NOT NULL,          -- the batch's first block
  account         bytea    NOT NULL,          -- a registered clone or a listed router
  token_id        bigint   NOT NULL,
  read_before     bigint   NOT NULL,          -- the block of the previous read
  balance_before  numeric(78,0) NOT NULL,     -- A0
  balance_after   numeric(78,0) NOT NULL,     -- A1
  gross           numeric(78,0) NOT NULL,     -- G, signed
  external        numeric(78,0) NOT NULL      -- X, signed
);
CREATE INDEX account_mismatches_account ON account_mismatches (dep, account, block_number DESC);
CREATE INDEX account_mismatches_block ON account_mismatches (dep, block_number DESC);
```

One row per checked pair whose reconciliation failed (SYNC.md 5.4): `balance_after − balance_before ≠ gross + external`.
A healthy deployment has none, so any row is an alert and a defect to explain. A clone with a row, or with a
`mismatch_carry` row from an import (3.10), has its Hosting PnL reported unknown (ALGORITHMS.md 11.3), and a swap without
an event, of a take by a router in the window of a row of that router, its two sides (ALGORITHMS.md 10.1); both are
decided on read. A take's own flows (4.1) and a swap with an event are answered as they are stored.

### 4.9 flip_pair_events

A Flip to Make pair's life: one row per `PairSet` and `PairCancelled` that passed its checks (EVENTS.md 5.6), migration
`0007`:

```sql
CREATE TABLE flip_pair_events (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,              -- the PairSet's or the PairCancelled's
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  strategy      bytea    NOT NULL,
  clone         bytea    NOT NULL,              -- the strategy's broker
  owner         bytea    NOT NULL,              -- the strategy's owner (attribution, EVENTS.md 1.4)
  pair_id       bigint   NOT NULL,              -- uint32
  kind          smallint NOT NULL CHECK (kind IN (0, 1, 2, 3)),   -- hosted, updated, moved, cancelled
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,              -- the pair word's
  bid_pos       bigint   NOT NULL,
  ask_pos       bigint   NOT NULL,
  bid_tick      integer  NOT NULL,
  ask_tick      integer  NOT NULL,
  bid_amount    numeric(78,0) NOT NULL,         -- base wei: after a PairSet; before the cancels for a PairCancelled
  ask_amount    numeric(78,0) NOT NULL
);
CREATE INDEX flip_pair_events_pair  ON flip_pair_events (dep, strategy, pair_id, block_number, log_index);
CREATE INDEX flip_pair_events_owner ON flip_pair_events (dep, owner, block_number DESC, log_index DESC);
CREATE INDEX flip_pair_events_block ON flip_pair_events USING brin (block_number);
```

Not partitioned, as `flips` and `broker_transfers` are not: a pair is hosted, amended, moved or cancelled far less
often than an order fills, and `drop-history-month` never drops these rows, so a live pair's `hosted` row stays as long
as the pair (ALGORITHMS.md 11.5). A deployment imported from a snapshot has no row before its `history_from_block`.
`flip_pair_events_pair` serves a pair's hosting and last update (API.md 6.7), `flip_pair_events_owner` the History rows
(API.md 6.3).

### 4.10 swaps

One row a trade through a router (EVENTS.md 7.3; ALGORITHMS.md 10.1), its takes the `takes` rows of its block and
transaction whose `swap_log_index` is its `log_index`; migration `0009`:

```sql
CREATE TABLE swaps (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,              -- its event's; without an event, its last take's
  sub_index     integer  NOT NULL,              -- 0 with an event; without one, its last take's fill_count, above 0
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  sender        bytea    NOT NULL,              -- who sent the trade
  owner         bytea    NOT NULL,              -- attr(sender)
  flows_known   boolean  NOT NULL,              -- by the logs; without an event a read asks 4.8 too (ALGORITHMS.md 10.1)
  token_in      bytea    NULL,                  -- the pay side: null when it is not determined
  amount_in     numeric(78,0) NULL,
  native_in     boolean  NULL,
  payer         bytea    NULL,                  -- null too for native ETH that no log names the sender of
  token_out     bytea    NULL,                  -- the receive side: null when it is not determined
  amount_out    numeric(78,0) NULL,
  native_out    boolean  NULL,
  recipient     bytea    NULL,                  -- null too for native ETH out without an event, which no log follows
  kept          numeric(78,0) NULL,             -- of token_out, what stayed with the router; null: no event, or unknown
  channel       integer  NOT NULL CHECK (channel BETWEEN 0 AND 16777215),   -- 0: none
  executor      bytea    NULL,                  -- the contract a Traded called; null: no Traded
  fills_length  bigint   NULL,                  -- the length of the Traded's fills, bytes
  fills         bytea    NULL,                  -- its first 2,048 bytes, as logged (EVENTS.md 3.2)
  markets       bigint[] NOT NULL,              -- the markets of its takes, each once, ascending; none without a take
  CHECK (num_nulls(token_in, amount_in, native_in) IN (0, 3)),
  CHECK (num_nulls(token_out, amount_out, native_out) IN (0, 3)),
  CHECK (flows_known OR (token_in IS NULL AND token_out IS NULL)),
  CHECK (num_nulls(executor, fills_length, fills) IN (0, 3)),
  CHECK (octet_length(fills) = least(fills_length, 2048))
);
CREATE INDEX swaps_owner ON swaps (dep, owner, block_number DESC, log_index DESC, sub_index DESC);
CREATE INDEX swaps_block ON swaps (dep, block_number);
```

Tokens are addresses here, not ids: a swap of an executor alone may be of tokens the book has never listed, whose
metadata no one reads or waits for. `fills` is kept beside the executor's address because that contract alone says what
form it has and what it is worth: it is read when a swap is shown, of an executor that the reader knows.

Not partitioned, as `flips` and `broker_transfers` are not: a trade is one row however many orders it filled. When
`drop-history-month` has dropped its takes, no list reaches it any more (SYNC.md 7.4). `swaps_owner` serves the History
rows (API.md 6.3), whose filters `markets` and the two tokens answer without a look at `takes`: one address, an
aggregator's contract, can own very many. `swaps_block` serves rollback deletes. It is no BRIN index: the chains' blocks
stand side by side in the one table, at heights far apart, so that a range of it holds every chain's.

## 5. Partitions

`takes`, `fills`, `order_events` and `batch_updates` are partitioned by `block_time`, one partition per calendar month
in UTC, named `<table>_yYYYYmMM`:

```sql
CREATE TABLE IF NOT EXISTS takes_y2026m11 PARTITION OF takes
  FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00');
```

- Indexes are declared on the parent; PostgreSQL creates them on each partition.
- Before a batch is written, the writer makes sure a partition exists for the month of every block time in the batch,
  in a transaction of its own before the batch's (DDL in the batch's transaction would hold its locks for the whole
  batch). The month of the current head and `partitions_ahead` months after it are created at start and on the first
  batch of each month.
- **The month cache.** A writer remembers, in its process, the months whose partitions it has ensured, and
  runs the transaction above only for a batch with a block time in a month it does not remember (a commit a block, as
  the live mode makes, would otherwise pay its seven round trips every time). A month is remembered only once its
  transaction has committed. When `drop-history-month` drops a month (SYNC.md 7.4), its executor removes that month
  from the cache in the same step, so that a `resync-chain --from-start` replaying into that month creates its
  partitions again. A new writer starts with an empty cache, but for the months a planned handover's successor found
  complete while it prepared (SYNC.md 7.8): the month of a deployment's cursor time, whose four partitions it read in
  the catalog (`to_regclass`), which it remembers once it is the writer. Such a month stays: a drop takes only a month
  that ends 31 days before every deployment's cursor time (SYNC.md 7.4). The rules for the start and the first batch
  of each month above are unchanged.
- The DDL of partitions, their creation and the detaches and drops below, is serialized by one advisory lock for the
  whole database, `hashtextextended('olobook-indexer:partitions', 0)`, since partitions belong to the database, not to
  an instance. A writer takes it (a transaction-level lock in the creating transaction) before it creates a partition,
  and so does the transaction of a first start (SYNC.md 7.1 phase 2, a resync's included); `drop-history-month` holds it
  on a connection of its own from its first step to its last drop (SYNC.md 7.4). So no partition is created while a drop
  runs: creating one locks the parent table in a mode that would queue behind the detach, and every chain's batches with
  it. A batch that needs a partition that does not exist yet waits for the drop to end (with `partitions_ahead` above 0,
  only a batch far ahead of the head could). A writer that starts while a drop is still running, left by the writer
  before, creates no partition until it has finished that drop (SYNC.md 7.2 step 4).
- Dropping a month, by the `drop-history-month` command (SYNC.md 7.4), only for the oldest month and only after it has
  moved every deployment's coverage past it and kept each idle market's last take: for each of the four tables,
  `ALTER TABLE <t> DETACH PARTITION <t>_yYYYYmMM CONCURRENTLY`, then `DROP TABLE <t>_yYYYYmMM`. The detach takes
  only `SHARE UPDATE EXCLUSIVE` locks, so the batches' writes and the API's reads go on; it waits for the
  transactions using the table to end. It cannot run inside a transaction block (it commits twice inside it), and a
  stop between its two transactions leaves the partition **detach pending**, which `ALTER TABLE <t> DETACH PARTITION
  <t>_yYYYYmMM FINALIZE` completes. PostgreSQL allows one pending detach per table, so the command finalizes a pending
  one before anything else (SYNC.md 7.4). The API answers `410 gone` for a range in a dropped month (API.md 1.5).
- The small tables are not partitioned; `wallet_hourly` is trimmed by each batch (EVENTS.md 8; section 6 step 5).

## 6. Writes

Each batch is one transaction (SYNC.md 6.2), in this order:

1. `UPDATE chain_cursor SET ... WHERE dep = $1 AND epoch = $mine AND block_number = $expected AND block_hash =
   $expected_hash`; zero rows: roll back and exit (fencing).
2. `COPY ... FROM STDIN (FORMAT binary)` into `takes`, `fills`, `order_events`, `batch_updates`, `broker_transfers`,
   `flips`, `flip_pair_events`, `swaps`, `anomalies`, `account_mismatches` (rows of the batch, in position order).
3. Upserts of the changed state rows, table by table in the order of section 3 (parents before children), each table
   with one multi-row `INSERT ... ON CONFLICT (primary key) DO UPDATE SET <every non-key column> = EXCLUDED.<column>`;
   deletes of removed rows (`pair_defaults`, `fee_pots`).
4. `book_accounts` upserts (SYNC.md 5).
5. `wallet_hourly`: the batch's hourly rows (EVENTS.md 8) as the core's upserts, and the trim as the core's deletes,
   each by its full primary key: this deployment's rows of hours before its own `H − 23h`, which the prologue removes
   from the state (STATE.md 6.1). Every key carries `dep`, so a chain that syncs ahead never deletes the hours a chain
   still behind needs.
6. `tail_blocks`: insert the batch's tail blocks (one `UNNEST` insert); delete rows at or below the new finalized
   block. The delete runs only in a commit that moves the finalized block (`fc`, SYNC.md 4.1), and in a writer's first
   commit of a deployment, which does not know whether its predecessor's last commit moved it: every commit that moves
   it deletes every row at or below it, so no such row is left for a later commit to delete.
7. `COMMIT`.

Each deployment's commits run on one connection its task holds (SYNC.md 6.2): no commit acquires a
connection from the pool, so none pays the pool's test of a connection before it is lent. An empty block's commit is
four round trips: `BEGIN`, step 1, step 6's insert, `COMMIT`.

A rollback of the tail (SYNC.md 4.3) is one transaction too: the fencing update (moving the cursor back); the `rows`
lists of the undo records (STATE.md 6.2) applied newest block first, each entry from the last to the first: an upsert
of its previous row, or a `DELETE` by its full primary key when it is `Absent` (incarnation included: an orphaned
block's new incarnation is deleted, not left beside the restored one);
`DELETE FROM <history> WHERE dep = $1 AND block_number > $to` on each history table;
`DELETE FROM tail_blocks WHERE dep = $1 AND block_number > $to`.

**The time bound.** On the four tables partitioned by `block_time` (section 5), the delete also names the
earliest time of the blocks it rolls back, so that PostgreSQL prunes the partitions before it: `DELETE FROM <table>
WHERE dep = $1 AND block_number > $to AND block_time >= $earliest`, where `$earliest` is the least `block_time` of the
`tail_blocks` rows above `$to`, which the rollback reads anyway. Every history row above `$to` belongs to one of those
blocks and carries its time, so the bound holds by definition; it does not rest on block times never going back, which
nothing checks on the HTTP path (a header with an earlier time than its parent's would otherwise leave its rows behind
for good). The other history tables are not partitioned and keep the plain delete.

## 7. Reads

The queries behind each endpoint are listed with the endpoint (API.md). Every API read runs in a `REPEATABLE READ,
READ ONLY` transaction that first reads `chain_cursor`, so a response's rows and its `meta` are one commit's.
