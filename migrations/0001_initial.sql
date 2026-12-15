-- kind: rebuild
-- The schema of docs/SCHEMA.md sections 2 to 4, as its DDL gives it. The first migration of a new, empty database,
-- so a rebuild one (SCHEMA.md, opening section): an image's rebuild epoch counts it. Partitions of the four
-- partitioned tables are not made here: the writer creates them at its start and ahead of each batch (SCHEMA.md 5).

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
  router                    bytea    NULL CHECK (octet_length(router) = 20),
  router_start_block        bigint   NULL,
  broker_factory            bytea    NULL CHECK (octet_length(broker_factory) = 20),
  broker_factory_start_block bigint  NULL,
  flip_factory              bytea    NULL CHECK (octet_length(flip_factory) = 20),
  flip_factory_start_block  bigint   NULL,
  history_from_block        bigint   NOT NULL,   -- the first block whose history rows exist (STATE.md 8.6)
  history_from_time         timestamptz NOT NULL, -- every block after this time has its history rows
  created_at                timestamptz NOT NULL DEFAULT now(),
  UNIQUE (chain_id, book)
);

CREATE TABLE chain_cursor (
  dep               smallint PRIMARY KEY REFERENCES deployments,
  block_number      bigint   NOT NULL,          -- last applied block
  block_hash        bytea    NOT NULL CHECK (octet_length(block_hash) = 32),
  block_time        timestamptz NOT NULL,
  finalized_number  bigint   NOT NULL,          -- last finalized block applied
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

CREATE TABLE tail_blocks (
  dep           smallint NOT NULL REFERENCES deployments,
  block_number  bigint   NOT NULL,
  block_hash    bytea    NOT NULL CHECK (octet_length(block_hash) = 32),
  parent_hash   bytea    NOT NULL CHECK (octet_length(parent_hash) = 32),
  block_time    timestamptz NOT NULL,
  undo          bytea    NOT NULL,            -- STATE.md 6.2, zstd-compressed
  PRIMARY KEY (dep, block_number)
);

CREATE TABLE instance_writer (
  instance      text PRIMARY KEY,           -- CONFIG.md service.instance
  endpoint      text NOT NULL,              -- the writer's API base URL (service.advertise)
  since         timestamptz NOT NULL,
  epoch         bigint NOT NULL,            -- raised by every new writer; fences its writes to `commands`
  heartbeat_at  timestamptz NOT NULL        -- set every 5 s by the writer from SYNC.md 7.2 step 2 on (SYNC.md 7.4)
);

CREATE TABLE commands (
  id               bigint   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,   -- also the order commands run in
  instance         text     NOT NULL,           -- CONFIG.md service.instance: whose writer runs it
  idempotency_key  text     NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 200),
  command          text     NOT NULL CHECK (command IN ('unpause', 'resync-chain', 'drop-history-month',
                                                        'export-snapshot')),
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

CREATE TABLE tokens (
  dep           smallint NOT NULL REFERENCES deployments,
  token_id      bigint   NOT NULL CHECK (token_id BETWEEN 1 AND 4294967295),
  address       bytea    NOT NULL CHECK (octet_length(address) = 20),
  symbol        text     NULL,
  name          text     NULL,
  decimals      smallint NULL CHECK (decimals BETWEEN 0 AND 255),
  registered_block bigint NOT NULL,
  metadata_block   bigint NOT NULL,             -- the head the metadata was read at (SYNC.md 5.3)
  PRIMARY KEY (dep, token_id),
  UNIQUE (dep, address)
);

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
  PRIMARY KEY (dep, market_id, version, pos, incarnation),
  FOREIGN KEY (dep, market_id, version) REFERENCES market_versions,
  CHECK ((queue_block IS NULL) = (queue_log_index IS NULL) AND (queue_block IS NULL) = (queue_sub_index IS NULL)),
  CHECK ((svt_best_tick IS NULL) = (svt_walk_base IS NULL)),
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

CREATE TABLE book_accounts (
  dep                 smallint NOT NULL REFERENCES deployments,
  owner               bytea    NOT NULL CHECK (octet_length(owner) = 20),   -- the account's address as on chain
  token_id            bigint   NOT NULL,
  balance             numeric(78,0) NULL CHECK (balance >= 0),   -- null: never read
  read_block          bigint   NULL,            -- the block it was read at; null: never read
  touched_block       bigint   NOT NULL,        -- the last block whose events touched it (EVENTS.md 1.6)
  PRIMARY KEY (dep, owner, token_id)
);

CREATE TABLE fee_pots (
  dep       smallint NOT NULL REFERENCES deployments,
  token_id  bigint   NOT NULL,
  amount    numeric(78,0) NOT NULL CHECK (amount > 0),
  PRIMARY KEY (dep, token_id)
);

CREATE TABLE brokers (
  dep             smallint NOT NULL REFERENCES deployments,
  clone           bytea    NOT NULL CHECK (octet_length(clone) = 20),
  owner           bytea    NOT NULL CHECK (octet_length(owner) = 20),
  paused          boolean  NOT NULL,
  strategy        bytea    NULL CHECK (octet_length(strategy) = 20),
  home_market_id  bigint   NULL,                 -- EVENTS.md 7.5
  home_tick       integer  NULL,                 -- the home-setting record's placed tick (EVENTS.md 7.5)
  unknown_transfers integer NOT NULL CHECK (unknown_transfers >= 0),  -- rows with attributed = false (EVENTS.md 7.4)
  created_block   bigint   NOT NULL,
  created_time    timestamptz NOT NULL,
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
  PRIMARY KEY (dep, strategy),
  UNIQUE (dep, broker),
  FOREIGN KEY (dep, broker) REFERENCES brokers
);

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

CREATE TABLE takes (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,
  taker         bytea    NOT NULL,              -- as logged (the router, a clone, a wallet)
  owner         bytea    NOT NULL,              -- EVENTS.md 7.2
  is_buy        boolean  NOT NULL,              -- buyBase
  base          numeric(78,0) NOT NULL,         -- baseAmount
  quote         numeric(78,0) NOT NULL,         -- before the fee
  fee           numeric(78,0) NOT NULL,
  fill_count    integer  NOT NULL,
  first_tick    integer  NOT NULL,
  last_tick     integer  NOT NULL,
  in_from       bytea    NULL,                  -- router takes (EVENTS.md 7.3): the paying wallet; the router = native ETH in
  out_to        bytea    NULL,                  -- the address delivered to; the router = unwrapped to ETH
  flows_known   boolean  NULL,                  -- not null exactly on router takes
  CHECK (flows_known IS NOT FALSE OR (in_from IS NULL AND out_to IS NULL))
) PARTITION BY RANGE (block_time);

CREATE INDEX takes_market ON takes (dep, market_id, block_number DESC, log_index DESC);
CREATE INDEX takes_owner  ON takes (dep, owner, block_number DESC, log_index DESC);
CREATE INDEX takes_tx     ON takes (dep, tx_hash);
CREATE INDEX takes_pos    ON takes (dep, block_number, log_index);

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

CREATE TABLE wallet_hourly (
  dep        smallint NOT NULL,
  owner      bytea    NOT NULL,
  market_id  bigint   NOT NULL,
  hour       timestamptz NOT NULL CHECK (date_trunc('hour', hour) = hour),
  value      numeric(78,0) NOT NULL,        -- quote wei, ALGORITHMS.md 9.2
  PRIMARY KEY (dep, owner, market_id, hour)
);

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

CREATE TABLE account_mismatches (
  dep             smallint NOT NULL,
  block_number    bigint   NOT NULL,          -- the batch's last block: its balance read (SYNC.md 5.4)
  block_time      timestamptz NOT NULL,
  batch_from      bigint   NOT NULL,          -- the batch's first block
  account         bytea    NOT NULL,          -- a registered clone or the router
  token_id        bigint   NOT NULL,
  read_before     bigint   NOT NULL,          -- the block of the previous read
  balance_before  numeric(78,0) NOT NULL,     -- A0
  balance_after   numeric(78,0) NOT NULL,     -- A1
  gross           numeric(78,0) NOT NULL,     -- G, signed
  external        numeric(78,0) NOT NULL      -- X, signed
);
CREATE INDEX account_mismatches_account ON account_mismatches (dep, account, block_number DESC);
CREATE INDEX account_mismatches_block ON account_mismatches (dep, block_number DESC);
