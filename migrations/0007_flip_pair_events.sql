-- kind: additive
-- A Flip to Make pair's life (SCHEMA.md 4.9; EVENTS.md 5.6): one row per PairSet and PairCancelled that passed its
-- checks, with its kind and the legs' amounts. A new table, created empty with its indexes, so an older image of the
-- same rebuild epoch runs on the migrated schema and ignores it.

CREATE TABLE flip_pair_events (
  dep           smallint NOT NULL,
  block_number  bigint   NOT NULL,
  log_index     integer  NOT NULL,
  block_time    timestamptz NOT NULL,
  tx_hash       bytea    NOT NULL,
  strategy      bytea    NOT NULL,
  clone         bytea    NOT NULL,
  owner         bytea    NOT NULL,
  pair_id       bigint   NOT NULL,
  kind          smallint NOT NULL CHECK (kind IN (0, 1, 2, 3)),
  market_id     bigint   NOT NULL,
  version       integer  NOT NULL,
  bid_pos       bigint   NOT NULL,
  ask_pos       bigint   NOT NULL,
  bid_tick      integer  NOT NULL,
  ask_tick      integer  NOT NULL,
  bid_amount    numeric(78,0) NOT NULL,
  ask_amount    numeric(78,0) NOT NULL
);
CREATE INDEX flip_pair_events_pair  ON flip_pair_events (dep, strategy, pair_id, block_number, log_index);
CREATE INDEX flip_pair_events_owner ON flip_pair_events (dep, owner, block_number DESC, log_index DESC);
CREATE INDEX flip_pair_events_block ON flip_pair_events USING brin (block_number);
