-- kind: rebuild
-- Several routers, BrokerFactories and FlipStrategyFactories in one deployment, as lists of its state (SCHEMA.md 3.11;
-- STATE.md 2), in place of the columns of deployments that held one of each (2.1); the factory that made a clone or a
-- strategy, and several strategies of one clone (3.9); the pair an order was placed for, on its own row (3.5); and one row
-- for each trade through a router (4.10), which its takes name (4.1). The columns without a default need tables without a
-- row: a rebuild migration runs on a new, empty database alone.

CREATE TABLE sources (
  dep             smallint NOT NULL REFERENCES deployments,
  role            smallint NOT NULL CHECK (role IN (0, 1, 2)),    -- SCHEMA.md 1.3
  place           integer  NOT NULL CHECK (place >= 0),           -- in the role's list, from 0; the last is current
  address         bytea    NOT NULL CHECK (octet_length(address) = 20),
  broker_factory  bytea    NULL CHECK (octet_length(broker_factory) = 20),  -- whose clones a FlipStrategyFactory serves
  PRIMARY KEY (dep, role, place),
  CHECK ((role = 2) = (broker_factory IS NOT NULL))
);

ALTER TABLE deployments
  DROP COLUMN router,
  DROP COLUMN router_start_block,
  DROP COLUMN broker_factory,
  DROP COLUMN broker_factory_start_block,
  DROP COLUMN flip_factory,
  DROP COLUMN flip_factory_start_block;

ALTER TABLE pool_orders
  ADD COLUMN pair_strategy bytea NULL CHECK (octet_length(pair_strategy) = 20),  -- the pair the order was placed for
  ADD COLUMN pair_id bigint NULL,                                                -- (EVENTS.md 5.6); null: none
  ADD CHECK ((pair_strategy IS NULL) = (pair_id IS NULL));

ALTER TABLE brokers
  DROP COLUMN strategy,
  ADD COLUMN factory bytea NOT NULL CHECK (octet_length(factory) = 20);          -- the BrokerFactory that made it

ALTER TABLE flip_strategies
  DROP CONSTRAINT flip_strategies_dep_broker_key,
  ADD COLUMN factory bytea NOT NULL CHECK (octet_length(factory) = 20);          -- the FlipStrategyFactory that made it
CREATE INDEX flip_strategies_broker ON flip_strategies (dep, broker);

ALTER TABLE takes
  ADD COLUMN swap_log_index integer NULL,             -- router takes: the log_index of the swap they are a part of
  ADD CHECK ((flows_known IS NULL) = (swap_log_index IS NULL));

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
