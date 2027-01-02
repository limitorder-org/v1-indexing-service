-- kind: additive
-- The rows that an owner's History and rebates are made of (SCHEMA.md 3.5, 3.6, 4.3; API.md 6.3, 6.4), each read by an
-- index that holds them alone: an owner that replaces its quotes every few blocks writes rows by the hundred thousand,
-- few of which settle fills. Plain builds: PostgreSQL builds the index of a partitioned table no other way, and each
-- holds the writer's commits up for one pass over its table.

CREATE INDEX order_events_owner_settles ON order_events (dep, owner, block_number DESC, log_index DESC, sub_index DESC,
  seq DESC) WHERE kind < 10 AND (kind < 2 OR filled_paid > 0);
CREATE INDEX order_events_owner_batch_settles ON order_events (dep, owner, block_number DESC, log_index DESC)
  WHERE kind >= 10 AND filled_paid > 0;
CREATE INDEX pool_orders_owner_paid ON pool_orders (dep, owner, market_id) INCLUDE (maker_part_total)
  WHERE status IN (3, 4) AND maker_part_total > 0;
CREATE INDEX batch_orders_owner_paid ON batch_orders (dep, owner, market_id) INCLUDE (maker_part_total)
  WHERE status IN (3, 4) AND maker_part_total > 0;
