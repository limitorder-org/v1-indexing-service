-- kind: additive
-- The global feed of fills and flips (SCHEMA.md 4.4; API.md 5.2): a page from a block on reads its own rows alone. The
-- table holds a row a leg a flip grew, so a plain build holds the writer's commits up for a moment only.

CREATE INDEX flips_feed ON flips (dep, block_number, log_index);
