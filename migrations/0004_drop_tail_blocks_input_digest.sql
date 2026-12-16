-- kind: contract
-- Drops tail_blocks.input_digest (SCHEMA.md 2.3), which migration 0002 added and which no release from 0.5.0 on reads
-- or writes. A contract migration (SCHEMA.md, opening section): release 0.5.1 ships it once 0.5.0 runs on every
-- environment. The column's CHECK constraint goes with it; the table is not rewritten.

ALTER TABLE tail_blocks DROP COLUMN input_digest;
