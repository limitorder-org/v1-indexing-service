-- kind: additive
-- The snapshot block a deployment was imported at (SCHEMA.md 2.1; STATE.md 8.3, 8.6), null for one replayed from the
-- book's start: its order records hold no record that ended before the import. A new nullable column, so an image of
-- the same rebuild epoch without it runs on the migrated schema and its inserts leave it null.

ALTER TABLE deployments ADD COLUMN imported_block bigint NULL;
