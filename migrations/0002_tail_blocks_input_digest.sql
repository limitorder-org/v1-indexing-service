-- kind: additive
-- (live 2) Each tail block's input digest (SCHEMA.md 2.3; SYNC.md 3.7), which the audit compares (SYNC.md 12). A
-- nullable column, so an image without pushes runs on the migrated schema and writes null; a null digest is a row such
-- an image wrote, whose blocks were all agreed over HTTP, and counts as verified (SYNC.md 12.1).

ALTER TABLE tail_blocks ADD COLUMN input_digest bytea NULL CHECK (octet_length(input_digest) = 32);
