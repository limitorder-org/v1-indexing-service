-- kind: additive
-- Planned handovers (SCHEMA.md 2.6; SYNC.md 7.8): one row each, keyed by the instance and the epoch of the writer that
-- hands over. A new table, so an image without planned handovers runs on the migrated schema and ignores it.

CREATE TABLE handovers (
  instance      text        NOT NULL,
  epoch         bigint      NOT NULL,
  announced_at  timestamptz NOT NULL,
  successor     text        NULL,
  claimed_at    timestamptz NULL,
  ready_at      timestamptz NULL,
  taken_at      timestamptz NULL,
  PRIMARY KEY (instance, epoch),
  CHECK ((successor IS NULL) = (claimed_at IS NULL)),
  CHECK (successor IS NOT NULL OR (ready_at IS NULL AND taken_at IS NULL))
);
