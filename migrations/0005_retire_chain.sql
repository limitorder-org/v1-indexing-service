-- kind: additive
-- Widens commands.command's CHECK to admit 'retire-chain' (SCHEMA.md 2.5; SYNC.md 7.4): every value the old constraint
-- admitted still passes, so an older image of the same rebuild epoch keeps inserting its commands, and its writer ends
-- a retire-chain it claims failed (unknown_command).

ALTER TABLE commands
  DROP CONSTRAINT commands_command_check,
  ADD CONSTRAINT commands_command_check
    CHECK (command IN ('unpause', 'resync-chain', 'drop-history-month', 'export-snapshot', 'retire-chain'));
