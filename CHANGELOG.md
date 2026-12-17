# Changelog

What each release of the indexing service changes for an operator, newest first. Each release is the commit its tag
names: `vX.Y.Z` for a release, and `vX.Y.Z+N` for the same release published again with only its `v1-sdk` pin or its
public text changed. A new reducer version (`olobook.reducer_version`, the image's label) means an existing database is
built again from the chains (`docs/SYNC.md` 7.7).

## v0.11.0+1

- `olobook-core` from `v1-sdk` v0.5.1, the same reducer (version 5). The README says how the releases are tagged, and
  this changelog is new. Nothing else changes for an operator.

## v0.11.0

- Reducer version 5 (`olobook-core` from `v1-sdk` v0.5.0): the hourly values an owner's APR is computed from count the
  JIT orders of its flip-pending Flip to Make legs, at the other leg's tick (`docs/ALGORITHMS.md` 7.3, 9.2).

## v0.10.0+2

- `olobook-core` from `v1-sdk` v0.4.0, the same reducer (version 4). Nothing else changes for an operator.

## v0.10.0+1

- `olobook-core` from `v1-sdk` v0.3.1, the same reducer (version 4). Nothing else changes for an operator.

## v0.10.0

- Reducer version 4 (`olobook-core` from `v1-sdk` v0.3.0): a Flip to Make pair's life, its hosting, updates, moves and
  cancel, is kept (`flip_pair_events`, `docs/EVENTS.md` 5.6).
- `GET /v1/{chain}/accounts/{owner}/pairs` (`docs/API.md` 6.7): the owner's live Flip to Make pairs.
- An order gains `closed` and `pair` (3.1); an owner's balances gain `accounts` (6.1); its history gains the kinds
  `flip`, `batch_settle`, `pair_hosted`, `pair_updated`, `pair_moved` and `pair_cancelled` (6.3); its rebates gain
  `lifetime` (6.4).
- Two additive migrations: `0006_deployments_imported_block.sql` and `0007_flip_pair_events.sql`.

## v0.9.0+1

- `olobook-core` from `v1-sdk` v0.2.1, the same reducer (version 3). Nothing else changes for an operator.

## v0.9.0

- The first public release: reducer version 3, `olobook-core` from `v1-sdk` v0.2.0.
