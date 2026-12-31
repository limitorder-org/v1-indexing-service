#!/usr/bin/env bash
# VERIFICATION.md 2, "Runs": which set of the attribution harness the gate runs. `full` when the change, its commits
# since its base and its uncommitted files alike, moves the pinned olobook-core commit (Cargo.toml; the attribution
# rules and the flows are the core's) or changes src/pipeline/reconcile.rs, the rows the harness reads (their writers
# src/store/rows/periphery.rs and history.rs; the takes and the swap rows P3 reads: src/store/rows/read_takes.rs and
# read_swaps.rs, src/api/account_history.rs) or the harness: tests/attribution/, tools/attribution/, the files it
# compiles in by `#[path]` (tests/acceptance/support/{actions,anvil,dump,metrics,service}.rs,
# tests/integration/support/pg.rs), and the contracts it places
# (tests/acceptance/fixtures/{router-6f0c2c8,told}.json); `smoke` otherwise. A rename counts as its two paths (`--no-renames`). The base is
# OLOBOOK_ATTRIBUTION_BASE, else origin/main; without it, `full`.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base_ref=${OLOBOOK_ATTRIBUTION_BASE:-origin/main}
if ! git rev-parse -q --verify "$base_ref^{commit}" > /dev/null; then
  echo "attribution: base $base_ref not found, so the full set" >&2
  echo full
  exit 0
fi
base=$(git merge-base HEAD "$base_ref")

harness='^(src/pipeline/reconcile\.rs$|src/store/rows/(periphery|history|read_takes|read_swaps)\.rs$'
harness+='|src/api/account_history\.rs$|tests/attribution/|tools/attribution/'
harness+='|tests/acceptance/support/(actions|anvil|dump|metrics|service)\.rs$|tests/integration/support/pg\.rs$'
harness+='|tests/acceptance/fixtures/(router-6f0c2c8|told)\.json$)'
changed=$( { git diff --no-renames --name-only "$base" --; git ls-files --others --exclude-standard; } \
  | grep -E "$harness" || true)
# a pin bump changes the olobook-core line of Cargo.toml; the diff's own ---/+++ header lines are not changes
pin=$(git diff --no-renames "$base" -- Cargo.toml | grep -vE '^(---|\+\+\+) ' | grep -E '^[-+].*olobook-core' || true)
if [ -n "$changed" ] || [ -n "$pin" ]; then
  echo full
else
  echo smoke
fi
