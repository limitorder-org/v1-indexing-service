#!/usr/bin/env bash
# The gate of this repository's tree (CONTRIBUTING.md); a change is done when it passes. Every step fails the run; none
# is skipped. Tests that need PostgreSQL or anvil fail when it is missing. It reads the tree alone, never the history.
#
#   scripts/check.sh                  the whole gate: the three parts below, in this order
#   scripts/check.sh --part static    formatting, lints, doctests, expected results, dependencies, offline data and
#                                     the checks over the sources
#   scripts/check.sh --part tests     the test suite; with `--binaries acceptance` its acceptance binary alone
#                                     (tests/acceptance/), which builds only that binary and what it needs, with
#                                     `--binaries other` every other binary; with `--partition P` nextest's partition P
#                                     of those tests (slice:2/8)
#   scripts/check.sh --part release   the release build without test hooks (R33)
#
# CI (.github/workflows/check.yml) runs each part in a job of its own, and the tests in partitions of the acceptance
# binary and of the other binaries that together hold every test: the jobs together run exactly this script.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

usage() {
  echo "usage: scripts/check.sh [--part static|release|tests [--binaries acceptance|other] [--partition P]]" >&2
  exit 2
}

part=all
binaries=all
partition=""
while [ $# -gt 0 ]; do
  case $1 in
    --part) [ $# -ge 2 ] || usage; part=$2; shift 2 ;;
    --binaries) [ $# -ge 2 ] || usage; binaries=$2; shift 2 ;;
    --partition) [ $# -ge 2 ] || usage; partition=$2; shift 2 ;;
    *) usage ;;
  esac
done
case $part in
  all | static | release | tests) ;;
  *) usage ;;
esac
case $binaries in
  all | acceptance | other) ;;
  *) usage ;;
esac
if { [ -n "$partition" ] || [ "$binaries" != all ]; } && [ "$part" != tests ]; then
  echo "check: --binaries and --partition apply to --part tests only" >&2
  exit 2
fi

export OLOBOOK_REQUIRE_POSTGRES=1
export OLOBOOK_REQUIRE_ANVIL=1

step() { printf '\n== check: %s ==\n' "$1"; }

static() {
  step "rustfmt"
  cargo fmt --all --check

  step "clippy"
  cargo clippy --all-targets --all-features --locked -- -D warnings

  step "doctests"
  cargo test --doc --all-features --locked

  step "acceptance expected results (ACCEPTANCE 1)"
  python3 tests/acceptance/expected/compute.py --check

  step "cargo-deny"
  cargo deny --locked check --hide-inclusion-graph

  step "sqlx offline data (R32)"
  scripts/sqlx-prepare.sh --check

  step "migration kinds (SCHEMA opening section)"
  scripts/check/migrations.sh

  step "file lengths (R7)"
  scripts/check/lines.sh

  step "spec references (R4, R27)"
  scripts/check/spec-map.sh --check

  step "markers (R5, R16, R20, R28, R31, R32)"
  scripts/check/markers.sh

  step "the mutation script puts back what it changes"
  scripts/check/mutate-restore.sh
}

tests() {
  # the acceptance binary is selected as a target, so that cargo builds nothing else; the other binaries are its
  # complement, so that the two hold every test, a binary added later among the others
  local targets=() filter="" filtered=()
  case $binaries in
    acceptance) targets=(--test acceptance) ;;
    other)
      filter='not binary_id(olobook-indexer::acceptance)'
      filtered=(-E "$filter")
      ;;
  esac
  step "tests (nextest, binaries: $binaries${partition:+, partition $partition})"
  # VERIFICATION.md 2, "Runs": the attribution harness's full set when the change touches what it checks, its smoke set
  # otherwise (scripts/check/attribution-set.sh); OLOBOOK_ATTRIBUTION_FULL=1 or 0 in the environment chooses instead
  if [ -z "${OLOBOOK_ATTRIBUTION_FULL:-}" ]; then
    if [ "$(scripts/check/attribution-set.sh)" = full ]; then
      export OLOBOOK_ATTRIBUTION_FULL=1
    else
      export OLOBOOK_ATTRIBUTION_FULL=0
    fi
  fi
  if [ "$OLOBOOK_ATTRIBUTION_FULL" = 1 ]; then echo "attribution: the full set"; else echo "attribution: the smoke set"; fi
  if [ -n "$partition" ]; then
    # a partition holds one four-runs test at most (.config/nextest.toml): two would run one after the other. nextest
    # partitions the tests its filters select, so the partition is listed as it runs and then matched with the group
    local group shard four_runs
    group=$(cargo nextest list --all-features --locked ${targets[@]+"${targets[@]}"} \
      -E "${filter:+($filter) & }group(four-runs)" --message-format oneline)
    shard=$(cargo nextest list --all-features --locked ${targets[@]+"${targets[@]}"} ${filtered[@]+"${filtered[@]}"} \
      --partition "$partition" --message-format oneline)
    four_runs=$(grep -Fx -f <(printf '%s\n' "$group") <<< "$shard" || true)
    targets+=(--partition "$partition")
    if [ "$(grep -c . <<< "$four_runs")" -gt 1 ]; then
      printf 'check: partition %s holds these four-runs tests, which would run one after the other:\n%s\n' \
        "$partition" "$four_runs" >&2
      echo "check: keep them consecutive in name order and no more than CI's acceptance shards (check.yml)" >&2
      exit 1
    fi
  fi
  cargo nextest run --all-features --locked ${targets[@]+"${targets[@]}"} ${filtered[@]+"${filtered[@]}"}
}

release() {
  step "release build without test hooks (R33)"
  scripts/check/release.sh
}

case $part in
  all) static; tests; release ;;
  static) static ;;
  tests) tests ;;
  release) release ;;
esac

if [ "$part" = all ]; then
  printf '\n== check: ok ==\n'
else
  printf '\n== check: %s ok ==\n' "$part"
fi
