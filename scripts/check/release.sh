#!/usr/bin/env bash
# R33: the test-only `fault-injection` feature (ACCEPTANCE.md 1) is in no release image. It is not a default feature,
# and the Dockerfile builds the binary without features; the release build compiles without it and holds no fault
# point's name.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

status=0
if awk '/^\[features\]/{f=1; next} /^\[/{f=0} f && /^default *=/' Cargo.toml | grep -q 'fault-injection'; then
  echo "R33: fault-injection is a default feature" >&2
  status=1
fi
# the Dockerfile's instructions with their continued lines joined (a backslash ends a continued line, spaces or tabs
# after it included, as Docker reads it): its builds of the dependencies (cargo chef cook) and of the binary
if awk '{ if (sub(/\\[ \t]*$/, "")) { line = line $0; next } print line $0; line = "" }' Dockerfile |
  grep -E 'cargo +(build|chef +cook).*(--features|--all-features|-F )'; then
  echo "R33: the Dockerfile builds with features" >&2
  status=1
fi
cargo build --release --locked --quiet
# the binary that build wrote, in the directory cargo builds into (CARGO_TARGET_DIR, a config's, or target/); none is
# a failure, never a pass
target=$(cargo metadata --format-version 1 --no-deps --locked | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
binary="$target/release/olobook-indexer"
if [ ! -f "$binary" ]; then
  echo "R33: no release binary at $binary to check" >&2
  exit 1
fi
# no fault point's name is in the release binary: the hooks expand to nothing without the feature
for point in OLOBOOK_FAULT after_commit_before_publish export_after_upload; do
  if LC_ALL=C grep -a -q "$point" "$binary"; then
    echo "R33: the release binary holds the fault point $point" >&2
    status=1
  fi
done
if [ "$status" -eq 0 ]; then echo "release: ok (built without features, no fault point)"; fi
exit "$status"
