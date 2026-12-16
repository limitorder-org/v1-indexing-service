#!/usr/bin/env bash
# Counts and refusals over the Rust sources:
#   R5   no module named utils, helpers, common or misc;
#   R16  anyhow only in the binary (src/main.rs);
#   R20  no #[allow] (use #[expect(lint, reason = "...")]), no #[ignore] without its reason;
#   R31  test seams are named *_for_test and live in a test_support module;
#   R32  dynamic SQL (`sqlx::query(`, `query_as(`, `query_scalar(`, `AssertSqlSafe`, `copy_in_raw`) only in the
#        modules listed below, outside tests;
#   R18  each saturating_* or wrapping_* call in src/ has a comment within the 8 lines above it (or on its line)
#        saying why it cannot cross its bound.
# It prints the counts of TODO, #[ignore], #[allow] and #[expect] (by lint).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

status=0
fail() { printf '%s\n' "$1" >&2; status=1; }

files=$(git ls-files --cached --others --exclude-standard -- '*.rs' | while IFS= read -r f; do [ -f "$f" ] && echo "$f"; done)
src=$(printf '%s\n' "$files" | grep -E '^src/' || true)
count() { printf '%s\n' "$files" | xargs grep -hoE "$1" | wc -l | tr -d ' '; }

# R5
if hits=$(printf '%s\n' "$files" | grep -E '(^|/)(utils|helpers|common|misc)(\.rs|/)'); then
  fail "R5: modules named after no domain:"$'\n'"$hits"
fi

# R16
if hits=$(printf '%s\n' "$src" | grep -vxF src/main.rs | xargs grep -nE '\banyhow\b'); then
  fail "R16: anyhow outside the binary:"$'\n'"$hits"
fi

# R20
if hits=$(printf '%s\n' "$files" | xargs grep -nE '#!?\[allow\('); then
  fail "R20: #[allow] (use #[expect(lint, reason = \"...\")]):"$'\n'"$hits"
fi
if hits=$(printf '%s\n' "$files" | xargs grep -nE '#\[ignore\]'); then
  fail "R20: #[ignore] without its reason (#[ignore = \"...\"]):"$'\n'"$hits"
fi

# R31
if hits=$(printf '%s\n' "$files" | xargs grep -nE 'fn [a-z0-9_]+_for_test\b' | grep -vE '(^|/)test_support(\.rs|/)'); then
  fail "R31: a *_for_test function outside a test_support module:"$'\n'"$hits"
fi

# R32: the modules that may build SQL at run time, each covered by a Postgres test.
dynamic_sql_allowed='^src/(store/migrate|store/partitions|store/rows/history|commands/drop_month|commands/resync)\.rs:'
if hits=$(printf '%s\n' "$src" | xargs grep -nE 'sqlx::query(_as|_scalar)?\(|AssertSqlSafe|copy_in_raw' \
  | grep -vE "$dynamic_sql_allowed"); then
  fail "R32: dynamic SQL outside the listed modules (use sqlx::query! and its kin):"$'\n'"$hits"
fi

# R18
bounded=$(printf '%s\n' "$src" | xargs awk '
  FNR == 1 { delete recent }
  /^mod tests \{/ { nextfile }
  { recent[FNR] = $0 }
  /(saturating|wrapping)_[a-z]+\(/ {
    commented = ($0 ~ /\/\//)
    for (i = FNR - 8; i < FNR && !commented; i++) if ((i in recent) && recent[i] ~ /^[ \t]*\/\//) commented = 1
    printf "%s:%d:%s\n", FILENAME, FNR, (commented ? "ok" : "uncommented")
  }')
if hits=$(printf '%s\n' "$bounded" | grep ':uncommented$'); then
  fail "R18: a saturating or wrapping call without a comment saying why it is bounded:"$'\n'"$hits"
fi

echo "markers: TODO $(count 'TODO|FIXME|XXX'), #[ignore] $(count '#\[ignore'), #[allow] $(count '#!?\[allow\('), #[expect] $(count '#!?\[expect\(')"
printf '%s\n' "$files" | xargs grep -hoE '#!?\[expect\([a-z_:]+' | sed -E 's/#!?\[expect\(//' | sort | uniq -c | sed 's/^/  expect /' || true
echo "markers: saturating_/wrapping_ calls in src/: $(printf '%s\n' "$bounded" | grep -c . || true)"
if [ "$status" -eq 0 ]; then echo "markers: ok"; fi
exit "$status"
