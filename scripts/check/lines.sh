#!/usr/bin/env bash
# R7: a Rust file above 500 lines is a warning, above 800 a failure. Generated code and fixtures that must stay
# whole are listed, one path a line, in scripts/check/lines.allow.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

allow=scripts/check/lines.allow
warn=500
limit=800
status=0

while IFS= read -r file; do
  [ -f "$file" ] || continue
  if grep -qxF "$file" "$allow"; then continue; fi
  lines=$(wc -l < "$file" | tr -d ' ')
  if [ "$lines" -gt "$limit" ]; then
    echo "R7: $file has $lines lines (limit $limit)" >&2
    status=1
  elif [ "$lines" -gt "$warn" ]; then
    echo "R7 warning: $file has $lines lines (above $warn)"
  fi
done < <(git ls-files --cached --others --exclude-standard -- '*.rs')

if [ "$status" -eq 0 ]; then echo "file lengths: ok"; fi
exit "$status"
