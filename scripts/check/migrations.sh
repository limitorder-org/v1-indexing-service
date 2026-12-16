#!/usr/bin/env bash
# SCHEMA.md, opening section: every migration file starts with a line naming its kind, `-- kind: additive`,
# `-- kind: contract` or `-- kind: rebuild`, and CI rejects a file without one. Files are numbered NNNN_name.sql. The
# rebuild epoch counts the rebuild migrations.
#
# A contract migration holds only `ALTER TABLE <t> DROP COLUMN <c>` and `DROP TABLE <t>` statements, one each, with
# plain lower-case names. migrations/RELEASED lists the contract migrations a release has shipped, one file name a line
# (`#` starts a comment), each once. One it does not list is new: neither the tree (its tracked and untracked files)
# nor the previous release may name a table or column it drops, as a whole word in any case, outside migrations/ and
# docs/, since the previous release keeps running beside the new one while the migration drops what it names (SYNC.md
# 7.7). A listed one was checked when it was new.
#
#   migrations.sh          the tree alone: the kinds, the statements, the list, and the tree's names of what a new
#                          contract migration drops (scripts/check.sh)
#   migrations.sh --tags   also the release tags: a release is a tag vX.Y.Z that HEAD
#                          contains (a pre-release tag such as v1.2.3-rc.1 is not a release). A contract migration is
#                          shipped when a release not on HEAD holds it (a tag on HEAD is the release that ships it),
#                          and the list names exactly the shipped ones. A new one's previous release is the newest
#                          release whose tree does not hold it: it needs one, and that release names nothing it drops.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

with_tags=0
case "${1:-}" in
  "") ;;
  --tags) with_tags=1 ;;
  *)
    echo "usage: scripts/check/migrations.sh [--tags]" >&2
    exit 2
    ;;
esac

ident='[a-z_][a-z0-9_]*'
drop_column="^ALTER TABLE ($ident) DROP COLUMN ($ident)\$"
drop_table="^DROP TABLE ($ident)\$"
list=migrations/RELEASED

# Sets `found` to each path:line that names $2 as a whole word in any case (as SQL reads an unquoted name) outside
# migrations/ and docs/, in the tag $1, or in the working tree's tracked and untracked files when $1 is empty; true
# when there is one.
names() {
  local code=0 where
  if [ -z "$1" ]; then where=--untracked; else where=$1; fi
  found=$(git grep -n -i -w -e "$2" "$where" -- . ':!migrations/' ':!docs/') || code=$?
  if [ "$code" -gt 1 ]; then
    echo "migrations: git grep failed looking for $2" >&2
    exit 2
  fi
  [ "$code" -eq 0 ]
}

status=0
rebuilds=0

# the list's entries, each a contract migration of migrations/ named once
released=" "
if [ -f "$list" ]; then
  while IFS= read -r entry || [ -n "$entry" ]; do
    entry=${entry%%#*}
    entry="${entry#"${entry%%[![:space:]]*}"}"
    entry="${entry%"${entry##*[![:space:]]}"}"
    if [ -z "$entry" ]; then continue; fi
    if [[ "$released" == *" $entry "* ]]; then
      echo "migrations: $list names $entry twice" >&2
      status=1
    elif [ ! -f "migrations/$entry" ] || [ "$(head -n 1 "migrations/$entry")" != "-- kind: contract" ]; then
      echo "migrations: $list names $entry, which is no contract migration of migrations/" >&2
      status=1
    fi
    released+="$entry "
  done < "$list"
fi

if [ "$with_tags" -eq 1 ]; then
  head=$(git rev-parse HEAD)
  # the releases HEAD contains, newest first; pre-release tags are not releases
  tags=$(git tag --merged HEAD --sort=-v:refname --list 'v[0-9]*' | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' || true)
fi
for file in migrations/*.sql; do
  name=$(basename "$file")
  if ! [[ "$name" =~ ^[0-9]{4}_[a-z0-9_]+\.sql$ ]]; then
    echo "migrations: $name is not named NNNN_name.sql" >&2
    status=1
  fi
  case "$(head -n 1 "$file")" in
    "-- kind: additive") continue ;;
    "-- kind: rebuild") rebuilds=$((rebuilds + 1)); continue ;;
    "-- kind: contract") ;;
    *)
      echo "migrations: $name does not start with -- kind: additive, -- kind: contract or -- kind: rebuild" >&2
      status=1
      continue
      ;;
  esac

  # the statements: whole-line comments and blank lines dropped, split at each `;`, white space collapsed
  dropped=()
  body=$(grep -v -E '^[[:space:]]*(--|$)' "$file" | tr '\n' ' ' | tr -s '[:space:]' ' ' || true)
  IFS=';' read -r -a statements <<< "$body"
  for statement in ${statements[@]+"${statements[@]}"}; do
    statement="${statement#"${statement%%[![:space:]]*}"}"
    statement="${statement%"${statement##*[![:space:]]}"}"
    if [ -z "$statement" ]; then continue; fi
    if [[ "$statement" =~ $drop_column ]]; then
      dropped+=("${BASH_REMATCH[2]}")
    elif [[ "$statement" =~ $drop_table ]]; then
      dropped+=("${BASH_REMATCH[1]}")
    else
      echo "migrations: $name is a contract migration, which holds only ALTER TABLE <t> DROP COLUMN <c> and" \
        "DROP TABLE <t>: not $statement" >&2
      status=1
    fi
  done
  if [ "${#dropped[@]}" -eq 0 ]; then
    echo "migrations: $name is a contract migration that drops nothing" >&2
    status=1
    continue
  fi

  listed=0
  if [[ "$released" == *" $name "* ]]; then listed=1; fi
  if [ "$with_tags" -eq 0 ]; then
    # a listed one was checked when it was new
    if [ "$listed" -eq 1 ]; then continue; fi
  else
    # its previous release; or a release before HEAD shipped it, and it was checked when it was new (a tag on HEAD
    # holding it is the release that ships it)
    previous=
    shipped=0
    for tag in $tags; do
      if ! git cat-file -e "$tag:migrations/$name" 2> /dev/null; then
        previous=$tag
        break
      elif [ "$(git rev-parse "$tag^{commit}")" != "$head" ]; then
        shipped=1
        break
      fi
    done
    if [ "$shipped" -eq 1 ]; then
      if [ "$listed" -eq 0 ]; then
        echo "migrations: $name is a contract migration that the release $tag shipped: list it in $list" >&2
        status=1
      fi
      continue
    elif [ "$listed" -eq 1 ]; then
      echo "migrations: $list names $name, which no release before HEAD shipped" >&2
      status=1
    fi
    if [ -z "$previous" ]; then
      echo "migrations: $name is a contract migration, which needs a previous release (a release tag HEAD contains" \
        "without it)" >&2
      status=1
      continue
    fi
  fi
  for dropped_name in "${dropped[@]}"; do
    if names "" "$dropped_name"; then
      echo "migrations: $name drops $dropped_name, which the tree still names:" >&2
      echo "$found" | sed 's/^/  /' >&2
      status=1
    fi
    if [ "$with_tags" -eq 1 ]; then
      if names "$previous" "$dropped_name"; then
        echo "migrations: $name drops $dropped_name, which the previous release $previous still names (a contract" \
          "migration ships only after a release that no longer names what it drops):" >&2
        echo "$found" | sed 's/^/  /' >&2
        status=1
      fi
    fi
  done
done
if [ "$status" -eq 0 ]; then
  if [ "$with_tags" -eq 1 ]; then
    echo "migrations: ok with the release tags (rebuild epoch $rebuilds)"
  else
    echo "migrations: ok (rebuild epoch $rebuilds)"
  fi
fi
exit "$status"
