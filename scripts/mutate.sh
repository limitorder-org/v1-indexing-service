#!/usr/bin/env bash
# Runs the mutation table, scripts/mutations.tsv, or the table OLOBOOK_MUTATIONS names: each row changes one line of a
# file (its text must occur once in its file), builds, runs the row's nextest filter, which must fail, and puts the file
# back (below). A row whose file is `olobook-core:<path>` changes a file of olobook-core, the attribution rules among
# them (VERIFICATION.md 2): a run with such a row copies the workspace of the core at the rev Cargo.toml pins, from
# cargo's checkout of it, under its target directory (`olobook-core/`, made afresh each run), changes the row's file
# there, and builds every target of the run, the unmutated tree's too, with cargo's `paths` override of olobook-core by
# that copy, which leaves Cargo.lock as it is. A row that does not build is reported as such and counts as not caught,
# as does one whose filter matches no test ("matches no test": the listing below finds none, or nextest runs none, its
# exit code 4). Queries are checked against a temporary database migrated with migrations/ (SQLX_OFFLINE=false), so a
# mutated query compiles; the admin connection is OLOBOOK_TEST_PG_URL (default postgres://localhost/postgres), the
# database olobook_test_mutate_<pid>, and nothing else is touched. Not part of the gate: run it whole when a change may
# weaken the tests, or with rows' ids to run those rows alone. Prints a Markdown table; exits 1 when a row survived, did
# not build or matches no test. Each row's tests run in nextest's `mutate` profile (.config/nextest.toml): a test that
# hangs is stopped after 5 minutes, and the row is reported as caught by the timeout.
#
# Before a row changes its file, the script records the file's path, its bytes and the bytes the row writes in the
# checkout's git directory (`git rev-parse --git-path mutate`, outside the tree), and it puts the file back from those
# bytes, not from git, so that a file with uncommitted changes comes back with them: at the row's end, when the script
# exits on an error, at once on INT, TERM, HUP or a hard timeout's ALRM, before it stops the row's command (`stopped`),
# and, after a run that could not (SIGKILL, a crash), when the script next starts, which says so. It puts back only a
# file that holds the bytes the row wrote, or that a write of its own left cut short: a file changed since is left as it
# is with its record, and the script stops (exit 2) naming the record. A run first claims the checkout, and stops (exit
# 2) when another run holds it. scripts/check/mutate-restore.sh checks this.
#
# Each row builds and runs only the test targets its filter can match. At the start the unmutated tree is built whole
# and its tests listed once (`cargo nextest list`); a filter made of `test(...)` terms joined by `|`, each matcher the
# default contains, `~` contains, `=` equal or `/regex/`, selects the targets holding a test it matches (`--lib`,
# `--bin`, `--test`), and only they are built (`cargo test --no-run`) and run; one that matches no listed test is
# neither built nor run. A filter of any other form builds and runs every target, and the script says so on stderr.
# "Did not build" therefore means that one of the row's own targets did not build: a mutation that breaks only a target
# the row does not run (a test crate that names the mutated item, say) is not reported as not building, and its row is
# judged by the tests it names.
#
# The script builds in a target directory of its own, `target/mutate` (OLOBOOK_MUTATE_TARGET names another, which no
# other build may use), whatever CARGO_TARGET_DIR says: a first run builds the tree there from nothing. After each row,
# the object files (`*.rcgu.o`) under its build-script outputs (`*/build/*/out/`) older than the row's start are
# deleted: every rebuild leaves a new set there, about 0.4 GB a row, while a link uses only the set its own build wrote,
# so the old ones would fill the disk over a table of hundreds of rows. Nothing else in the target directory is touched.
#
# Nothing else may build in that target directory while the script runs, which is why it is the script's own: a target
# directory several checkouts or builds share through CARGO_TARGET_DIR is never pruned. The deletion is safe only
# between two builds. A build hard-links the objects it reuses from rustc's incremental cache into those directories,
# with their old times, and saves the objects it compiles into the cache from there; one deleted while a build still
# needs it fails that build and can leave the cache recording a unit without its object, so that every later build fails
# (`cached cgu ... should have an object file, but doesn't`) until the incremental cache is removed.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

only=" $* "
table=${OLOBOOK_MUTATIONS:-scripts/mutations.tsv}
admin=${OLOBOOK_TEST_PG_URL:-postgres://localhost/postgres}
name=olobook_test_mutate_$$
url=${admin%/*}/$name

# The run's record (above): `lock`, a link to the run's pid, which claims the checkout; and while a row's change is
# applied, `row`: the file's path, its bytes before the row (`original`) and the bytes the row writes (`mutated`), with
# `writing` while the script writes the file.
state=$(git rev-parse --git-path mutate)
kept=0

# Claims the checkout for this run with a link made in one step with its pid, so that two runs started together find
# one claim between them. A claim whose run is gone is renamed away by one taker, which puts back a claim another run
# made meanwhile; a run that finds a live claim stops (exit 2).
claim() {
  local pid taken tries=0
  until mkdir -p "$state" && ln -s "$$" "$state/lock" 2> /dev/null; do
    tries=$((tries + 1))
    if [[ "$tries" -gt 100 ]]; then
      echo "mutate: $state/lock could not be made" >&2
      exit 2
    fi
    pid=$(readlink "$state/lock" 2> /dev/null) || continue
    if [[ "$pid" != "$$" ]] && kill -0 "$pid" 2> /dev/null && ps -p "$pid" -o command= | grep -q 'mutate\.sh'; then
      echo "mutate: run $pid is still running in this checkout" >&2
      exit 2
    fi
    mv "$state/lock" "$state/lock.stale.$$" 2> /dev/null || continue
    taken=$(readlink "$state/lock.stale.$$" 2> /dev/null) || taken=$pid
    rm -f "$state/lock.stale.$$"
    if [[ "$taken" != "$pid" ]]; then ln -s "$taken" "$state/lock" 2> /dev/null || true; fi
  done
}

# Puts back the file of the recorded row from its bytes before the row and removes the row's record in one step; a file
# that holds neither those bytes nor the row's, with no write of the script's own cut short, is left as it is with its
# record.
restore() {
  local file
  [[ -d "$state/row" ]] || return 0
  file=$(cat "$state/row/path")
  if ! cmp -s "$state/row/original" "$file"; then
    if [[ ! -e "$state/row/writing" ]] && ! cmp -s "$state/row/mutated" "$file"; then
      echo "mutate: $file changed after its row's change, so it is left as it is; its bytes before the row are" \
        "$state/row/original: undo the row's change by hand, then delete $state/row" >&2
      kept=1
      return 1
    fi
    if ! { touch "$state/row/writing" && cp "$state/row/original" "$file"; }; then
      echo "mutate: $file could not be put back from $state/row/original" >&2
      kept=1
      return 1
    fi
  fi
  if ! { rm -rf "$state/done" && mv "$state/row" "$state/done"; }; then
    echo "mutate: the record $state/row could not be removed" >&2
    kept=1
    return 1
  fi
  rm -rf "$state/done"
}

# Starts the record of a row's change of the file $1 in $state/next, with its bytes before the row; the caller writes
# the bytes the row writes into $state/next/mutated, and apply makes the change.
record() {
  rm -rf "$state/next"
  mkdir "$state/next"
  printf '%s\n' "$1" > "$state/next/path"
  cp "$1" "$state/next/original"
}

# Completes the record started by record and writes the row's bytes into the file $1.
apply() {
  mv "$state/next" "$state/row"
  touch "$state/row/writing"
  cp "$state/row/mutated" "$1"
  rm "$state/row/writing"
}

# Puts back the row's file unless it was kept, drops the database with the signals' default handling, so that a psql
# that does not end can be stopped, and gives up the claim last.
cleanup() {
  trap '' INT TERM HUP
  if [[ "$kept" == 0 ]]; then restore || true; fi
  rm -rf "$state/next"
  trap - INT TERM HUP
  psql "$admin" -q -c "DROP DATABASE IF EXISTS $name WITH (FORCE)" > /dev/null 2>&1 || true
  if [[ "$(readlink "$state/lock" 2> /dev/null)" == "$$" ]]; then rm -f "$state/lock"; fi
  rmdir "$state" 2> /dev/null || true
}

# The row's command, while `run` waits for it; and the signal that stopped the run, once one did.
job=""
signalled=""

# Runs a row's command in the background and waits for it: its status. Bash runs a signal's trap only once its
# foreground command ended, but at once within `wait`; and with no trap it acts on SIGINT only when its command died of
# it, so a command that takes the signal itself and goes on, or one that ends of itself just as the signal comes, would
# leave the run going with the row's change in its file. The command is given back SIGINT's default (perl), which bash
# makes a background command ignore, so that a terminal's SIGINT still reaches it as it reached a foreground one. When
# a signal's trap stopped the command (`stopped`), the run waits for the command to end here, outside the trap, and
# ends by the signal: a `wait` inside a trap that interrupted a `wait`, for a command that ended with the signal, can
# wait for ever on Linux's bash.
run() {
  perl -e '$SIG{INT} = "DEFAULT"; exec @ARGV or die "mutate: $ARGV[0]: $!\n"' "$@" &
  job=$!
  local status=0
  wait "$job" || status=$?
  if [[ -n "$signalled" ]]; then
    wait "$job" 2> /dev/null || true
    ended "$signalled"
  fi
  job=""
  return "$status"
}

# Cleans up and exits by the signal $1.
ended() {
  cleanup
  trap - EXIT INT TERM HUP ALRM
  kill -s "$1" "$$"
}

# A signal's trap: puts the row's file back and drops its record first; then stops the row's command with the processes
# it started (cargo's rustc, nextest's tests), which a signal to the script alone does not reach, and leaves the rest
# to `run`, which waits for it; with no command running, it ends the run itself.
stopped() {
  trap '' INT TERM HUP ALRM
  signalled=$1
  echo "mutate: stopped by SIG$1" >&2
  if [[ "$kept" == 0 ]]; then restore || true; fi
  rm -rf "$state/next"
  if [[ -n "$job" ]]; then
    pkill -TERM -P "$job" 2> /dev/null || true
    kill -TERM "$job" 2> /dev/null || true
  else
    ended "$1"
  fi
}

claim
trap cleanup EXIT
for signal in INT TERM HUP ALRM; do
  # shellcheck disable=SC2064 # the trap names its own signal now
  trap "stopped $signal" "$signal"
done
rm -rf "$state/next" "$state/done"
if [[ -d "$state/row" ]]; then
  file=$(cat "$state/row/path")
  if cmp -s "$state/row/original" "$file"; then changed=0; else changed=1; fi
  restore || exit 2
  if [[ "$changed" == 1 ]]; then
    echo "mutate: put $file back from the record that a run stopped mid-row left" >&2
  fi
fi

psql "$admin" -q -v ON_ERROR_STOP=1 -c "CREATE DATABASE $name" > /dev/null
DATABASE_URL=$url cargo sqlx migrate run --source migrations > /dev/null
export DATABASE_URL=$url SQLX_OFFLINE=false OLOBOOK_REQUIRE_POSTGRES=1 OLOBOOK_REQUIRE_ANVIL=1
# the attribution harness's full set (VERIFICATION.md 2, "Runs"): a fixed seed's run of 250 transactions, not the smoke
# set's 60, which reaches what a row's mutation breaks (P6's cancelled pairs, say) more surely
export OLOBOOK_ATTRIBUTION_FULL=${OLOBOOK_ATTRIBUTION_FULL:-1}

logs=$(mktemp -d)
# the script's own target directory, which no other build uses (above)
target=${OLOBOOK_MUTATE_TARGET:-target/mutate}
export CARGO_TARGET_DIR=$target

# olobook-core's copy, when a row of the run changes the core (above): every cargo call below takes `${core_config[@]}`
core_prefix=olobook-core:
core_config=()
core=""
while IFS=$'\t' read -r id file _; do
  [[ -z "$id" || "$id" == \#* ]] && continue
  [[ "$only" != "  " && "$only" != *" $id "* ]] && continue
  [[ "$file" == "$core_prefix"* ]] && core=$PWD/$target/olobook-core
done < "$table"
if [[ -n "$core" ]]; then
  manifest=$(cargo metadata --locked --offline --format-version 1 | python3 -I -c '
import json, sys
print(next(p["manifest_path"] for p in json.load(sys.stdin)["packages"] if p["name"] == "olobook-core"))')
  root=$(cd "$(dirname "$manifest")/../.." && pwd)
  rm -rf "$core"
  mkdir -p "$core"
  cp "$root/Cargo.toml" "$root/Cargo.lock" "$core/"
  cp -R "$root/crates" "$core/"
  core_config=(--config "paths=[\"$core/crates/olobook-core\"]")
  echo "mutate: olobook-core from $root, copied to $core" >&2
fi
# nextest's exit code when the filter matches no test (with --no-tests=fail)
NO_TESTS=4

# Deletes the build-script outputs' object files older than `$1`, a file touched when the row began.
prune() {
  [[ -d "$target" ]] || return 0
  if ! find "$target" -type f -name '*.rcgu.o' -path '*/build/*/out/*' ! -newer "$1" -delete; then
    echo "mutate: the old object files under $target could not all be deleted" >&2
  fi
}

# The unmutated tree, built whole, and its tests by target: what each row's filter selects from.
started=$SECONDS
if ! cargo test --no-run --all-features --locked -q ${core_config[@]+"${core_config[@]}"} > "$logs/unmutated.build" 2>&1; then
  echo "mutate: the unmutated tree does not build (log: $logs/unmutated.build)" >&2
  exit 2
fi
listed=1
if ! cargo nextest list --all-features --locked ${core_config[@]+"${core_config[@]}"} --message-format json \
  > "$logs/list.json" 2> "$logs/list.err"; then
  echo "mutate: the tests could not be listed, every row builds and runs every target (log: $logs/list.err)" >&2
  listed=0
fi
echo "mutate: the unmutated tree built and listed in $((SECONDS - started)) s" >&2

# Prints the cargo target options of the targets holding a test `filter` matches, one a line, after a first line
# `some`; `none` when it matches no listed test; or `all` and why, when the filter is not one this script reads.
cat > "$logs/select.py" <<'PY'
import json, re, sys
listing, expr = sys.argv[1:]

def all_targets(why):
    print("all")
    print(why)
    sys.exit(0)

matchers = []
for term in expr.split("|"):
    term = term.strip()
    found = re.fullmatch(r"test\(([^()]*)\)", term)
    if not found:
        all_targets(f"the filter term '{term}' is not test(...)")
    arg = found.group(1)
    if len(arg) >= 2 and arg.startswith("/") and arg.endswith("/"):
        pattern = re.compile(arg[1:-1])
        matchers.append(lambda name, p=pattern: p.search(name) is not None)
    elif arg.startswith("="):
        matchers.append(lambda name, s=arg[1:]: name == s)
    elif arg.startswith("~"):
        matchers.append(lambda name, s=arg[1:]: s in name)
    elif arg and arg[0] not in "#/=~":
        matchers.append(lambda name, s=arg: s in name)
    else:
        all_targets(f"the matcher '{arg}' is not one this script reads")

options = []
for suite in json.load(open(listing)).get("rust-suites", {}).values():
    names = suite.get("testcases", {})
    if not any(matches(name) for name in names for matches in matchers):
        continue
    kind, binary = suite.get("kind"), suite.get("binary-name")
    if kind == "lib":
        options.append("--lib")
    elif kind in ("test", "bin") and binary:
        options += [f"--{kind}", binary]
    else:
        all_targets(f"a target it matches is of kind '{kind}'")
if not options:
    print("none")
    sys.exit(0)
print("some")
print("\n".join(options))
PY

failed=0
echo "| Id | File | Breaks | Filter | Outcome |"
echo "| --- | --- | --- | --- | --- |"
while IFS=$'\t' read -r id file from to filter breaks; do
  [[ -z "$id" || "$id" == \#* ]] && continue
  [[ "$only" != "  " && "$only" != *" $id "* ]] && continue
  touch "$logs/row.start"
  # the row's targets, from the unmutated tree's listing; none selected means every target
  targets=()
  if [[ "$listed" == 1 ]]; then
    selection=$(python3 -I "$logs/select.py" "$logs/list.json" "$filter")
    case "$(head -n 1 <<< "$selection")" in
      some)
        while IFS= read -r option; do
          targets+=("$option")
        done < <(tail -n +2 <<< "$selection")
        ;;
      none)
        failed=1
        echo "| $id | \`$file\` | $breaks | \`$filter\` | matches no test |"
        continue
        ;;
      *) echo "mutate: $id builds and runs every target: $(tail -n +2 <<< "$selection")" >&2 ;;
    esac
  fi
  # a core row's file is in the core's copy
  path=$file
  if [[ "$file" == "$core_prefix"* ]]; then path=$core/crates/olobook-core/${file#"$core_prefix"}; fi
  record "$path"
  python3 -I - "$path" "$from" "$to" "$state/next/mutated" <<'PY'
import sys
path, old, new, out = sys.argv[1:]
text = open(path).read()
if text.count(old) != 1:
    sys.exit(f"mutate: {path} has {text.count(old)} copies of the row's text")
open(out, "w").write(text.replace(old, new))
PY
  apply "$path"
  if [[ ${#targets[@]} -gt 0 ]]; then
    build=(cargo test --no-run --all-features --locked -q ${core_config[@]+"${core_config[@]}"} "${targets[@]}")
  else
    build=(cargo build --all-features --tests --locked -q ${core_config[@]+"${core_config[@]}"})
  fi
  status=0
  if ! run "${build[@]}" > "$logs/$id.build" 2>&1; then
    outcome="did not build"
    failed=1
  else
    run cargo nextest run --all-features --locked --no-fail-fast --no-tests=fail --profile mutate \
      ${core_config[@]+"${core_config[@]}"} ${targets[@]+"${targets[@]}"} -E "$filter" > "$logs/$id.test" 2>&1 ||
      status=$?
    if [[ "$status" == 0 ]]; then
      outcome="SURVIVED"
      failed=1
    elif [[ "$status" == "$NO_TESTS" ]]; then
      outcome="matches no test"
      failed=1
    elif grep -q 'TIMEOUT' "$logs/$id.test"; then
      outcome="caught (timed out)"
    else
      outcome="caught"
    fi
  fi
  restore || exit 2
  prune "$logs/row.start"
  echo "| $id | \`$file\` | $breaks | \`$filter\` | $outcome |"
done < "$table"
echo
echo "logs: $logs"
exit "$failed"
