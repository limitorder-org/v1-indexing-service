#!/usr/bin/env bash
# Generates the acceptance chain frozen in tests/acceptance/fixtures/ (docs/ACCEPTANCE.md 1) and an independent fetch of
# its chains in tests/acceptance/expected/oracle/. Generated once and frozen; not part of the gate.
# tests/acceptance/fixtures/README.md describes the files.
#
#   tools/chain/generate.sh --periphery-commit <commit> <v1-periphery checkout> <v1-sdk checkout>
#   tools/chain/generate.sh --commits-only --periphery-commit <commit> <the periphery checkout>
#
# Both checkouts are only read, by their git objects (git archive): the periphery at the commit below, with its
# submodules (the core and forge-std), and the SDK's fetch script at the rev Cargo.toml pins.
# Needs Foundry 1.8.5 with solc 0.8.38 installed (the builds run offline), node, python3.
# The periphery's commit is the one the frozen chain was made from, which --periphery-commit gives; the core is the
# periphery's submodule under lib/ beside forge-std. --commits-only prints the commits a run builds from, and builds
# nothing. The SDK's fetch script, tools/oracle/fetch-stream.mjs, is not published.
#
# Steps:
# 1. builds the contracts with the periphery's script/build.sh, the shipping builds;
# 2. on a fresh anvil (params.json's genesis time, a block every `blockTime` seconds), runs tools/chain/Acceptance.s.sol
#    `deploy()` (broadcast: the deployment, the prologue) and `steps()` (simulated: every scenario transaction), then
#    dumps the node: the prologue;
# 3. loads the prologue on a new anvil started as the acceptance tests start it and replays the scenarios with
#    tools/chain/replay.py: every receipt's logs, to check against ACCEPTANCE.md's tables;
# 4. fetches each replayed chain as the indexing service reads it, with the SDK's fetch script, an implementation of
#    the filters that owes nothing to this repository: scenario A's chain, and B's, both the orphaned
#    block X and the chain with X' in its place; scenario C's transactions after S are replayed for their logs only.
#    The book's state is checked against the chain's own words (ACCEPTANCE.md 1), not against a hash computed here.
set -euo pipefail
usage() {
  echo "usage: $0 [--commits-only] --periphery-commit <commit> <periphery checkout> [<SDK checkout>]" >&2
  exit 2
}
commit="" only=0
while [ $# -gt 0 ]; do
  case $1 in
    --periphery-commit) [ $# -ge 2 ] || usage; commit=$2; shift 2 ;;
    --commits-only) only=1; shift ;;
    -*) usage ;;
    *) break ;;
  esac
done
[ $# -ge 1 ] || usage
[ "$only" = 1 ] || [ $# -ge 2 ] || usage
repo=$(git rev-parse --show-toplevel)
periphery=$(cd "$1" && pwd)
sdk=$(if [ $# -ge 2 ]; then cd "$2" && pwd; fi)
fixtures=$repo/tests/acceptance/fixtures
oracle_out=$repo/tests/acceptance/expected/oracle
port=${PORT:-18762}
rpc=http://127.0.0.1:$port
work=$(mktemp -d)
anvil_pid=""
cleanup() {
  if [ -n "$anvil_pid" ]; then kill "$anvil_pid" 2> /dev/null || true; fi
  rm -rf "$work"
}
trap cleanup EXIT
param() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))$1)" "$fixtures/params.json"; }

# 1. the contracts, from the periphery's git objects: its commit, and the core and forge-std it pins
[ -n "$commit" ] || { echo "generate: give the periphery's commit with --periphery-commit" >&2; exit 2; }
given=$commit
commit=$(git -C "$periphery" rev-parse -q --verify "$given^{commit}") ||
  { echo "generate: no commit $given in $periphery" >&2; exit 1; }
core_path=$(git -C "$periphery" ls-tree "$commit" lib/ | awk '$1 == "160000" && $4 != "lib/forge-std" { print $4 }')
if [ -z "$core_path" ] || [ "$(wc -l <<< "$core_path")" -ne 1 ]; then
  echo "generate: periphery $commit does not pin one core under lib/ beside forge-std" >&2
  exit 1
fi
core=$(git -C "$periphery" rev-parse "$commit:$core_path")
std=$(git -C "$periphery" rev-parse "$commit:lib/forge-std")
core_std=$(git -C "$periphery/$core_path" rev-parse "$core:lib/forge-std")
if [ "$only" = 1 ]; then
  printf 'periphery %s\n%s %s\nlib/forge-std %s\n%s/lib/forge-std %s\n' "$commit" "$core_path" "$core" "$std" \
    "$core_path" "$core_std"
  exit 0
fi
mkdir -p "$work/periphery/$core_path/lib/forge-std" "$work/periphery/lib/forge-std"
git -C "$periphery" archive "$commit" | tar -x -C "$work/periphery"
git -C "$periphery/$core_path" archive "$core" | tar -x -C "$work/periphery/$core_path"
git -C "$periphery/lib/forge-std" archive "$std" | tar -x -C "$work/periphery/lib/forge-std"
git -C "$periphery/lib/forge-std" archive "$core_std" | tar -x -C "$work/periphery/$core_path/lib/forge-std"
(cd "$work/periphery" && FOUNDRY_OFFLINE=true script/build.sh) > "$work/build.log" 2>&1
mkdir -p "$work/periphery/script/acceptance" "$work/periphery/deployments/acceptance"
cp "$repo/tools/chain/Acceptance.s.sol" "$work/periphery/script/acceptance/"
cp "$fixtures/params.json" "$work/periphery/deployments/acceptance/"

start_anvil() {
  anvil --port "$port" --silent "$@" > /dev/null 2>&1 &
  anvil_pid=$!
  until cast chain-id --rpc-url "$rpc" > /dev/null 2>&1; do sleep 0.2; done
  cast rpc anvil_setBlockTimestampInterval "$(param "['anvil']['blockTime']")" --rpc-url "$rpc" > /dev/null
}
stop_anvil() {
  kill -TERM "$anvil_pid"
  wait "$anvil_pid" 2> /dev/null || true
  anvil_pid=""
}
script() {
  (cd "$work/periphery" && FOUNDRY_OFFLINE=true FOUNDRY_OUT=out-scripts FOUNDRY_CACHE_PATH=cache-scripts \
    forge script script/acceptance/Acceptance.s.sol --tc Acceptance --rpc-url "$rpc" "$@")
}

# 2. the prologue and the scenarios' transactions
start_anvil --timestamp "$(param "['anvil']['genesisTimestamp']")" --dump-state "$work/prologue.json"
script --sig 'deploy()' --broadcast --slow > "$work/deploy.log"
script --sig 'steps()' > "$work/steps.log"
stop_anvil

python3 - "$work" "$fixtures" "$core_path" << 'PY'
import json, subprocess, sys
work, fixtures, core_path = sys.argv[1], sys.argv[2], sys.argv[3]
periphery = f"{work}/periphery"
steps, made = [], {}
for line in open(f"{work}/steps.log"):
    words = line.split()
    if words[:1] == ["STEP"]:
        _, label, sender, to, data = words
        steps.append({"label": label, "from": sender.lower(), "to": to.lower(), "data": data})
    elif words[:1] == ["MADE"]:
        made[words[1]] = words[2]
json.dump(steps, open(f"{fixtures}/steps.json", "w"), indent=1)

# the deployment: every address, the block of each source's deployment (its startBlock), the actors, and what A2 and
# A1 make
d = json.load(open(f"{periphery}/deployments/acceptance/deployment.json"))
broadcast = json.load(open(f"{periphery}/broadcast/Acceptance.s.sol/31337/deploy-latest.json"))
made_at = {r["contractAddress"].lower(): int(r["blockNumber"], 16)
           for r in broadcast["receipts"] if r.get("contractAddress")}
params = json.load(open(f"{fixtures}/params.json"))
mnemonic = params["anvil"]["mnemonic"]
actors = {}
for name, index in params["actors"].items():
    actors[name] = subprocess.check_output(
        ["cast", "wallet", "address", "--mnemonic", mnemonic, "--mnemonic-index", str(index)],
        text=True).strip().lower()
out = {"chainId": params["anvil"]["chainId"]}
for name, address in d.items():
    out[name] = address.lower()
out["startBlocks"] = {s: made_at[d[s].lower()] for s in ("book", "router", "brokerFactory", "flipFactory")}
out["strategy"] = made["strategy"].lower()
out["marketId"] = int(made["marketId"])
out["actors"] = actors
out["prologueLastBlock"] = max(int(r["blockNumber"], 16) for r in broadcast["receipts"])
if out["prologueLastBlock"] != len(params["prologue"]):
    sys.exit(f"the prologue ends at block {out['prologueLastBlock']}, "
             f"not after params.json's {len(params['prologue'])} calls")
json.dump(out, open(f"{fixtures}/deployment.json", "w"), indent=1)

# topic 0 -> event name, from the ABIs of every emitter
artifacts = [f"{core_path}/out-hirun/OloBook.sol/OloBook.json",
             f"{core_path}/out-hirun/OloBookExt.sol/OloBookExt.json",
             "out-hirun/OloRouter.sol/OloRouter.json",
             "out-broker/Broker.sol/Broker.json", "out-broker/BrokerFactory.sol/BrokerFactory.json",
             "out-broker/FlipStrategy.sol/FlipStrategy.json",
             "out-broker/FlipStrategyFactory.sol/FlipStrategyFactory.json",
             "out-scripts/Acceptance.s.sol/AcceptanceToken.json",
             "out-scripts/Acceptance.s.sol/AcceptanceWETH.json"]
def canonical(p):
    if p["type"].startswith("tuple"):
        return "(" + ",".join(canonical(c) for c in p["components"]) + ")" + p["type"][len("tuple"):]
    return p["type"]
events = {}
for artifact in artifacts:
    for e in json.load(open(f"{periphery}/{artifact}"))["abi"]:
        if e["type"] == "event":
            signature = e["name"] + "(" + ",".join(canonical(i) for i in e["inputs"]) + ")"
            events[subprocess.check_output(["cast", "keccak", signature], text=True).strip()] = e["name"]
json.dump(dict(sorted(events.items())), open(f"{work}/events.json", "w"), indent=1)
PY
gzip -9 -n -c "$work/prologue.json" > "$fixtures/chain.state.json.gz"

# 3 and 4. the replays, each on the frozen prologue as the tests load it, and the independent fetch of their chains
mkdir -p "$work/oracle-tools"
sdk_rev=$(sed -n 's/^olobook-core = .*rev = "\([0-9a-f]*\)".*/\1/p' "$repo/Cargo.toml")
git -C "$sdk" archive "$sdk_rev" tools/oracle | tar -x -C "$work/oracle-tools"
python3 - "$fixtures/deployment.json" "$work/oracle-deployments.json" << 'PY'
import json, sys
d = json.load(open(sys.argv[1]))
sources = {s: {"address": d[s], "startBlock": d["startBlocks"][s]} for s in d["startBlocks"]}
json.dump({"acceptance": {"chainId": d["chainId"], **sources}}, open(sys.argv[2], "w"), indent=1)
PY
rm -f "$fixtures/logs.json"
slots=$(param "['anvil']['slotsInAnEpoch']")
replay() {
  python3 "$repo/tools/chain/replay.py" "$rpc" "$fixtures/steps.json" "$fixtures/deployment.json" "$work/events.json" \
    "$fixtures/logs.json" "$1"
}
fetch() {
  (cd "$work/oracle-tools" && OLOBOOK_RPC_URL=$rpc node tools/oracle/fetch-stream.mjs --deployment acceptance \
    --config "$work/oracle-deployments.json" --out "$1" "${@:2}") > /dev/null
}
rm -rf "$oracle_out"
mkdir -p "$oracle_out/a" "$oracle_out/b"

start_anvil --load-state "$work/prologue.json" --slots-in-an-epoch "$slots"
head=$(cast block-number --rpc-url "$rpc")
final=$(cast block finalized --field number --rpc-url "$rpc")
if [ $((head - final)) != "$(param "['anvil']['finalLag']")" ]; then
  echo "anvil's finality lag is not params.json's" >&2
  exit 1
fi
replay a
fetch "$oracle_out/a" --to latest
stop_anvil

start_anvil --load-state "$work/prologue.json" --slots-in-an-epoch "$slots"
replay b-x
x=$(cast block-number --rpc-url "$rpc")
fetch "$oracle_out/b" --from "$x" --to "$x" --file orphan.jsonl
replay b-reorg
fetch "$oracle_out/b" --to latest
stop_anvil

start_anvil --load-state "$work/prologue.json" --slots-in-an-epoch "$slots"
replay c
stop_anvil
echo "acceptance fixtures: $fixtures; the independent fetch: $oracle_out (B's block X = $x)"
