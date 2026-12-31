#!/usr/bin/env bash
# Generates the attribution harness's chain frozen in tests/attribution/fixtures/ (docs/VERIFICATION.md 2, "Setup").
# Generated once and frozen; not part of the gate. tests/attribution/fixtures/README.md describes the files.
#
#   tools/attribution/generate.sh [--commits-only] --periphery-commit <commit> <v1-periphery checkout>
#
# The checkout is only read, by its git objects (git archive): the periphery at the commit below, with its submodules,
# v1-core 8ae05c4 (with its own forge-std) and forge-std: the contracts of VERIFICATION.md 1. Needs Foundry 1.8.5 with
# solc 0.8.38 installed (the builds run offline), python3 and gzip.
#
# The periphery's commit is the one the frozen chain was made from, which --periphery-commit gives. --commits-only
# prints the commits a run builds from, and builds nothing.
#
# Steps:
# 1. builds the contracts with the periphery's script/build.sh, the shipping builds;
# 2. on a fresh anvil (params.json's genesis time, a block every `blockTime` seconds) runs
#    tools/attribution/Setup.s.sol `deploy()`, broadcast: the deployment, the harness's contracts, the actors' tokens
#    and allowances, the clones;
# 3. gives each acting EOA (params.json's actors but D and X) the code of a delegation to `Actor` (EIP-7702), with
#    anvil_setCode, so that it acts in the Sequencer's transactions and still sends its own;
# 4. dumps the node (chain.state.json.gz) and writes deployment.json: every address, the book's deployment block, the
#    actors, the markets and the clones.
set -euo pipefail
usage() {
  echo "usage: $0 [--commits-only] --periphery-commit <commit> <periphery checkout>" >&2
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
[ $# -eq 1 ] || usage
repo=$(git rev-parse --show-toplevel)
periphery=$(cd "$1" && pwd)
fixtures=$repo/tests/attribution/fixtures
port=${PORT:-18763}
rpc=http://127.0.0.1:$port
work=$(mktemp -d)
anvil_pid=""
cleanup() {
  if [ -n "$anvil_pid" ]; then kill "$anvil_pid" 2> /dev/null || true; fi
  rm -rf "$work"
}
trap cleanup EXIT
param() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))$1)" "$fixtures/params.json"; }

# 1. the contracts, from the periphery's git objects: its commit, and v1-core 8ae05c4 and forge-std it pins
[ -n "$commit" ] || { echo "generate: give the periphery's commit with --periphery-commit" >&2; exit 2; }
given=$commit
commit=$(git -C "$periphery" rev-parse -q --verify "$given^{commit}") ||
  { echo "generate: no commit $given in $periphery" >&2; exit 1; }
core=$(git -C "$periphery" rev-parse -q --verify "$commit:lib/v1-core") ||
  { echo "generate: periphery $commit has no lib/v1-core" >&2; exit 1; }
std=$(git -C "$periphery" rev-parse "$commit:lib/forge-std")
[ "${core:0:7}" = 8ae05c4 ] || { echo "periphery $commit does not pin v1-core 8ae05c4" >&2; exit 1; }
core_std=$(git -C "$periphery/lib/v1-core" rev-parse "$core:lib/forge-std")
if [ "$only" = 1 ]; then
  printf 'periphery %s\nlib/v1-core %s\nlib/forge-std %s\nlib/v1-core/lib/forge-std %s\n' "$commit" "$core" "$std" \
    "$core_std"
  exit 0
fi
mkdir -p "$work/periphery/lib/v1-core/lib/forge-std" "$work/periphery/lib/forge-std"
git -C "$periphery" archive "$commit" | tar -x -C "$work/periphery"
git -C "$periphery/lib/v1-core" archive "$core" | tar -x -C "$work/periphery/lib/v1-core"
git -C "$periphery/lib/forge-std" archive "$std" | tar -x -C "$work/periphery/lib/forge-std"
git -C "$periphery/lib/forge-std" archive "$core_std" | tar -x -C "$work/periphery/lib/v1-core/lib/forge-std"
(cd "$work/periphery" && FOUNDRY_OFFLINE=true script/build.sh) > "$work/build.log" 2>&1 || {
  tail -40 "$work/build.log" >&2
  exit 1
}
mkdir -p "$work/periphery/script/attribution" "$work/periphery/deployments/attribution"
cp "$repo"/tools/attribution/*.sol "$work/periphery/script/attribution/"

# 2. the deployment
anvil --port "$port" --silent --timestamp "$(param "['anvil']['genesisTimestamp']")" \
  --slots-in-an-epoch "$(param "['anvil']['slotsInAnEpoch']")" --dump-state "$work/state.json" > /dev/null 2>&1 &
anvil_pid=$!
until cast chain-id --rpc-url "$rpc" > /dev/null 2>&1; do sleep 0.2; done
cast rpc anvil_setBlockTimestampInterval "$(param "['anvil']['blockTime']")" --rpc-url "$rpc" > /dev/null
(cd "$work/periphery" && FOUNDRY_OFFLINE=true FOUNDRY_OUT=out-scripts FOUNDRY_CACHE_PATH=cache-scripts \
  forge script script/attribution/Setup.s.sol --tc Setup --sig 'deploy()' --rpc-url "$rpc" --broadcast --slow) \
  > "$work/deploy.log" 2>&1 || {
  tail -40 "$work/deploy.log" >&2
  exit 1
}

# 3. the actors' delegation to Actor (EIP-7702's designator: 0xef0100 and the address)
actor_code=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['actorCode'])" \
  "$work/periphery/deployments/attribution/deployment.json")
mnemonic=$(param "['anvil']['mnemonic']")
for name in O1 O2 O3 W1 W2 T; do
  address=$(cast wallet address --mnemonic "$mnemonic" --mnemonic-index "$(param "['actors']['$name']")")
  cast rpc anvil_setCode "$address" "0xef0100${actor_code#0x}" --rpc-url "$rpc" > /dev/null
done

# 4. the dump and the deployment's record
kill -TERM "$anvil_pid"
wait "$anvil_pid" 2> /dev/null || true
anvil_pid=""
gzip -9 -n -c "$work/state.json" > "$fixtures/chain.state.json.gz"
python3 - "$work" "$fixtures" << 'PY'
import json, subprocess, sys
work, fixtures = sys.argv[1], sys.argv[2]
periphery = f"{work}/periphery"
d = json.load(open(f"{periphery}/deployments/attribution/deployment.json"))
broadcast = json.load(open(f"{periphery}/broadcast/Setup.s.sol/31337/deploy-latest.json"))
made_at = {r["contractAddress"].lower(): int(r["blockNumber"], 16)
           for r in broadcast["receipts"] if r.get("contractAddress")}
params = json.load(open(f"{fixtures}/params.json"))
mnemonic = params["anvil"]["mnemonic"]
actors = {}
for name, index in params["actors"].items():
    actors[name] = subprocess.check_output(
        ["cast", "wallet", "address", "--mnemonic", mnemonic, "--mnemonic-index", str(index)],
        text=True).strip().lower()
lower = lambda v: v.lower() if isinstance(v, str) else v
out = {"chainId": params["anvil"]["chainId"]}
for key in ("book", "ext", "weth", "brokerFactory", "sequencer", "actorCode", "recipient", "hostileStrategy"):
    out[key] = d[key].lower()
for key in ("routers", "flipFactories"):
    out[key] = [address.lower() for address in d[key]]
out["startBlocks"] = {"book": made_at[d["book"].lower()]}
out["prologueLastBlock"] = max(int(r["blockNumber"], 16) for r in broadcast["receipts"])
out["tokens"] = {name: address.lower() for name, address in d["tokens"].items()}
out["markets"] = [{k: lower(v) for k, v in m.items()} for m in d["markets"]]
out["clones"] = [{k: [a.lower() for a in v] if k == "strategies" else lower(v) for k, v in c.items()}
                 for c in d["clones"]]
out["actors"] = actors
json.dump(out, open(f"{fixtures}/deployment.json", "w"), indent=1)
PY
echo "attribution fixtures: $fixtures"
