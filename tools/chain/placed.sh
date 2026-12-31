#!/usr/bin/env bash
# Builds the contracts the acceptance tests place with anvil_setCode, offline with solc 0.8.38 (Foundry 1.8.5), and
# writes each one's runtime code to tests/acceptance/fixtures/: Aggregate3.sol, at Multicall3's address
# (multicall3.json); Calls.sol, the contract `Z` of ACCEPTANCE.md 8 (calls.json); Told.sol, rules and an executor that do
# what a trade tells them (told.json); and Meddler.sol, the same that make the calls a trade tells them (meddler.json). Run
# once; the outputs are frozen like the rest of the fixture.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/src"
cp "$root/tools/chain/"{Aggregate3,Calls,Told,Meddler}.sol "$work/src/"
(cd "$work" && forge build --offline --use 0.8.38 --optimize --optimizer-runs 200 --evm-version cancun --root . \
  --contracts src --out out > /dev/null)
# write <contract> <address> <fixture file>
write() {
  local code
  code=$(jq -r '.deployedBytecode.object' "$work/out/$1.sol/$1.json")
  jq -n --arg address "$2" --arg source "tools/chain/$1.sol" --arg code "$code" \
    --arg sha "$(shasum -a 256 "$root/tools/chain/$1.sol" | cut -d' ' -f1)" '{
    address: $address,
    source: $source,
    sourceSha256: $sha,
    solc: "0.8.38",
    optimizer: {runs: 200},
    evmVersion: "cancun",
    runtimeCode: $code
  }' > "$root/tests/acceptance/fixtures/$3"
  echo "wrote tests/acceptance/fixtures/$3"
}
write Aggregate3 0xcA11bde05977b3631167028862bE2a173976CA11 multicall3.json
write Calls 0x000000000000000000000000000000000000CA11 calls.json
write Told 0x0000000000000000000000000000000000007011 told.json
write Meddler 0x000000000000000000000000000000000000Edd1 meddler.json
