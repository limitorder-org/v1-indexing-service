#!/usr/bin/env bash
# Builds tools/chain/Aggregate3.sol offline with solc 0.8.38 (Foundry 1.8.5) and writes its runtime code to
# tests/acceptance/fixtures/multicall3.json, which the acceptance tests place at Multicall3's address. Run once; the
# output is frozen like the rest of the fixture.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/src"
cp "$root/tools/chain/Aggregate3.sol" "$work/src/"
(cd "$work" && forge build --offline --use 0.8.38 --optimize --optimizer-runs 200 --evm-version cancun --root . \
  --contracts src --out out > /dev/null)
code=$(jq -r '.deployedBytecode.object' "$work/out/Aggregate3.sol/Aggregate3.json")
jq -n --arg code "$code" --arg sha "$(shasum -a 256 "$root/tools/chain/Aggregate3.sol" | cut -d' ' -f1)" '{
  address: "0xcA11bde05977b3631167028862bE2a173976CA11",
  source: "tools/chain/Aggregate3.sol",
  sourceSha256: $sha,
  solc: "0.8.38",
  optimizer: {runs: 200},
  evmVersion: "cancun",
  runtimeCode: $code
}' > "$root/tests/acceptance/fixtures/multicall3.json"
echo "wrote tests/acceptance/fixtures/multicall3.json"
