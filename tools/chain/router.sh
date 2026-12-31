#!/usr/bin/env bash
# Writes the contracts of v1-periphery that the acceptance tests deploy beside the frozen chain's own, from a checkout of it
# built with its script/build.sh, to tests/acceptance/fixtures/: router-6f0c2c8.json, the creation code of the shipping
# builds of OloRouter, whose trades each log an event, and of its rules FlipRules; and permit2.json, Permit2's runtime code as
# the periphery's tests place it. Run once; the outputs are frozen like the rest of the fixture.
#   tools/chain/router.sh <v1-periphery checkout>
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
python3 - "$1" "$root/tests/acceptance/fixtures" << 'PY'
import json, re, sys

periphery, fixtures = sys.argv[1:]

def write(name, value):
    with open(f"{fixtures}/{name}", "w") as file:
        file.write(json.dumps(value, indent=2) + "\n")
    print(f"wrote tests/acceptance/fixtures/{name}")

def creation(contract):
    return json.load(open(f"{periphery}/out-hirun/{contract}.sol/{contract}.json"))["bytecode"]["object"]

write("router-6f0c2c8.json", {
    "source": "v1-periphery's shipping builds of src/router/OloRouter.sol and src/rules/FlipRules.sol",
    "routerCreationCode": creation("OloRouter"),
    "flipRulesCreationCode": creation("FlipRules"),
})
text = open(f"{periphery}/test/Permit2Code.sol").read()
code = text[text.index("RUNTIME"):]
write("permit2.json", {
    "address": re.search(r"0x[0-9a-fA-F]{40}", text)[0],
    "source": "Uniswap's Permit2 (MIT), as it is deployed: v1-periphery test/Permit2Code.sol",
    "runtimeCode": "0x" + "".join(re.findall(r'hex"([0-9a-f]*)"', code)),
})
PY
