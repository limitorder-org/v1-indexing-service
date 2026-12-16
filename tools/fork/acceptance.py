"""The upstream of `tools/fork/run.sh acceptance`: the acceptance chain (docs/ACCEPTANCE.md 1) on a fresh anvil, as the
acceptance tests load it (tests/acceptance/support/anvil.rs: the prologue's dumped state, Multicall3's aggregate3), and
one token more that the book has not registered (BASE's runtime code with a name and a symbol of its own), for the
fork test's new market. Prints the token's address.

Usage: python3 -I tools/fork/acceptance.py <anvil URL> <fixtures directory>
"""
import json
import sys
import time
import urllib.request

URL, FIXTURES = sys.argv[1], sys.argv[2]


def rpc(method, params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    request = urllib.request.Request(URL, body, {"content-type": "application/json"})
    answer = json.loads(urllib.request.urlopen(request, timeout=30).read())
    if "error" in answer:
        sys.exit(f"{method}: {answer['error']}")
    return answer["result"]


for _ in range(100):
    try:
        rpc("eth_chainId", [])
        break
    except OSError:
        time.sleep(0.1)
state = open(f"{FIXTURES}/chain.state.json.gz", "rb").read()
rpc("anvil_loadState", ["0x" + state.hex()])
multicall = json.load(open(f"{FIXTURES}/multicall3.json"))
rpc("anvil_setCode", [multicall["address"], multicall["runtimeCode"]])
params = json.load(open(f"{FIXTURES}/params.json"))
rpc("anvil_setBlockTimestampInterval", [params["anvil"]["blockTime"]])
deployment = json.load(open(f"{FIXTURES}/deployment.json"))
runtime = bytes.fromhex(rpc("eth_getCode", [deployment["base"], "latest"])[2:])


def short_string(text):
    word = text.encode().ljust(31, b"\0") + bytes([2 * len(text)])
    return b"\x7f" + word


# name and symbol in slots 0 and 1, then the runtime code copied and returned (tools/fork's actions.rs, create_token)
code = short_string("Fork Token") + b"\x60\x00\x55" + short_string("FORK") + b"\x60\x01\x55"
offset = len(code) + 13
code += b"\x61" + len(runtime).to_bytes(2, "big") + b"\x80\x61" + offset.to_bytes(2, "big")
code += b"\x60\x00\x39\x60\x00\xf3" + runtime
tx = rpc("eth_sendTransaction", [{"from": deployment["actors"]["D"], "data": "0x" + code.hex(), "gas": "0x4c4b40"}])
for _ in range(100):
    receipt = rpc("eth_getTransactionReceipt", [tx])
    if receipt:
        break
    time.sleep(0.1)
if receipt["status"] != "0x1":
    sys.exit("the token's creation reverted")
print(receipt["contractAddress"])
