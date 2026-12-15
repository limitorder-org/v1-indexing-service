#!/usr/bin/env python3
"""Replays the acceptance scenarios' transactions on an anvil node and records what each one logged.

tools/chain/generate.sh runs it on an anvil loaded with the frozen prologue, started as the acceptance tests start it,
to calibrate the fixture against docs/ACCEPTANCE.md 1 ("the receipts of a first run are checked against the tables
here") and to make the chains the SDK's fetch script reads (tools/chain/generate.sh):

    replay.py <rpc url> <steps.json> <deployment.json> <events.json> <logs.json> <part>

`part` is one of:

- `a`: scenario A's transactions in params.json's order (`scenarioA`), one a block (ACCEPTANCE.md 2), then D's extra
  one (D1: a clone's DelegateAdded alone, ACCEPTANCE.md 5);
- `b-x`: scenario B up to block X (ACCEPTANCE.md 3): scenario A up to `scenarioB.after`, then `finalLag` empty blocks
  (it is then final), then X, mined with automine off: a' placed at p, and part of it taken;
- `b-reorg`: then `anvil_reorg` replaces X with X', in which a'' is placed at p at another tick;
- `c`: scenario A and D1 again, unrecorded, then scenario C's transactions after S (`scenarioC`: C1 and C2, ACCEPTANCE.md
  4), one a block, recorded.

Each part's receipts' logs, each named by its emitter and its event, go into `logs.json` under the part's name, and
the part prints its blocks. events.json maps topic 0 to an event's name (generate.sh builds it from the artifacts'
ABIs). Standard library only.
"""

import json
import sys
import time
import urllib.request
from pathlib import Path

GAS = hex(5_000_000)


def rpc(url, method, params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    request = urllib.request.Request(url, body, {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        answer = json.load(response)
    if "error" in answer:
        raise RuntimeError(f"{method}: {answer['error']}")
    return answer["result"]


def transaction(step):
    return {"from": step["from"], "to": step["to"], "data": step["data"], "gas": GAS}


def receipt_of(url, hash_, label):
    receipt = None
    for _ in range(100):  # anvil mines a sent transaction a moment after it answers
        receipt = rpc(url, "eth_getTransactionReceipt", [hash_])
        if receipt is not None:
            break
        time.sleep(0.05)
    if receipt is None or receipt["status"] != "0x1":
        raise RuntimeError(f"step {label} failed: {receipt}")
    return receipt


def send(url, step):
    return receipt_of(url, rpc(url, "eth_sendTransaction", [transaction(step)]), step["label"])


class Recorder:
    def __init__(self, deployment, events):
        self.names = {v.lower(): k for k, v in deployment.items() if isinstance(v, str)}
        self.events = events
        self.rows = []

    def record(self, label, receipt):
        logs = []
        for log in receipt["logs"]:
            address = log["address"].lower()
            logs.append({
                "logIndex": int(log["logIndex"], 16),
                "emitter": self.names.get(address, address),
                "event": self.events.get(log["topics"][0], log["topics"][0]),
                "topics": log["topics"],
                "data": log["data"],
            })
        self.rows.append({
            "label": label,
            "block": int(receipt["blockNumber"], 16),
            "transactionIndex": int(receipt["transactionIndex"], 16),
            "transactionHash": receipt["transactionHash"],
            "logs": logs,
        })
        print(f"{label:9} block {int(receipt['blockNumber'], 16):3}: "
              + ", ".join(f"{l['emitter']}.{l['event']}" for l in logs))


def part_a(url, steps, recorder, params):
    for label in params["scenarioA"] + ["D1"]:
        recorder.record(label, send(url, steps[label]))


def part_b_x(url, steps, recorder, params):
    order = params["scenarioA"]
    for label in order[: order.index(params["scenarioB"]["after"]) + 1]:
        recorder.record(label, send(url, steps[label]))
    for _ in range(params["anvil"]["finalLag"]):
        rpc(url, "evm_mine", [])
    rpc(url, "evm_setAutomine", [False])
    hashes = [(label, rpc(url, "eth_sendTransaction", [transaction(steps[label])]))
              for label in ("BX.place", "BX.take")]
    rpc(url, "evm_mine", [])
    rpc(url, "evm_setAutomine", [True])
    for label, hash_ in hashes:
        recorder.record(label, receipt_of(url, hash_, label))


def part_b_reorg(url, steps, recorder, params):
    x = int(rpc(url, "eth_blockNumber", []), 16)
    before = rpc(url, "eth_getBlockByNumber", [hex(x), False])["hash"]
    step = steps["BX2.place"]
    pair = [{"from": step["from"], "to": step["to"], "data": step["data"]}, 0]
    rpc(url, "anvil_reorg", [1, [pair]])  # depth 1, X' with the place as its only transaction
    block = rpc(url, "eth_getBlockByNumber", [hex(x), False])
    if block["hash"] == before or len(block["transactions"]) != 1:
        raise RuntimeError(f"the reorg did not replace block {x} with X'")
    recorder.record("BX2.place", receipt_of(url, block["transactions"][0], "BX2.place"))


def part_c(url, steps, recorder, params):
    for label in params["scenarioA"] + ["D1"]:
        send(url, steps[label])
    for label in params["scenarioC"]:
        recorder.record(label, send(url, steps[label]))


def main():
    url, steps_path, deployment_path, events_path, out, part = sys.argv[1:7]
    steps = {s["label"]: s for s in json.load(open(steps_path))}
    params = json.load(open(Path(steps_path).with_name("params.json")))
    recorder = Recorder(json.load(open(deployment_path)), json.load(open(events_path)))
    {"a": part_a, "b-x": part_b_x, "b-reorg": part_b_reorg, "c": part_c}[part](url, steps, recorder, params)
    try:
        logs = json.load(open(out))
    except FileNotFoundError:
        logs = {}
    logs[part] = recorder.rows
    json.dump(logs, open(out, "w"), indent=1)


if __name__ == "__main__":
    main()
