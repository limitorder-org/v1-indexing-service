#!/usr/bin/env python3
"""The acceptance scenarios' expected results, worked out from the specification alone (docs/ACCEPTANCE.md 1).

    tests/acceptance/expected/compute.py            writes A.json, B.json, C.json and D.json next to this file
    tests/acceptance/expected/compute.py --check    exits 1 when a written file differs from what it computes

A second implementation that shares no code with the service or olobook-core: Python's standard library only, exact
rationals (fractions) for prices. It reads one thing: ../fixtures/params.json, the scenarios' parameters (the ticks,
amounts, positions, fees and shares the chain's transactions were built from, and the chain's layout). The book's own
state needs no number here: the acceptance tests compare it with the chain's words (ACCEPTANCE.md 1).

Everything else follows from the documents: each step's logs and their order are ACCEPTANCE.md 2's tables (as
calibrated), what each log does is EVENTS.md 4 to 8 and OI's, the derived numbers ALGORITHMS.md's. Addresses are
written as the actors' and contracts' names (tests/acceptance/fixtures/deployment.json names them); transaction and
block hashes, which no formula gives, are left out. A row lists the columns of SCHEMA.md 3 and 4 it is compared on.
"""

import copy
import json
import sys
from fractions import Fraction
from math import ceil, floor
from pathlib import Path

HERE = Path(__file__).resolve().parent
PARAMS = json.loads((HERE.parent / "fixtures" / "params.json").read_text())

# ---------------------------------------------------------------------------------------------------- OI 1.2, notation


def price(t):
    """P(t) = (100,000 + j) x 10^(d - 43) quote wei per base wei, t = d x 900,000 + j."""
    d, j = divmod(t, 900_000)
    return Fraction(100_000 + j) * Fraction(10) ** (d - 43)


def quote_down(a, t):
    return floor(a * price(t))


def quote_up(a, t):
    return ceil(a * price(t))


def fee_down(a, t, ppm):
    return floor(a * price(t) * ppm / 10**6)


def to_units(amount):
    """OI 1.2 toUnits: (q, units) with amount stored as units x 10^q."""
    units, q = amount, 0
    if units < 1 << 30:
        return q, units
    while units >= (1 << 30) * 10**4:
        units //= 10**4
        q += 4
    while units >= 1 << 30:
        units //= 10
        q += 1
    return q, units


def word_hex(word):
    """A 256-bit word as API.md 1.2 writes it."""
    return "0x" + format(word, "064x")


def ordinal(block, log, sub=0):
    """EVENTS.md 1.2, as a decimal string (API.md 1.2)."""
    return str(block * 2**40 + log * 2**16 + sub)


def stored(amount):
    q, units = to_units(amount)
    return units * 10**q


def split(part, fees):
    """ALGORITHMS.md 6.1: a batch call's maker part over its sub-orders, by fee, each share at most its own fee."""
    total = sum(fees.values())
    if total == 0:
        return {i: 0 for i in fees}
    parts = {i: part * f // total for i, f in fees.items()}
    rest = part - sum(parts.values())
    for i in sorted(fees, key=lambda i: (-fees[i], i)):
        if rest == 0:
            break
        add = min(rest, fees[i] - parts[i])
        parts[i] += add
        rest -= add
    assert rest == 0
    return parts


def walk_decimal(levels):
    """ALGORITHMS.md 8.2 step 3: the walk's quote as (num, exp), num / 10^exp exact."""
    exp = max([0] + [43 - divmod(t, 900_000)[0] for t, x in levels if x > 0])
    num = 0
    for t, x in levels:
        if x > 0:
            d, j = divmod(t, 900_000)
            num += x * (100_000 + j) * 10 ** (d - 43 + exp)
    return num, exp


# ---------------------------------------------------------------------------------------------------- the chain

STEPS = PARAMS["steps"]
GENESIS = PARAMS["anvil"]["genesisTimestamp"]
BLOCK_TIME = PARAMS["anvil"]["blockTime"]
FINAL_LAG = PARAMS["anvil"]["finalLag"]
FAR = PARAMS["farTime"]
# The prologue: params.json's calls, one transaction a block from block 1 (tools/chain/Acceptance.s.sol deploy()).
PROLOGUE = PARAMS["prologue"]
PROLOGUE_LAST = len(PROLOGUE)


def time_of(block):
    """Every block is `blockTime` after the one before, from the genesis block's time (tools/chain/generate.sh)."""
    return GENESIS + BLOCK_TIME * block


# The tokens' registry ids: the prologue's listings register them, base then quote, the n-th distinct token id n (OI
# 1.3); scenario A's market M lists two registered tokens.
TOKEN_IDS = {}
for call in PROLOGUE:
    if call["call"] == "listMarket":
        m = PARAMS["prologueMarkets"][call["market"]]
        for name in (m["base"], m["quote"]):
            TOKEN_IDS.setdefault(name, len(TOKEN_IDS) + 1)
TOKEN_NAMES = {i: n for n, i in TOKEN_IDS.items()}
M_ID = sum(1 for call in PROLOGUE if call["call"] == "listMarket") + 1
SPACING = {6: 1, 5: 10, 4: 100, 3: 1000}

# Scenario A's transactions, one a block right after the prologue, in params.json's order, and D's extra one.
A_STEPS = PARAMS["scenarioA"]
A_BLOCKS = {label: PROLOGUE_LAST + 1 + i for i, label in enumerate(A_STEPS + ["D1"])}
DEPLOYER = next(call["from"] for call in PROLOGUE if call["call"] == "deployBook")

PRE_SETTLE = {"Placed", "Take", "Deposit", "Withdraw", "FeesCollected"}
POST_SETTLE = {"Claimed", "Cancelled", "Modified", "BatchUpdated", "Ops"}


class Reducer:
    """The state and rows of one deployment, applied log by log as EVENTS.md says, for the logs these scenarios have."""

    def __init__(self):
        self.settings = {"owner": DEPLOYER, "pendingOwner": None, "feeRecipient": None, "listingFee": 0,
                         "globalFeeFloorPpm": 0, "globalMakerBps": 0, "nativeFees": 0}
        self.tokens = {}
        self.markets = {}
        self.versions = {}
        self.pool = {}  # (market, version, pos) -> [records, incarnation 1 first]
        self.batch = {}  # (market, version, maker, slot, idx) -> [records]
        self.slots = {}  # (market, version, maker, slot) -> update count
        self.bases = {}  # (market, version, maker, slot) -> the settlement word's base_i, units (OI 2)
        self.pots = {}
        self.accounts = {}  # (owner, token id) -> touched block
        self.touches = []  # (block, owner, token id), every touch in order
        self.brokers = {}
        self.delegates = {}
        self.strategies = {}
        self.totals = {}  # (clone, token id) -> totals
        self.rows = {name: [] for name in ("takes", "fills", "order_events", "batch_updates", "broker_transfers",
                                           "flips", "flip_pair_events", "swaps", "anomalies", "wallet_hourly")}
        self.flip_paid = {}  # by a flip's block and log: API.md 3.5 `paid`
        self.windows = {}  # market -> {"takes": [WindowTake], "before": WindowTake or None} (STATE.md 4.1)
        self.pairs = {}  # (strategy, pair id) -> the live pair (EVENTS.md 5.6)
        self.bindings = {}  # (strategy, market, version, pos) -> pair id: the strategy's legPairOf, never cleared
        self.order_pairs = {}  # (market, version, pos, incarnation) -> the pair of that record, never changed
        self.balances = {}  # (owner, token id) -> its book account, from the flows these scenarios make (a maker's
        # settles, escrows and refunds; deposits and withdrawals; a take's): what an AUTO pull lacks (A26)
        self.block = None
        self.tx = []
        self.replaced = {}
        self.unbound = []  # this transaction's pool records that a Placed or an Ops PLACE made, not bound yet (5.6)
        self.modified_open = {}  # (market, version, pos) -> the open its last Modified in this transaction replaced
        self.cancelled_open = {}  # (market, version, pos) -> its open just before its Cancelled in this transaction

    # ------------------------------------------------------------------ helpers

    def attr(self, address):
        return self.brokers[address]["owner"] if address in self.brokers else address

    def credit(self, owner, token, x):
        self.balances[(owner, token)] = self.balances.get((owner, token), 0) + x

    def version_of(self, market, version):
        return self.markets[market]["currentVersion"] if version is None else version

    def touch(self, owner, token):
        self.accounts[(owner, token)] = self.block
        self.touches.append((self.block, owner, token))

    def touch_market(self, owner, market):
        m = self.markets[market]
        self.touch(owner, m["baseId"])
        self.touch(owner, m["quoteId"])

    def live_pool(self, key):
        records = self.pool.get(key)
        return records[-1] if records and records[-1]["status"] in (0, 1, 2) else None

    def book_orders(self, market):
        """Every live order of the market with open > 0 (ALGORITHMS.md 1.3), pool and batch, every version."""
        out = []
        for (m, v, pos), records in self.pool.items():
            r = records[-1]
            if m == market and r["status"] in (0, 1, 2) and r["open"] > 0:
                out.append(r)
        for (m, v, maker, slot, idx), records in self.batch.items():
            r = records[-1]
            if m == market and r["status"] in (0, 1, 2) and r["open"] > 0:
                out.append(r)
        return out

    @staticmethod
    def status(r):
        """EVENTS.md 1.7: a live record's status from its amounts."""
        if r["open"] > 0:
            return 0 if r["filledTotal"] == 0 else 1
        assert r["unclaimed"] > 0
        return 2

    @staticmethod
    def add_proceeds(r, x):
        r["proceedsBaseTotal" if r["isBid"] else "proceedsQuoteTotal"] += x

    @staticmethod
    def add_refund(r, x):
        r["refundedQuoteTotal" if r["isBid"] else "refundedBaseTotal"] += x

    def position(self, log, sub=0):
        return {"block": self.block, "logIndex": log, "subIndex": sub, "time": time_of(self.block)}

    # ------------------------------------------------------------------ STATE.md 5.2: crossing classes

    def settle_classes(self, market, pending):
        """After an event, with `pending` the records it placed or gave a new queue place."""
        live = self.book_orders(market)
        pending_ids = {id(r) for r in pending}
        bid = max((r["tick"] for r in live if id(r) not in pending_ids and r["isBid"] and r["crossing"] is False),
                  default=None)
        ask = min((r["tick"] for r in live if id(r) not in pending_ids and not r["isBid"] and r["crossing"] is False),
                  default=None)
        queue = lambda r: (r["queue"], 0 if "pos" in r else 1)
        for r in sorted((r for r in pending if r["open"] > 0), key=queue):
            if r["isBid"]:
                r["crossing"] = ask is not None and r["tick"] > ask
                if not r["crossing"]:
                    bid = r["tick"] if bid is None else max(bid, r["tick"])
            else:
                r["crossing"] = bid is not None and r["tick"] < bid
                if not r["crossing"]:
                    ask = r["tick"] if ask is None else min(ask, r["tick"])
        for r in sorted((r for r in live if r["crossing"]), key=queue):
            if r["isBid"] and (ask is None or r["tick"] <= ask):
                r["crossing"] = False
                bid = r["tick"] if bid is None else max(bid, r["tick"])
            elif not r["isBid"] and (bid is None or r["tick"] >= bid):
                r["crossing"] = False
                ask = r["tick"] if ask is None else min(ask, r["tick"])

    def mid(self, market):
        """ALGORITHMS.md 2: the mean of the resting tops; else the last price; else the one resting side's top; else
        none."""
        live = self.book_orders(market)
        bid = max((r["tick"] for r in live if r["isBid"] and r["crossing"] is False), default=None)
        ask = min((r["tick"] for r in live if not r["isBid"] and r["crossing"] is False), default=None)
        if bid is not None and ask is not None:
            return (price(bid) + price(ask)) / 2
        takes = [t for t in self.rows["takes"] if t["marketId"] == market]
        if takes:
            return price(takes[-1]["lastTick"])
        if bid is not None or ask is not None:
            return price(bid if bid is not None else ask)
        return None

    # ------------------------------------------------------------------ EVENTS.md 8: the block prologue

    def begin_block(self, block, placements):
        """`placements`: (market, is_bid, placed amount) of each Placed of the block, its Saved vs taking reference
        computed from the state at the end of the previous block (ALGORITHMS.md 8.2)."""
        previous = self.block
        if previous is not None:
            self.end_block(previous)
            self.write_hourly(time_of(block))
        self.block = block
        return [self.reference(*p) for p in placements]

    def write_hourly(self, time):
        """EVENTS.md 8, step 2, for a block at `time` after the current one: each whole hour `H` with the current
        block's time < H <= time gets every owner's values from the state as it stands, its flip-pending legs judged
        at H (ALGORITHMS.md 9.2, 7.3's "now"); then the rows of hours before the last H - 23h are dropped."""
        first, last = (time_of(self.block) // 3600 + 1) * 3600, time // 3600 * 3600
        if last < first:
            return
        oldest = max(0, last - 23 * 3600)
        rows = [r for r in self.rows["wallet_hourly"] if r["hour"] >= oldest]
        for hour in range(max(first, oldest), last + 1, 3600):
            rows += [{"owner": owner, "marketId": market, "hour": hour, "value": str(value)}
                     for (owner, market), value in sorted(self.owner_values(hour).items())]
        self.rows["wallet_hourly"] = rows

    def end_block(self, block):
        """STATE.md 4.1: after each applied block, every window drops its takes 24 hours old, keeping the last one
        dropped as its `before`."""
        for window in self.windows.values():
            while window["takes"] and window["takes"][0]["time"] <= time_of(block) - 86_400:
                window["before"] = window["takes"].pop(0)

    def reference(self, market, is_bid, amount):
        levels = {}
        for r in self.book_orders(market):
            if r["isBid"] != is_bid:
                levels[r["tick"]] = levels.get(r["tick"], 0) + r["open"]
        ticks = sorted(levels, reverse=not is_bid)[:300]  # a bid walks the asks up, an ask the bids down
        if not ticks:
            return None
        remaining, walk = amount, []
        for t in ticks:  # every level, x = 0 once S is taken
            x = min(remaining, levels[t])
            walk.append((t, x))
            remaining -= x
        num, exp = walk_decimal(walk)
        return {"bestTick": ticks[0], "walkBase": sum(x for _, x in walk), "walkQuoteNum": num, "walkQuoteExp": exp}

    # ------------------------------------------------------------------ book events (EVENTS.md 4)

    def market_listed(self, log, base, quote, fee, sig_figs, min_quote):
        for name in (base, quote):
            if name not in self.tokens:
                token = PARAMS["tokens"][name]
                self.tokens[name] = {"tokenId": TOKEN_IDS[name], "address": name, "symbol": token["symbol"],
                                     "name": token["name"], "decimals": token["decimals"],
                                     "registeredBlock": self.block}
        market = len(self.markets) + 1
        # K (OI 1.1): baseId 0-31 | quoteId 32-63 | spacing 64-73 | minQuote 74-169 | proprietary 170 | marketId 224-255
        key = (TOKEN_IDS[base] | TOKEN_IDS[quote] << 32 | SPACING[sig_figs] << 64 | min_quote << 74
               | market << 224)
        self.markets[market] = {"marketId": market, "key": word_hex(key), "baseId": TOKEN_IDS[base],
                                "quoteId": TOKEN_IDS[quote], "spacing": SPACING[sig_figs], "minQuote": min_quote,
                                "proprietary": False, "proprietaryLister": None, "proprietaryPolicy": None,
                                "currentVersion": 1, "listingFeePaid": self.settings["listingFee"],
                                "listedBlock": self.block, "listedLogIndex": log, "listedTime": time_of(self.block)}
        self.versions[(market, 1)] = {"marketId": market, "version": 1, "feePpm": fee,
                                      "makerBps": self.settings["globalMakerBps"], "cause": 0,
                                      "madeBlock": self.block, "madeLogIndex": log, "blockTime": time_of(self.block)}
        self.settings["nativeFees"] += self.settings["listingFee"]
        self.windows[market] = {"takes": [], "before": None}
        return market

    def market_config_set(self, log, market, fee):
        """EVENTS.md 4.4: a fee change makes the next version current, its maker share the current one's."""
        m = self.markets[market]
        current = self.versions[(market, m["currentVersion"])]
        v = m["currentVersion"] + 1
        assert fee != current["feePpm"]
        self.versions[(market, v)] = {"marketId": market, "version": v, "feePpm": fee,
                                      "makerBps": current["makerBps"], "cause": 1, "madeBlock": self.block,
                                      "madeLogIndex": log, "blockTime": time_of(self.block)}
        m["currentVersion"] = v
        return v

    def placed(self, log, market, maker, pos, is_bid, tick, amount, reference, sub=0):
        """EVENTS.md 4.6, and an Ops PLACE at op index `sub` (4.10)."""
        v = self.markets[market]["currentVersion"]
        key = (market, v, pos)
        assert self.live_pool(key) is None
        q, units = to_units(amount)
        records = self.pool.setdefault(key, [])
        if records:
            self.replaced[key] = records[-1]
        r = {"marketId": market, "version": v, "pos": pos, "incarnation": len(records) + 1, "maker": maker,
             "owner": self.attr(maker), "isBid": is_bid, "tick": tick, "q": q, "placedTick": tick,
             "placedAmount": units * 10**q, "open": units * 10**q, "unclaimed": 0, "filledTotal": 0,
             "claimedTotal": 0, "proceedsBaseTotal": 0, "proceedsQuoteTotal": 0, "refundedBaseTotal": 0,
             "refundedQuoteTotal": 0, "makerPartTotal": 0, "status": 0, "modifications": 0,
             "queue": (self.block, log, sub), "crossing": None, "svt": reference,
             "created": self.position(log, sub), "closed": None, "lastFill": None}
        records.append(r)
        m = self.markets[market]
        s = units * 10**q
        if is_bid:
            self.credit(maker, m["quoteId"], -quote_up(s, tick))
        else:
            self.credit(maker, m["baseId"], -s)
        self.unbound.append(key)
        self.settle_classes(market, [r])
        self.touch_market(maker, market)
        if maker in self.brokers and self.brokers[maker]["homeMarketId"] is None:
            self.brokers[maker]["homeMarketId"] = market  # EVENTS.md 7.5
            self.brokers[maker]["homeTick"] = tick
            self.brokers[maker]["homeSetInThisTx"] = True
        return r

    def settle(self, r):
        """EVENTS.md 1.8 settle(r): returns the settle's row fields."""
        v = self.versions[(r["marketId"], r["version"])]
        f = r["unclaimed"]
        fee = fee_down(f, r["tick"], v["feePpm"])
        part = fee * v["makerBps"] // 10_000
        proceeds = f if r["isBid"] else quote_down(f, r["tick"])
        m = self.markets[r["marketId"]]
        quote_id = m["quoteId"]
        self.pots[quote_id] = self.pots.get(quote_id, 0) + fee - part
        r["unclaimed"] = 0
        r["claimedTotal"] += f
        self.add_proceeds(r, proceeds)
        r["makerPartTotal"] += part
        self.credit(r["maker"], m["baseId"] if r["isBid"] else quote_id, proceeds)
        self.credit(r["maker"], quote_id, part)
        return {"filledPaid": f, "proceeds": proceeds, "fee": fee, "makerPart": part}

    def end(self, r, status, log):
        r["status"] = status
        r["closed"] = {"block": self.block, "logIndex": log, "time": time_of(self.block)}
        r["crossing"] = None

    def order_event(self, log, sub, seq, call, kind, r, before, after, settle=None, refund=0, escrow=0,
                    give_back=0):
        row = {"block": self.block, "logIndex": log, "subIndex": sub, "seq": seq, "time": time_of(self.block),
               "callLogIndex": call, "kind": kind, "marketId": r["marketId"], "version": r["version"],
               "incarnation": r["incarnation"], "maker": r["maker"], "owner": r["owner"],
               "isBidBefore": before[0], "isBidAfter": after[0], "tickBefore": before[1], "tickAfter": after[1],
               "openBefore": before[2], "openAfter": after[2], "filledPaid": 0, "proceeds": 0, "fee": 0,
               "makerPart": 0, "refund": refund, "escrow": escrow, "giveBack": give_back}
        if "pos" in r:
            row["pos"] = r["pos"]
        else:
            row["slot"], row["idx"] = r["slot"], r["idx"]
        if settle:
            row.update(settle)
        self.rows["order_events"].append(row)

    def just_claimed(self, key, log):
        """EVENTS.md 1.8: ended `claimed` by a Claimed that is this log's previous book log (1.3)."""
        r = self.pool[key][-1]
        previous = [e for e in self.tx if e["book"] and e["log"] < log]
        return (r["status"] == 3 and previous and previous[-1]["event"] == "Claimed"
                and previous[-1]["key"] == key)

    def call_of(self, key, log):
        """EVENTS.md 4.13: a Cancelled or Modified whose previous book log (1.3) is a Claimed of the same order gets the
        Claimed's log index; every other row gets its own log's."""
        previous = [e for e in self.tx if e["book"] and e["log"] < log]
        if previous and previous[-1]["event"] == "Claimed" and previous[-1]["key"] == key:
            return previous[-1]["log"]
        return log

    def claimed(self, log, market, pos, version=None):
        key = (market, self.version_of(market, version), pos)
        r = self.live_pool(key)
        assert r is not None and r["unclaimed"] > 0
        state = (r["isBid"], r["tick"], r["open"])
        settle = self.settle(r)
        if r["open"] == 0:
            self.end(r, 3, log)
            after = (None, None, 0)  # ended: no order after (SCHEMA.md 4.3)
        else:
            r["status"] = self.status(r)
            after = state
        self.order_event(log, 0, 0, log, 0, r, state, after, settle)
        self.settle_classes(market, [])
        self.touch_market(r["maker"], market)
        return key

    def cancelled(self, log, market, pos, version=None):
        key = (market, self.version_of(market, version), pos)
        r = self.pool[key][-1]
        self.cancelled_open[key] = r["open"]
        call = self.call_of(key, log)
        if self.just_claimed(key, log):
            r["status"] = self.status_after_reopen(r)  # reopen(r) (1.8); the end below sets it again
            r["closed"] = None
        before = (r["isBid"], r["tick"], r["open"])
        settle = self.settle(r) if r["unclaimed"] > 0 else None
        refund = quote_down(r["open"], r["tick"]) if r["isBid"] else r["open"]
        self.add_refund(r, refund)
        m = self.markets[market]
        self.credit(r["maker"], m["quoteId"] if r["isBid"] else m["baseId"], refund)
        r["open"] = 0
        self.end(r, 4, log)
        self.order_event(log, 0, 0, call, 1, r, before, (None, None, 0), settle, refund=refund)
        self.settle_classes(market, [])
        self.touch_market(r["maker"], market)

    @staticmethod
    def status_after_reopen(r):
        return 2 if r["unclaimed"] > 0 else 3  # set again by the end that follows

    def modified(self, log, market, pos, new_tick, new_amount, version=None, sub=None):
        """EVENTS.md 4.9; with `sub`, an Ops MODIFY at that op index (4.10): a settle of unclaimed fills is its own row
        (kind claim, seq 0) before the op's (seq 1)."""
        key = (market, self.version_of(market, version), pos)
        r = self.live_pool(key)
        assert r is not None, "these scenarios modify a live order"
        before = (r["isBid"], r["tick"], r["open"])
        settle = self.settle(r) if r["unclaimed"] > 0 else None
        o, t, s = r["open"], r["tick"], stored(new_amount)
        self.modified_open[key] = o
        kept = new_tick == t and s == o
        assert s > 0, "a kept order's stored amount is above 0 (4.9)"
        refund = 0 if kept else (quote_down(o, t) if r["isBid"] else o)
        escrow = 0 if kept else (quote_up(s, new_tick) if r["isBid"] else s)
        self.add_refund(r, refund)
        m = self.markets[market]
        escrow_token = m["quoteId"] if r["isBid"] else m["baseId"]
        self.credit(r["maker"], escrow_token, refund - escrow)
        r["tick"], r["q"], r["open"] = new_tick, to_units(new_amount)[0], s
        r["modifications"] += 1
        r["svt"] = None
        r["status"] = self.status(r)
        pending = []
        if new_tick != t or s > o:
            r["queue"] = (self.block, log, 0)
            pending = [r]
        self.settle_classes(market, pending)
        after = (r["isBid"], r["tick"], r["open"])
        if sub is None:
            self.order_event(log, 0, 0, self.call_of(key, log), 2, r, before, after, settle, refund=refund,
                             escrow=escrow)
        else:
            seq = 0
            if settle:
                self.order_event(log, sub, 0, log, 0, r, before, before, settle)
                seq = 1
            self.order_event(log, sub, seq, log, 2, r, before, after, refund=refund, escrow=escrow)
        self.touch_market(r["maker"], market)

    def take(self, log, market, taker, buy, records, taker_owner, version=None):
        """EVENTS.md 4.11. `records`: ('pool', pos, amount) or ('batch', maker, slot, idx, amount), in record order;
        in `version` (the current one by default: a take of an older version's orders names its C)."""
        v = self.version_of(market, version)
        version = self.versions[(market, v)]
        exact, base, fills, ticks = Fraction(0), 0, [], []
        for i, rec in enumerate(records):
            if rec[0] == "pool":
                r = self.live_pool((market, v, rec[1]))
            else:
                r = self.batch[(market, v, rec[1], rec[2], rec[3])][-1]
            amount = rec[-1]
            assert r["isBid"] != buy and r["open"] >= amount and amount % 10 ** r["q"] == 0
            r["open"] -= amount
            r["unclaimed"] += amount
            r["filledTotal"] += amount
            r["lastFill"] = self.position(log, i)
            r["status"] = self.status(r)
            exact += amount * price(r["tick"])
            base += amount
            ticks.append(r["tick"])
            fill = {"block": self.block, "logIndex": log, "subIndex": i, "time": time_of(self.block),
                    "marketId": market, "version": v, "kind": 0 if rec[0] == "pool" else 1,
                    "incarnation": r["incarnation"], "maker": r["maker"], "owner": r["owner"],
                    "isBid": r["isBid"], "tick": r["tick"], "q": r["q"], "units": amount // 10 ** r["q"],
                    "openAfter": r["open"], "unclaimedAfter": r["unclaimed"], "selfTrade": r["owner"] == taker_owner}
            if rec[0] == "pool":
                fill["pos"] = rec[1]
            else:
                fill["slot"], fill["idx"] = rec[2], rec[3]
            fills.append(fill)
        quote = ceil(exact) if buy else floor(exact)
        fee = ceil(exact * version["feePpm"] / 10**6)
        row = {"block": self.block, "logIndex": log, "time": time_of(self.block), "marketId": market,
               "version": v, "taker": taker, "owner": taker_owner, "isBuy": buy, "base": base, "quote": quote,
               "fee": fee, "fillCount": len(records), "firstTick": ticks[0], "lastTick": ticks[-1],
               "inFrom": None, "outTo": None, "flowsKnown": None, "swapLogIndex": None}
        self.rows["takes"].append(row)
        self.rows["fills"].extend(fills)
        self.windows[market]["takes"].append({
            "ordinal": ordinal(self.block, log), "time": time_of(self.block), "version": v, "isBuy": buy,
            "base": str(base), "quote": str(quote), "fee": str(fee), "firstTick": ticks[0], "lastTick": ticks[-1]})
        self.settle_classes(market, [])
        self.touch_market(taker, market)
        m = self.markets[market]
        if buy:
            self.credit(taker, m["quoteId"], -(quote + fee))
            self.credit(taker, m["baseId"], base)
        else:
            self.credit(taker, m["baseId"], -base)
            self.credit(taker, m["quoteId"], quote - fee)
        return row

    def slot_words(self, slot_key):
        """OI 2: the slot's main word (USED 1 | sub-order i at 2 + 61 i: tick 0-25, q 26-30, open units 31-60 | side
        D_i at 246 + i) and settlement word (base_i units at 30 i | USED 255), as the state holds them."""
        if slot_key not in self.slots:
            return 0, 0
        main, sides = 1 << 1, 0
        for i in range(4):
            records = self.batch.get(slot_key + (i,))
            r = records[-1] if records else None
            if r is not None and r["status"] in (0, 1, 2):
                main |= (r["tick"] | r["q"] << 26 | (r["open"] // 10 ** r["q"]) << 31) << (2 + 61 * i)
                sides |= int(r["isBid"]) << (246 + i)
        settlement = 1 << 255
        for i, base in enumerate(self.bases[slot_key]):
            settlement |= base << (30 * i)
        return main | sides, settlement

    def batch_updated(self, log, market, maker, slot, kind, acted, orders, version=None):
        """EVENTS.md 4.12 for the kinds these scenarios use (post, modify, claim). `orders`: idx -> (is_bid, tick,
        amount) of each sub-order the call rests."""
        v = self.version_of(market, version)
        m = self.markets[market]
        base_id, quote_id = m["baseId"], m["quoteId"]
        version = self.versions[(market, v)]
        slot_key = (market, v, maker, slot)
        word_before, set_before = self.slot_words(slot_key)
        live = {i for i in range(4) if self.batch.get(slot_key + (i,))
                and self.batch[slot_key + (i,)][-1]["status"] in (0, 1, 2)}
        if kind == 0:
            assert not live
            settled, rest = set(), set(acted)
            self.bases[slot_key] = [0, 0, 0, 0]  # a post rebuilds the settlement word from USED (OI 2)
        elif kind == 2:
            settled, rest = set(acted) & live, set(acted)
        elif kind == 4:
            filled = {i for i in live if self.batch[slot_key + (i,)][-1]["unclaimed"] > 0}
            assert set(acted) == filled and filled
            settled, rest = set(acted), set()
        else:
            raise NotImplementedError(kind)
        fees, out = {}, {}
        for i in sorted(settled):
            r = self.batch[(market, v, maker, slot, i)][-1]
            fills = r["unclaimed"]
            fees[i] = fee_down(fills, r["tick"], version["feePpm"])
            out[i] = {"fills": fills, "proceeds": fills if r["isBid"] else quote_down(fills, r["tick"]),
                      "refund": quote_down(r["open"], r["tick"]) if r["isBid"] else r["open"]}
            if kind == 4:
                out[i]["refund"] = 0  # a claim refunds nothing: K, not S (4.12)
        total = sum(fees.values())
        part = total * version["makerBps"] // 10_000
        parts = split(part, fees)
        quote_id = self.markets[market]["quoteId"]
        if total:
            self.pots[quote_id] = self.pots.get(quote_id, 0) + total - part
        pending = []
        for i in sorted(settled | rest):
            key = (market, v, maker, slot, i)
            records = self.batch.setdefault(key, [])
            if i in rest:
                is_bid, tick, amount = orders[i]
                q, units = to_units(amount)
                s = units * 10**q
                escrow = quote_up(s, tick) if is_bid else s
                self.bases[slot_key][i] = units  # R: base_i := units (OI 2)
            if i in settled:
                r = records[-1]
                before = (r["isBid"], r["tick"], r["open"])
                fills = out[i]["fills"]
                r["unclaimed"] -= fills
                r["claimedTotal"] += fills
                self.add_proceeds(r, out[i]["proceeds"])
                r["makerPartTotal"] += parts[i]
                self.credit(maker, base_id if r["isBid"] else quote_id, out[i]["proceeds"])
                self.credit(maker, quote_id, parts[i])
                settle = {"filledPaid": fills, "proceeds": out[i]["proceeds"], "fee": fees[i],
                          "makerPart": parts[i]}
                if kind == 4:  # K: paid; emptied when nothing is open, else base_i := open_i
                    if r["open"] == 0:
                        r["status"] = 3
                        r["closed"] = {"block": self.block, "logIndex": log, "time": time_of(self.block)}
                        r["crossing"] = None
                        r["queue"] = None
                        after = (None, None, 0)
                    else:
                        self.bases[slot_key][i] = r["open"] // 10 ** r["q"]
                        r["status"] = self.status(r)
                        after = before
                    self.order_event(log, i, 0, log, 10 + kind, r, before, after, settle)
                    continue
                assert kind == 2 and i in rest  # a continued modify
                # kept_i (4.12): the sub-order as it was, its fills paid: no refund, no escrow, a bid's give-back
                kept = fills > 0 and tick == r["tick"] and s == r["open"] and is_bid == r["isBid"]
                refund = 0 if kept else out[i]["refund"]
                give = quote_up(s, tick) - quote_down(s, tick) if kept and is_bid else 0
                if kept:
                    escrow = 0
                self.add_refund(r, refund)  # with its side before the call
                self.credit(maker, quote_id if r["isBid"] else base_id, refund)
                self.credit(maker, quote_id if is_bid else base_id, -escrow)
                self.credit(maker, quote_id, give)
                moved = not (is_bid == r["isBid"] and tick == r["tick"] and s <= r["open"])
                r["isBid"], r["tick"], r["q"], r["open"] = is_bid, tick, q, s
                r["modifications"] += 1
                r["status"] = self.status(r)
                if moved:  # OI 7 rule 3
                    r["queue"] = (self.block, log, i)
                    pending.append(r)
                self.order_event(log, i, 0, log, 10 + kind, r, before, (is_bid, tick, s), settle,
                                 refund=refund, escrow=escrow, give_back=give)
            else:
                self.credit(maker, quote_id if is_bid else base_id, -escrow)
                r = {"marketId": market, "version": v, "maker": maker, "slot": slot, "idx": i,
                     "incarnation": len(records) + 1, "owner": self.attr(maker), "isBid": is_bid, "tick": tick,
                     "q": q, "placedTick": tick, "placedAmount": s, "open": s, "unclaimed": 0, "filledTotal": 0,
                     "claimedTotal": 0, "proceedsBaseTotal": 0, "proceedsQuoteTotal": 0, "refundedBaseTotal": 0,
                     "refundedQuoteTotal": 0, "makerPartTotal": 0, "status": 0, "modifications": 0,
                     "queue": (self.block, log, i), "crossing": None,
                     "created": {"block": self.block, "logIndex": log, "time": time_of(self.block)},
                     "closed": None, "lastFill": None}
                records.append(r)
                pending.append(r)
                self.order_event(log, i, 1, log, 10 + kind, r, (None, None, 0), (is_bid, tick, s), escrow=escrow)
        self.slots[slot_key] = self.slots.get(slot_key, 0) + 1
        word_after, set_after = self.slot_words(slot_key)
        self.rows["batch_updates"].append({
            "block": self.block, "logIndex": log, "time": time_of(self.block), "marketId": market, "version": v,
            "maker": maker, "owner": self.attr(maker), "slot": slot, "kind": kind,
            "acted": sum(1 << i for i in acted), "wordBefore": word_hex(word_before),
            "setBefore": word_hex(set_before), "wordAfter": word_hex(word_after), "setAfter": word_hex(set_after),
            "fee": total, "makerPart": part})
        self.settle_classes(market, pending)
        self.touch_market(maker, market)

    # ------------------------------------------------------------------ periphery events (EVENTS.md 2.1, 5)

    def register_clone(self, owner, clone, log):
        self.brokers[clone] = {"clone": clone, "owner": owner, "paused": False,
                               "homeMarketId": None, "homeTick": None, "unknownTransfers": 0,
                               "created": {"block": self.block, "logIndex": log, "time": time_of(self.block)},
                               "factory": "brokerFactory"}

    def register_strategy(self, owner, broker, strategy, log):
        """EVENTS.md 2.1: a strategy of a registered clone, its policy disabled until a PolicySet."""
        assert broker in self.brokers
        self.strategies[strategy] = {"strategy": strategy, "broker": broker, "owner": owner,
                                     "policy": {"enabled": False, "minEligibleFilled": 0},
                                     "retiredFlips": 0, "retiredRoundTrips": 0,
                                     "created": {"block": self.block, "logIndex": log},
                                     "factory": "flipFactory"}

    def bind(self, strategy, market, version, pos, is_bid, tick, pair_id):
        """EVENTS.md 5.6: a pair log binds a position where the strategy rested a leg in this transaction: one of
        this transaction's unbound records of the clone, of `version`, on the leg's side at the leg's tick."""
        key = (market, version, pos)
        clone = self.strategies[strategy]["broker"]
        r = self.live_pool(key)
        if key in self.unbound and r is not None and r["maker"] == clone and r["isBid"] == is_bid and r["tick"] == tick:
            self.bindings[(strategy, market, version, pos)] = pair_id
            # "An order's pair": the pair whose log bound the record, in the transaction that created it
            self.order_pairs[(*key, r["incarnation"])] = {"strategy": strategy, "clone": clone, "pairId": pair_id}
            self.unbound.remove(key)
            return True
        return False

    def pair_set(self, log, strategy, pair_id, market, version, bid_pos, ask_pos, bid_tick, ask_tick):
        """EVENTS.md 5.6 PairSet: the pair upserted, its counts kept; the bindings of the legs it rested; its
        flip_pair_events row, of kind hosted (no live pair of that id), updated (its version not newer than the live
        pair's) or moved (newer), with each leg's open right after the log (0 for an empty leg)."""
        assert bid_tick < ask_tick and bid_pos != ask_pos and (market, version) in self.versions
        old = self.pairs.get((strategy, pair_id))
        kind = 0 if old is None else (1 if version <= old["version"] else 2)
        pair = {"strategy": strategy, "pairId": pair_id, "marketId": market, "version": version, "bidPos": bid_pos,
                "askPos": ask_pos, "bidTick": bid_tick, "askTick": ask_tick,
                "bidFlips": old["bidFlips"] if old else 0, "askFlips": old["askFlips"] if old else 0}
        self.pairs[(strategy, pair_id)] = pair
        self.bind(strategy, market, version, bid_pos, True, bid_tick, pair_id)
        self.bind(strategy, market, version, ask_pos, False, ask_tick, pair_id)
        legs = [self.pair_leg(strategy, pair, is_bid) for is_bid in (True, False)]
        self.pair_row(log, pair, kind, [r["open"] if r else 0 for r in legs])

    def pair_row(self, log, pair, kind, amounts):
        """EVENTS.md 5.6, "Pair rows": one flip_pair_events row, the log's word and its legs' amounts."""
        st = self.strategies[pair["strategy"]]
        self.rows["flip_pair_events"].append({
            "block": self.block, "logIndex": log, "time": time_of(self.block), "strategy": pair["strategy"],
            "clone": st["broker"], "owner": st["owner"], "pairId": pair["pairId"], "kind": kind,
            **{k: pair[k] for k in ("marketId", "version", "bidPos", "askPos", "bidTick", "askTick")},
            "bidAmount": amounts[0], "askAmount": amounts[1]})

    def cancelled_leg(self, strategy, pair, is_bid):
        """EVENTS.md 5.6, "Pair rows": a cancelled or moved pair's leg on a side, a record this transaction's cancels
        ended, of the clone, at the pair's position for the side, on that side, at its tick, in its version, bound to
        the pair; its open just before that cancel (0 when none: the leg was empty)."""
        side = "bid" if is_bid else "ask"
        key = (pair["marketId"], pair["version"], pair[side + "Pos"])
        if key not in self.cancelled_open or self.bindings.get((strategy, *key)) != pair["pairId"]:
            return 0
        r = self.pool[key][-1]
        clone = self.strategies[strategy]["broker"]
        ok = r["maker"] == clone and r["isBid"] == is_bid and r["tick"] == pair[side + "Tick"]
        return self.cancelled_open[key] if ok else 0

    def pair_cancelled(self, log, strategy, pair_id, market, version, bid_pos, ask_pos, bid_tick, ask_tick):
        """EVENTS.md 5.6 PairCancelled: the pair's only retirement, its counts to the strategy's."""
        pair = self.pairs.pop((strategy, pair_id))
        assert (pair["marketId"], pair["version"], pair["bidPos"], pair["askPos"], pair["bidTick"],
                pair["askTick"]) == (market, version, bid_pos, ask_pos, bid_tick, ask_tick)
        self.pair_row(log, pair, 3, [self.cancelled_leg(strategy, pair, is_bid) for is_bid in (True, False)])
        st = self.strategies[strategy]
        st["retiredFlips"] += pair["bidFlips"] + pair["askFlips"]
        st["retiredRoundTrips"] += min(pair["bidFlips"], pair["askFlips"])

    @staticmethod
    def rests(pair, is_bid, own, fills):
        """EVENTS.md 5.6, "Whose cancel it was": what a move stores of the pair's leg on a side that had `own` open,
        with the `fills` it settled of the other leg."""
        amount = own + fills
        if is_bid:
            budget = quote_down(own, pair["bidTick"]) + quote_down(fills, pair["askTick"])
            amount = floor(budget / price(pair["bidTick"]))
        return stored(min(amount, 2**112 - 1))

    def flipped(self, log, strategy, caller, pair_id, market, version, from_version, pos, is_bid, tick, amount):
        """EVENTS.md 5.6 Flipped: one leg grown; its flips row."""
        assert 1 <= from_version <= version and version == self.markets[market]["currentVersion"]
        pair = self.pairs[(strategy, pair_id)]
        side = "bid" if is_bid else "ask"
        # the pair in `version`, or in `fromVersion` for a move (its PairSet comes after the Flipped)
        assert pair["version"] == (version if from_version == version else from_version)
        assert pair[side + "Tick"] == tick
        key = (market, version, pos)
        r = self.live_pool(key)
        assert r is not None and r["maker"] == self.strategies[strategy]["broker"] and r["isBid"] == is_bid
        assert r["tick"] == tick and r["open"] == amount
        made = key in self.unbound
        assert made or key in self.modified_open
        if made:
            self.bind(strategy, market, version, pos, is_bid, tick, pair_id)
        # what this transaction settled of the pair's other leg so far, by its position in the pair's word as it stood
        # before a move
        other = "ask" if is_bid else "bid"
        settled = [e for e in self.rows["order_events"]
                   if e["block"] == self.block and e["logIndex"] < log and e["filledPaid"] > 0
                   and (e["marketId"], e["version"], e.get("pos")) == (market, from_version, pair[other + "Pos"])]
        assert len(settled) == 1 and settled[0]["maker"] == r["maker"] and settled[0]["isBidBefore"] != is_bid
        # grown_by's before: what the last Modified replaced; 0 for a Placed, unless a move, whose before is the leg's
        # open in fromVersion just before its Cancelled, but 0 when the amount says that the cancel was the clone's own
        if from_version < version:
            fills = settled[0]["filledPaid"]
            before = self.cancelled_leg(strategy, pair, is_bid)
            empty, held = (self.rests(pair, is_bid, own, fills) for own in (0, before))
            if before >= amount or (empty == amount and held != amount):
                before = 0
            assert self.rests(pair, is_bid, before, fills) == amount
        elif made:
            before = 0
        else:
            before = self.modified_open[key]
        assert amount - before > 0
        low = min(pair["bidFlips"], pair["askFlips"])
        pair[side + "Flips"] += 1
        self.rows["flips"].append({
            "block": self.block, "logIndex": log, "time": time_of(self.block), "strategy": strategy,
            "caller": caller, "pairId": pair_id, "marketId": market, "version": version,
            "fromVersion": from_version, "legPos": pos, "legIncarnation": r["incarnation"], "legTick": tick,
            "legIsBid": is_bid, "legAmount": amount, "grownBy": amount - before,
            "roundTrip": min(pair["bidFlips"], pair["askFlips"]) > low})
        # API.md 3.5 `paid`: the pair's other leg and what was settled of it
        self.flip_paid[(self.block, log)] = {
            "side": other, "tick": settled[0]["tickBefore"], "base": str(settled[0]["filledPaid"])}

    def pair_leg(self, strategy, pair, is_bid):
        """EVENTS.md 5.6, "Pairs and legs": a pair's leg on a side, the clone's live record at a position bound to the
        pair, on that side at the pair's tick for it, in the pair's version; none when that leg is empty."""
        side = "bid" if is_bid else "ask"
        market, version, pos = pair["marketId"], pair["version"], pair[side + "Pos"]
        r = self.live_pool((market, version, pos))
        bound = self.bindings.get((strategy, market, version, pos)) == pair["pairId"]
        clone = self.strategies[strategy]["broker"]
        ok = r is not None and r["maker"] == clone and r["isBid"] == is_bid and r["tick"] == pair[side + "Tick"]
        return r if bound and ok else None

    # ------------------------------------------------------------------ ALGORITHMS.md 7.3: flip-pending legs

    def flip_pending(self, strategy, now=None):
        """ALGORITHMS.md 7.3 at the end of the current block, "now" its time unless `now` is given: the strategy's
        flip-pending legs, each with its pair's other leg, the actions its flip needs, what a claim of it would pay
        (7.2) and the JIT order it shows: on the other leg's side, at that leg's tick, in the market's current version,
        of size n - o."""
        now = time_of(self.block) if now is None else now
        st = self.strategies[strategy]
        clone, policy = st["broker"], st["policy"]
        seat = self.delegates.get((clone, strategy))
        out = []
        if not policy["enabled"] or self.brokers[clone]["paused"]:  # 1
            return out
        for (owner, pair_id), pair in sorted(self.pairs.items()):
            if owner != strategy:
                continue
            market, version = pair["marketId"], pair["version"]
            current = self.markets[market]["currentVersion"]

            def goes(r):  # 3: a leg that goes on its own
                return (r is not None and r["unclaimed"] > 0
                        and (r["open"] == 0 or r["unclaimed"] >= policy["minEligibleFilled"]))

            def rests(amount, tick):  # 4: a size the book rests at tick (OI 1.2)
                return stored(amount) > 0 and quote_down(stored(amount), tick) >= self.markets[market]["minQuote"]

            def flip_calls(bid, ask):
                """5: every action the pair's flip calls, both legs counted (FlipStrategy _flipPair): claim; amend to
                modify a leg that rests (to grow it or, for the ask, to pay its own fills when the bid's base adds no
                unit to it); place to rest a leg that is empty, or the bid leg after the flip claims a bid whose open
                is 0. A pair of an older version is moved: all four."""
                if version < current:
                    return 1 | 2 | 4 | 8
                bid_go, ask_go = goes(bid), goes(ask)
                if ask_go and bid is not None and bid["unclaimed"] > 0:  # a flip flips the other leg's fills too
                    bid_go = True
                if bid_go and ask is not None and ask["unclaimed"] > 0:
                    ask_go = True
                need, bid_live = 8, bid is not None
                if bid_go:  # the bid's base into the ask
                    o_ask = ask["open"] if ask is not None else 0
                    amount = stored(o_ask + bid["unclaimed"])
                    fits = rests(amount, pair["askTick"])
                    grows = fits and (ask is None or amount > o_ask)
                    if ask is not None and fits and (grows or ask["unclaimed"] > 0):
                        need, bid_live = need | 2, bid["open"] != 0
                    elif ask is None and grows:
                        need, bid_live = need | 1, bid["open"] != 0
                    elif bid["open"] == 0:
                        bid_live = False
                if ask_go:  # the ask's proceeds into the bid
                    o_bid = bid["open"] if bid_live else 0
                    budget = quote_down(ask["unclaimed"], pair["askTick"]) + quote_down(o_bid, pair["bidTick"])
                    amount = stored(floor(Fraction(budget) / price(pair["bidTick"])))
                    if amount > o_bid and rests(amount, pair["bidTick"]):
                        need |= 2 if bid_live else 1
                return need

            legs = {True: self.pair_leg(strategy, pair, True), False: self.pair_leg(strategy, pair, False)}
            need = flip_calls(legs[True], legs[False])
            path = {15: "move", 10: "claim and amend", 9: "claim and place", 11: "claim, amend and place"}[need]
            for is_bid in (True, False):
                r, other = legs[is_bid], legs[not is_bid]
                if r is None or r["unclaimed"] == 0:  # 2
                    continue
                if not (goes(r) or goes(other)):  # 3
                    continue
                o = other["open"] if other is not None else 0
                o_tick = pair[("ask" if is_bid else "bid") + "Tick"]
                if is_bid:  # it bought base: the other leg, an ask, grows by it
                    n = stored(o + r["unclaimed"])
                else:  # it sold base: the largest stored bid its proceeds and the other leg's escrow buy
                    budget = quote_down(r["unclaimed"], r["tick"]) + quote_down(o, o_tick)
                    n = stored(floor(Fraction(budget) / price(o_tick)))
                    assert quote_up(n, o_tick) <= budget
                if not (n > o and rests(n, o_tick)):  # 4
                    continue
                # 5: the seat, the market, and the actions of the pair's flip
                allowed = seat is not None and (seat["allMarkets"] or seat["marketPermissions"].get(market) is True)
                if (not allowed or seat["retired"] or seat["expiry"] <= now
                        or seat["actions"] & need != need):
                    continue
                v = self.versions[(market, version)]
                part = fee_down(r["unclaimed"], r["tick"], v["feePpm"]) * v["makerBps"] // 10**4
                m = self.markets[market]
                pays = ({m["baseId"]: r["unclaimed"], m["quoteId"]: part} if is_bid
                        else {m["quoteId"]: quote_down(r["unclaimed"], r["tick"]) + part})
                out.append({
                    "pairId": pair_id, "marketId": market, "version": version, "pos": r["pos"],
                    "incarnation": r["incarnation"], "side": "bid" if is_bid else "ask", "tick": r["tick"],
                    "unclaimed": r["unclaimed"], "open": r["open"],
                    "other": {"pos": pair[("ask" if is_bid else "bid") + "Pos"], "open": o, "tick": o_tick,
                              "rests": other is not None},
                    "path": path, "actions": need,
                    "jit": {"side": "ask" if is_bid else "bid", "tick": o_tick, "version": current, "n": n, "o": o,
                            "size": n - o},
                    "pays": pays,
                })
        return out

    # ------------------------------------------------------------------ ALGORITHMS.md 9.2: an owner's open orders' value

    def owner_values(self, now=None):
        """ALGORITHMS.md 9.2 from the state as it stands, 7.3's "now" the current block's time unless `now` is given:
        per (owner, market), its live book orders' sum of quoteDown(open, tick), and the JIT orders of its flip-pending
        legs there, the sum of quoteDown(n - o, t) at the other leg's tick t. Nonzero values only."""
        values = {}
        for market in sorted(self.markets):
            for r in self.book_orders(market):
                key = (r["owner"], market)
                values[key] = values.get(key, 0) + quote_down(r["open"], r["tick"])
        for strategy in sorted(self.strategies):
            owner = self.attr(self.strategies[strategy]["broker"])
            for leg in self.flip_pending(strategy, now):
                key = (owner, leg["marketId"])
                values[key] = values.get(key, 0) + quote_down(leg["jit"]["size"], leg["jit"]["tick"])
        return {key: value for key, value in values.items() if value}

    # ------------------------------------------------------------------ the transaction epilogue (EVENTS.md 7)

    def epilogue(self, sender, router):
        tx = self.tx
        book_logs = [e for e in tx if e["book"]]
        router_takes = [e for e in tx if e["event"] == "Take" and e["row"]["taker"] == router]
        for take in router_takes:
            row = take["row"]
            row["owner"] = sender  # 7.2
            for f in self.rows["fills"]:
                if (f["block"], f["logIndex"]) == (row["block"], row["logIndex"]):
                    f["selfTrade"] = f["owner"] == sender
            self.router_flows(take, row)
        if router_takes:
            self.rows["swaps"].append(self.swap([take["row"] for take in router_takes], sender))
        rows = []
        for t in (e for e in tx if e["event"] == "Transfer"):
            rows.extend(self.broker_transfer(t, book_logs))
        broker_home = [c for c, b in self.brokers.items() if b.pop("homeSetInThisTx", False)]
        for clone in broker_home:  # ALGORITHMS.md 11.2: a home market set in this transaction values what came before
            for (c, token), total in self.totals.items():
                if c == clone:
                    total["depositedValue"] = self.value(clone, token, total["deposited"])
                    total["withdrawnValue"] = self.value(clone, token, total["withdrawn"])
        for row in rows:
            clone, token = row["clone"], row["tokenId"]
            has_home = self.brokers[clone]["homeMarketId"] is not None
            total = self.totals.get((clone, token))
            if total is None:
                zero = self.value(clone, token, 0) if has_home else None
                total = {"clone": clone, "tokenId": token, "deposited": 0, "withdrawn": 0,
                         "depositedValue": zero, "withdrawnValue": zero}
                self.totals[(clone, token)] = total
            side = "withdrawn" if row["direction"] else "deposited"
            total[side] += row["amount"]
            if has_home:
                row["valueQuote"] = self.value(clone, token, row["amount"])
                if total[side + "Value"] is not None and row["valueQuote"] is not None:
                    total[side + "Value"] += row["valueQuote"]
                elif row["valueQuote"] is None:
                    total[side + "Value"] = None
            self.rows["broker_transfers"].append(row)
        self.tx = []
        self.replaced = {}
        self.unbound = []
        self.modified_open = {}
        self.cancelled_open = {}

    def value(self, clone, token, amount):
        market = self.brokers[clone]["homeMarketId"]
        m = self.markets[market]
        if token == m["quoteId"]:
            return amount
        if token == m["baseId"]:
            mid = self.mid(market)
            return floor(amount * (mid if mid is not None else price(self.brokers[clone]["homeTick"])))
        return None

    def router_flows(self, take, row):
        """EVENTS.md 7.3: in_from, out_to, flows_known of a router take."""
        tx = self.tx
        previous = [e for e in tx if e["book"] and e["log"] < take["log"]]
        start = previous[-1]["log"] if previous else -1
        # a Transfer of value 0 is no book call's and is in no window (7.3)
        window = [e for e in tx if e["event"] == "Transfer" and e["value"] > 0 and start < e["log"] < take["log"]]
        m = self.markets[row["marketId"]]
        token_in, token_out = (m["quoteId"], m["baseId"]) if row["isBuy"] else (m["baseId"], m["quoteId"])
        paid = row["quote"] + row["fee"] if row["isBuy"] else row["base"]
        got = row["base"] if row["isBuy"] else row["quote"] - row["fee"]
        matched = []
        out_to = in_from = None
        last = window[-1] if window else None
        if last and last["from"] == "book" and last["token"] == token_out and last["value"] == got:
            out_to = last["to"]
            matched.append(last)
        rest = [e for e in window if e not in matched]
        t = rest[-1] if rest else None
        if t and t["to"] == "book" and t["token"] == token_in and t["value"] == paid:
            in_from = t["from"]
            matched.append(t)
        # a Take or Placed of a caller other than the router may be a multicall TAKE op's, its Transfers after it (7.3)
        settles_after = previous and (previous[-1]["event"] in POST_SETTLE or (
            previous[-1]["event"] in ("Take", "Placed") and previous[-1]["caller"] != "router"))
        if settles_after:
            known = len(matched) == 2 and window[-2:] == [t, last]
        else:
            known = len(matched) == len(window)
        row["flowsKnown"] = known
        row["inFrom"], row["outTo"] = (in_from, out_to) if known else (None, None)

    def swap(self, takes, sender):
        """The one swap of a transaction's router takes, whose router logs no event for a trade (EVENTS.md 7.3, "Without
        one"): its row at its last take (SCHEMA.md 4.10), its two sides by its takes (ALGORITHMS.md 10.1), the tokens by
        their addresses, here their names."""
        known = all(t["flowsKnown"] for t in takes)
        m = lambda t: self.markets[t["marketId"]]
        token_in = lambda t: TOKEN_NAMES[m(t)["quoteId"] if t["isBuy"] else m(t)["baseId"]]
        token_out = lambda t: TOKEN_NAMES[m(t)["baseId"] if t["isBuy"] else m(t)["quoteId"]]
        paid = lambda t: t["quote"] + t["fee"] if t["isBuy"] else t["base"]
        got = lambda t: t["base"] if t["isBuy"] else t["quote"] - t["fee"]
        pay = [t for t in takes if t["inFrom"] is not None]
        rec = [t for t in takes if t["outTo"] is not None]
        last = takes[-1]
        row = {"block": last["block"], "logIndex": last["logIndex"], "subIndex": last["fillCount"], "time": last["time"],
               "sender": sender, "owner": self.attr(sender), "flowsKnown": known, "channel": 0, "executor": None,
               "fillsLength": None, "fills": None, "kept": None, "markets": sorted({t["marketId"] for t in takes})}
        if known and pay and len({(token_in(t), t["inFrom"]) for t in pay}) == 1:
            payer = pay[0]["inFrom"]
            row.update({"tokenIn": token_in(pay[0]), "amountIn": str(sum(map(paid, pay))),
                        "payer": None if payer == "router" else payer, "nativeIn": payer == "router"})
        else:
            row.update({"tokenIn": None, "amountIn": None, "payer": None, "nativeIn": None})
        if known and rec and len({(token_out(t), t["outTo"]) for t in rec}) == 1:
            to = rec[0]["outTo"]
            row.update({"tokenOut": token_out(rec[0]), "amountOut": str(sum(map(got, rec))),
                        "recipient": None if to == "router" else to, "nativeOut": to == "router"})
        else:
            row.update({"tokenOut": None, "amountOut": None, "recipient": None, "nativeOut": None})
        for t in takes:
            t["swapLogIndex"] = row["logIndex"]
        return row

    def broker_transfer(self, t, book_logs):
        """EVENTS.md 7.4: the broker_transfers rows of one fetched Transfer."""
        if t["value"] == 0:
            return []  # no book call's (7.3)
        into = t["to"] == "book"
        counterparty = t["from"] if into else t["to"]
        before = [e for e in book_logs if e["log"] < t["log"]]
        after = [e for e in book_logs if e["log"] > t["log"]]
        b = before[-1] if before else None
        a = after[0] if after else None
        transfers = [e for e in self.tx if e["event"] == "Transfer" and e["value"] > 0]

        def movable(e):
            # a registered clone's call moves money only with its owner (A8)
            owner_only = e["caller"] not in self.brokers or self.brokers[e["caller"]]["owner"] == counterparty
            return owner_only and self.can_move(e, t, into)

        def another_pull(lo, hi, router):
            """One pull per token (A11): another Transfer into the book of T's token, above 0, from T's from (or the
            router itself, for the router) between log indices lo and hi."""
            froms = {t["from"], "router"} if router else {t["from"]}
            return any(e["to"] == "book" and e["token"] == t["token"] and e["from"] in froms
                       and lo < e["log"] < hi and e is not t for e in transfers)

        candidates = []
        # b: post-settle, or a Take or Placed not the router's, whose multicall TAKE op settles after it (7.4, 7.3)
        if b and (b["event"] in POST_SETTLE or (b["event"] in ("Take", "Placed") and b["caller"] != "router")) \
                and movable(b) and not (into and b["caller"] in self.brokers and another_pull(b["log"], t["log"], False)):
            candidates.append(b)
        if a and a["event"] in PRE_SETTLE and movable(a):
            last_before_a = [e for e in transfers if e["log"] < a["log"]][-1:] == [t]
            if last_before_a and self.exactly(a, t):
                candidates = [a]
            elif not (into and (a["caller"] in self.brokers or a["caller"] == "router")
                      and another_pull(t["log"], a["log"], a["caller"] == "router")):
                candidates.append(a)
        rows = []
        callers = {c["caller"] for c in candidates}
        for clone, broker in self.brokers.items():
            if broker["owner"] == counterparty and clone in callers:
                rows.append({"block": self.block, "logIndex": t["log"], "time": time_of(self.block),
                             "clone": clone, "owner": counterparty, "tokenId": t["token"],
                             "direction": 0 if into else 1, "amount": t["value"],
                             "attributed": callers == {clone}, "valueQuote": None})
        return rows

    def can_move(self, e, t, into):
        m = self.markets.get(e.get("market"))
        pair = {m["baseId"], m["quoteId"]} if m else set()
        if e["event"] == "Placed":
            return into and t["token"] in pair
        if e["event"] == "Take":
            row = e["row"]
            token_in, token_out = ((m["quoteId"], m["baseId"]) if row["isBuy"] else (m["baseId"], m["quoteId"]))
            got = row["base"] if row["isBuy"] else row["quote"] - row["fee"]
            return t["token"] == token_in if into else (t["token"] == token_out and t["value"] == got)
        if e["event"] == "Deposit":
            return into and (t["token"], t["from"], t["value"]) == (e["token"], e["caller"], e["amount"])
        if e["event"] == "Withdraw":
            return not into and (t["token"], t["to"], t["value"]) == (e["token"], e["to"], e["amount"])
        if e["event"] in ("Claimed", "Cancelled"):
            return not into and t["token"] in pair
        if e["event"] in ("Modified", "BatchUpdated"):
            return t["token"] in pair
        if e["event"] == "Ops":
            return True
        return False

    @staticmethod
    def exactly(a, t):
        if a["event"] in ("Deposit", "Withdraw"):
            return True  # can_move already required the same token, address and amount
        if a["event"] == "Take":
            return t["from"] == "book"
        return False


# ---------------------------------------------------------------------------------------------------- scenario A


def amount(path):
    value = STEPS
    for part in path.split("."):
        value = value[int(part)] if part.isdigit() else value[part]
    return int(value)


def book_log(state, log, event, **fields):
    entry = {"log": log, "event": event, "book": True, **fields}
    state.tx.append(entry)
    return entry


def transfer(state, log, token, sender, to, value):
    state.tx.append({"log": log, "event": "Transfer", "book": False, "token": TOKEN_IDS[token], "from": sender,
                     "to": to, "value": value})


def periphery(state, log, event):
    state.tx.append({"log": log, "event": event, "book": False})


def prologue(s):
    """The deployment's fetched logs, params.json's `prologue` one call a block: the book's constructor logs its fee
    recipient and its global floor (EVENTS.md 4.16), the owner sets the global share, the listings register the tokens,
    and a deposit is the token's Transfer, then Deposit (a pre-settle log, EVENTS.md 7.3). Every other call (a contract
    or token deployed, a mint, an allowance) logs nothing a filter of EVENTS.md 2 matches."""
    book = PARAMS["book"]
    for block, call in enumerate(PROLOGUE, start=1):
        kind, who = call["call"], call["from"]
        if kind == "deployBook":
            s.begin_block(block, [])
            s.settings["feeRecipient"] = book["feeRecipient"]
            s.settings["globalFeeFloorPpm"] = book["globalFeeFloorPpm"]
        elif kind == "setGlobalMakerShare":
            s.begin_block(block, [])
            s.settings["globalMakerBps"] = book["globalMakerBps"]
        elif kind == "listMarket":
            s.begin_block(block, [])
            m = PARAMS["prologueMarkets"][call["market"]]
            s.market_listed(0, m["base"], m["quote"], m["feePpm"], m["sigFigs"], int(m["minQuote"]))
        elif kind == "deposit":
            s.begin_block(block, [])
            value = int(call["amount"])
            transfer(s, 0, call["token"], who, "book", value)
            book_log(s, 1, "Deposit", caller=who, token=TOKEN_IDS[call["token"]], amount=value)
            s.touch(who, TOKEN_IDS[call["token"]])
            s.epilogue(who, "router")


def batch_orders(step):
    """A batch call's orders from params.json: idx -> (is_bid, tick, amount)."""
    return {i: (o["isBid"], int(o["tick"]), int(o["amount"])) for i, o in enumerate(STEPS[step]["orders"])}


def scenario_a(s, until=None):
    """ACCEPTANCE.md 2's script, params.json's order (until `until`), each step's logs in the order its table gives
    them."""
    market = M_ID
    pos_a, tick_a, bid_a = amount("A3.pos"), amount("A3.tick"), STEPS["A3"]["isBid"]
    pos_b, tick_b = amount("A15.pos"), amount("A15.tick")
    pos_k, tick_k = amount("A15.askPos"), amount("A15.askTick")
    assert STEPS["A15"]["isBid"]  # pair P: its bid leg at pos_b, its ask leg at pos_k
    policy = STEPS["A14"]["policy"]
    pair = 0  # P: the strategy's first pair (nextPairId from 0)
    order = A_STEPS if until is None else A_STEPS[: A_STEPS.index(until) + 1]
    for label in order:
        block = A_BLOCKS[label]
        if label == "A1":
            s.begin_block(block, [])
            mk = PARAMS["market"]
            book_log(s, 0, "MarketListed")
            listed = s.market_listed(0, "BASE", "QUOTE", mk["feePpm"], mk["sigFigs"], int(mk["minQuote"]))
            assert listed == market
            s.epilogue("D", "router")
        elif label == "A2":
            # BrokerFactory.createWith with one FlipStrategyFactory module (EVENTS.md 2.1): the strategy's
            # Initialized, StrategyCreated, the clone's DelegateAdded (the module's seat), its Initialized,
            # BrokerCreated; the prologue registers the clone, then the strategy, before the first of them
            s.begin_block(block, [])
            s.register_clone("O", "C", 4)
            s.register_strategy("O", "C", "S", 1)
            for log, event in enumerate(("Initialized", "StrategyCreated", "DelegateAdded", "Initialized",
                                         "BrokerCreated")):
                periphery(s, log, event)
            # a who's first seat on a clone is generation 1 (EVENTS.md 5.4); no MarketPermission or DelegateInflowSet
            # follows, so its maps stay empty
            s.delegates[("C", "S")] = {"clone": "C", "who": "S", "generation": 1, "expiry": FAR,
                                       "actions": amount("A2.actions"), "allMarkets": STEPS["A2"]["allMarkets"],
                                       "retired": False, "marketPermissions": {}, "inflow": {}}
            s.epilogue("O", "router")
        elif label in ("A3", "A8"):
            tick = tick_a if label == "A3" else amount("A8.tick")
            size = amount(f"{label}.amount")
            [ref] = s.begin_block(block, [(market, STEPS[label]["isBid"], stored(size))])
            book_log(s, 0, "Placed", market=market, caller="W1")
            s.placed(0, market, "W1", pos_a, STEPS[label]["isBid"], tick, size, ref)
            s.epilogue("W1", "router")
        elif label in ("A4", "A6"):
            s.begin_block(block, [])
            row = s.take(0, market, "W2", not bid_a, [("pool", pos_a, amount(f"{label}.amount"))], "W2")
            book_log(s, 0, "Take", market=market, caller="W2", row=row)
            s.epilogue("W2", "router")
        elif label == "A5":
            s.begin_block(block, [])
            key = s.claimed(0, market, pos_a)
            book_log(s, 0, "Claimed", market=market, caller="W1", key=key)
            s.epilogue("W1", "router")
        elif label == "A7":
            s.begin_block(block, [])
            key = s.claimed(0, market, pos_a)
            book_log(s, 0, "Claimed", market=market, caller="W1", key=key)
            book_log(s, 1, "Cancelled", market=market, caller="W1", key=key)
            s.cancelled(1, market, pos_a)
            s.epilogue("W1", "router")
        elif label == "A9":
            s.begin_block(block, [])
            book_log(s, 0, "Modified", market=market, caller="W1")
            s.modified(0, market, pos_a, amount("A9.tick"), amount("A9.amount"))
            s.epilogue("W1", "router")
        elif label == "A10":
            # depositToBook: the book's multicall DEPOSIT (Ops, post-settle), then the clone moves O's QUOTE in
            s.begin_block(block, [])
            book_log(s, 0, "Ops", market=None, caller="C")
            s.touch("C", TOKEN_IDS["QUOTE"])
            s.credit("C", TOKEN_IDS["QUOTE"], amount("A10.amount"))
            transfer(s, 1, "QUOTE", "O", "book", amount("A10.amount"))
            s.epilogue("O", "router")
        elif label in ("A11", "A18"):
            s.begin_block(block, [])
            orders = batch_orders(label)
            book_log(s, 0, "BatchUpdated", market=market, caller="C")
            s.batch_updated(0, market, "C", amount(f"{label}.slot"), 0, sorted(orders), orders)
            s.epilogue("O", "router")
        elif label == "A12":
            s.begin_block(block, [])
            index = amount("A12.index")
            is_bid = STEPS["A11"]["orders"][index]["isBid"]
            record = ("batch", "C", amount("A11.slot"), index, amount("A12.amount"))
            row = s.take(0, market, "W2", not is_bid, [record], "W2")
            book_log(s, 0, "Take", market=market, caller="W2", row=row)
            s.epilogue("W2", "router")
        elif label == "A13":
            s.begin_block(block, [])
            index = amount("A13.index")
            order13 = {index: (STEPS["A13"]["isBid"], amount("A13.tick"), amount("A13.amount"))}
            book_log(s, 0, "BatchUpdated", market=market, caller="C")
            s.batch_updated(0, market, "C", amount("A11.slot"), 2, [index], order13)
            s.epilogue("O", "router")
        elif label == "A14":
            s.begin_block(block, [])
            periphery(s, 0, "PolicySet")
            s.strategies["S"]["policy"] = {"enabled": policy["enabled"],
                                           "minEligibleFilled": int(policy["minEligibleFilled"])}
            s.epilogue("O", "router")
        elif label == "A15a":
            # hostPairs: each funded leg's Placed (the clone the maker), then PairSet, which binds them (5.6)
            bid_size, ask_size = stored(amount("A15.amount")), stored(amount("A15.askAmount"))
            refs = s.begin_block(block, [(market, True, bid_size), (market, False, ask_size)])
            book_log(s, 0, "Placed", market=market, caller="C")
            s.placed(0, market, "C", pos_b, True, tick_b, bid_size, refs[0])
            book_log(s, 1, "Placed", market=market, caller="C")
            s.placed(1, market, "C", pos_k, False, tick_k, ask_size, refs[1])
            periphery(s, 2, "PairSet")
            s.pair_set(2, "S", pair, market, 1, pos_b, pos_k, tick_b, tick_k)
            s.epilogue("O", "router")
        elif label == "A15b":
            s.begin_block(block, [])
            row = s.take(0, market, "W2", False, [("pool", pos_b, stored(amount("A15.amount")))], "W2")
            book_log(s, 0, "Take", market=market, caller="W2", row=row)
            s.epilogue("W2", "router")
        elif label == "A16":
            # the router's FLIPS hop: P's flip claims its bid leg's fills and grows its ask leg (resting) by all of
            # their base, a modify (BROKER_HOSTING "The book account alone"), then Flipped; then W2's take of all of
            # that leg: W2's input in, the output out, the Take (7.3)
            caller = STEPS["A16"]["caller"]
            s.begin_block(block, [])
            fills = s.live_pool((market, 1, pos_b))["unclaimed"]
            grown = stored(s.live_pool((market, 1, pos_k))["open"] + fills)
            key = s.claimed(0, market, pos_b)
            book_log(s, 0, "Claimed", market=market, caller="C", key=key)
            book_log(s, 1, "Modified", market=market, caller="C")
            s.modified(1, market, pos_k, tick_k, grown)
            periphery(s, 2, "Flipped")
            s.flipped(2, "S", caller, pair, market, 1, 1, pos_k, False, tick_k, grown)
            row = s.take(5, market, caller, True, [("pool", pos_k, grown)], caller)
            transfer(s, 3, "QUOTE", "W2", "book", row["quote"] + row["fee"])
            transfer(s, 4, "BASE", "book", "W2", row["base"])
            book_log(s, 5, "Take", market=market, caller=caller, row=row)
            s.tx.sort(key=lambda e: e["log"])
            s.epilogue("W2", caller)
        elif label == "A21":
            # W1's flip of P: the ask leg's fills (A16) claimed, their proceeds without the maker part sized into the
            # bid leg, empty since A16's claim: the largest bid they escrow at its tick, stored (BROKER_HOSTING), placed
            fills = s.live_pool((market, 1, pos_k))["unclaimed"]
            bid = stored(floor(Fraction(quote_down(fills, tick_k)) / price(tick_b)))
            [ref] = s.begin_block(block, [(market, True, bid)])
            key = s.claimed(0, market, pos_k)
            book_log(s, 0, "Claimed", market=market, caller="C", key=key)
            book_log(s, 1, "Placed", market=market, caller="C")
            s.placed(1, market, "C", pos_b, True, tick_b, bid, ref)
            periphery(s, 2, "Flipped")
            s.flipped(2, "S", "W1", pair, market, 1, 1, pos_b, True, tick_b, bid)
            s.epilogue("W1", "router")
        elif label == "A22a":
            s.begin_block(block, [])
            book_log(s, 0, "MarketConfigSet", market=market, caller=DEPLOYER)
            assert s.market_config_set(0, market, amount("A22.feePpm")) == 2
            s.epilogue(DEPLOYER, "router")
        elif label == "A22b":
            s.begin_block(block, [])
            row = s.take(0, market, "W2", False, [("pool", pos_b, amount("A22.sell"))], "W2", version=1)
            book_log(s, 0, "Take", market=market, caller="W2", row=row)
            s.epilogue("W2", "router")
        elif label == "A22c":
            # W1's flip of P named by version 1's tag moves it (BROKER_HOSTING "The pair's version, and its move"): the
            # bid leg's fills claimed and the leg cancelled in version 1 (the ask leg is empty there), then the ask
            # rested in version 2 with the bid's fills (grown: Flipped), the bid with what its open escrowed (not
            # grown), then PairSet in version 2
            bid_leg = s.live_pool((market, 1, pos_b))
            fills, bid_open = bid_leg["unclaimed"], bid_leg["open"]
            ask = stored(fills)
            bid = stored(floor(Fraction(quote_down(bid_open, tick_b)) / price(tick_b)))
            assert bid <= bid_open  # not grown: no Flipped for it
            refs = s.begin_block(block, [(market, False, ask), (market, True, bid)])
            key = s.claimed(0, market, pos_b, version=1)
            book_log(s, 0, "Claimed", market=market, caller="C", key=key)
            book_log(s, 1, "Cancelled", market=market, caller="C", key=key)
            s.cancelled(1, market, pos_b, version=1)
            book_log(s, 2, "Placed", market=market, caller="C")
            s.placed(2, market, "C", pos_k, False, tick_k, ask, refs[0])
            periphery(s, 3, "Flipped")
            s.flipped(3, "S", "W1", pair, market, 2, 1, pos_k, False, tick_k, ask)
            book_log(s, 4, "Placed", market=market, caller="C")
            s.placed(4, market, "C", pos_b, True, tick_b, bid, refs[1])
            periphery(s, 5, "PairSet")
            s.pair_set(5, "S", pair, market, 2, pos_b, pos_k, tick_b, tick_k)
            s.epilogue("W1", "router")
        elif label == "A23":
            # cancelPairs of one pair, Internal: each leg's cancel, the bid's first, then PairCancelled (its retirement)
            s.begin_block(block, [])
            for log, pos in ((0, pos_b), (1, pos_k)):
                book_log(s, log, "Cancelled", market=market, caller="C", key=(market, 2, pos))
                s.cancelled(log, market, pos)
            periphery(s, 2, "PairCancelled")
            s.pair_cancelled(2, "S", pair, market, 2, pos_b, pos_k, tick_b, tick_k)
            s.epilogue("O", "router")
        elif label == "A24":
            # W1's uncross: a multicall of two TAKE ops alone over slot 1 in version 1 (index 0's ask, index 3's bid),
            # through its wallet: two Takes, no Ops, then the net (its gain in quote) paid out (EVENTS.md 3.1.3, 3.3)
            s.begin_block(block, [])
            size, slot = amount("A24.amount"), amount("A18.slot")
            buy = s.take(0, market, "W1", True, [("batch", "C", slot, 0, size)], "W1", version=1)
            book_log(s, 0, "Take", market=market, caller="W1", row=buy)
            sell = s.take(1, market, "W1", False, [("batch", "C", slot, 3, size)], "W1", version=1)
            book_log(s, 1, "Take", market=market, caller="W1", row=sell)
            gain = (sell["quote"] - sell["fee"]) - (buy["quote"] + buy["fee"])
            assert buy["base"] == sell["base"] and gain > 0
            transfer(s, 2, "QUOTE", "book", "W1", gain)
            s.epilogue("W1", "router")
        elif label == "A25":
            # W2's multicall in its account: a TAKE with REST over a' (version 1), its rest a bid in version 2 (Placed),
            # then the Ops event: the TAKE skipped, the PLACE of an ask in version 2 at op index 1
            a_open = s.live_pool((market, 1, pos_a))["open"]
            filled = min(amount("A25.amount"), a_open)
            rest = stored(amount("A25.amount") - filled)
            place = STEPS["A25"]["place"]
            refs = s.begin_block(block, [(market, True, rest), (market, False, stored(int(place["amount"])))])
            row = s.take(0, market, "W2", True, [("pool", pos_a, filled)], "W2", version=1)
            book_log(s, 0, "Take", market=market, caller="W2", row=row)
            book_log(s, 1, "Placed", market=market, caller="W2")
            s.placed(1, market, "W2", amount("A25.restPos"), True, amount("A25.limitTick"), rest, refs[0])
            book_log(s, 2, "Ops", market=market, caller="W2")
            s.placed(2, market, "W2", int(place["pos"]), False, int(place["tick"]), int(place["amount"]), refs[1],
                     sub=1)
            s.epilogue("W2", "router")
        elif label == "A26":
            # the clone's Stream of one TAKE (AUTO): the buy from W2's ask in version 2, the clone the taker; the
            # account's quote first, the shortfall pulled from O's wallet after the Take (7.4)
            s.begin_block(block, [])
            place = STEPS["A25"]["place"]
            held = s.balances.get(("C", TOKEN_IDS["QUOTE"]), 0)
            row = s.take(0, market, "C", True, [("pool", int(place["pos"]), amount("A26.amount"))], "O")
            book_log(s, 0, "Take", market=market, caller="C", row=row)
            pulled = row["quote"] + row["fee"] - held
            assert pulled > 0
            s.credit("C", TOKEN_IDS["QUOTE"], pulled)
            transfer(s, 1, "QUOTE", "O", "book", pulled)
            s.epilogue("O", "router")
        elif label in ("A27a", "A27b"):
            pos = amount("A27.pos1") if label == "A27a" else amount("A27.pos2")
            size = stored(amount("A27.amount"))
            [ref] = s.begin_block(block, [(market, False, size)])
            book_log(s, 0, "Placed", market=market, caller="W1")
            s.placed(0, market, "W1", pos, False, amount("A27.tick"), size, ref)
            s.epilogue("W1", "router")
        elif label == "A27c":
            s.begin_block(block, [])
            orders = {0: (False, amount("A27.tick"), amount("A27.amount"))}
            book_log(s, 0, "BatchUpdated", market=market, caller="C")
            s.batch_updated(0, market, "C", amount("A27.slot"), 0, [0], orders)
            s.epilogue("O", "router")
        elif label in ("A27d", "A27e", "A27f"):
            s.begin_block(block, [])
            sold = amount("A27.take")
            record = {"A27d": ("pool", amount("A27.pos1"), sold), "A27e": ("pool", amount("A27.pos2"), sold),
                      "A27f": ("batch", "C", amount("A27.slot"), 0, sold)}[label]
            row = s.take(0, market, "W2", True, [record], "W2")
            book_log(s, 0, "Take", market=market, caller="W2", row=row)
            s.epilogue("W2", "router")
        elif label == "A27g":
            # a modify of W1's ask at its tick and open amount, below minQuote after A27d: its fills' Claimed, then
            # Modified, kept (EVENTS.md 4.9)
            s.begin_block(block, [])
            pos = amount("A27.pos1")
            kept = s.live_pool((market, 2, pos))["open"]
            key = s.claimed(0, market, pos)
            book_log(s, 0, "Claimed", market=market, caller="W1", key=key)
            book_log(s, 1, "Modified", market=market, caller="W1")
            s.modified(1, market, pos, amount("A27.tick"), kept)
            s.epilogue("W1", "router")
        elif label == "A27h":
            # the same by a multicall MODIFY: the Ops event, its settle and the kept modify at op index 0 (4.10)
            s.begin_block(block, [])
            pos = amount("A27.pos2")
            kept = s.live_pool((market, 2, pos))["open"]
            book_log(s, 0, "Ops", market=market, caller="W1")
            s.modified(0, market, pos, amount("A27.tick"), kept, sub=0)
            s.epilogue("W1", "router")
        elif label == "A27i":
            # the batch ask modified at its tick and open amount, its fills paid: kept_i (4.12)
            s.begin_block(block, [])
            slot = amount("A27.slot")
            kept = s.batch[(market, 2, "C", slot, 0)][-1]["open"]
            book_log(s, 0, "BatchUpdated", market=market, caller="C")
            s.batch_updated(0, market, "C", slot, 2, [0], {0: (False, amount("A27.tick"), kept)})
            s.epilogue("O", "router")
        elif label == "A17":
            # Broker.withdraw: the book's withdrawTo(token, amount, O): Transfer(book -> O), Withdraw; then the
            # clone's Withdrew
            s.begin_block(block, [])
            token, value = STEPS["A17"]["token"], amount("A17.amount")
            transfer(s, 0, token, "book", "O", value)
            book_log(s, 1, "Withdraw", caller="C", token=TOKEN_IDS[token], to="O", amount=value)
            s.touch("C", TOKEN_IDS[token])
            s.credit("C", TOKEN_IDS[token], -value)
            periphery(s, 2, "Withdrew")
            s.epilogue("O", "router")
        elif label == "A19":
            # one take of the sub-orders params.json names, each filled whole, in index order
            s.begin_block(block, [])
            orders = batch_orders("A18")
            taken = STEPS["A19"]["indices"]
            sides = {orders[i][0] for i in taken}
            assert len(sides) == 1  # one take: every sub-order it names on one side
            remaining, records = amount("A19.amount"), []
            for i in sorted(taken):  # each filled up to its open, in index order, until the amount is spent
                x = min(remaining, stored(orders[i][2]))
                records.append(("batch", "C", amount("A18.slot"), i, x))
                remaining -= x
            assert remaining == 0
            row = s.take(0, market, "W2", not sides.pop(), records, "W2")
            book_log(s, 0, "Take", market=market, caller="W2", row=row)
            s.epilogue("W2", "router")
        elif label == "A20":
            s.begin_block(block, [])
            book_log(s, 0, "BatchUpdated", market=market, caller="C")
            s.batch_updated(0, market, "C", amount("A18.slot"), 4, sorted(STEPS["A20"]["indices"]), {})
            s.epilogue("O", "router")
        else:
            raise NotImplementedError(label)


# ---------------------------------------------------------------------------------------------------- outputs


def pool_row(r):
    return {
        "marketId": r["marketId"], "version": r["version"], "pos": r["pos"], "incarnation": r["incarnation"],
        "maker": r["maker"], "owner": r["owner"], "isBid": r["isBid"], "tick": r["tick"], "q": r["q"],
        "placedTick": r["placedTick"], "placedAmount": str(r["placedAmount"]), "open": str(r["open"]),
        "unclaimed": str(r["unclaimed"]), "filledTotal": str(r["filledTotal"]),
        "claimedTotal": str(r["claimedTotal"]), "proceedsBaseTotal": str(r["proceedsBaseTotal"]),
        "proceedsQuoteTotal": str(r["proceedsQuoteTotal"]), "refundedBaseTotal": str(r["refundedBaseTotal"]),
        "refundedQuoteTotal": str(r["refundedQuoteTotal"]), "makerPartTotal": str(r["makerPartTotal"]),
        "status": r["status"], "modifications": r["modifications"],
        "queue": list(r["queue"]) if r["queue"] else None, "crossing": r["crossing"],
        "svt": None if r["svt"] is None else {"bestTick": r["svt"]["bestTick"],
                                               "walkBase": str(r["svt"]["walkBase"]),
                                               "walkQuoteNum": str(r["svt"]["walkQuoteNum"]),
                                               "walkQuoteExp": r["svt"]["walkQuoteExp"]},
        "created": r["created"], "closed": r["closed"], "lastFill": r["lastFill"]}


def batch_row(r):
    row = {k: v for k, v in pool_row({**r, "pos": None, "svt": None}).items() if k not in ("pos", "svt")}
    row["maker"], row["slot"], row["idx"] = r["maker"], r["slot"], r["idx"]
    if r["status"] in (3, 4):
        row["queue"] = None
    return row


def amounts_as_strings(row, keys):
    return {k: (str(v) if k in keys and v is not None else v) for k, v in row.items()}


AMOUNT_KEYS = {"base", "quote", "fee", "openAfter", "unclaimedAfter", "openBefore", "filledPaid", "proceeds",
               "makerPart", "refund", "escrow", "giveBack", "amount", "valueQuote", "restAmount", "deposited",
               "withdrawn", "depositedValue", "withdrawnValue", "minQuote", "listingFeePaid", "listingFee",
               "nativeFees"}


# A field no formula gives (a list cursor, a transaction hash): the test checks that it is present and well formed
# (API.md 1.2, 1.6), not its value.
FORM_CURSOR = {"compare": "presence and form", "form": "cursor"}
FORM_HASH = {"compare": "presence and form", "form": "hash"}
# API.md 6.3: a Take in a History row carries its first fills, as many as 5.1's default.
TAKE_FILLS = 10


def fill_rebate(version, base, tick):
    """ALGORITHMS.md 6, "Per fill": the settle's formula over the fill alone, floor(feeDown(f, t, feePpm) x makerBps
    / 10^4), f its base."""
    return fee_down(base, tick, version["feePpm"]) * version["makerBps"] // 10**4


def api_fill(s, f, take):
    """API.md 3.3."""
    version = s.versions[(f["marketId"], f["version"])]
    base = f["units"] * 10 ** f["q"]
    quote = quote_down(base, f["tick"])
    return {"cursor": FORM_CURSOR, "block": f["block"], "logIndex": f["logIndex"], "subIndex": f["subIndex"],
            "time": f["time"], "tx": FORM_HASH, "marketId": f["marketId"], "version": f["version"],
            "kind": "pool" if f["kind"] == 0 else "batch", "pos": f.get("pos"), "slot": f.get("slot"),
            "index": f.get("idx"), "incarnation": f["incarnation"], "maker": f["maker"], "owner": f["owner"],
            "side": "bid" if f["isBid"] else "ask", "tick": f["tick"], "q": f["q"], "units": f["units"],
            "base": str(base), "quote": str(quote), "openAfter": str(f["openAfter"]),
            "unclaimedAfter": str(f["unclaimedAfter"]), "taker": take["taker"], "takerOwner": take["owner"],
            "selfTrade": f["selfTrade"],
            "rebate": str(fill_rebate(version, base, f["tick"])),
            "pair": order_pair(s, f)}


def order_pair(s, row):
    """API.md 3.1 `pair`: the pair a row's order is of (EVENTS.md 5.6, "An order's pair"); null for an order of none
    and for a batch sub-order."""
    if "pos" not in row or row["pos"] is None:
        return None
    return s.order_pairs.get((row["marketId"], row["version"], row["pos"], row["incarnation"]))


def api_flip(s, f):
    """API.md 3.5."""
    st = s.strategies[f["strategy"]]
    return {"cursor": FORM_CURSOR, "block": f["block"], "logIndex": f["logIndex"], "time": f["time"], "tx": FORM_HASH,
            "pair": {"strategy": f["strategy"], "clone": st["broker"], "pairId": f["pairId"]}, "owner": st["owner"],
            "caller": f["caller"], "marketId": f["marketId"], "version": f["version"],
            "fromVersion": f["fromVersion"], "pos": f["legPos"], "incarnation": f["legIncarnation"],
            "side": "bid" if f["legIsBid"] else "ask", "tick": f["legTick"], "grownBy": str(f["grownBy"]),
            "legAmount": str(f["legAmount"]), "roundTrip": f["roundTrip"], "paid": s.flip_paid[(f["block"], f["logIndex"])]}


def feed(s):
    """API.md 5.2: the global fill feed with `flips=true`, oldest first (1.6, list 10): each row's full key and kind,
    and the rows of each kind."""
    takes = {(t["block"], t["logIndex"]): t for t in s.rows["takes"]}
    rows = [([f["block"], f["logIndex"], f["subIndex"]], "fill", api_fill(s, f, takes[(f["block"], f["logIndex"])]))
            for f in s.rows["fills"]]
    rows += [([f["block"], f["logIndex"], 0], "flip", api_flip(s, f)) for f in s.rows["flips"]]
    rows.sort(key=lambda row: row[0])
    return {"about": "API.md 5.2 with flips=true from the book's start, 1.6 list 10: each row's full key and kind in the "
                     "list's order, and the rows of each kind (3.3, 3.5)",
            "keys": [[*key, kind] for key, kind, _ in rows],
            "fills": [row for _, kind, row in rows if kind == "fill"],
            "flips": [row for _, kind, row in rows if kind == "flip"]}


def api_take(s, t, router="router"):
    """API.md 3.4."""
    fills = [f for f in s.rows["fills"] if (f["block"], f["logIndex"]) == (t["block"], t["logIndex"])]
    return {"cursor": FORM_CURSOR, "block": t["block"],
            "logIndex": t["logIndex"], "time": t["time"], "tx": FORM_HASH, "marketId": t["marketId"],
            "version": t["version"], "taker": t["taker"], "owner": t["owner"], "viaRouter": t["taker"] == router,
            "side": "buy" if t["isBuy"] else "sell", "base": str(t["base"]), "quote": str(t["quote"]),
            "fee": str(t["fee"]), "fillCount": t["fillCount"], "firstTick": t["firstTick"],
            "lastTick": t["lastTick"], "inFrom": t["inFrom"], "outTo": t["outTo"], "flowsKnown": t["flowsKnown"],
            "fills": [api_fill(s, f, t) for f in fills[:TAKE_FILLS]]}


HISTORY_FIELDS = ["kind", "cursor", "block", "logIndex", "subIndex", "seq", "time", "tx", "marketId", "version",
                  "order", "side", "tick", "base", "quote", "fee", "rebate", "orders", "take", "swap", "pair", "flip",
                  "legs"]


# API.md 6.3: the History kind of each flip_pair_events kind (EVENTS.md 5.6)
PAIR_KINDS = ("pair_hosted", "pair_updated", "pair_moved", "pair_cancelled")


def history(s, owner):
    """ALGORITHMS.md 10 and API.md 6.3: the owner's History rows, newest first by their full key, each with every
    field of API.md 6.3 (null where it does not apply, API.md 1.2)."""
    rows = []
    for f in s.rows["fills"]:
        if f["owner"] != owner:
            continue
        version = s.versions[(f["marketId"], f["version"])]
        base = f["units"] * 10 ** f["q"]
        quote = quote_down(base, f["tick"])
        rows.append({"key": [f["block"], f["logIndex"], f["subIndex"], 0, 0], "kind": "fill",
                     "marketId": f["marketId"], "version": f["version"],
                     "order": order_ref(f), "side": "bid" if f["isBid"] else "ask", "tick": f["tick"],
                     "base": str(base), "quote": str(quote),
                     "rebate": str(fill_rebate(version, base, f["tick"])), "pair": order_pair(s, f)})
    for e in s.rows["order_events"]:
        if e["owner"] != owner or e["kind"] not in (0, 1, 2):
            continue
        bid = e["isBidBefore"]
        if e["kind"] == 0 or e["filledPaid"] > 0:
            rows.append({"key": [e["block"], e["logIndex"], e["subIndex"], e["seq"], 0], "kind": "claim",
                         "marketId": e["marketId"], "version": e["version"], "order": order_ref(e),
                         "side": "bid" if bid else "ask", "tick": e["tickBefore"],
                         "base": str(e["proceeds"]) if bid else None, "quote": None if bid else str(e["proceeds"]),
                         "rebate": str(e["makerPart"]), "pair": order_pair(s, e)})
        if e["kind"] == 1:
            rows.append({"key": [e["block"], e["logIndex"], e["subIndex"], e["seq"], 1], "kind": "cancel",
                         "marketId": e["marketId"], "version": e["version"], "order": order_ref(e),
                         "side": "bid" if bid else "ask", "tick": e["tickBefore"],
                         "base": None if bid else str(e["refund"]), "quote": str(e["refund"]) if bid else None,
                         "pair": order_pair(s, e)})
    for t in s.rows["takes"]:
        if t["owner"] != owner:
            continue
        if t["taker"] != "router":
            rows.append({"key": [t["block"], t["logIndex"], t["fillCount"], 0, 0], "kind": "market",
                         "marketId": t["marketId"], "version": t["version"], "side": "buy" if t["isBuy"] else "sell",
                         "base": str(t["base"]), "quote": str(t["quote"]), "fee": str(t["fee"]),
                         "take": api_take(s, t)})
    for w in s.rows["swaps"]:
        if w["owner"] == owner:
            rows.append({"key": [w["block"], w["logIndex"], w["subIndex"], 0, 0], "kind": "swap", "swap": api_swap(s, w)})
    for f in s.rows["flips"]:  # a flip of one of the owner's strategies: the leg grown, alone at its log
        st = s.strategies[f["strategy"]]
        if st["owner"] != owner:
            continue
        rows.append({"key": [f["block"], f["logIndex"], 0, 0, 0], "kind": "flip", "marketId": f["marketId"],
                     "version": f["version"],
                     "order": {"kind": "pool", "pos": f["legPos"], "slot": None, "index": None,
                               "incarnation": f["legIncarnation"]},
                     "side": "bid" if f["legIsBid"] else "ask", "tick": f["legTick"],
                     "pair": {"strategy": f["strategy"], "clone": st["broker"], "pairId": f["pairId"]},
                     "flip": {"caller": f["caller"], "fromVersion": f["fromVersion"], "grownBy": str(f["grownBy"]),
                              "legAmount": str(f["legAmount"]), "roundTrip": f["roundTrip"]}})
    for b in s.rows["batch_updates"]:  # a batch call of the owner that settled fills, alone at its log
        if b["owner"] != owner:
            continue
        subs = [e for e in s.rows["order_events"]
                if (e["block"], e["logIndex"]) == (b["block"], b["logIndex"]) and e["kind"] >= 10]
        settled = [e for e in subs if e["filledPaid"] > 0]
        if not settled:
            continue
        rows.append({"key": [b["block"], b["logIndex"], 0, 0, 0], "kind": "batch_settle", "marketId": b["marketId"],
                     "version": b["version"],
                     "order": {"kind": "batch", "pos": None, "slot": b["slot"], "index": None, "incarnation": None},
                     "base": str(sum(e["proceeds"] for e in subs if e["isBidBefore"] is True)),
                     "quote": str(sum(e["proceeds"] for e in subs if e["isBidBefore"] is False)),
                     "fee": str(b["fee"]), "rebate": str(b["makerPart"]), "orders": len(settled)})
    for e in s.rows["flip_pair_events"]:  # a PairSet or PairCancelled of the owner's pair, alone at its log
        if e["owner"] != owner:
            continue
        rows.append({"key": [e["block"], e["logIndex"], 0, 0, 0], "kind": PAIR_KINDS[e["kind"]],
                     "marketId": e["marketId"], "version": e["version"],
                     "pair": {"strategy": e["strategy"], "clone": e["clone"], "pairId": e["pairId"]},
                     "legs": {"bidPos": e["bidPos"], "askPos": e["askPos"], "bidTick": e["bidTick"],
                              "askTick": e["askTick"], "bidAmount": str(e["bidAmount"]),
                              "askAmount": str(e["askAmount"])}})
    out = []
    for row in sorted(rows, key=lambda r: r["key"], reverse=True):
        api = {field: row.get(field) for field in HISTORY_FIELDS}
        block, log, sub, seq, _ = row["key"]
        api.update({"cursor": FORM_CURSOR, "block": block, "logIndex": log, "subIndex": sub, "seq": seq,
                    "time": time_of(block), "tx": FORM_HASH})
        out.append({"fullKey": row["key"], "row": api})
    return out


def order_ref(e):
    """API.md 6.3's `order`: every field, null where it does not apply."""
    pool = "pos" in e
    return {"kind": "pool" if pool else "batch", "pos": e["pos"] if pool else None,
            "slot": None if pool else e["slot"], "index": None if pool else e["idx"],
            "incarnation": e["incarnation"]}


def api_swap(s, w):
    """API.md 6.3's `swap` of a swaps row (no account_mismatches rows in these scenarios, and no executor)."""
    fields = ("sender", "flowsKnown", "tokenIn", "amountIn", "payer", "nativeIn", "tokenOut", "amountOut", "recipient",
              "nativeOut", "kept", "channel", "executor")
    takes = [t for t in s.rows["takes"] if (t["block"], t["swapLogIndex"]) == (w["block"], w["logIndex"])]
    return {**{field: w[field] for field in fields}, "takes": [api_take(s, t) for t in takes]}


def pair_columns(s, row):
    """SCHEMA.md 3.5: the pair the order was placed for (EVENTS.md 5.6, "An order's pair"), null for none."""
    pair = s.order_pairs.get((row["marketId"], row["version"], row["pos"], row["incarnation"]))
    return {"pairStrategy": pair["strategy"], "pairId": pair["pairId"]} if pair else {"pairStrategy": None, "pairId": None}


def state_tables(s):
    pool = [{**pool_row(r), **pair_columns(s, r)} for key in sorted(s.pool) for r in s.pool[key]]
    batch = [batch_row(r) for key in sorted(s.batch) for r in s.batch[key]]
    return {
        "book_settings": amounts_as_strings(s.settings, AMOUNT_KEYS),
        "tokens": [s.tokens[n] for n in sorted(s.tokens, key=lambda n: s.tokens[n]["tokenId"])],
        "markets": [amounts_as_strings(m, AMOUNT_KEYS) for _, m in sorted(s.markets.items())],
        "market_versions": [v for _, v in sorted(s.versions.items())],
        "warm_ranges": [],
        "pool_orders": pool,
        "batch_slots": [{"marketId": k[0], "version": k[1], "maker": k[2], "slot": k[3],
                         "word": word_hex(s.slot_words(k)[0]), "set": word_hex(s.slot_words(k)[1]), "updateCount": n}
                        for k, n in sorted(s.slots.items())],
        "batch_orders": batch,
        "fee_pots": [{"tokenId": t, "amount": str(a)} for t, a in sorted(s.pots.items()) if a],
        "book_accounts": [{"owner": o, "tokenId": t, "touchedBlock": b}
                          for (o, t), b in sorted(s.accounts.items())],
        "brokers": [{k: v for k, v in b.items()} for _, b in sorted(s.brokers.items())],
        "broker_delegates": [d for _, d in sorted(s.delegates.items())],
        "hosting_totals": [amounts_as_strings(t, AMOUNT_KEYS) for _, t in sorted(s.totals.items())],
        "flip_strategies": [v for _, v in sorted(s.strategies.items())],
        "flip_pairs": [v for _, v in sorted(s.pairs.items())],
        "flip_leg_bindings": [{"strategy": st, "marketId": m, "version": v, "pos": pos, "pairId": pair}
                              for (st, m, v, pos), pair in sorted(s.bindings.items())],
        # the lists the deployment is configured with, one contract each (SCHEMA.md 3.11; roles: 1.3)
        "sources": [{"role": 0, "place": 0, "address": "router", "brokerFactory": None},
                    {"role": 1, "place": 0, "address": "brokerFactory", "brokerFactory": None},
                    {"role": 2, "place": 0, "address": "flipFactory", "brokerFactory": "brokerFactory"}],
        "take_windows": [{"marketId": m, **w} for m, w in sorted(s.windows.items())],
    }


def history_tables(s):
    order = lambda r: (r["block"], r["logIndex"], r.get("subIndex", 0), r.get("seq", 0))
    # a fill's or an event's order is a pool position or a batch slot and index (SCHEMA.md 4.2, 4.3): the other is null
    order_columns = {"fills": ("pos", "slot", "idx"), "order_events": ("pos", "slot", "idx")}
    return {name: [amounts_as_strings({**{c: None for c in order_columns.get(name, ())}, **r}, AMOUNT_KEYS)
                   for r in sorted(rows, key=order)]
            for name, rows in s.rows.items()}


def hosting_counts(s, strategy):
    """ALGORITHMS.md 11.4: a strategy's flips and round trips, its cancelled pairs' (retired) and its live pairs'."""
    st = s.strategies[strategy]
    live = [p for (owner, _), p in s.pairs.items() if owner == strategy]
    return {"flips": st["retiredFlips"] + sum(p["bidFlips"] + p["askFlips"] for p in live),
            "roundTrips": st["retiredRoundTrips"] + sum(min(p["bidFlips"], p["askFlips"]) for p in live)}


# SYNC.md 5.4's outcomes, as olobook_reconcile_total labels them
OUTCOMES = ("ok", "skipped_unread", "mismatch", "skipped_unknown", "skipped_unexpected")


def reconcile_counts(s):
    """SYNC.md 5.4 for a writer live from the prologue's end, one block a batch (the scenarios send a step once the
    writer serves the block before it): each batch reads the pairs it touched (5.1), so a checked pair's touch is ok
    when an earlier batch read it, skipped_unread at its first. The checked accounts are the clone and the router;
    every flow of these scenarios is known and expected, so nothing else is counted. By account label (SYNC.md 9)."""
    accounts = {"clone": "C", "router": "router"}
    counts = {label: dict.fromkeys(OUTCOMES, 0) for label in accounts}
    by_block = {}
    for block, owner, token in s.touches:
        if block > PROLOGUE_LAST and owner in accounts.values():
            by_block.setdefault(block, set()).add((owner, token))
    read = set()
    for block in sorted(by_block):
        for owner, token in sorted(by_block[block]):
            label = next(k for k, v in accounts.items() if v == owner)
            counts[label]["ok" if (owner, token) in read else "skipped_unread"] += 1
        read |= by_block[block]
    return counts


def scenario_c_tail(s, block):
    """ACCEPTANCE.md 4's transactions after S (params.json `scenarioC`), C1 in `block` and C2 in the next: W1 rests an
    ask at its position; W2 takes all of it through the router in one route hop, paid from its wallet (Transfer W2 ->
    book) and delivered to it (Transfer book -> W2), then the Take (7.3)."""
    market = M_ID
    pos, tick, bid, size = amount("C1.pos"), amount("C1.tick"), STEPS["C1"]["isBid"], amount("C1.amount")
    [ref] = s.begin_block(block, [(market, bid, stored(size))])
    book_log(s, 0, "Placed", market=market, caller="W1")
    s.placed(0, market, "W1", pos, bid, tick, size, ref)
    s.epilogue("W1", "router")
    caller = STEPS["C2"]["caller"]
    s.begin_block(block + 1, [])
    row = s.take(2, market, caller, not bid, [("pool", pos, stored(size))], caller)
    pay, get = ("QUOTE", "BASE") if row["isBuy"] else ("BASE", "QUOTE")
    transfer(s, 0, pay, "W2", "book", row["quote"] + row["fee"] if row["isBuy"] else row["base"])
    transfer(s, 1, get, "book", "W2", row["base"] if row["isBuy"] else row["quote"] - row["fee"])
    book_log(s, 2, "Take", market=market, caller=caller, row=row)
    s.tx.sort(key=lambda e: e["log"])
    s.epilogue("W2", caller)


def blocks_of(labels):
    return {label: {"block": A_BLOCKS[label], "time": time_of(A_BLOCKS[label])} for label in labels}


def stored_amount(s, r):
    """ALGORITHMS.md 11.5: what a leg's latest placement, modify or flip stored: its placed amount when it was never
    modified, else the open after its record's newest modify row."""
    if r["modifications"] == 0:
        return r["placedAmount"]
    rows = [e for e in s.rows["order_events"] if e["kind"] == 2 and e.get("pos") == r["pos"]
            and (e["marketId"], e["version"], e["incarnation"]) == (r["marketId"], r["version"], r["incarnation"])]
    return max(rows, key=lambda e: (e["block"], e["logIndex"], e["subIndex"], e["seq"]))["openAfter"]


def live_pairs(s, owner):
    """EVENTS.md 5.6: the live pairs of the owner's strategies by clone, then pair id, each with its legs' records (none
    for an empty leg) and their stored amounts (ALGORITHMS.md 11.5), its flip counts per leg, its round trips and
    those of the last 24 hours (11.4: a replay from the book's start covers every window), its hosting and the time of
    its last update (11.5: its flip_pair_events rows of kinds hosted and updated)."""
    out = []
    for (strategy, pair_id), pair in s.pairs.items():
        st = s.strategies[strategy]
        if st["owner"] != owner:
            continue
        legs = {}
        for is_bid in (True, False):
            r = s.pair_leg(strategy, pair, is_bid)
            legs["bid" if is_bid else "ask"] = None if r is None else {
                "pos": r["pos"], "incarnation": r["incarnation"], "storedAmount": str(stored_amount(s, r))}
        since = time_of(s.block) - 86_400
        trips = sum(1 for f in s.rows["flips"] if (f["strategy"], f["pairId"]) == (strategy, pair_id)
                    and f["roundTrip"] and f["time"] > since)
        out.append({"strategy": strategy, "clone": st["broker"], "pairId": pair_id, "marketId": pair["marketId"],
                    "version": pair["version"], "bidPos": pair["bidPos"], "askPos": pair["askPos"],
                    "bidTick": pair["bidTick"], "askTick": pair["askTick"], **legs,
                    "flips": {"bid": pair["bidFlips"], "ask": pair["askFlips"]},
                    "roundTrips": min(pair["bidFlips"], pair["askFlips"]), "roundTrips24h": trips,
                    **pair_history(s, strategy, pair_id)})
    return sorted(out, key=lambda p: (p["clone"], p["pairId"]))


def pair_history(s, strategy, pair_id):
    """ALGORITHMS.md 11.5: a live pair's hosting, its hosted row's log and its legs' amounts then, and its last update,
    the time of its newest updated row; each none when it has no such row."""
    rows = [e for e in s.rows["flip_pair_events"] if (e["strategy"], e["pairId"]) == (strategy, pair_id)]
    hosted = [e for e in rows if e["kind"] == 0]
    updated = [e for e in rows if e["kind"] == 1]
    newest = lambda es: max(es, key=lambda e: (e["block"], e["logIndex"]))
    h = newest(hosted) if hosted else None
    return {"hosted": None if h is None else {"block": h["block"], "time": h["time"], "tx": FORM_HASH,
                                               "bidAmount": str(h["bidAmount"]), "askAmount": str(h["askAmount"])},
            "updatedTime": newest(updated)["time"] if updated else None}


def unclaimed_parts(s, owner):
    """The owner's live records with fills unpaid, each with its market, the account that holds it (its maker), the
    pool record's key (none for a batch sub-order) and its unclaimed rebate (ALGORITHMS.md 6): a pool record's settle's
    maker part, a batch sub-order's split share of its slot's part (6.1)."""
    out = []
    for key, records in sorted(s.pool.items()):
        r = records[-1]
        if r["status"] not in (0, 1, 2) or r["owner"] != owner or r["unclaimed"] == 0:
            continue
        v = s.versions[key[:2]]
        part = fee_down(r["unclaimed"], r["tick"], v["feePpm"]) * v["makerBps"] // 10_000
        out.append((r, key[0], r["maker"], key, part))
    slots = {}
    for (market, version, maker, slot, i), records in s.batch.items():
        r = records[-1]
        if r["status"] in (0, 1, 2) and r["owner"] == owner and r["unclaimed"] > 0:
            slots.setdefault((market, version, maker, slot), {})[i] = r
    for (market, version, maker, slot), filled in sorted(slots.items()):
        v = s.versions[(market, version)]
        fees = {i: fee_down(r["unclaimed"], r["tick"], v["feePpm"]) for i, r in filled.items()}
        parts = split(sum(fees.values()) * v["makerBps"] // 10_000, fees)
        for i, r in sorted(filled.items()):
            out.append((r, market, maker, None, parts[i]))
    return out


def claimables(s, owner):
    """ALGORITHMS.md 7.1 per account: what claims of each account's live records with fills unpaid would pay now, the
    flip-pending legs (7.3) left out; a pool record's proceeds and its settle's maker part (6), a batch sub-order's
    proceeds and its split share of its slot's part (6, 6.1); by token id, then account (each record's maker)."""
    pending = {(leg["marketId"], leg["version"], leg["pos"]) for strategy in s.strategies
               for leg in s.flip_pending(strategy)}
    out = {}

    def add(account, token, amount):
        if amount:
            by_token = out.setdefault(str(token), {})
            by_token[account] = by_token.get(account, 0) + amount

    for r, market, maker, key, part in unclaimed_parts(s, owner):
        if key in pending:
            continue
        m = s.markets[market]
        add(maker, m["baseId"] if r["isBid"] else m["quoteId"],
            r["unclaimed"] if r["isBid"] else quote_down(r["unclaimed"], r["tick"]))
        add(maker, m["quoteId"], part)
    return {token: {account: str(amount) for account, amount in sorted(accounts.items())}
            for token, accounts in sorted(out.items())}


def lifetime(s, owner, market):
    """API.md 6.4 `lifetime` of one market's scope after the last step (ALGORITHMS.md 6; scenario A's history is
    complete): `paid`, what the owner's records in it were ever paid, Σ makerPartTotal over every incarnation, ended
    ones included; `unclaimed`, what claims of its live records would pay now, Σ their unclaimed rebates, the
    flip-pending legs included."""
    paid = sum(r["makerPartTotal"] for table in (s.pool, s.batch) for records in table.values() for r in records
               if r["owner"] == owner and r["marketId"] == market)
    unclaimed = sum(part for _, m, _, _, part in unclaimed_parts(s, owner) if m == market)
    return {"paid": str(paid), "unclaimed": str(unclaimed)}


def flip_pending_checkpoints():
    """ALGORITHMS.md 7.3 and 7.2 at the end of four steps' blocks: after A15b (P in the current version, its bid leg
    filled, its ask leg resting: a flip claims and amends), after A16 (the flip claimed the bid leg and grew the ask leg
    by a modify, which a take then filled whole: the ask leg is the one flip-pending leg), after A22b (P in version 1 while the market is in version 2:
    a flip moves it) and after A23 (P cancelled: nothing)."""
    out = []
    for step in ("A15b", "A16", "A22b", "A23"):
        s = Reducer()
        prologue(s)
        scenario_a(s, until=step)
        legs = s.flip_pending("S")
        owner = s.attr(s.strategies["S"]["broker"])
        pays = {}
        for leg in legs:
            for token, amount in leg["pays"].items():
                pays[token] = pays.get(token, 0) + amount
        out.append({"after": step, "block": A_BLOCKS[step], "owner": owner, "legs": legs,
                    "balances": {str(token): str(amount) for token, amount in sorted(pays.items())},
                    "pairs": live_pairs(s, owner), "claimable": claimables(s, owner)})
    return out


def floor_decimal(x, places):
    """API.md 1.2: a rational as a decimal string floored to `places` places."""
    n = floor(x * 10**places)
    return f"{n // 10**places}.{n % 10**places:0{places}d}" if places else str(n)


def earning_value(s, fills):
    """ALGORITHMS.md 9.1: Sum(r x O) / Sum(r) over `fills`, the fills the 24-hour rebate sums; r a fill's rebate (6,
    per fill), O the value right before its take of the owner's orders that the take filled, Sum quoteDown(open, tick),
    each order once with what it had open before its first fill of the take (openAfter + units x 10^q), held at
    2^256 - 1. None without a rebate."""
    takes = {}
    for f in fills:
        takes.setdefault((f["block"], f["logIndex"]), []).append(f)
    weighted, total = 0, 0
    for filled in takes.values():
        before = {}
        for f in sorted(filled, key=lambda f: f["subIndex"]):
            order = (f["version"], f["maker"], f.get("pos"), f.get("slot"), f.get("idx"))
            before.setdefault(order, quote_down(f["openAfter"] + f["units"] * 10 ** f["q"], f["tick"]))
        value = min(sum(before.values()), 2**256 - 1)
        for f in filled:
            r = fill_rebate(s.versions[(f["marketId"], f["version"])], f["units"] * 10 ** f["q"], f["tick"])
            weighted += r * value
            total += r
    return Fraction(weighted, total) if total else None


def hourly_checkpoint():
    """ALGORITHMS.md 9 at the whole hour after A15b: scenario A until A15b, then one empty block at the next whole
    hour's time, whose prologue writes that hour's values from the state at the end of A15b's block, its flip-pending
    legs judged at the hour (EVENTS.md 8, step 2). Pair P's bid leg is flip-pending there and its ask leg rests, so O's
    value in M counts the ask leg's open on the book and the bid leg's JIT order, n - o at the ask leg's tick, apart
    (9.2). Each owner's rebates read of M (API.md 6.4) at the empty block has that hour and its value now, of the same
    orders with "now" the empty block's time, for its mean (9.1); 9.1's L is that mean, or the value of the orders that
    earned the rebates where that is more."""
    s = Reducer()
    prologue(s)
    scenario_a(s, until="A15b")
    block = A_BLOCKS["A15b"]
    hour = (time_of(block) // 3600 + 1) * 3600
    legs = s.flip_pending("S", hour)
    owner_of_legs = s.attr(s.strategies["S"]["broker"])
    # the leg's JIT order is apart from the other leg's open, which rests on the book at the same tick
    assert len(legs) == 1 and legs[0]["jit"]["o"] > 0 and legs[0]["jit"]["tick"] != legs[0]["tick"]
    jit = {(owner_of_legs, leg["marketId"]): quote_down(leg["jit"]["size"], leg["jit"]["tick"]) for leg in legs}
    s.write_hourly(hour)
    now, rows, values_now = hour, s.rows["wallet_hourly"], s.owner_values(hour)
    rebates = {}
    for owner in ("W1", "W2", "O"):
        within = lambda t: now - 86_400 < t <= now  # 1.2: the last 24 hours
        hours = sum(int(r["value"]) for r in rows if (r["owner"], r["marketId"]) == (owner, M_ID) and within(r["hour"]))
        value_now = values_now.get((owner, M_ID), 0)
        mean = Fraction(hours + value_now, 25)
        fills = [f for f in s.rows["fills"] if (f["owner"], f["marketId"]) == (owner, M_ID) and within(f["time"])]
        rebate = sum(fill_rebate(s.versions[(f["marketId"], f["version"])], f["units"] * 10 ** f["q"], f["tick"])
                     for f in fills)
        earners = earning_value(s, fills)
        liquidity = mean if earners is None else max(mean, earners)  # 9.1's L
        rebates[owner] = {"apr": None if liquidity == 0 else floor_decimal(rebate * 365 / liquidity, 8),
                          "rebate24h": str(rebate), "avgLiquidity24h": floor_decimal(liquidity, 0),
                          "openValue": str(value_now)}
    return {"after": "A15b", "block": block + 1, "time": hour, "hour": hour,
            "jit": [{"owner": o, "marketId": m, "value": str(v)} for (o, m), v in sorted(jit.items())],
            "walletHourly": rows, "rebates": rebates}


def scenario_a_file():
    s = Reducer()
    prologue(s)
    scenario_a(s)
    pots_from_rows = sum(e["fee"] - e["makerPart"] for e in s.rows["order_events"])
    assert pots_from_rows == sum(s.pots.values())  # the pot grew by every settle's protocol part, and only by them
    return {
        "about": "Scenario A (ACCEPTANCE.md 2) after its last step, the reference run's results: computed by "
                 "compute.py from params.json and the specification. The book's state is compared with the chain's "
                 "own words at each step's block, and the full hash and the snapshot encoding with the reference run "
                 "(ACCEPTANCE.md 1).",
        "names": "addresses are deployment.json's names: the actors D, O, W1, W2; book, router; C the clone "
                 "A2 makes (deployment.json clone), S its strategy (deployment.json strategy); token ids 1 WETH, "
                 "2 QUOTE, 3 BASE",
        "tokenIds": TOKEN_IDS,
        "marketId": M_ID,
        "prologueLastBlock": PROLOGUE_LAST,
        "blocks": blocks_of(A_STEPS),
        "hosting": {"clone": "C", "strategy": "S", **hosting_counts(s, "S")},
        "state": state_tables(s),
        "history": history_tables(s),
        "api": {
            "history": {owner: history(s, owner) for owner in ("W1", "W2", "O")},
            "feed": feed(s),
            "orderPairs": {
                "about": "API.md 3.1 `pair` after the last step: the records that are of a pair (EVENTS.md 5.6, \"An "
                         "order's pair\"), live or ended; every other record is of none",
                "records": [{"marketId": k[0], "version": k[1], "pos": k[2], "incarnation": k[3], "pair": p}
                            for k, p in sorted(s.order_pairs.items())],
            },
            "claimable": {
                "about": "ALGORITHMS.md 7.1 per account after the last step: by owner, token id and account (its "
                         "own address or a clone's), what claims of the account's records would pay now; an "
                         "account or token not listed is 0 (API.md 6.1 `accounts[].claimable`)",
                **{owner: claimables(s, owner) for owner in ("W1", "W2", "O")},
            },
            "lifetime": {
                "about": "API.md 6.4 `lifetime` of market M's scope after the last step (ALGORITHMS.md 6): by owner, "
                         "the rebates its records there were ever paid and what claims of its live records would pay "
                         "now, quote wei",
                **{owner: lifetime(s, owner, M_ID) for owner in ("W1", "W2", "O")},
            },
        },
        "flipPending": {
            "about": "ALGORITHMS.md 7.3 and 7.2 at the end of each named step's block: the owner's orders whose "
                     "flipPending is true (API.md 3.1) are exactly `legs`, every other Order of the owner false; its "
                     "balances' flipPending (API.md 6.1) are `balances` by token id, every other token 0. Each leg "
                     "names its pair's other leg, the path its flip takes, the seat actions it needs, what a claim of "
                     "it would pay, and the JIT order it shows (n - o on the other leg's side, at its tick, in the "
                     "market's current version). `pairs` are the live pairs of the owner's strategies with their legs "
                     "(EVENTS.md 5.6): an Order of the owner that is one of those legs names its pair (API.md 3.1 "
                     "`pair`), every other Order's pair is null. `claimable` is each account's (ALGORITHMS.md 7.1, "
                     "flip-pending legs left out) by token id and account, as `api.claimable` gives it",
            "checkpoints": flip_pending_checkpoints(),
        },
        "hourly": {
            "about": "ALGORITHMS.md 9 and EVENTS.md 8 step 2 at a whole hour: scenario A until A15b, then one empty "
                     "block (`block`) at the next whole hour's time (`time`). Its prologue writes `hour`'s values from "
                     "the state at the end of A15b's block, its flip-pending legs judged at `hour`: `walletHourly` is every wallet_hourly row then, by owner "
                     "and market, each its live book orders' sum of quoteDown(open, tick) and the JIT orders of its "
                     "flip-pending legs (7.3), the sum of quoteDown(n - o, t) at the other leg's tick t, of which `jit` "
                     "gives the part. `rebates` is each owner's rebates read of market M at the empty block (API.md "
                     "6.4): its value now (`openValue`, the same orders), the 24-hour rebate, `L` of 9.1 "
                     "(`avgLiquidity24h`: the mean of that hour and its value now, every other hour 0, or the value of "
                     "the orders that earned the rebates where that is more) and the APR (9.1)",
            **hourly_checkpoint(),
        },
        "reconciliation": {
            "about": "in every batch with reads, each checked pair of C and the router reports ok, except at its first "
                     "touch (skipped_unread); none reports mismatch, skipped_unknown or skipped_unexpected (SYNC.md "
                     "5.4): the run's olobook_reconcile_total by account and outcome",
            **reconcile_counts(s),
        },
    }


def scenario_b_file():
    """ACCEPTANCE.md 3: at X', the state is the reference run's over A1..A7, empty blocks until A7 is final, and X'."""
    s = Reducer()
    prologue(s)
    after = PARAMS["scenarioB"]["after"]
    scenario_a(s, until=after)
    x = A_BLOCKS[after] + FINAL_LAG + 1
    size, bid = amount("BX2.amount"), STEPS["A8"]["isBid"]
    [ref] = s.begin_block(x, [(M_ID, bid, stored(size))])
    book_log(s, 0, "Placed", market=M_ID, caller="W1")
    s.placed(0, M_ID, "W1", amount("A3.pos"), bid, amount("BX2.tick"), size, ref)
    s.epilogue("W1", "router")
    return {
        "about": "Scenario B (ACCEPTANCE.md 3) at X', after the restart and in B2 and B3 alike: the reference run's "
                 "results (it never saw X), computed by compute.py; the book's state is compared with the chain's own "
                 "words at X, on the orphaned chain, and at X' (ACCEPTANCE.md 1).",
        "blocks": {**blocks_of(A_STEPS[: A_STEPS.index(after) + 1]), "X": {"block": x, "time": time_of(x)},
                   "headWhenFinal": {"step": after, "block": A_BLOCKS[after] + FINAL_LAG,
                                     "about": "the first head at which the step's block is final"}},
        "x": {"transactions": ["BX.place", "BX.take"],
              "replacement": ["BX2.place"]},
        "state": state_tables(s),
        "history": history_tables(s),
        "stream": [{"type": "rollback", "toBlock": x - 1}, {"type": "block", "block": x}],
        "events": {"afterOrphanX": {"status": 410, "error": "reload_snapshot"}},
    }


def scenario_c_file():
    """ACCEPTANCE.md 4: relative results; what is fixed is what the import carries from scenario A's chain."""
    s = Reducer()
    prologue(s)
    scenario_a(s)
    # P_A's run on: S and the blocks before C1 change no account, D1 is a clone's log alone, then C1 and C2 (their
    # blocks are the run's; only their order counts here)
    after = copy.deepcopy(s)
    scenario_c_tail(after, A_BLOCKS["D1"] + 1)
    return {
        "about": "Scenario C (ACCEPTANCE.md 4): P_B against P_A. S and H are the run's blocks; the carry is "
                 "scenario A's, which every block after its last step leaves as it is.",
        "equalAtH": ["state (full hash and snapshot encoding)", "every state table of SCHEMA.md 3",
                     "book_accounts except read_block"],
        "historyRows": "P_B's rows of every SCHEMA.md 4 table are exactly P_A's with block_number > S",
        "mismatchCarry": [],
        "takeWindowSeeds": "P_A's window takes and before at S (SCHEMA.md 3.10)",
        "deployments": {"P_A": {"historyFromBlock": PARAMS_BOOK_START, "historyFromTime": time_of(
            PARAMS_BOOK_START - 1)}, "P_B": "S + 1 and S's time"},
        "meta": {"P_B": {"historyFrom": "S + 1, S's time", "historyComplete": False}},
        "hosting": {"clone": "C", **hosting_counts(s, "S"),
                    "about": "the flips and round trips are state (ALGORITHMS.md 11.4), the pair P cancelled before S "
                             "included (VERIFICATION.md 2, P6)",
                    "totals": state_tables(s)["hosting_totals"]},
        "uncovered": "a 24-hour number is equal when S's time <= H's time - 86,400, else null with uncoveredReason "
                     "history_incomplete for P_B (ALGORITHMS.md 1.5)",
        "reconciliation": {
            "about": "P_A's olobook_reconcile_total by account and outcome over the whole run, live from the "
                     "prologue's end: scenario A, D1, C1 and C2 (SYNC.md 5.4); C2 is the router's second touch",
            **reconcile_counts(after),
        },
    }


PARAMS_BOOK_START = next(i for i, call in enumerate(PROLOGUE, start=1) if call["call"] == "deployBook")


def scenario_d_file():
    """ACCEPTANCE.md 5: relative results; what is fixed is D1's block and the delegate it seats."""
    return {
        "about": "Scenario D (ACCEPTANCE.md 5): P2's results against the reference run at the cursor.",
        "peripheryOnlyBlock": {"transaction": "D1", "logs": [{"emitter": "C", "event": "DelegateAdded"}],
                               "delegate": {"clone": "C", "who": "W1", "generation": 1, "expiry": FAR,
                                            "actions": amount("D1.actions"), "allMarkets": STEPS["D1"]["allMarkets"],
                                            "retired": False, "marketPermissions": {}, "inflow": {}}},
        "takeover": {
            "about": "SYNC.md 7.3: a former follower whose BookState is at the cursor's block and hash keeps it and "
                     "loads the rest (the journal, accounts, hourly) from the database (olobook-core "
                     "adopt_for_writer); any other loads everything from the database",
            "D, D2, D4": {"keepsBookState": False, "loadsEverythingFromDatabase": True, "emptiesEventsWindow": True,
                          "closeCode": 4410, "eventsAfterM": {"status": 410, "error": "reload_snapshot"},
                          "publishesMPlus1ToN": False},
            "D3": {"keepsBookState": True, "loadsRestFromDatabase": ["tail_blocks", "book_accounts", "wallet_hourly"],
                   "keepsWindowAndStreams": True},
            "D5": {"keepsBookState": True, "loadsRestFromDatabase": ["tail_blocks", "book_accounts", "wallet_hourly"],
                   "keepsWindowAndStreams": True,
                   "command": {"status": "succeeded", "attempts": 2, "epoch": "P2's instance_writer epoch",
                               "cliExit": 0}},
        },
    }


def main():
    files = {"A.json": scenario_a_file(), "B.json": scenario_b_file(), "C.json": scenario_c_file(),
             "D.json": scenario_d_file()}
    check = "--check" in sys.argv[1:]
    stale = []
    for name, content in files.items():
        text = json.dumps(content, indent=1, sort_keys=False) + "\n"
        path = HERE / name
        if check:
            if not path.exists() or path.read_text() != text:
                stale.append(name)
        else:
            path.write_text(text)
    if stale:
        print("stale: " + ", ".join(stale) + " (run tests/acceptance/expected/compute.py)", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
