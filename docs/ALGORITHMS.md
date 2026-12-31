# Algorithms

Every derived number, defined exactly: its inputs, its arithmetic, where it rounds, its edge cases and who computes it.
They are implemented once, in `olobook-core`'s derived layer (v1-sdk `crates/olobook-core/src/derived/`), so the
indexing service, every SDK and the backend produce the same values to the wei. The pieces the reducer applies when an
event is applied (2's mid, 6.1's split, 7.3's flip-pending rule, 8.2's reference, 9.2's hourly values, 11.2's
valuation) are in the state layer's `state::formulas` instead, and the derived layer reuses them (ARCHITECTURE.md).

Each rule names its source: **[product]** the product's definition of the number, as the app computes and shows it,
**[OI]** OLO_INDEXING. A rule marked **[here]** is this design's own, where neither says.

## 0. Who computes what

| Numbers | Computed by | From |
| --- | --- | --- |
| Market numbers: tops, mid, last price, spread, 24h change, volume, fees and trades, USD prices, price lines (2 to 5) | clients: the backend, thick SDKs | the snapshot and the stream (API.md 4) |
| Rebates, APR, Saved vs taking, claimable, internal balance, Hosting value and PnL, a pair's hosting, History rows (6 to 11) | the indexing service | its state and its history tables, served by the account reads (API.md 6) |

The indexing service does not serve market numbers. A number that needs history (a rebate already paid, a placement's
book, a deposit's value at the time) is computed when its event is applied, by `olobook-core`'s reducer (its
`state::formulas`), and kept in the state and its rows; the service persists them.

## 1. Conventions

### 1.1 Arithmetic

- **Exact.** Integers are unbounded; prices and ratios are exact rationals `n / d` over num_bigint.
  Nothing is floating point. A value rounds only where a rule says, with:
  - `floor(x)`: the greatest integer ≤ x (toward −∞, also for negatives);
  - `ceil(x)`: the least integer ≥ x;
  - `round_half_even(x, k)`: x to k decimal places, ties to even (used only for display strings, 1.4).
- **Prices.** `P(t) = (100,000 + j) × 10^(d − 43)` quote wei per base wei for `t = d × 900,000 + j` [OI]. Every price in
  this document is a `P(t)` or a rational built from them; a price is never a tick average [product]: the average of two
  prices is `(P(a) + P(b)) / 2`.
- **OI's functions** `quoteDown(a, t) = floor(a × P(t))`, `quoteUp(a, t) = ceil(a × P(t))`, `feeDown(a, t, ppm) =
  floor(a × P(t) × ppm / 10^6)`.

### 1.2 Time

"Now" is the block time of the state's cursor (`Cursor.time`), never the wall clock [product]. A window "the last 24
hours" is `(now − 86,400, now]` in block time. A whole hour is a multiple of 3,600 in unix seconds (UTC).

### 1.3 Scope words

- **A market's book**: every version's live orders with `open > 0` (STATE.md 3), pool orders and batch sub-orders,
  at their ticks before fees [OI 6 "Versions"].
- **Resting** and **crossing**: the classes of STATE.md 5.2.
- **A pair** `(base, quote)`: the markets whose base and quote are those tokens, in that order, and that are not
  proprietary. A market with base and quote swapped is another pair [product].
- **Proprietary markets** are left out of pairs, merged books, routes, best trade and USD prices unless a request sets
  `includeProprietary`; their own pages show them as usual [product].
- **Self-trades count** in every number: prices, lines, volumes, rebates, APR [product].
- **An owner's orders and fills** are those whose `owner` (attribution, EVENTS.md 1.4) is the owner: its own and its
  Broker clones' [product].

### 1.4 Display values

Numbers leave the service as exact integers (wei, as decimal strings) or as exact rationals written as decimal
strings floored to a stated number of places (API.md 1.2). Formatting for people (significant figures, `1.2K`) is the
client's.

### 1.5 History coverage

A deployment's history rows exist from `history_from_block` on (SCHEMA.md 2.1; STATE.md 8.6). A number that sums
history rows over a window `(t1, t2]` is **covered** when `t1 ≥ history_from_time`, or when `history_from_block` is
the book's start block: nothing happened before the book existed, so a window that reaches before it is complete,
and a book's first day has covered numbers. An uncovered number is not computed: it is null with the reason
`history_incomplete`, never a partial sum [here]. Lifetime sums add the carries of an import (STATE.md 8.6).

## 2. Prices of a market [client]

| Number | Definition |
| --- | --- |
| Best bid, best ask | The highest bid tick and the lowest ask tick of the market's book, crossing orders included; none for an empty side [product] |
| Resting bid, resting ask | The same over resting orders only [product] |
| **Mid** | `(P(restingBid) + P(restingAsk)) / 2` when both exist; else the last price; else `P` of the one resting side's top; else none [product] |
| Last price | `P(last_tick)` of the market's latest take (any version) [product]; none before the first |
| A take's price | `P(first_tick)` and `P(last_tick)`: the first and last fill's [product] |
| A take's average price | `quote / base` (before fee); with the fee, `(quote + fee) / base` for a buy and `(quote − fee) / base` for a sell [product] |
| Spread | `(P(bestAsk) − P(bestBid)) / mid`; negative on a crossed book; none without both sides or a mid [product] |

Every version's orders count in these numbers, as in a market's book everywhere (1.3); the mid too. This differs on
purpose from OI 6 "Versions", which takes a market's mid from its current version's orders and from an older
version's only while the current one gives none: a mid is a derived number, and for derived numbers the product's
definition comes before OLO_INDEXING, which settles book state (README, precedence for derived numbers)
[here].

A pair's merged book is the union of its markets' books; its mid is computed as above over the union [here]. Pair
numbers use raw P(t), as single-market numbers do. JIT orders
(a Hosting's flip-pending fills shown at their flip ticks, 7.3) are not part of any book used here [here].

## 3. 24-hour numbers [client]

From the market's take window (STATE.md 4.1), the takes with `time` in the last 24 hours:

| Number | Definition |
| --- | --- |
| 24h trades | the number of takes [product] |
| 24h volume | `Σ quote` (before fee), quote wei; in USD `Σ quote × usd(quote token) / 10^decimals(quote)` when the quote token has a USD price (4), else none [product] |
| 24h fees | `Σ fee` of the takes, the maker's and the protocol's parts together, quote wei [product] |
| 24h change | `(last price − ref) / ref`. `ref` = `P(last_tick)` of the latest take at or before `now − 86,400`; when there is none, `P(last_tick)` of the first take in the window. None when the window has no take [product] |

A volume or a fee sum past 256 bits is held at `2^256 − 1` (EVENTS.md 1.5) [here]. The USD volume takes each market's
`Σ quote` as it is held.

The take window holds 24 hours only; the reference take before the window is the last entry dropped from it, which
the window keeps as `before` (one entry) [here].

A token whose decimals are unknown (SYNC.md 5.3) is no stablecoin S of any candidate, and any USD amount that divides
by its 10^decimals is none.

A pair's 24h numbers sum (or, for change, take the latest take) over its markets [here]. Pair numbers use raw P(t), as
single-market numbers do.

## 4. USD price [client]

Selection, stablecoins and the none case [product]. Inputs: the client settings `stablecoins` (per chain, by
address), `usdBandBps` (default 200), `usdDepthFloorUsd` (default 1,000) (CONFIG.md 4).

1. A stablecoin S is worth exactly 1 USD: `usd(S) = 1` per whole token, i.e. `10^−decimals(S)` per wei.
2. For any other token X, the **candidates** are the non-proprietary markets between X and a stablecoin S, either
   way round (X/S or S/X). No two-hop prices.
3. A candidate's **depth**, with its mid `M` (2; a candidate without a mid has no depth) and `b = usdBandBps / 10^4`.
   The orders in the band are the resting bids with `P(t) ≥ M × (1 − b)` and the resting asks with `P(t) ≤ M × (1 +
   b)`. Each side is valued in S, never in X (whose price is being found):
   - X/S (S is the quote): a side's value is `Σ quoteDown(open, t)` S wei;
   - S/X (S is the base): a side's value is `Σ open` S wei;
   - a side's USD is its value `/ 10^decimals(S)`; the depth is the smaller side's USD.
4. A candidate **qualifies** when its depth ≥ `usdDepthFloorUsd`.
5. The deepest qualifying candidate gives the price; ties: the lowest market id:
   - X/S: `usd(X per wei) = M / 10^decimals(S)` (M is S wei per X wei);
   - S/X: `usd(X per wei) = 1 / (M × 10^decimals(S))` (M is X wei per S wei).
6. No qualifying candidate: X has no USD price; its amounts are left out of every USD total [product].

A token whose decimals are unknown (SYNC.md 5.3) is no stablecoin S of any candidate, and any USD amount that divides
by its 10^decimals is none. A configured stablecoin whose decimals are unknown has no USD price; step 2 does not price
it either.

A token's USD price per whole token is `usd(per wei) × 10^decimals(X)`. Prices are recomputed by a client after each
block for the tokens whose candidate markets changed in it [here].

## 5. Price lines [client]

Segment lengths and values [product].

| Line | Range | Segments | Segment length |
| --- | --- | --- | --- |
| Chart `1H` | 1 hour | 240 | 15 s |
| Chart `1D` | 24 hours | 240 | 6 min |
| Markets list spark | 24 hours | 36 | 40 min |
| Hover card | 24 hours | 96 | 15 min |

- With `L` the segment length and `start = now − range`, segment k (1 to n) covers `(start + (k − 1) × L, start + k ×
  L]`; its point is at its end.
- Its value is the last price of the latest take in it. A segment with no take carries the previous segment's value.
  The first segment's previous value is the last price of the latest take at or before `start`: the newest window
  take with `time ≤ start`, or, when the window has none, the window's `before` (3). For `1H`, `start` lies inside the
  24-hour window, so that take is usually a window take; for the 24-hour lines it is always `before`. Segments before
  any value have none; a line with fewer than two values, carried values included, is not drawn [here].
- A pair's line uses the takes of all its markets, in log order [here]. Pair numbers use raw P(t), as single-market
  numbers do.

## 6. Rebates [service]

The maker's part of the taker fee, paid when the maker settles [OI 5.4].

| Number | Definition |
| --- | --- |
| Per fill | `floor(feeDown(f, t, feePpm) × makerBps / 10^4)`, `f = units × 10^q` the fill's base, `t` its tick, fee and share its version's: the settle's formula (OI 5.4) over the fill alone, what the chain pays for it when it is settled alone [product]. An estimate when a settle pays several fills: the chain floors once over their sum, so it pays at least the sum of their per-fill rebates |
| Unclaimed, pool order | What a claim now pays: `floor(feeDown(unclaimed, tick, feePpm) × makerBps / 10^4)` [product, OI 5.4] |
| Unclaimed, batch sub-order | What a claim of the slot now pays, split: over the slot's sub-orders with fills (`filled(W, B)`), `fee_i = feeDown(fills_i, tick_i, feePpm)`, `part = floor(Σ fee_i × makerBps / 10^4)`, sub-order i's is `split(part, fee)_i` (6.1) [product] |
| Claimed, per order | `maker_part_total` of the record: what the chain paid; for a batch sub-order its `split` share of each settle (EVENTS.md 4.12) [product] |
| Claimed, per settle | `order_events.maker_part`; a batch call's whole part is `batch_updates.maker_part` |
| 24h rebate | `Σ per fill` over the owner's fills (as maker) with `block_time` in the last 24 hours, in the scope's markets (a pair's, or one market), self-trades included [product]; null unless covered (1.5) |
| 15-minute cells | the same sum per segment of the hover card's 96 (5), with the number of fills and `Σ quoteDown(f, t)` per segment [product]; null unless covered (1.5) |
| Lifetime, paid | `Σ maker_part_total` over the owner's order records in the scope's markets, ended ones included: every incarnation the state tables hold [product]. Unknown (null) for a deployment imported from a snapshot (`deployments.imported_block` set, SCHEMA.md 2.1): it holds no record that ended before the import, so its sum would be partial [here]. A dropped month of history does not make it unknown: `drop-history-month` drops history partitions, never the order records (SYNC.md 7.4) |
| Lifetime, unclaimed | `Σ` of the unclaimed rebates above over the owner's live records in the scope's markets [product] |

The 24h rebate, a cell's two sums and the lifetime sums are held at `2^256 − 1` past it (EVENTS.md 1.5) [here].

### 6.1 Splitting a batch call's maker part

A batch call pays one maker part for all its sub-orders (OI 5.4): `part = floor(F × makerBps / 10^4)`, `F = Σ fee_i`.
`split(part, fee)` gives sub-order i its share by the sub-orders' fees, the remainder to the largest fee [product],
with each share at most its own fee [here]:

```
if F = 0: every part_i = 0
part_i = floor(part × fee_i / F)
r = part − Σ part_i
for i in indices ordered by fee_i descending, then index ascending, while r > 0:
    add = min(r, fee_i − part_i);  part_i += add;  r −= add
```

- `part ≤ F` (a share is at most 10,000 bps), so the loop always ends with `r = 0`, `Σ part_i = part`, and every
  `part_i ≤ fee_i`: a sub-order's protocol part `fee_i − part_i` is never negative.
- When the largest fee can take the whole remainder, this is the product's rule unchanged. The cap only acts on wei
  amounts: four sub-orders with fees 1, 1, 1, 1 at a 50 % share pay `part = 2`, floors 0, 0, 0, 0, and the split is
  1, 1, 0, 0 (the literal rule would give 2, 0, 0, 0, a rebate above its fee).
- The cap is the product's too: a sub-order's rebate never exceeds its own fee. The difference from the literal rule
  is below the number of sub-orders, so at most 3 wei of quote a call, and only when fees are a few wei.
- A split is a reporting allocation: the chain pays only the call's `part`, which `batch_updates` keeps exactly.

## 7. Claimable, internal balance [service]

Per owner and token, the owner's clones included, with these parts [product], each a sum held at `2^256 − 1` past it
(EVENTS.md 1.5) [here]:

### 7.1 Claimable

For each of the owner's live records with `unclaimed > 0` that is not flip-pending (7.3):

- pool ask: `quoteDown(unclaimed, tick) + part` in quote, `part` its unclaimed rebate (6);
- pool bid: `unclaimed` in base, `part` in quote;
- batch sub-order: as pool, with its split part (6).

An account's claimable, the owner's own or one of its clones', is the same sum over the records it holds (their
`maker`); the accounts' claimables add up to the owner's [here].

### 7.2 Internal balance and locked

| Part | Definition |
| --- | --- |
| Book balance | `Σ book_accounts.balance` over the owner's address and its clones' for the token (SYNC.md 5.1); unknown unless every one of those rows is current (`read_block ≥ touched_block`, SCHEMA.md 3.7): an unread row, a failed read or a read before the latest touch makes it unknown, never a sum with an old value |
| Claimable | 7.1, summed per token |
| **Internal balance** | book balance + claimable [product] |
| Locked | over the owner's live records: an ask's `open` (base), a bid's `quoteDown(open, tick)` (quote), what a cancel would return [here] |
| Flip-pending | Per token, what a claim of each flip-pending leg (7.3) would pay, counted as 7.1 counts claimable: a filled ask's `quoteDown(unclaimed, tick) + part` in quote, a filled bid's `unclaimed` in base and `part` in quote; reported apart and never in claimable [product] |

### 7.3 Flip-pending

A pool record `r` of a clone `c` is **flip-pending** when a flip of a pair whose leg it is would claim it now and grow
the pair's other leg by it (BROKER_HOSTING "FlipStrategy: Flip to Make pairs, just in time"; OI 4.5). `c` may have
several strategies (EVENTS.md 5.5), each looked at on its own ("Several strategies", below). With `s` one of them and
`p` its policy, a pair `P` of `s` **flips** `r` when all of these hold:

1. `p.enabled`, and `c` is not paused;
2. `r` is a **leg** of the live pair `P` of `s` (EVENTS.md 5.6): `c`'s record at a position that `s` bound to `P`, on
   `P`'s side for it and at `P`'s tick for that side, in `P`'s version; and `r.unclaimed > 0`. `O` is `P`'s other leg,
   `o` its `open` (0 when that leg is empty);
3. not "nothing to flip": a leg of `P` goes on its own, `r` or `O`: its `unclaimed > 0`, and its `open` is 0 or its
   `unclaimed ≥ p.minEligibleFilled`. A flip that flips one leg flips the other leg's fills too, below the minimum
   (FlipStrategy `_flipPair`), so `r` passes when `O` goes;
4. the flip grows `O` to a size the book rests: with `n` the stored amount `O` would hold, `n > o` and `n` is worth the
   market's minQuote at `O`'s tick (OI 1.2), where
   - `r` a bid (it bought base): `n` is the stored amount of `o + r.unclaimed` (toUnits);
   - `r` an ask (it sold base): `n` is the stored amount of the largest `x` with `quoteUp(x, O's tick) ≤
     quoteDown(r.unclaimed, r's tick) + quoteDown(o, O's tick)`: the fills' proceeds without the maker part, which
     stays in the account. An `x` past 256 bits counts as `2^112 − 1`, the most an order's amount can be, and any
     smaller one as it is, above `2^112 − 1` too, where FlipStrategy's `_cap` would cut it;
5. `s`'s seat on `c` is not retired, `expiry > now` (the clone treats a seat as expired from `block.timestamp ≥ expiry`
   on), the market is allowed (`all_markets`, or `market_permissions[marketId] = true`), and its actions hold every
   action the pair's flip calls (FlipStrategy `_flipPair`), both legs counted: claim (8); amend (2) to modify a leg
   that rests, to grow it or, for the ask, to pay its own fills when the bid's base adds no unit to it; place (1) to
   rest a leg that is empty, or the bid leg when the flip claims a bid whose `open` is 0 before it rests the ask's
   proceeds there (both legs with `unclaimed > 0`, the ask resting); and place, amend, cancel (4) and claim when `P`
   lives in an older version than the market's current one.

Condition 5 counts both legs because one flip handles both, and a seat without one of the actions it calls makes the
clone refuse that call and the whole flip revert. With the bid filled to `open` 0, the ask resting and both legs
filled, the flip amends the ask by the bid's base, claiming the bid, and then rests the ask's proceeds as a new bid:
claim, amend and place.

**Several strategies.** A strategy binds a position to one pair, so `r` is a leg of at most one pair of each strategy of
`c`; it may be a leg of a pair of two of them, when one rested an order where the other's leg used to rest, on the same
side and at the same tick. Each contract then takes `r` for its leg, and whichever is flipped first gets the fills. A
filled order has **one** flip here, never two: that of the first pair that flips it by the conditions above, the pair
`r` was placed for before the others (EVENTS.md 5.6, "An order's pair"), then by strategy address ascending. `r` is
flip-pending when there is one.

A pair of an older version is flip-pending too: its flip moves it into the current version, both legs cancelled there
and rested again in the current version (BROKER_HOSTING "The pair's version, and its move"), and 4 uses `o`, the other
leg's open in the older version. Each leg is judged on its own against the other leg as it is now, so a pair whose two
legs both filled can have two flip-pending legs. Batch sub-orders are never flip-pending (a pair's legs are pool
orders).

A flip-pending leg's fill is shown as a JIT order of its one flip, on `O`'s side, at `O`'s tick in the market's current
version, of size `n − o`: what the flip adds to `O` [product]. It is shown whoever holds `O`'s position, since a flip
probes past a busy one (FLIP_RULES "Before the take").

## 8. Saved vs taking [service]

What a limit order's fills saved against taking the same size at once when it was placed [product], computed at the
placement and kept on the order [product].

### 8.1 Which orders

Pool orders created by `Placed` or an Ops PLACE (the rest of a takeThenRest or of a multicall TAKE op included). Not
batch sub-orders [here]. A `Modified` or an Ops MODIFY clears the order's reference for good [product]: a modified order
has no figure.

### 8.2 The reference

Computed in the block prologue (EVENTS.md 8) for each placement in the block, from the state at the end of the previous
block:

1. **Levels.** The opposite side of the order's market book (1.3; crossing orders and the owner's own included
   [product]): for a bid, the asks from the lowest tick up; for an ask, the bids from the highest tick down; at most the
   first 300 distinct ticks [product]. Each level's size is `Σ open` of its orders.
2. **Walk.** With `S` the order's stored amount (`placed_amount`): over the levels in order, take `x = min(remaining,
   level size)` at the level's tick, until `S` is taken or the levels end.
3. **Reference.** No level: none. Otherwise `best_tick` = the first level's tick; `walk_base = Σ x`; `walk_quote = Σ x
   × P(tick)`, exact, stored as a `Decimal` `num / 10^exp`:
   - `exp = max(0, max of (43 − d))` over the levels the walk takes (those with `x > 0`; the levels after `S` is
     taken do not count);
   - `num = Σ x × (100,000 + j) × 10^(d − 43 + exp)` (d, j of each level's tick).

   The pair is kept as these give it, never reduced, so one walk has one `(num, exp)` (STATE.md 8.1, 9.1 tag 20).

### 8.3 The value of fills

For `f` base wei of the order's fills, with `p = P(order tick)`, `b = P(best_tick)`, `a = walk_quote / walk_base`,
`fee` the order's version's feePpm:

```
bid:  spread   = f × (b − p)        slippage = f × (a − b)        fee_part = f × a × fee / 10^6
ask:  spread   = f × (p − b)        slippage = f × (b − a)        fee_part = f × a × fee / 10^6
each part floored to quote wei; total = spread + slippage + fee_part (of the floored parts)
```

- The floored parts are what is shown. Their sum can change sign with `f`: three floors can turn a tiny positive
  total negative. So both flags below are decided on the **exact** values per unit of base, which do not depend on
  `f` (every part is linear in `f`): `s = b − p` (bid) or `p − b` (ask), and `t = s + (a − b) + a × fee / 10^6`
  (bid) or `s + (b − a) + a × fee / 10^6` (ask), exact rationals.
- `throughBest = true` when `s < 0`: the order was placed through the opposite best, and a client shows `—` for its
  spread [product].
- **Excluded** when `t < 0`: the order is left out of every sum (the Rebates summary, the 24h card), and a client shows
  `—` for it [product]. It is a property of the order, the same for every `f`.
- Which `f`: a claim row uses its `filled_paid`; an unclaimed row its `unclaimed`; the 24h card each fill of the last
  24 hours [product], null unless that window is covered (1.5).

## 9. APR [service]

### 9.1 The formula

For an owner and a scope `M` (a pair's markets, or one market):

```
APR  = rebate24h × 365 / L
L    = max(mean, Σ_i r_i × O_i / Σ_i r_i)
mean = (Σ_h V_h + V_now) / 25
```

- `rebate24h`: 6, over `M` [product].
- `mean` [product]:
  - `V_h`: the hourly values of the last 24 whole hours `H` with `now − 86,400 < H ≤ now` (9.2), summed over `M`; an
    hour without a row is 0 (also an hour before the book existed), so the divisor is always 25 [here].
  - `V_now`: 9.2's value from the current state, its book orders and the JIT orders of its flip-pending legs, 7.3's
    "now" being the read's, the state's cursor time (1.2); summed over `M`, and held as 9.2 holds it.
- `L`: the mean, and never less than the value of the orders that earned the rebates [here]. `mean` takes one sample a
  whole hour and one at the read, so an order that rested only between them is in none of them; the second term counts
  it.
  - `i` runs over the fills `rebate24h` sums (6: the owner's as maker, its clones' included, in `M`, with `block_time`
    in the last 24 hours), and `r_i` is fill i's rebate (6, per fill).
  - `O_i`: right before the Take that made fill i, the value of the owner's orders in `M` that this take filled,
    `Σ quoteDown(open, tick)` over them, each once. `open` is what the order had open before its first fill of the take
    (`open_after + units × 10^q` of that fill's row, SCHEMA.md 4.2), and `tick` its tick then. A take may name one order
    twice [OI 3.1]: the order counts once. A take fills orders of one market only, so `O_i` is the same whether `M` is
    that market or its pair.
  - Without a rebate (`Σ_i r_i = 0`), or when the window is not covered (1.5), `L = mean`.
  - `O_i` is held at `2^256 − 1`, as 9.2 holds a value; `Σ_i r_i × O_i` and `Σ_i r_i` are exact (1.1) (EVENTS.md 1.5).
  - A pair's `L` is reckoned from the pair's own fills and values: it is not the sum of its markets' `L`.
- No APR when `L = 0` or when `rebate24h` is not covered (1.5); the hourly values come with the state and need no
  coverage. Saved vs taking is not part of it [product].
- Reported as a decimal string floored to 8 places (`0.00083421` is 0.083421 %) [here].

### 9.2 Hourly values

The value of an owner's open orders in market m, in m's quote wei, asks and bids alike [product]: over the owner's live
book orders of m (every version, pool and batch, `open > 0`), `Σ quoteDown(open, tick)`; and over the JIT orders of its
flip-pending legs in m (7.3), `Σ quoteDown(n − o, t)`, `t` the tick of the leg's other leg, where a router's take finds
them [product]. Other filled, unclaimed amounts do not count: they are off the book [product]. Written per `(owner, m)`
for each whole hour `H` by the block prologue (EVENTS.md 8) from the state at the end of the last block before `H`,
7.3's "now" being `H` [here]; rows of 0 are not written [here]. A value past 256 bits is held at `2^256 − 1` (EVENTS.md
1.5) [here].

## 10. History rows [service]

Per owner (its clones included), newest first; swaps, flips, batch settles and pairs [product]. Each row has a **full
key** `(block, logIndex, subIndex, seq, rank)`; the API lists the rows by it, descending (API.md 6.3, list 7):

| Row | From | Key | Values |
| --- | --- | --- | --- |
| Fill | a `fills` row of the owner's order | the fill's `(block, log_index, sub_index, 0, 0)` | side (the order's), price `P(tick)`, base `units × 10^q`, quote `quoteDown(base, tick)`, rebate (6, per fill), the order's pair (EVENTS.md 5.6) |
| Claim | an `order_events` row of kind `claim`, or a `cancel`/`modify` row with `filled_paid > 0` | the row's `(block, log_index, sub_index, seq, 0)` | base received (a bid's `proceeds`), quote received (an ask's `proceeds`), rebate `maker_part`, the order's pair (EVENTS.md 5.6) |
| Cancel | an `order_events` row of kind `cancel` | the row's `(block, log_index, sub_index, seq, 1)` | refund: an ask's base, a bid's quote, the order's pair (EVENTS.md 5.6) |
| Market order | a `takes` row with `owner` = the owner that is no router take (`flows_known` null, SCHEMA.md 4.1; a take of a multicall TAKE op included: an uncross is two of them, EVENTS.md 3.3) | its take's `(block, log_index, fill_count, 0, 0)` | side, base, quote, fee |
| Swap | a `swaps` row with `owner` = the owner: one trade through a router (EVENTS.md 7.3) | its event's `(block, log_index, 0, 0, 0)`; without an event, its last take's `(block, log_index, fill_count, 0, 0)` | 10.1 |
| Flip | a `flips` row of one of the owner's strategies (`flip_strategies.owner`), one leg of one of its pairs grown (EVENTS.md 5.6) | the `Flipped`'s `(block, log_index, 0, 0, 0)` | the pair, the leg's order, side and tick, price `P(tick)`, `grown_by`, `leg_amount`, `round_trip`, `from_version` |
| Batch settle | a batch call of the owner (its `batch_updates` row) with an `order_events` row of `filled_paid > 0` (kinds 10 to 14) | the `BatchUpdated`'s `(block, log_index, 0, 0, 0)` | the slot; its sub-orders with fills settled; base received (`Σ proceeds` of its rows whose side before is a bid), quote received (`Σ proceeds` of those whose side before is an ask); fee and rebate, the call's `fee` and `maker_part` |
| Pair hosted, updated, moved, cancelled | a `flip_pair_events` row of the owner (EVENTS.md 5.6), one row each by its kind | the `PairSet`'s or `PairCancelled`'s `(block, log_index, 0, 0, 0)` | the pair, its market, version, positions and ticks, and its legs' amounts |

The key is unique to a row:

- Rows of different logs differ in `(block, logIndex)`.
- At one Take log, the fills have `subIndex` 0 to `fill_count − 1`. At most one Market order or Swap row has
  `subIndex = fill_count`: a take belongs to a Market order or to a swap, never both. So descending order lists a
  take's row before its fills [here].
- At a router's event, one row stands, its swap's.
- At one settle log, `order_events` rows differ in `(sub_index, seq)`. A cancel row that also gives a Claim row (its
  `filled_paid > 0`) gives the two rows ranks 0 and 1.
- At a `Flipped`, a `BatchUpdated`, a `PairSet` or a `PairCancelled`, one row stands: no other row is read at a
  strategy's log, and a batch call's `order_events` rows give no row but its Batch settle.

Rules:

- The API lists rows one by one, and every row carries its transaction's `tx`. A client groups the rows of one
  transaction (they are consecutive in key order) [product]; when a transaction's rows reach across two pages, it joins
  them. A self-trade gives a Market order and a Fill row, not merged [product].
- A batch call is a History row only as a Batch settle, one row for the call when it settled fills [product]; its
  sub-orders' `order_events` rows (kinds 10 to 14) give no row of their own. The same calls are the Rebates rows of
  kind `batch_settle` (API.md 6.4).
- The side a Claim row does not receive, and the side a Cancel row does not refund, is null (API.md 6.3: an amount or
  null).

### 10.1 Swap rows [product]

A swap is one trade through a router, whatever orders it filled and wherever the rest of it went (EVENTS.md 7.3): one
for each event of a router's, and one for all of a transaction's router takes without an event, since the logs do not
part them. The epilogue writes its row (`swaps`, SCHEMA.md 4.10), with:

- `sender`: who sent the trade, the event's sender; without an event, the transaction's. `owner = attr(sender)`
  (EVENTS.md 1.4), as its takes' (7.2). A wallet's list has the swaps it owns. One that names it as the recipient alone
  is not in it: anybody can name any wallet.
- Its parts: its takes in log order, with their fills, then what its executor says of its own, `fills` as it stands
  (EVENTS.md 3.2).
- `channel`: the event's number of whoever built the trade, 0 for none and without an event. It is the sender's word.
- `executor`: the contract that a `Traded` called; null of any other swap.
- What the sender paid and the recipient received, below. The tokens are addresses, as the logs name them: a swap of an
  executor alone may be of tokens that the book has never listed.

**By its `Traded`.** The event says both sides whole, the executor's part in them, so `flowsKnown` is true whatever its
takes' flows are: `tokenIn`, `amountIn` = `amounts[0..127]`, `payer` = `sender` and `nativeIn` = `flags[160]`;
`tokenOut`, `amountOut` = `amounts[128..255]`, `recipient` = the event's and `nativeOut` = `flags[161]`. Of an output of
2^128 or more the event has the low 128 bits alone (OLO_ROUTER "Logs"), and so has `amountOut`.

**By its takes,** of any other swap. A side is given whole, only where the takes' own flows (EVENTS.md 7.3) determine
it. Otherwise its four fields are null, also the payer or the recipient that an event names. With `paid` and `got` as in
EVENTS.md 7.3, and a take's **router** its own `taker`:

- `flowsKnown` = every take's `flows_known`.
- **A take's payer and receiver.** A take whose `in_from` is its own router was paid in native ETH, and one whose
  `out_to` is its own router was unwrapped and sent as ETH: its payer, or its receiver, is **native**, the same for
  every router. Any other take's payer is its `in_from`, and its receiver its `out_to`.
- **Pay side.** Let `P` be the takes with `in_from` set. The pay side is determined when `flowsKnown`, `P` is not
  empty, and every take of `P` has the same input token and the same payer. Then:
  - `tokenIn` = that input token;
  - `amountIn` = Σ `paid` over `P` (what its routers `charged`);
  - `payer` = that payer, `nativeIn = false`; when it is native, `nativeIn = true` and `payer` is the `sender` of a swap
    with an event, which sent the ETH, and null without one (no log says who did).
- **Receive side, with an event.** The event names the `recipient` and says whether they were paid in native ETH,
  `nativeOut` (EVENTS.md 3.2). `tokenOut` is the one token of which the swap gave something (EVENTS.md 7.3, "What a swap
  gave"), and `amountOut` what the book paid the recipient of it, 0 when all of it stayed with the router. The side is
  determined when `flowsKnown`, there is such a token, and the recipient was paid no more of it than the swap gave: with
  more, a flow was misread.
- **Receive side, without one.** Let `R` be the takes with `out_to` set. The receive side is determined when
  `flowsKnown`, `R` is not empty, and every take of `R` has the same output token and the same receiver. Then:
  - `tokenOut` = that output token;
  - `amountOut` = Σ `got` over `R` (what its routers `received`);
  - `recipient` = that receiver, `nativeOut = false`; when it is native, `recipient` is null (that transfer is not
    logged) and `nativeOut = true`.

A take that paid from or delivered to its router's own account (a route's middle hop) is in neither sum. What a route
left over and got back (EVENTS.md 7.3) is not part of `amountOut`. The sums are held at `2^256 − 1` (EVENTS.md 1.5).

**What stayed with the router,** `kept`, of a swap with an event, by its takes or by its `Traded`: what the swap gave of
`tokenOut` less what the book paid the recipient of it (EVENTS.md 7.3), and 0 of a swap that gave nothing. It is null of
a swap without an event, and when the logs do not tell: a take of the swap has unknown flows, or the recipient was paid
more than the swap gave.

**On a read,** a swap with an event is shown as its row has it. `flowsKnown` of one without an event is false too, and
its two sides null, when an `account_mismatches` row of a router of its takes (SCHEMA.md 4.8) has a window `batch_from ..
block_number` that holds its block, in any token. Such a row means that router's money did not add up in that batch
(SYNC.md 5.4), so no flow read there by the logs' order alone is trusted. The rows are read with the history; the state
is not changed.

A mismatch hides nothing of a swap with an event. The event bounds the swap's takes and names who paid them, so a
misreading there (EVENTS.md 7.3) is its own trade's alone, and a mismatch does not say which trade's it is. It stays what
it is for the operators, a row, a metric and an alert.

## 11. Hosting [service]

A Hosting is a registered Broker clone (EVENTS.md 2.1) with at least one FlipStrategy. Its value, deposits, withdrawals,
home market and PnL are of the clone's money, and do not depend on how many strategies trade it; its flips and round
trips are the sums over its strategies (11.4). A Hosting's numbers are in its home market's quote token (EVENTS.md 7.5);
the formulas too [product]. Without a home market, a Hosting has
no value, PnL or transfer values (null).

### 11.1 Value

Over the clone's own address (not the owner's other accounts), with `m` the home market, `M` its mid (2) at the state:

```
value = balance(quote) + floor(balance(base) × M)
      + claimable in quote + floor(claimable in base × M)        (7.1, flip-pending included here)
      + Σ open asks: floor(open × M)
      + Σ open bids: quoteDown(open, tick)
```

over the clone's records in m. Without a mid, the value is unknown (null), and so is one that does not fit 256 bits
[here]. Book balances of the clone come from `book_accounts`; a row that is not current (SCHEMA.md 3.7) makes the value
unknown.

### 11.2 Deposits and withdrawals

A clone's deposits and withdrawals are its `broker_transfers` rows with `attributed = true` (EVENTS.md 7.4). Each is
valued in the home market's quote token, in the epilogue of a transaction, with the state at the end of that
transaction. With `m` the clone's home market:

- The **valuation price** `V` is m's mid (2) when m has one, and `P(home_tick)` (EVENTS.md 7.5) when it has none.
- The **value** of `amount` of a token is:
  - `amount` when the token is m's quote;
  - `floor(amount × V)` when it is m's base;
  - null for any other token, and when it does not fit 256 bits [here].

**A transfer of a clone that has a home market** by the end of its transaction is valued in that transaction's
epilogue. Its row's `value_quote` is its value, and its totals row (`hosting_totals`, by token) adds that value to
`deposited_value` or `withdrawn_value`. A totals value that is null stays null, and a sum that does not fit 256 bits is
null. A totals row the transfer creates (the clone's first of that token) starts both values at the value of 0: 0 for
m's base or quote, null for another token.

**A transfer of a clone without a home market yet** is not valued when it happens: its row's `value_quote` is null,
and its totals row adds only the amount, with its values null. These transfers are valued together in the epilogue of
the transaction that sets the home market, which first, before its own rows, sets every totals row of the clone:

- `deposited_value` = the value of `deposited`;
- `withdrawn_value` = the value of `withdrawn`.

Both use that transaction's `V`. The transaction's own rows then follow the rule above, at the same `V`. So a deposit
made before the first order is valued when the Hosting starts trading. Only a token that is neither m's base nor its
quote, or a value that does not fit 256 bits, leaves a value null.

A row with `attributed = false` is never valued and counts in no total. Its `value_quote` is null.

### 11.3 PnL

```
PnL = value + Σ withdrawn_value − Σ deposited_value        (sums over the clone's hosting_totals rows)
```

[product]. PnL is unknown (null) when any of these holds:

- the value (11.1) is unknown;
- a totals row with a non-zero amount has a null value (a token other than m's base or quote, or a value that does not
  fit 256 bits: 11.2);
- `brokers.unknown_transfers > 0`, i.e. a Transfer may or may not have been the clone's (EVENTS.md 7.4). This is
  permanent: no later Transfer settles it.
- the clone has an `account_mismatches` row (SCHEMA.md 4.8), or a `mismatch_carry` row from an import (STATE.md 8.6):
  its money did not add up in some batch (SYNC.md 5.4), so its totals are not trusted. Both are read on each
  request; the state is not changed.

The totals are state over the clone's whole life, including before an import (STATE.md 8.6), so no history row is
summed.

### 11.4 Flips and round trips

A **flip** is one `Flipped` log, one leg of a pair grown (EVENTS.md 5.6); a flip of a pair whose two legs both filled
logs two. A pair's **round trips** are a flip into each of its legs, once each: `min(bid flips, ask flips)`, its flips
that grew its bid leg and those that grew its ask leg counted apart; a strategy's are the sum over its pairs
[product]. A `flips` row's `round_trip` is true when its flip raised its pair's `min` by one, so a strategy's rows with
`round_trip` count its round trips.

A pair's **round trips in 24 hours** are its `flips` rows (by its strategy and id) with `round_trip` true and
`block_time` in the last 24 hours (1.2): the app's "24h cycles" [product]. They are history rows, so the number is null
unless its window is covered (1.5).

A strategy's `flips` = `retired_flips` + Σ over its live pairs of `bid_flips + ask_flips`; its `roundTrips` =
`retired_round_trips` + Σ over them of `min(bid_flips, ask_flips)`. A Hosting's `flips` and `roundTrips` are the sums of
its strategies' [here]. A pair is counted by its strategy and its id, which the strategy never reuses and which a move
into a newer version keeps (the strategy stores a pair per version, `_pairKey`): its counts go on through a move. A
cancelled pair leaves the state and its counts go to the strategy's retired counts at its `PairCancelled`, its only
retirement (EVENTS.md 5.6), so every `Flipped` the strategy ever logged stays counted, as the app counts them, grouped
by pair id. All of it is state (STATE.md 2), so an imported deployment's counts equal a replay's from the start with no
carry (VERIFICATION.md 2, P6).

### 11.5 A pair's hosting and its legs' stored amounts

A live pair's **hosting** is its `flip_pair_events` row of kind `hosted` (EVENTS.md 5.6): its block, time and
transaction, and the amounts its legs held right after it. Its **last update** is the time of its newest row of kind
`updated`, an amend or a relocation in the version it lived in; none when it has no such row [product]. The rows are
history, never dropped (SCHEMA.md 4.9), but a deployment imported from a snapshot has none before its import (STATE.md
8.6): a pair hosted before it has no hosting (null), and its last update is that of its rows after the import [here].

A leg's **stored amount** is the amount its record's latest placement, modify or flip stored [product]: the record's
`placed_amount` when its `modifications` is 0; else `open_after` of the record's newest `order_events` row of kind
`modify` (EVENTS.md 4.13: a flip grows a leg by a `Placed` or a `Modified`, each a placement or a modify of its record).
It is unknown (null) when that row is not held: before `history_from_block`, or in a dropped month. So `stored − open`
is what the leg's fills took since it last grew or was amended [product].
