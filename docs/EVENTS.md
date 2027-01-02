# Events

Every log the indexing service reads: which logs are fetched, how each is decoded and validated, what it changes in
the state, which rows it writes and which accounts it marks for a balance read. SCHEMA.md defines the tables and
columns named here; STATE.md the in-memory structures; SYNC.md when and how the logs are fetched and committed;
ALGORITHMS.md the derived numbers. Book semantics are OLO_INDEXING's (v1-periphery `docs/OLO_INDEXING.md`, cited
as "OI" with its section); where this document and OI differ on the book, OI wins and this document has a bug.

The key words MUST, MUST NOT and MAY are normative.

## 1. Conventions

### 1.1 Notation

- Bit ranges are inclusive and count from the least significant bit; `w[a..b]` is bits a to b of the 256-bit word w,
  as an unsigned integer. Byte layouts `a u32 | b u8` are big-endian and packed.
- `P(t)`, `quoteDown`, `quoteUp`, `feeDown`, `toUnits` are OI's (OI 1.2, notation). All arithmetic is exact integer
  arithmetic on unbounded integers; nothing in this document rounds except where a function says so.
- Addresses are compared as 20-byte values. A topic holding an address MUST have its top 12 bytes zero.
- `book` is the configured address of one deployment's book. Its **sources** are the contracts beside the book whose
  logs are read: the **listed** routers, BrokerFactories and FlipStrategyFactories, the three lists of the state
  (`BookState.sources`, STATE.md 2), which begin as the configuration's (CONFIG.md 3.4) and change only at the beginning
  of a block (8, "The sources"; SYNC.md 7.9). Every listed contract counts alike, wherever it stands in its list.

### 1.2 Position of a log

A log's position is `(block_number, log_index)`, its `log_index` the index within the block as the RPC returns it.
Logs of every source of a deployment are applied in one sequence ordered by position. Inside one log, the parts it
contains are numbered by `sub_index`:

| Log | sub_index |
| --- | --- |
| `Take` | the fill record's index in the log's `fills`, 0-based over all segments in order (3.1.4) |
| `Ops` | the op's index in the stream, 0-based, every op counted (TAKE, DEPOSIT and WITHDRAW included) |
| `BatchUpdated` | the sub-order index i (0-3) |
| any other | 0 |

The **ordinal** of a part is `block_number × 2^40 + log_index × 2^16 + sub_index`. It exceeds 2^63 from block
8,388,608, so it is never a database column: tables hold the three numbers, and the API prints the ordinal as a
decimal string (API.md 1.2).

### 1.3 Transactions

Every log carries its `transaction_hash` and `transaction_index`. A **transaction** here is the logs of one
`transaction_hash` among the fetched logs, in position order. Before its first fetched log is applied, the
**transaction prologue** (2.1) runs once for it; after its last, the **transaction epilogue** (section 7).

The **previous book log** of a log L is the last log emitted by `book` before L in L's transaction. Logs of other
emitters in between (a token's `Transfer` paying a settle out to a wallet, for one) do not count: "the book's previous
log is a Claimed of the same order" holds across them.

### 1.4 Attribution

`attr(a)` is the owner of the Broker clone `a` when `a` is a **registered clone** at the log being processed (a clone
of a listed BrokerFactory, registered by the transaction prologue of its creation transaction: 2.1), else `a` itself. A
clone's owner is fixed at its creation (the clone stores it in its code: no transfer), so `attr` of an address never
changes once the clone exists. A broker that is no listed factory's clone (a self-built broker, a clone of a factory
that is not listed) is not registered, and `attr` of it is itself. With no BrokerFactory listed, `attr(a) = a` for every
address.

Every row that names a wallet stores both the address the chain logged (`maker`, `taker`, `user`) and its attribution
(`owner`), so a wallet's queries include its clones' rows without a join.

### 1.5 Strict decoding

A log is decoded only by the table of its emitter's source (section 3). Decoding MUST check:

1. the number of topics equals the signature's (indexed parameters plus topic 0);
2. the data length equals the signature's static size, or for `bytes` parameters the ABI encoding is canonical: the
   offset is the head's size, 32 × the number of data (non-indexed) parameters (32 for `Ops`, 160 for `Take`, 192 for
   `Traded`), the length word is followed by exactly `ceil(len / 32)` words, padding bytes are zero;
3. every `address` value (topic or word) has its top 12 bytes zero; every `uintN` with N < 256 fits in N bits; every
   `bool` is 0 or 1;
4. the reserved bits of each packed word this document lists are zero.

A log of the book, a listed contract, a registered clone or a registered strategy whose topic 0 is not in its source's
table, or that fails a check, is a **decode error**. A log that decodes but breaks a consistency check of sections 4 to
7 is an **inconsistent log**. What follows depends on the emitter:

- **Book logs** (emitter `book`, section 4) and the book-state checks of the epilogue (7.6): a decode error or an
  inconsistent log stops the chain's pipeline before the batch commits. The batch rolls back,
  `chain_cursor.status` becomes `paused` with the reason and the log's position, and an alert fires (SYNC.md 6.4). The
  book's state is the core every other number rests on; a skipped book log would leave state and history wrong with no
  trace.
- **Periphery logs** (the routers, the factories, clones and strategies: section 5): a decode
  error or a failed check never pauses the chain. The log's effects that can be applied are applied, the rest are not,
  and one **anomaly** row records it (`anomalies`, SCHEMA.md 4.6: the log's position, its emitter, the check that
  failed), with a warning log and the metric `olobook_anomalies_total{kind}`. Periphery records only add attribution
  and Broker or Hosting detail to the book's state; none of them can make the book's state wrong.
- **Token logs** (F8, F9): one that does not decode is dropped without an anomaly (3.6).

**Amounts past 256 bits.** An amount the book holds too (an order's `open` and `unclaimed`, what a settle pays, a
take's quote and fee, a fee pot) fits 256 bits in every log, so one that does not is an inconsistent log. An amount only
this service computes never pauses the chain, whatever the logs hold. A sum of them is exact up to `2^256 − 1` and
**held** there past it, so it does not depend on the order of its terms: an order's lifetime totals (1.7), the amounts
of a clone's Hosting totals (7.4) and of a swap (ALGORITHMS.md 10.1), an owner's sums (ALGORITHMS.md 6, 7), an hourly
value (ALGORITHMS.md 9.2), the value of the orders a take filled (ALGORITHMS.md 9.1). Three have a rule of their own: a
flip's amount (ALGORITHMS.md 7.3); a Hosting's values, null where they do not fit: a transfer's, a total's and its own
(ALGORITHMS.md 11.1, 11.2); and an account's flows (SYNC.md 5.4). A count only this service keeps is held too, at
`2^31 − 1`, the most its column holds: an order's `modifications`, a slot's `update_count`, a clone's
`unknown_transfers`.

### 1.6 Touched accounts

Applying a block collects the set `touched` of `(address, tokenId)` pairs whose book balance may have changed. As it
applies the block, `olobook-core` sets each pair's `touched_block` to the block in `DeploymentState.accounts`, a
change of that block, in `backfill` and `live` alike and for a follower too (SYNC.md 5.1 step 1). Whenever balances
are read (in `live`, and in `backfill` with `reconcile_in_backfill`: SYNC.md 5.1, 5.4), the service also reads the
batch's pairs from the chain before the batch commits. Each event below lists what it adds. A token address is turned
into its id with the state's token registry; a token the registry does not know adds nothing (it holds no book
balance).

### 1.7 Order records

The state keeps, besides OI 5.1, one **order record** per pool order incarnation and per batch sub-order incarnation
(STATE.md 3). Its fields are the columns of `pool_orders` and `batch_orders` (SCHEMA.md 3.5, 3.6). This document says
which event changes which field. Units: `open`, `unclaimed`, `placed_amount`, `filled_total`, `claimed_total` are
base wei (units × 10^q of the order's q at the time); `maker_part_total` is quote wei.

Proceeds and refunds are kept per token: `proceeds_base_total`, `proceeds_quote_total`, `refunded_base_total`,
`refunded_quote_total`. A batch sub-order's continued modify can change its side within one incarnation (4.12), so a
single total would add base wei and quote wei together. Two operations add to them, by the record's side at that
moment:

- **add_proceeds(r, x)**: `proceeds_quote_total += x` for an ask, `proceeds_base_total += x` for a bid;
- **add_refund(r, x)**: `refunded_base_total += x` for an ask, `refunded_quote_total += x` for a bid.

These four and `maker_part_total` are held at `2^256 − 1` (1.5). `filled_total` and `claimed_total` are always exact:
a fill is below 2^114 base wei (OI 1.2), so no number of fills a chain can log takes them past 256 bits.

Status values (OI 5.3): pool `open`, `partially_filled`, `filled`, `claimed`, `cancelled`; batch `open`,
`partially_filled`, `filled`, `settled`, `cancelled`. After any change to `open`, `unclaimed` or `filled_total` of a
live record, its status is recomputed:

```
open > 0 and filled_total = 0           -> open
open > 0 and filled_total > 0           -> partially_filled
open = 0 and unclaimed > 0              -> filled
```

The ending statuses (`claimed`, `cancelled`, `settled`) are set only by the events that end a record, which also set
`closed_block`, `closed_log_index`, `closed_time`; a pool record just ended by a `Claimed` can be continued by the
next book log of its call (1.8), which clears them.

### 1.8 Settling, ending and reopening a pool record

Three operations that 4.7 to 4.10 use:

**settle(r)**, for a record r with `unclaimed > 0`, with `f = unclaimed`, `t` its tick, its version's fee and share:

```
fee      = feeDown(f, t, feePpm)
part     = floor(fee × makerBps / 10,000)
proceeds = ask: quoteDown(f, t)     bid: f
pot[quoteId] += fee − part
```

then `unclaimed = 0`; `claimed_total += f`; add_proceeds(r, proceeds) (1.7); `maker_part_total += part`. settle never
ends the record and never sets its status: the event that called it does.

**end(r, status, L)**: `status` = `claimed` or `cancelled`; `closed_block`, `closed_log_index`, `closed_time` = the
log L's; `crossing = None`. The position is dead (OI 5.1). An op of an Ops log ends a record at the Ops log's block
and log index: no sub_index is kept (SCHEMA.md 3.5 has no `closed_sub_index`), and the state's `closed` has sub_index 0
(STATE.md 2).

**reopen(r)**: for a record whose last change was an end by a `Claimed` (4.7): its status is set back from `claimed`
and `closed_block`, `closed_log_index`, `closed_time` are cleared (null), so the row meets SCHEMA.md 3.5's
`(status IN (3, 4)) = (closed_block IS NOT NULL)` again; the caller then sets the status it ends with or recomputes it.

A pool record is **just claimed** at a log L when it was ended with status `claimed` by a `Claimed` that is L's
previous book log (1.3). `cancel` and `modify` of an order with fills log `Claimed` first, then `Cancelled` or
`Modified` (OI 4.3); a fully filled order's `Claimed` leaves nothing open and ends it, and the next book log then
continues it (OI 4.3, 5.2: "the same order continues").

Inside an Ops log no record is ever just claimed. An Ops log logs no Claimed per op, and a CANCEL, CLAIM or MODIFY op
of an order that is not live reverts with NoOrder (OI 3.2), whether a Claimed before the Ops log or a CLAIM op earlier
in the stream ended it. So where 4.8 and 4.9 accept an order that is live or just claimed, the ops of 4.10 accept
only a live one.

An ended pool record keeps its `queue`. A batch record differs on purpose: whenever it ends (status `settled` or
`cancelled`), whether the call empties its index (no queue place, OI 7 rule 1) or a replace rests a new sub-order
there, its `queue` becomes None. A replace's new incarnation can inherit the ordinal (OI 7 rule 3), so no two rows of
one index carry the same queue place. A sub-order still live, filled or not, keeps its ordinal (OI 7 rule 4). The
hashes encode `queue` as each record holds it (STATE.md 9.1, tags 20 and 21).

## 2. What is fetched

Per deployment and block range, the fetch plan reads the logs these filters match. SYNC.md 2.3 groups them into four
requests and says how each is sent: by block range for final blocks, by block hash (EIP-234) for tail blocks. The live
mode reads one block at a time (SYNC.md 10.4): F1, F2, F4 to F7 as one request by the block's hash, with no topics (a
factory's logs then kept only when F4 or F6 matches them), and F8 and F9 from the receipts of the transactions those
logs name. Both paths apply the same logs: those of each transaction that has a log other than a `Transfer` (a
transaction with `Transfer`s only changes nothing: section 6, API.md 4.3).

| # | Source | address | topics |
| --- | --- | --- | --- |
| F1 | Book | `book` | none (every log of the book; 3.1 lists all it can emit) |
| F2 | Routers | every listed router | `[TradedOnBook, Traded, Swept]` |
| F3 | (retired: the Uncross source, 3.3) | | |
| F4 | BrokerFactories | every listed BrokerFactory | `[BrokerCreated]` |
| F5 | Broker clones | every registered clone (2.1) | none |
| F6 | FlipStrategyFactories | every listed FlipStrategyFactory | `[StrategyCreated]` |
| F7 | Strategies | every registered strategy (2.1) | none |
| F8 | Transfers into the book | none | `[Transfer, null, book]` |
| F9 | Transfers out of the book | none | `[Transfer, book]` |

- F2 only with a router listed; F4, F5 with a BrokerFactory; F6, F7 with a FlipStrategyFactory (which requires a
  BrokerFactory); F8 and F9 with a router or a BrokerFactory.
- F4 and F6 are fetched for a range before F5 and F7, and the clones and strategies they create in the range (2.1,
  "Creations of a read") are added to F5 and F7 for the same range (a clone's or a strategy's first logs are in its
  creation transaction, before its creation log: 2.1).
- A log is fetched by every filter that matches it (a Transfer to the book from the router matches F8 only once: F8
  and F9 cannot both match unless `from = to = book`, which the book never logs). Logs are deduplicated by position
  before they are applied.
- F8 and F9 return logs of transactions that need none of them; the epilogue (section 7) keeps only what it uses
  and drops the rest without storing it.

### 2.1 Creations and the transaction prologue

A factory logs its creation event **after** the new contract's own logs. In v1-periphery's factories, a
FlipStrategyFactory serving the clones of one BrokerFactory and making at most one strategy a clone:

| Call | Logs, in order |
| --- | --- |
| `BrokerFactory.create(owner)` | clone `Initialized(owner)`; `BrokerCreated(owner, clone)` |
| `BrokerFactory.createWith(delegates, modules)` with a module of each of one or more FlipStrategyFactories | per module, in the modules' order: strategy `PolicySet(policy)` (when the module's `init` sets one); strategy `Initialized(owner, clone)`; `StrategyCreated(owner, clone, strategy)`. Then clone `DelegateAdded(who, seat)` per seat (the modules' first); clone `Initialized(owner)`; `BrokerCreated(owner, clone)` |
| `FlipStrategyFactory.create(broker)` | strategy `Initialized(owner, broker)`; `StrategyCreated(owner, broker, strategy)` |

So the state learns of a clone or a strategy from its creation log, but its first logs come before that log. The
range's creation logs are therefore read first (step 1 of SYNC.md 2.3: F4 and F6, agreed), and indexed by transaction:
`creations[tx_hash]` = its `BrokerCreated` and `StrategyCreated` logs, each decoded and from a listed factory of its
kind.
A block read on its own is read again by its hash for the addresses its creation logs name, which brings
the new contracts' earlier logs and their later ones in the block; a block read before an earlier block's creations
were known is read again with them (SYNC.md 10.4).

**Creations of a read.** What a read of creation logs adds to F5 and F7: the clone of every `BrokerCreated`, and the
strategy of a `StrategyCreated` only when its broker is a clone the read was made with (registered before it, or found
by an earlier read: SYNC.md 2.1, 2.3, 10.4) or the clone of one of the read's own `BrokerCreated` logs, before or after
it in the read (`createWith` logs the strategy's before the clone's). A strategy of any other broker is one the prologue
never registers (step 2 below, 5.5), so its address is never added and its own logs are never fetched: the core would
find their emitter registered nowhere. The reads are SYNC.md's: the Q1 of a final part, of a span of one, or of a range
read ahead; the Q1 of every block of a tail part, together; the kept logs of a block read on its own. A `create(broker)`
calls its broker, so a clone that is a strategy's broker exists before the strategy's transaction: a clone the read
creates after a `StrategyCreated` naming it is the same transaction's (`createWith`), which the prologue registers first
(step 1), and the read keeps exactly the strategies the prologue registers.

The **transaction prologue** runs before the first fetched log of each transaction is applied. For each creation of
the transaction, in log order of the creation logs, `BrokerCreated` ones first:

1. `BrokerCreated(owner, clone)` of any listed BrokerFactory: register the clone: a `brokers` record `{ clone, owner,
   factory: the log's emitter, paused: false, home_market_id: null, home_tick: null, unknown_transfers: 0, created: the
   BrokerCreated's position and time }` with no delegates and no Hosting totals. From here `attr(clone) = owner` (1.4).
2. `StrategyCreated(owner, broker, strategy)` of any listed FlipStrategyFactory, when `broker` is a registered clone:
   register the strategy: a `flip_strategies` record `{ strategy, broker, owner, factory: the log's emitter, policy:
   disabled (`enabled` false, `min_eligible_filled` 0), created: the StrategyCreated's position }`. A clone may have
   several, one of each FlipStrategyFactory (5.5). One whose `broker` is not a registered clone registers nothing (5.5).

Then every log of the transaction, before or after its creation log, finds the clone and the strategy. The creation
logs themselves change nothing more (5.3, 5.5), so the policy a `PolicySet` wrote during the strategy's initialization
and the seats `DelegateAdded` wrote during the clone's are kept. Registration is a state change of the transaction's
block like any other (STATE.md 6): a rollback of the block undoes it.

## 3. Catalogue

### 3.1 Book (emitter `book`)

The 26 events of `IOloBookBase` and `IOwned2Step`. "Packed" columns refer to 3.1.1 and 3.1.2.

| Event | topic0 | Decoded fields |
| --- | --- | --- |
| `Placed(address indexed maker, uint256 packed)` | `0x7f83844ee16ab57c95950569409b49b833951c60a7115c84e39987ff2e753728` | maker; maker packed word |
| `Modified(address indexed maker, uint256 packed)` | `0x432339483776f6e7267e74f376bd6eaf0155e0b9c400b17b8e1d6fbeac911f11` | maker; maker packed word with old tick |
| `Cancelled(address indexed maker, uint256 packed)` | `0x36ea5cd5608625e789af0282eecdb4eae1cb7c1cf6d0ec3f9a84f35be850260b` | maker; maker packed word (amount: open refunded, base wei) |
| `Claimed(address indexed maker, uint256 packed, uint256 amount)` | `0x987d620f307ff6b94d58743cb7a7509f24071586a77759b77c2d4e29f75a2f9a` | maker; packed (amount: filled paid, base wei); `amount`: proceeds without the maker part |
| `Ops(address indexed maker, bytes ops)` | `0x86f39e3ee163e612125dabc54fde9c7173712b1f2d6729c0aee67d15908ce802` | maker; the stream (3.1.3) |
| `Take(uint48 indexed marketKey, address indexed taker, uint256 packed, uint256 baseAmount, uint256 quote, uint256 fee, bytes fills)` | `0x4c07ba3db217ac137e823b21232f1dc5d592a06e096514b0682c75aca3b1366f` | market key; taker; `buyBase = packed[0..7] ≠ 0` (MUST be 0 or 1), `count = packed[8..255]`; baseAmount; quote; fee; fills (3.1.4) |
| `BatchUpdated(address indexed maker, uint256 packed, uint256 word, uint256 set)` | `0x99fceb7e0de7f843a7ff80d07364bf82da8b377aa39c929313d0af88a3292cc3` | maker; batch packed word (3.1.2); word W'; set B' |
| `MarketListed(uint32 indexed marketId, address base, address quote, uint256 config)` | `0x22791d779fdf6dde978ee722bbd48f442cd63d0216ef35e14d7364a77e56dc07` | marketId; base; quote; C at version 1 |
| `ProprietaryMarketListed(uint32 indexed marketId, address indexed lister, address policy)` | `0x1cf7ebd0df34dfa912122b4e4d6b655e43fb3f89420eb75eb6f99c41d2caf2b2` | marketId; lister; policy |
| `ProprietaryListerSet(address indexed lister, bool allowed)` | `0x6842c9b6b037156aaca0fde99c99252c2900ad3c7424c93d28c7d7ae1aa83df2` | lister; allowed |
| `MarketConfigSet(uint32 indexed marketId, uint16 version, uint256 config)` | `0x8858f728c58765da9f71295b82cd76a93856fd0420308a3959652b00cf645855` | marketId; version; C |
| `PoolWarmed(uint48 indexed marketKey, uint32 from, uint256 n)` | `0x6b64c95717b24600b26cd28cd4ad47e1655e28fc43279e001a77a8fc00b83ecb` | market key; from; n (MUST be ≥ 1 and < 2^64) |
| `Deposit(address indexed user, address indexed token, uint256 amount)` | `0x5548c837ab068cf56a2c2479df0882a4922fd203edb7517321831d95078c5f62` | user; token; amount |
| `Withdraw(address indexed user, address indexed token, address to, uint256 amount)` | `0x3115d1449a7b732c986cba18244e897a450f61e1bb8d589cd2e69e6c8924f9f7` | user; token; to; amount |
| `FeesCollected(address indexed token, address to, uint256 amount)` | `0x9bcb6d1f38f6800906185471a11ede9a8e16200853225aa62558db6076490f2d` | token (0: native); to; amount |
| `Flash(address indexed borrower, address indexed token, uint256 amount)` | `0x906595173063a4a05d98c6119db3f6cab149f39633cd334c4fd39ed6705bb93b` | borrower; token; amount |
| `FeeRecipientSet(address feeRecipient)` | `0xbf9a9534339a9d6b81696e05dcfb614b7dc518a31d48be3cfb757988381fb323` | fee recipient |
| `ListingFeeSet(uint80 fee)` | `0xbda594370e092f4d9d38d9e1be37f5f224bc27cd6fc0958b42368df7e2904ea5` | fee (native wei) |
| `GlobalFeeFloorSet(uint24 feePpm)` | `0xe558cf0bb8489c74f598d3dee3551ea3ee2eb4924fac23ffa7c3b2579843f74f` | ppm |
| `PairFeeFloorSet(address indexed token0, address indexed token1, uint24 feePpm)` | `0x91c01e0cbf9328f9e4d09df2fc850c0b9cce21cad73fb023877bb87ba52f8f74` | token0 < token1 (MUST); ppm |
| `PairFeeFloorLifted(address indexed token0, address indexed token1)` | `0x92c0dc1c1b1a44c2b224ad8e4b578e1ce0c01a4f8e5099ead4cf2f996cc1cc6c` | token0 < token1 (MUST) |
| `GlobalMakerShareSet(uint16 makerShareBps)` | `0x27953b5b6bb1527b4510bd6485c67db51e23e92ebb28205810df2fc2d5611446` | bps |
| `PairMakerShareSet(address indexed token0, address indexed token1, uint16 makerShareBps)` | `0x9063a8df0506185f9e40342ac75e4ef96c9197459a33ab13b101a1e049570ebb` | token0 < token1 (MUST); bps |
| `PairMakerShareLifted(address indexed token0, address indexed token1)` | `0x6209291487cf2f5ff740df77a2a26eb5a2cbca59d1a143ef671419f6781081fb` | token0 < token1 (MUST) |
| `OwnerProposed(address indexed pending)` | `0x35b5da26a401fdbef2e1cfabeec2c10a6121d56f136be501a393c284cdd1af58` | pending (0: none) |
| `OwnerSet(address indexed owner)` | `0x50146d0e3c60aa1d17a70635b05494f864e86144a2201275021014fbf08bafe2` | owner |

#### 3.1.1 The maker packed word (Placed, Modified, Cancelled, Claimed)

| Bits | Field |
| --- | --- |
| 0-25 | tick (Modified: the new tick) |
| 26 | isBid |
| 27-31 | q (Modified: the new order's q) |
| 32-143 | amount, base wei (Placed, Modified: stored; Cancelled: open refunded; Claimed: filled paid) |
| 144-175 | pos |
| 176-191 | version |
| 192-223 | marketId |
| 224-249 | Modified: the old tick; others: MUST be 0 |
| 250-255 | MUST be 0 |

Additional checks: `q` MUST be ≤ 25 in all four events (every order's q, OI 1.2; as for take fills, 3.1.4); in
Placed and Modified, `amount` MUST be a whole multiple of `10^q`, and `amount / 10^q < 2^30`.

#### 3.1.2 The batch packed word (BatchUpdated)

| Bits | Field |
| --- | --- |
| 0-2 | kind: 0 post, 1 replace, 2 modify, 3 cancel, 4 claim (MUST be ≤ 4) |
| 3-7 | MUST be 0 |
| 8-11 | acted (mask of sub-order indices) |
| 12-127 | MUST be 0 |
| 128-143 | slot |
| 144-159 | version |
| 160-191 | marketId |
| 192-255 | MUST be 0 |

`word` and `set` are decoded per OI 2 (main word: USED bit 1, sub-order i at `2 + 61i`, side D_i at `246 + i`, bits
0 and 250-255 zero; settlement word: base_i at `30i`, USED bit 255, bits 120-254 zero). Their reserved bits MUST be
zero.

#### 3.1.3 The Ops stream

`ops = nM u8 | nM × word u256 | op*`, with the ops of OI 3.2:

| Op | Code | Bytes after the code |
| --- | --- | --- |
| PLACE | 0x01 | `c u8 \| tick u32 \| side u8 \| amount u112 \| pos u32` (pos: where it landed) |
| CANCEL | 0x02 | `c u8 \| pos u32` |
| CLAIM | 0x03 | `c u8 \| pos u32` |
| MODIFY | 0x04 | `c u8 \| pos u32 \| newTick u32 \| newAmount u112` |
| DEPOSIT | 0x05 | `tokenId u32 \| amount u128` |
| WITHDRAW | 0x06 | `tokenId u32 \| amount u128` |
| TAKE | 0x07 | `c u8 \| flags u8 \| amount u112 \| maxLeft u80 \| len u16 \| list` (`len` bytes); with REST, maxLeft's bytes are `limitTick u32 \| restPos u32` and two bytes the book does not read |

The TAKE ops (v1-core `8ae05c4`) lead the stream: the book runs each as `take` over its `list` (with REST, as
`takeThenRest`), logging its `Take` (only if it filled) and a REST's `Placed` (only if it rested) as it runs, before
the stream's `Ops`; a stream of TAKE ops alone logs no `Ops` (OI 4.3). `flags`: bit 0 buyBase; without REST (0x04),
0x02 quote mode and 0x80 fill-or-kill; with REST, the rest's probes at 0x70.

Decode errors: a code of 0 or above 7; a TAKE after an op of another code; a TAKE's `flags` that are neither a subset
of {0x01, 0x02, 0x80} nor 0x04 with a subset of {0x01, 0x70}; an op cut short, a TAKE's `list` included (a TAKE is 29
bytes and `len` more); a header running past the data; `c ≥ nM`; trailing bytes after the last op that are not a
whole op. A TAKE's `list` is not parsed, and the TAKE is not matched against the `Take` and `Placed` logged before the
`Ops`: a TAKE that filled nothing logs no `Take`, so a missing one shows no error. `side` bit 0 is the side (1 a
bid); bits 1-3 MUST be 0; bits 4-7 (probes) are ignored. Each header word is resolved when the first op that names it
is applied (OI 3.2), a TAKE not counting (4.10): a word with bits 174-223 zero is a K and names the market's version
current **at that op**; any other word is a C and names its own version. A word that names no market's version is an
inconsistent log when an op uses it.

#### 3.1.4 Take fills

`fills` is a sequence of segments `kind u8 | len u24 | records[len]` (OI 4.4):

- kind 0: records of 9 bytes `pos u32 | q u8 | units u32`; `len` MUST be a multiple of 9.
- kind 1: groups `maker 20 | slot u16 | n u8 | n × (index u8 | q u8 | units u32)`; n ≥ 1; index ≤ 3.
- any other kind, a segment with `len` 0 (the book logs no empty segment and no empty group, OI 4.4), a segment
  running past `fills`, a group running past its segment (a segment's records are exactly its `len` bytes), a record
  count different from `count`, or a Take whose `count` is 0 (a take that fills nothing logs no Take, OI 4.3), is a
  decode error. Every record's `units` MUST be ≥ 1 and `q ≤ 25`.

### 3.2 Routers (emitter: a listed router)

| Event | topic0 | Decoded fields |
| --- | --- | --- |
| `TradedOnBook(address indexed sender, uint256 dest)` | `0xdcb9d34c8860f6f65b8e5f44d26b9cf671a149de990398b9a5dd566e0bf5b8bb` | sender; of `dest` (below): recipient 0-159 (0: the sender), channel 224-247, native ETH out 255 |
| `Traded(address indexed sender, address indexed recipient, address tokenIn, address tokenOut, uint256 amounts, uint256 fromBook, uint256 flags, bytes fills)` | `0xd2f6302402be6d5d7c789bda537fb782ccee1b21b873985c79804dc925390981` | sender; recipient; tokenIn; tokenOut; `amounts`: paid 0-127, received 128-255; `fromBook`: the same two of the trade's takes; `flags`: executor 0-159, native ETH in 160, native ETH out 161, channel 162-185, bits 186-255 MUST be 0; `fills` (below) |
| `Swept(address indexed token, address indexed to, uint256 account, uint256 wallet)` | `0x8496dda4d04919fec296be83f4d7d178dafb7c0d3abe1553c092f1466e8f2928` | token; to; account; wallet |

These are the logs of v1-periphery's OloRouter (`docs/OLO_ROUTER.md`; OI 4.5). Each of its trades logs one of the first
two, its **event**: `Traded` when the trade called its executor, else `TradedOnBook`. A router of an earlier build logs
`Swept` alone. Which of the two a router is, its logs tell, trade by trade (7.3): nothing in the configuration says it.

**`dest` is the sender's own word,** a word of the call that made the trade, logged as they wrote it
(`docs/OLO_ROUTER.md`, "The entry"). The bits beside its three fields are not read. Anybody can set any of them, so none
of them makes an anomaly.

**`fills` is not read.** It is what the executor answered, in that executor's own form, and anybody can name an executor
of their own: it may have any length and hold anything. No rule of this document looks into it, so no `fills` makes an
anomaly and no number rests on it. The swap's row keeps it as it stands, its length and its first 2,048 bytes, beside
the executor's address (SCHEMA.md 4.10). Who knows the executor knows the form: PoolExecutor's is 64 bytes a part that
traded (v1-periphery `docs/POOL_EXECUTOR.md`), 32 parts in what is kept.

### 3.3 Uncross (retired)

There is no Uncross source. In v1-core `8ae05c4` an uncross is the caller's own `multicall` of two TAKE ops of opposite
sides (3.1.3; v1-periphery `docs/OLO_UNCROSS.md`, "Retired from the deploy"), and the deployments this service indexes
have no OloFlashUncross. Its takes are the caller's (7.2): two `Take`s, and no `Ops` when the stream holds nothing else.
Nothing marks them as an uncross, and no row does.

### 3.4 BrokerFactories and clones

| Emitter | Event | topic0 | Decoded fields |
| --- | --- | --- | --- |
| a listed BrokerFactory | `BrokerCreated(address indexed owner, address indexed broker)` | `0x82e236eed06c342a7b36699a4d41811b412ac571be337ec29dd1b0573187ed61` | owner; clone |
| clone | `Initialized(address indexed owner)` | `0x908408e307fc569b417f6cbec5d5a06f44a0a505ac0479b47d421a4b2fd6a1e6` | owner |
| clone | `PausedSet(bool paused)` | `0x40db37ff5c0bdc2c427fbb2078c8f24afea940abac0e3c23bb4ea3bf2da2b212` | paused |
| clone | `DelegateAdded(address indexed who, uint256 seat)` | `0xea230cdda4ad29de0529d49bb502497d3776eab9b0546fa48eeef831e34254d7` | who; seat: expiry 0-63, generation 64-127, actions 128-143, allMarkets 144, bits 145-255 MUST be 0 |
| clone | `DelegateUpdated(address indexed who, bool allMarkets, uint16 actions, uint64 expiry)` | `0xa99c0f93b1da9322c4ba316e2eeb5ea633343cf4642dfea1a40241cf6fec7287` | who; allMarkets; actions; expiry |
| clone | `DelegateRetired(address indexed who, uint64 generation)` | `0xbf6d0cd9c73cb70526621db0cd0beded27f8cb9ca79c371d7c77970787c1909b` | who; generation |
| clone | `MarketPermission(address indexed who, uint64 indexed generation, uint32 indexed marketId, bool allowed)` | `0x9ac23325071c17f430ce481c2679247542de9612d563033b4b297ba35341c955` | who; generation; marketId; allowed |
| clone | `DelegateInflowSet(address indexed who, address indexed token, uint256 remaining, uint64 generation, bool set)` | `0xcb7b946091a1219264ef86cb03afbdf66937f66380e370010282b829d4784a9b` | who; token; remaining; generation; set |
| clone | `Deposited(address indexed actor, address indexed token, uint256 amount)` | `0x8752a472e571a816aea92eec8dae9baf628e840f4929fbcc2d155e6233ff68a7` | actor; token; amount |
| clone | `Withdrew(address indexed owner, address indexed token, uint256 amount)` | `0x0472be967f9a37138dfea1875af44784cafb79f92044ab33d7d6958eddd9ca6c` | owner; token; amount |
| clone | `Rescued(address indexed owner, address indexed token, uint256 amount)` | `0x3af790fafda720819b2fc6e15090606e81154e0ac9a92d38ecad006d99d20ecc` | owner; token; amount |
| clone | `NoncesInvalidated(address indexed signer, uint256 next)` | `0xaefdcbe44d08205b5c786d467d3fca2574658a4eaec5260b508e4a9a8191c9ee` | signer; next |

The clones are v1-periphery's Broker (`src/broker/Broker.sol`), made by a listed BrokerFactory (CONFIG.md 5). A
clone of a factory that is not listed stays on chain unregistered, its book activity its own (1.4). The Broker has no
per-delegate cap: it never logs `DelegateInflowSet`, an earlier Broker's event, so a delegate's `inflow` stays empty and
a `Deposited` by a delegate changes no seat (5.4). An operator's pair entry on a paused clone reverts with `NotOperator`
rather than `Paused`: a revert logs nothing and changes no state.

### 3.5 FlipStrategyFactories and strategies

| Emitter | Event | topic0 | Decoded fields |
| --- | --- | --- | --- |
| a listed FlipStrategyFactory | `StrategyCreated(address indexed owner, address indexed broker, address indexed strategy)` | `0x27b29fd8831617ae32cc016e8e7b6f137c66cffd9bd505cd913acc6c0eeb8449` | owner; clone; strategy |
| strategy | `Initialized(address indexed owner, address indexed broker)` | `0x3cd5ec01b1ae7cfec6ca1863e2cd6aa25d6d1702825803ff2b7cc95010fffdc2` | owner; clone |
| strategy | `PolicySet((bool,uint112) policy)` | `0x93fc2589905b129a20b6fbe7511e20c5e14436885e56ffe7c9d5093b63fae0a5` | enabled; minEligibleFilled (two static words) |
| strategy | `PairSet(uint32 indexed pairId, uint256 pair)` | `0x809a2afd0dd16c83fed1408d710e835175f9ce9df58e16776bce74b78bc171b2` | pairId; the **pair word**: bidPos 0-31, askPos 32-63, bidTick 64-89, askTick 90-115, bits 116-175 MUST be 0, marketId 176-207, version 208-223, bits 224-255 MUST be 0 |
| strategy | `PairCancelled(uint32 indexed pairId, uint256 pair)` | `0xde1e1325b6b53d85fff35c805511080fbe803a603595f834cf4cf945bf8a9bfe` | pairId; the pair word, as `PairSet`'s |
| strategy | `Flipped(address indexed caller, uint32 indexed pairId, uint256 leg)` | `0x0ec7138e88e68ca5b520eee64b1a9486e8ba2e0fd025abdb339d15070783429a` | caller; pairId; the **leg word**: tick 0-25, isBid 26, amount 27-138 (base wei, stored), bits 139-143 MUST be 0, pos 144-175, marketId 176-207, version 208-223, fromVersion 224-239 (the version its fills were in), bits 240-255 MUST be 0 |

These are v1-periphery's FlipStrategy (Flip to Make pairs, OI 4.5; BROKER_HOSTING "FlipStrategy"). A strategy of
an earlier FlipStrategyFactory logs `Flipped` under the same topic 0 with another meaning, and other `PolicySet` fields:
such a factory is never listed (CONFIG.md 5).

### 3.6 Tokens

| Emitter | Event | topic0 | Decoded fields |
| --- | --- | --- | --- |
| any (F8, F9) | `Transfer(address indexed from, address indexed to, uint256 value)` | `0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef` | from; to; value |

A Transfer log that does not decode as above (a non-standard token: three topics but a different data length, or
four topics as ERC-721 logs) is not a decode error: it is dropped, because F8 and F9 match every contract on the
chain. Every other source's decode errors stop the chain (1.5).

## 4. Book events: effects

Each subsection lists, in order: checks (an inconsistent log when one fails), state changes, rows written, touched
accounts. "The order" of a pool event is the position `(marketId, version, pos)` of its packed word; its record is
that position's current incarnation. Fee and share are always the order's version's (its C, OI 1.1).

### 4.1 MarketListed

Checks: `marketId` = the number of listed markets + 1; C's structure (OI 1.1: bits 170-173 zero except bit 170 for a
proprietary listing, spacing in {1, 10, 100, 1000}, distinct nonzero token ids, feePpm ≤ 1,000,000, makerBps ≤
10,000, version = 1, C's marketId = `marketId`); C's baseId and quoteId equal the ids the registry assigns to `base`
and `quote` (registering new ones in this order: base, then quote, OI 1.3); C's feePpm ≥ the pair's floor when its
floor is set, else ≥ the global floor; C's makerBps = the pair's share when its share is set, else the global share
(the pair being `pair_defaults` of the two addresses sorted, the global values `book_settings`', all as they stand at
this log: OI 1.7, 5.2). Both listing entries, `listMarketQuote` and `listMarketQuoteProprietary`, log this event and
meet these rules (v1-core `8ae05c4`, `OloBookExt._list`).

State: register the tokens; create the market (K = C with bits 174-223 cleared, version 1 current); `nativeFees +=
listingFee`.

Rows: `markets` (insert), `market_versions` (version 1, cause `listing`), `tokens` (one per newly registered token;
its `symbol`, `name`, `decimals` are read by the writer before the commit and set as part of this block's state,
SYNC.md 5.3; a follower or a thick client takes them from this block's message, API.md 4.3).

Touched: none.

### 4.2 ProprietaryMarketListed

`listMarketQuoteProprietary` logs `MarketListed`, then `PoolWarmed` when it warms positions, then
`ProprietaryMarketListed` (v1-core `8ae05c4`, `OloBookExt._list`): other book logs can sit between the listing and this
log.

Checks: the market exists; it was listed in this transaction (its `MarketListed` is an earlier log of it); its C has
bit 170 set; its `proprietary_lister` is not set yet.

State and rows: `markets.proprietary_lister`, `markets.proprietary_policy` set.

The epilogue checks the converse (7.6): every market listed in the transaction with bit 170 set has had its
`ProprietaryMarketListed`.

### 4.3 ProprietaryListerSet

No state, no rows. (Who may list proprietary markets reaches no read of this service.)

### 4.4 MarketConfigSet

Checks: the market exists; `version` = current + 1; C's version field = `version`; C's K and marketId = the market's;
exactly one of feePpm and makerBps differs from the current version's.

State: add the version, make it current.

Rows: `market_versions` (cause `fee` or `share`, whichever differs); `markets.current_version`.

### 4.5 PoolWarmed

Checks: the market key names an existing version.

State: positions `from .. from + n − 1` (mod 2^32) of that version marked used. A version has 2^32 positions, so the
range stored is `n' = min(n, 2^32)` long: an `n` above 2^32 (possible only from `setMarketFee`, whose `n` is any
uint64, OI 4.2) warms every position, the chain's loop wrapping past 2^32 − 1 to 0 (v1-core `8ae05c4`,
`OloBookExt._warmPool`). A range that passes 2^32 − 1 is stored as two ranges, `(0, n' − (2^32 − from))` and
`(from, 2^32 − from)`; any other as `(from, n')`. Every range stored for this log has the log's position as its
`made`, and a version's list is ordered by `(made, from)` ascending (STATE.md 2): the logs' order, and the two parts of
one log with the one from 0 first.

Rows: `warm_ranges` (one or two inserts).

### 4.6 Placed

Logged by `place`, by the rest of `takeThenRest`, and by the rest of a multicall TAKE op with REST (v1-core `8ae05c4`,
3.1.3: after the op's `Take`, before the stream's `Ops`). The rules are the same for all three.

Checks: the market key's version is the market's current version; the position is not live (its open and unclaimed
are 0); the tick is a maker tick of the market (OI 1.2) and the stored amount meets minQuote.

State: OI 5.2 Placed. A new record: incarnation = the position's previous + 1; `maker` = the event's; `owner` =
`attr(maker)`; side, tick, q from the word; `placed_tick` = tick; `placed_amount` = `open` = amount; `unclaimed` =
`filled_total` = `claimed_total` = `maker_part_total` = 0, and the four proceeds and refund totals 0 (1.7); `last_fill`
= none; `modifications` = 0; status `open`; queue ordinal = this log's ordinal (sub 0); `created_*` = this log; Saved vs
taking reference = the value computed for this placement before the block (ALGORITHMS.md 8.2).

Rows: `pool_orders` (insert).

Touched: `(maker, baseId)`, `(maker, quoteId)`.

### 4.7 Claimed

Checks: the order is live; its `unclaimed > 0` and equals the packed amount; the event `amount` equals the proceeds of
settle.

State: settle(r) (1.8). If `open = 0`, end(r, `claimed`, this log) (it may be continued by the next book log: 4.8, 4.9);
else its status is recomputed (1.7).

Rows: `order_events` (kind `claim`, 4.13), `pool_orders` (update).

Touched: `(maker, baseId)`, `(maker, quoteId)`.

### 4.8 Cancelled

Checks: the order is live, or just claimed (1.8); the packed amount equals its `open` (0 when just claimed).

State: when just claimed, reopen(r). If `unclaimed > 0`, settle(r) (no Claimed was logged for it; the cancel's row
carries it). Then `refund = ask: open; bid: quoteDown(open, t)`; add_refund(r, refund) (1.7); `open = 0`; end(r,
`cancelled`, this log). A cancel of a fully filled order is thus `cancelled`, not `claimed` (OI 5.3: "the Cancelled
decides"), and its `closed_*` are the Cancelled's.

Rows: `order_events` (kind `cancel`, with the settle's fields when one happened), `pool_orders` (update).

Touched: `(maker, baseId)`, `(maker, quoteId)`.

### 4.9 Modified

Checks: the market key's version is current; the order is live, or just claimed (1.8); the packed old tick equals the
order's tick; the new tick is a maker tick; and, unless the order is kept (`t' = t` and `s = o`, below), the new stored
amount meets minQuote. A kept order's stored amount need only be above 0 (v1-core `8ae05c4`: a take can leave an order
worth less than minQuote, and a modify that only settles its fills keeps it resting as it is).

State: when just claimed, reopen(r). If `unclaimed > 0`, settle(r) (no Claimed logged). Then, with `o = open` (0 when
just claimed), `s` the new stored amount, `t` the old tick, `t'` the new:

```
kept   = (t' = t and s = o)          (only possible after a settle: OI 5.2)
refund = kept: 0   ask: o    bid: quoteDown(o, t)
escrow = kept: 0   ask: s    bid: quoteUp(s, t')
```

The chain moves only the difference `escrow − refund` (OI 5.4); the row keeps both parts, so either side of it can be
read without the other's tick. add_refund(r, refund) (1.7).

Record (same incarnation): `tick = t'`, `q` = the event's, `open = s`; `modifications += 1`; Saved vs taking
reference cleared (ALGORITHMS.md 8.1); status recomputed (1.7: `open > 0`, so `open` or `partially_filled`). Queue
ordinal: set to this log's ordinal when `t' ≠ t` or `s > o`, else kept (OI 7, last paragraph); a just claimed order
has `o = 0`, so it always takes a new one.

Rows: `order_events` (kind `modify`), `pool_orders` (update).

Touched: `(maker, baseId)`, `(maker, quoteId)`.

### 4.10 Ops

The stream's ops are applied in order, each with its `sub_index` (1.2), each as the single-order event it mirrors:

| Op | Applied as | Differences |
| --- | --- | --- |
| PLACE | 4.6 | the market from the header word (current version required); `q, units = toUnits(amount)`, stored = `units × 10^q`; pos = the logged pos; ordinal sub = op index |
| CANCEL | 4.8 | the order of the header word's version at `pos`, live (never just claimed, 1.8); no packed amount to check |
| CLAIM | 4.7 | no amounts to check; the order MUST have `unclaimed > 0` |
| MODIFY | 4.9 | the order live (never just claimed, 1.8); `q, units = toUnits(newAmount)`; no old tick to check; a kept order needs `unclaimed > 0` before it, and is exempt from minQuote as in 4.9 |
| DEPOSIT, WITHDRAW | touched only | `(maker, tokenId)`; the token id MUST be registered |
| TAKE | skipped | its 29 bytes and `len` are passed over; its `Take` (only if it filled) and a REST's `Placed` (only if it rested) were applied before this log, as 4.11 and 4.6; it resolves no header word and adds no touched pair (its `Take` and `Placed` added the taker's) |

A CANCEL or MODIFY of an order with `unclaimed > 0` writes two `order_events` rows: the settle as kind `claim` (seq 0)
and the op's own row (seq 1), both at the op's sub_index. Touched: `(maker, baseId)`, `(maker, quoteId)` of every
market a PLACE, CANCEL, CLAIM or MODIFY used, and the DEPOSIT and WITHDRAW pairs.

### 4.11 Take

Parse `fills` (3.1.4). Then, in record order, each record in the version the market key names:

- pool `(pos, q, units)`: the position is live, `isBid ≠ buyBase`, its q equals the record's, `units ≤` its open
  units. Then `open −= units × 10^q`, `unclaimed += units × 10^q`, `filled_total += units × 10^q`, `last_fill` = (this
  log's block, its log index, the record's index, the block's time, the transaction); status recomputed.
- batch `(maker, slot, index, q, units)`: the sub-order is live, its side `D_i ≠ buyBase`, its q equals the record's,
  `units ≤` its open units. Then `open_i −= units` in the main word only (OI 5.2), and on the record `open −= units ×
  10^q`, `unclaimed += units × 10^q`, `filled_total += units × 10^q`, `last_fill` as for a pool record; status
  recomputed.

Checks over the take: `Σ units × 10^q = baseAmount`; `quote` and `fee` equal the exact sum's (OI 3, 5.6):

```
Q    = Σ over records of units × 10^q × P(tick of the order filled)        (exact rational)
quote = buy: ceil(Q)   sell: floor(Q)
fee   = ceil(Q × feePpm / 10^6)
```

Rows:

- `takes` (one): market, version, taker, `owner` (section 7.2), `is_buy = buyBase`, base, quote, fee, `fill_count =
  count`, `first_tick`, `last_tick` (the ticks of the first and last record's orders), router columns (7.3).
- `fills` (one per record, `sub_index` = the record's index): the order's identity and incarnation, `maker` (the
  pool position's owner or the group's maker), `owner = attr(maker)`, q, units, tick, `open_after` and
  `unclaimed_after` (the record's values after this fill), `self_trade` (7.2).
- `pool_orders`, `batch_orders` (updates).

State outside the tables: the take is appended to the market's 24-hour window (STATE.md 4).

Touched: `(taker, baseId)`, `(taker, quoteId)`.

### 4.12 BatchUpdated

Notation: the slot `(marketId, version, maker, slot)` from the packed word; W, B its words before (0, 0 if never
seen); W', B' the event's `word` and `set`; `live(W)`, `filled(W, B)` as OI 2; for index i: `tick_i, q_i, open_i` of
W's sub-order i, `base_i` of B, `D_i` its side; the primed names the same in W', B'.

Sets by kind (OI 5.2): post `R = acted` (requires `live(W) = 0`); replace `S = live(W)`, `R = acted`; modify `S =
acted ∩ live(W)`, `R = acted`; cancel `S = acted` (requires `acted ⊆ live(W)`, nonzero); claim `K = acted` (requires
`acted = filled(W, B)`, nonzero). Post, replace and modify require the slot's version to be current.

Per index i, in ascending order:

```
fills_i  = (base_i − open_i) × 10^q_i                        (i ∈ S ∪ K; 0 if none)
fee_i    = feeDown(fills_i, tick_i, feePpm)
proc_i   = ask (D_i = 0): quoteDown(fills_i, tick_i)    bid: fills_i
refund_i = i ∈ S: ask: open_i × 10^q_i   bid: quoteDown(open_i × 10^q_i, tick_i)
stored_i = i ∈ R: open'_i × 10^q'_i
escrow_i = i ∈ R: ask (D'_i = 0): stored_i   bid: quoteUp(stored_i, tick'_i)
kept_i   = kind = modify, i ∈ S ∩ R, base_i ≠ open_i, tick'_i = tick_i, stored_i = open_i × 10^q_i, D'_i = D_i
give_i   = kept_i and bid: quoteUp(stored_i, tick_i) − quoteDown(stored_i, tick_i)
```

For a kept sub-order the refund and the escrow cancel: `refund_i = escrow_i = 0` and the give-back `give_i` is paid
instead. Then, over the call:

```
F      = Σ fee_i                                     (over i ∈ S ∪ K)
part   = floor(F × makerBps / 10,000)                (the chain's one maker part for the call)
pot[quoteId] += F − part
part_i = split(part, fee)                            (ALGORITHMS.md 6.1)
```

`split` gives each paid sub-order its share of `part` in proportion to its fee, flooring, then hands the remainder to
the largest fees first, never more than a sub-order's own fee (ALGORITHMS.md 6.1). The chain pays one `part` for the
call; the `part_i` are this design's allocation of it, so that a sub-order's rebate is defined [product].

Call-level checks (book state: a failure pauses the chain, 1.5): `Σ part_i = part`; every `part_i ≤ fee_i`;
`Σ (fee_i − part_i) = F − part`, the pot's increase.

Checks: the expected words, built as OI 5.2 (main word from `USED | sides of W'` for post and replace, else W;
settlement word from USED for a post or a replace of a slot with nothing live, else B; per index S → empty, base
left; K → `base_i := open_i`, empty if `open_i = 0`; R → W'`s sub-order and side, `base_i := units`), MUST equal W',
and B' at the indices live in W'. Every rested sub-order is on a maker tick and meets minQuote, but a kept one
(`kept_i`), whose `stored_i` need only be above 0 (v1-core `8ae05c4`, as 4.9); a modify's rested
sub-order differs from W's in tick, stored amount or side unless it had fills.

Records, per index:

| Case | Old record (the index's current incarnation) | New record |
| --- | --- | --- |
| i ∈ K | `unclaimed −` fills; `claimed_total +=` fills; add_proceeds(r, `proc_i`) (1.7); `maker_part_total += part_i`; ends with status `settled` if `open_i = 0` | none |
| i ∈ S, not (kind = modify and i ∈ R) | pays fills as K; add_refund(r, `refund_i`); `open = 0`; ends: status `settled` if `filled_total > 0`, else `cancelled` | none |
| kind = modify, i ∈ S ∩ R | pays fills as K; add_refund(r, `refund_i`) with its side before the call (as 4.9 counts a pool modify's refund); then continues (same incarnation): tick, q, side, `open` from W'; `modifications += 1`; status recomputed | none |
| i ∈ R, not continued | none | incarnation + 1; as 4.6's record from W' (`placed_amount = stored_i`); ordinal per OI 7 |

Queue ordinals and crossing classes follow OI 7 and STATE.md 5 (a replace's new incarnation inherits the ordinal when
OI 7 rule 3 keeps it; every old record the call ends gets `queue` None, 1.8).

Rows: `order_events`, one per (index, record) touched, kind `batch_<kind>`: seq 0 for the old record's row, seq 1
for the new record's row (a continued modify writes one row, seq 0). A post rests only at empty indices, so each of
its rows is a new record's, seq 1, with no seq 0 row before it (there is no old record); the same holds for an index
that a replace or a modify rests with nothing live there before the call. The old record's row carries `filled_paid =
fills_i`, `proceeds = proc_i`, `fee = fee_i`, `maker_part = part_i`, `refund = refund_i`, `give_back = give_i`, and,
for a continued modify, `escrow = escrow_i` and the after-values; the new record's row carries `escrow = escrow_i`
and the after-values, every settle field 0. `batch_orders` (insert and update); `batch_slots` (W', B',
`update_count + 1`). A kept sub-order's row has `refund = escrow = 0` and its `give_back`.

`batch_updates` (SCHEMA.md 4.7), one row for the call: the slot, kind, acted, the words before (W, B: the slot's as
the state held them, takes since the last BatchUpdated included) and after (W', B'), and the call's `fee = F` and
`maker_part = part`, the chain's exact values that the sub-order rows split.

Touched: `(maker, baseId)`, `(maker, quoteId)`.

### 4.13 Rows of pool settles: summary

| Event | `order_events` kind | seq | filled_paid / proceeds / fee / maker_part | refund | escrow | tick, open before and after |
| --- | --- | --- | --- | --- | --- | --- |
| Claimed | claim | 0 | the settle | 0 | 0 | unchanged tick and open; when it ends the record (nothing open), no order after (SCHEMA.md 4.3) |
| Cancelled | cancel | 0 | the settle when `unclaimed > 0`, else 0 | the refund | 0 | open before → 0 |
| Modified | modify | 0 | the settle when `unclaimed > 0`, else 0 | refund (4.9) | escrow (4.9) | tick and open before → after |
| Ops CANCEL / MODIFY with fills | claim, then cancel / modify | 0, 1 | on the claim row | on the cancel / modify row | on the modify row | on the cancel / modify row |

A direct `cancel` or `modify` call logs Claimed first (OI 4.3); that Claimed writes its own `claim` row at its own
log, and the Cancelled or Modified then finds `unclaimed = 0` (and, for a fully filled order, the record just claimed:
1.8). `call_log_index` (SCHEMA.md 4.3) groups them: a Cancelled or Modified whose previous book log (1.3) is a Claimed
of the same order gets the Claimed's log index; every other row gets its own log's.

### 4.14 Deposit, Withdraw, Flash

No state change in this service (OI 5.2: balances are read from the chain), no rows.

Touched: Deposit `(user, token)`; Withdraw `(user, token)`; Flash `(borrower, token)`.

### 4.15 FeesCollected

Checks: a token ≠ 0 is in the state's token registry. `collectFees` of a token no listing registered reverts with
UnknownToken (OI 3), so the book never logs one; a FeesCollected for it is an inconsistent log, which pauses the
chain (1.5).

State: token ≠ 0: `pot[tokenId] = 0`, which removes the pot (a pot of 0 has no entry, STATE.md 8.1); token = 0:
`nativeFees = 0`. Rows: `fee_pots` (delete, when the pot had a row) or `book_settings` (update).

### 4.16 Settings

| Event | State and row |
| --- | --- |
| FeeRecipientSet | `book_settings.fee_recipient` |
| ListingFeeSet | `book_settings.listing_fee` |
| GlobalFeeFloorSet | `book_settings.global_fee_floor_ppm` (the book's first one is its constructor's) |
| GlobalMakerShareSet | `book_settings.global_maker_bps` |
| PairFeeFloorSet / Lifted | `pair_defaults` (token0, token1): `floor_ppm`, `floor_set` true / `floor_ppm` 0, `floor_set` false; the row is deleted when neither is set |
| PairMakerShareSet / Lifted | the same for `maker_bps`, `share_set` |
| OwnerProposed | `book_settings.pending_owner` (0 stored as null) |
| OwnerSet | `book_settings.owner`, `pending_owner` null |

The book's settings before its first log are its constructor's (OI 4): owner = the deployer, share 0, listing fee 0,
no pair defaults. The deployer is read once, at the deployment's first start, as the `from` of the book's deployment
transaction, and that start writes these settings as the `book_settings` row (SYNC.md 2.4, 7.1). An import from a
snapshot takes them from the snapshot.

## 5. Periphery events: effects

### 5.1 A router's events

No state. `TradedOnBook` and `Traded` are read by the epilogue: whose the trade's takes are (7.2), how their money moved
and the trade's row (7.3). `Swept` has no rows. (The book `Withdraw`s of a trade and of a sweep are applied as 4.14.)

### 5.2 Uncrossed (retired)

No source logs it (3.3).

### 5.3 BrokerCreated

The clone was registered by its transaction's prologue (2.1), from this log. No check. State and rows: none beyond the
registration (`brokers` insert); the clone is in F5 for the whole range (2).

### 5.4 Clone events

All checks: the emitter is a registered clone (it was registered at the start of its creation transaction, so its
initialization logs pass). A failed check is an anomaly (1.5): the row named below is not changed.

| Event | Checks | State and row (`brokers`, `broker_delegates`) |
| --- | --- | --- |
| Initialized(owner) | owner = the clone's owner | none |
| PausedSet(paused) | | `brokers.paused` |
| DelegateAdded(who, seat) | | upsert `(clone, who)`: generation, expiry, actions (as logged: the clone logs a factory seat's 0 as every action, `ACT_ALL` = 63), all_markets from the seat; `retired` false; `market_permissions` and `inflow` reset to empty. A seat's generation is one more than the last seating of `who` on the clone, so a first seating's is 1 (BrokerDelegates `_seat`) |
| DelegateUpdated(who, ...) | the seat exists | all_markets, actions, expiry |
| DelegateRetired(who, generation) | generation = the seat's | `retired` true |
| MarketPermission(who, generation, marketId, allowed) | | when generation = the seat's: `market_permissions[marketId] = allowed`; else ignored |
| DelegateInflowSet(who, token, remaining, generation, set) | | when generation = the seat's: `inflow[token] = {remaining, set}`; else ignored |
| Deposited(actor, token, amount) | | when `actor` has a seat on the clone whose `inflow[token]` has `set` true: `inflow[token].remaining −= amount`. The clone spends the cap of the seat's current generation before the pull, and the state keeps only that generation's caps. An amount above `remaining` is an anomaly, and the seat is not changed. The money itself is counted from the Transfer (7.4), never from this event |
| Withdrew, Rescued, NoncesInvalidated | | none (money is counted from Transfers, 7.4) |

### 5.5 StrategyCreated

A FlipStrategyFactory makes at most one strategy a broker (v1-periphery `src/hosting/FlipStrategyFactory.sol`):
`createModule` while its BrokerFactory makes the clone (`createWith`, 2.1), and `create(broker)` by the broker's owner.
`create` checks what the broker answers, its `owner()` the caller and its `factory()` that BrokerFactory, not that the
BrokerFactory made it: a contract that answers so has a strategy too, and logs nothing a clone logs. Several
FlipStrategyFactories may serve one BrokerFactory, and a clone may have a strategy of each.

The strategy was registered by its transaction's prologue (2.1), its broker being a registered clone. A
`StrategyCreated` of any other broker is an anomaly: it registered nothing, no strategy and no F7 address, since no read
adds it (2.1, "Creations of a read"), so the strategy's own logs are never fetched. A registered strategy's flips,
flip-pending fills and Hosting numbers are computed (ALGORITHMS.md 7.3, 11).

The strategy is in F7 for the whole range (2).

### 5.6 Strategy events

All checks: the emitter is a registered strategy `S`, of clone `c`. A failed check is an anomaly (1.5): the state and
the rows named below are not changed.

**Pairs and legs** (OI 4.5; BROKER_HOSTING "FlipStrategy"). A pair `(S, pairId)` is a bid leg and an ask leg of one
version of one market, `bidTick < askTick`, each the other's flip-to order: a flip claims one leg's fills and grows the
other leg by them. Its legs are orders of `c`. The strategy records, per version and position, the pair whose leg it
last rested there (`legPairOf`), and never clears it; the state keeps the same record, the **bindings** (STATE.md 2),
each strategy's apart. A position that `S` bound to a pair holds the pair's leg on a side when `c`'s live record there
is on that side, at the pair's tick for it, in the pair's version; any other order there, or none, leaves that leg
empty. This says whose leg an order is now, what the contract would act on. An order can be a leg of a pair of each of
two strategies of `c`, when one rested it where the other's leg used to rest (ALGORITHMS.md 7.3, "Several strategies").

**An order's pair** is another question: the pair the order was placed for. The pair log that binds a new record, a
`PairSet` or a `Flipped` of the transaction that created it, writes the pair `(S, pairId)` on the record
(`PoolOrder.pair`, STATE.md 2), and nothing changes it later: not a flip that grows the order, an amend, a claim or a
cancel, nor what becomes of the pair or of the position. A record that no pair log binds has none: it is an order the
clone placed itself, wherever it rests. So such an order where a live pair's leg would rest is of no pair, though the
strategy takes it for that leg; and an order its pair left behind is still of that pair [product].

**Which records a pair log binds.** To **bind** a record to a pair of `S` is to set S's binding of the record's market,
version and position to the pair's id, and to write the pair on the record; a record is bound once at most. The strategy
binds a leg when it places it, not when it modifies it, and its log does not say which it did. But it places or modifies
a pair's legs directly before it logs the pair: the bid, then the ask, or, in a move into a newer version, the ask, then
the bid. Three pairs or more hosted without probes go as a stream: `Ops` logs of PLACE ops alone, then the pairs' logs
in a row (FlipStrategy `hostPairs`, `_hostStream`, `_movePair`). So the **clone's logs**, the transaction's book logs
before the pair log whose caller (7.4) is `c`, tell it. A `Placed` or a `Modified` is **at a leg** when it is of the
leg's market and version, at its position, on its side and at its tick (a `Modified`'s new tick).

1. **`Flipped`** binds its leg's record when the last of the clone's logs is that record's `Placed`. A leg that only
   grew was modified, and nothing is bound.
2. **One `PairSet`.** The **second** leg is the ask, or, in a move (a version newer than the one the pair lives in), the
   bid; the **first** is the other. The last of the clone's logs is the second leg's when it is at that leg. The log
   before it, or the last itself when it was not the second leg's, is the first leg's when it is at that one. A
   `Claimed` right before a `Modified` of the same order is part of the modify, and is passed over with it. A leg whose
   log is a `Placed` has its record bound, unless a pair log bound it before.
3. **A run of `PairSet`s:** two or more of `S` that each start a new pair, at log indices that follow one another, are
   one stream. Its records are those that whole `Ops` logs of PLACE ops alone created, in the ops' order: the last of
   the clone's logs, and, as long as no deal fits, the next before as well. All the records are **dealt** to the pairs,
   both in their order, one or two each: the pair's bid leg's, its ask leg's, or both in that order. No deal fits before
   all of the stream's logs are taken in, and one always fits then. When several fit, the one that gives two to the
   first pair on which they differ is taken. Each `PairSet` binds the records dealt to its pair (the run is read ahead,
   from the transaction's logs).
4. **When no deal fits,** the pairs are set all the same, no record is bound, and one anomaly, `pair_mismatch`, stands
   at the run's first log. The contracts never make such a run (VERIFICATION.md 1, "What a listed contract keeps").

**What the logs do not tell.** Two shapes, which only the contract's `legPairOf` would settle:

- **An order the clone placed itself, directly before** the strategy hosts, amends or relocates a pair that names its
  position, on its side and at its tick, without placing a leg there: the order is taken for the leg. A run is never
  read so.
- **Two positions, each named by two pairs of one run,** as in (bid 1, ask 10), (bid 2, ask 10), (bid 2, ask 3): two
  deals can fit.

The order then has a wrong pair, and its position a wrong binding: a flip-pending leg can be shown whose flip does
nothing on the chain, and when the pair whose leg it is on the chain moves later, the `grown_by` of that leg is its
whole amount, not what the flip added. The book's state, the balances and the money attributed do not rest on it.

| Event | Checks | State and rows |
| --- | --- | --- |
| Initialized(owner, broker) | they equal the strategy's registration | none |
| PolicySet(policy) | | `enabled` and `min_eligible_filled` of `flip_strategies` (a `PolicySet` of the strategy's initialization, before its `StrategyCreated`, included) |
| PairSet(pairId, pair) | `bidTick < askTick`; `bidPos ≠ askPos`; the market listed and `version` one of its versions | the pair upserted from the word: market, version, positions, ticks. A new pair starts with flip counts 0; a pair amended, relocated or moved keeps its counts. A move into the current version (`relocatePair`, or a flip of an older version's pair) keeps its pair id, so it is the same pair with a new version, never a retirement. The records it binds, above: each one's `pair`, and its position's binding. A `flip_pair_events` row (below). |
| PairCancelled(pairId, pair) | the pair is live and the word equals it (market, version, positions, ticks) | the pair's only retirement: removed from the state; the strategy's `retired_flips += bid flips + ask flips` and `retired_round_trips += min(bid flips, ask flips)`, so its counts stay (ALGORITHMS.md 11.4). Its bindings stay, as the strategy's do. A `flip_pair_events` row (below) |
| Flipped(caller, pairId, leg) | `1 ≤ fromVersion ≤ version`; `version` is the market's current version; the pair is live at the leg's tick on the leg's side, in `version` when `fromVersion = version`, and in `fromVersion` when `fromVersion < version`: a move logs each leg it grew before the `PairSet` that moves the pair into `version` (FlipStrategy `_movePair`); `c`'s live record at `(marketId, version, pos)` is on that side at that tick, its `open` the leg's amount, and a `Placed` or `Modified` of `c` in this transaction made or changed it | a `flips` row (below); the pair's flip count of the leg's side + 1; the record it binds, above: its `pair`, and its position's binding |

A `Flipped` logs one leg grown: its stored amount is larger than before the flip, and a flip of a pair whose legs both
filled logs two (BROKER_HOSTING "Both legs filled"). The `flips` row holds the strategy, the caller, the pair, the leg
(`(marketId, version, pos, incarnation)` of its record, side, tick, `amount`), `from_version`, and:

- `grown_by` = `amount` − `before`, where `before` is the leg's `open` just before this flip changed it, as FlipStrategy
  compares it (`_flipPair`, `_restMoved`): the `open` that the last `Modified` of the leg's record in this transaction
  replaced (4.9's `o`); 0 when a `Placed` made the record and the pair did not move; in a move (`fromVersion <
  version`), the `open` of the pair's leg on that side in `fromVersion` just before the move's own `Cancelled` of it
  ("Whose cancel it was", below), 0 when there is none. A take of the leg earlier in the same transaction is so left
  out, as the strategy leaves it out. A `Flipped` logs a leg whose stored amount grew, so `grown_by > 0`: a `Flipped`
  whose `grown_by` would be 0 or less is an anomaly (1.5), and no row is written;
- `round_trip`: true when the count just raised the pair's `min(bid flips, ask flips)` by one. A pair's round trips are
  a flip into each of its legs, once each (ALGORITHMS.md 11.4), so a strategy's rows with `round_trip` count them.

**Whose cancel it was.** `cancelPairs` and a move cancel a pair's live legs right before they log the pair. So a cancel
that ended a leg belongs to the first move or `PairCancelled` after it whose pair had the leg. A pair of another
strategy with the same leg that moves or is cancelled later in the transaction found it empty: its amount before is 0.

The logs do not always tell the strategy's cancel from the clone's own. When the clone itself cancels a leg and, later
in the same transaction, its pair moves or is cancelled, the strategy found the leg empty. A `PairCancelled` does not
say so: the clone's cancel is taken for the strategy's, and the leg's amount before is then too high. A `Flipped` of a
move says it by its `amount`. What a move rests is made of the leg's own open and of `f`, the fills that it settled of
the pair's other leg (FlipStrategy `_movePair`): a leg with `x` open is stored as

```
rests(x) = ask: stored(min(x + f, 2^112 − 1))
           bid: stored(min(floor((quoteDown(x, bidTick) + quoteDown(f, askTick)) / P(bidTick)), 2^112 − 1))
```

with `stored(a)` = `units × 10^q` of `toUnits(a)` (OI 1.2), and `f` the `filled_paid` of the last `order_events` row
with `filled_paid > 0`, before the `Flipped` in its transaction, at the other leg's position in `fromVersion`; 0 without
one. So a cancel that ended the leg with `o` open was the clone's own, and `before` is 0, when `o ≥ amount`, since the
leg grew, or when `rests(0) = amount` and `rests(o) ≠ amount`. Any other is the move's, and `before` is `o`; also where
`rests(0)` and `rests(o)` are both `amount`, `o` being lost in the rounding of what an order stores.

**Pair rows.** Each `PairSet` and each `PairCancelled` that passes its checks writes one `flip_pair_events` row
(SCHEMA.md 4.9): the strategy, its clone `c` and its owner, the pair id, the log's pair word (market, version,
positions, ticks), the row's kind, and the two legs' amounts, base wei as stored. The kind is decided as the log is
applied, from the pair as the state held it just before:

| Kind | When |
| --- | --- |
| `hosted` (0) | a `PairSet` of a pair id that is not live in `S` (`hostPairs`: the strategy never reuses an id) |
| `updated` (1) | any other `PairSet` of a live pair, its `version` not newer than the one it lives in (FlipStrategy logs only that version: an `amendPair`, or a `relocatePair` of a pair of the market's current version). The logs do not tell those two apart, so they are one kind |
| `moved` (2) | a `PairSet` of a live pair whose `version` is newer than the one it lives in: a flip's move, or a `relocatePair` of an older version's pair |
| `cancelled` (3) | a `PairCancelled` |

- A `PairSet` row holds each leg's `open` right after the log: the pair's leg on that side as "Pairs and legs" above
  defines it, the log's own bindings made; 0 for an empty leg. `hostPairs`, `amendPair` and a move log the `Placed`,
  `Modified` or Ops of their legs before the `PairSet`, so the records are there. A `relocatePair` of a pair of the
  current version logs its `PairSet` before the flip that rests an empty leg, so that leg is 0 in its row, and its
  `Flipped` row holds what the flip rested.
- A `PairCancelled` row holds each leg's `open` just before its own `Cancelled` or Ops CANCEL op ("Whose cancel it
  was", above), what the cancel returned; 0 for a leg that was empty, which no cancel of its own ended. `cancelPairs`
  cancels the legs before it logs `PairCancelled` (under `Internal` settlement, several pairs' legs in one Ops log,
  then their `PairCancelled`s), so the legs are no longer live when it is applied. While a transaction is applied,
  every pool record that a `Cancelled` or an Ops CANCEL ended in it is kept, with its `open` just before that cancel,
  in a second list (not state; dropped at the epilogue). The leg on a side is that list's
  record of `c` at the pair's position for the side, on that side, at the pair's tick for it, in the pair's version,
  at a position bound to the pair. The fills a cancel settled are its record's own `claim` row (4.13), not this
  row's. A pair of another strategy whose leg the same order was stays live, that leg empty.

These rows change no state, so no hash, snapshot or stream message changes with them (STATE.md 9.1). A log that fails
its checks writes none.

## 6. Token events

Transfer logs change no state. They are inputs of the transaction epilogue (7.3, 7.4) and are not stored. A
transaction's Transfers travel in its block message with the rest of its logs (API.md 4.3), so a follower or a thick
client runs the same epilogue; a transaction with nothing but Transfers is left out, since its epilogue finds no
candidate and writes nothing.

## 7. The transaction epilogue

Runs once per transaction after its last fetched log is applied, before the next transaction's first log.

### 7.1 Sender

When the transaction has a router take without an event (7.3), its sender (`from`) is needed: no log says who sent that
trade. It is read with `eth_getTransactionByHash` (SYNC.md 2.3, batched per range and fetched before the range is
applied). It reaches followers and thick clients in the block message (`senders`, API.md 4.3). A transaction whose
router takes all have events needs none.

### 7.2 Take owner and self-trades

For each `Take` of the transaction, `owner` is:

- of a router take with an event (7.3): `attr(sender)`, the event's sender. It called the router and paid for the take,
  as `taker` does in a take of the book itself, whoever sent the transaction: a wallet's own call, a smart wallet, an
  aggregator's contract;
- of a router take without one: the transaction's sender (7.1);
- of any other take: `attr(taker)`. A take of the book that a router's executor makes is of this kind, the executor's
  own.

For each of its fills, `self_trade = (fill.owner = take.owner)`. Both columns are written in the take's and its fills'
rows.

### 7.3 Router swaps

A **router take** is a `Take` whose taker is a listed router, and **the router** of a take is its own taker: a
transaction may hold takes of several routers, each read with its own. The router (v1-periphery's OloRouter) runs each
take as the book's `takeAndPay`, or as `take` for one that neither pays from the payer nor delivers to the recipient.
The book settles the take inside that call, input first and output second, and only then emits the `Take` (v1-core
`8ae05c4`, `_finishTake`). A take's amounts are `paid` and `got`: a buy pays `quote + fee` of the quote token and gets
`base` of the base token, a sell pays `base` and gets `quote − fee`. Both are above 0 in every logged Take.

| Side | The take's flag, which no log carries | What the chain logs | Without the flag |
| --- | --- | --- | --- |
| input | FROM_SENDER (take bit 198; FROM_PAYER of an earlier build) | the book calls the router back for `paid` and the router moves it into the book: `Transfer(payer → book)` of the input token, value `paid`, where `payer` is the router's caller; for native ETH in, the router wraps the ETH first and logs `Transfer(router → book)` of WETH | the router's book account is debited: no Transfer |
| output | TO_RECIPIENT (take bit 199) | the book pushes `got`, after the input's Transfer: `Transfer(book → to)` of the output token, value `got`. `to` is the recipient, or the router itself for an unwrap; the router then unwraps the WETH and sends ETH to the recipient, which no log shows | the router's book account is credited: no Transfer |

The book holds its lock through the settle, so no book log comes between a take's Transfers and its `Take`.

**A swap** is one trade through a router, and its **event** the `TradedOnBook` or `Traded` that the router logs at the
trade's end (3.2). A router's logs are its events, the Takes with it as taker and the Withdraws with it as user. No
trade and no sweep of a router runs inside another one of it (OI 4.5), so its logs in a transaction, in order, are one
trade's after another's:

- **With an event.** A swap's takes are the router's takes before the event and after the router's event before that, if
  the transaction has one. A `Traded` with no take is a swap too, one of its executor alone.
- **Without one.** The router takes that no event of their router follows in the transaction, whichever routers they
  went through, are one swap: nothing in the logs parts them.

A router take is with or without an event as its swap is. A transaction can hold several swaps, of several senders and
of both kinds. An event that does not decode (1.5) is none here: the takes before it are the router's next event's, or
without one.

**Pre- and post-settle logs.** A book call moves its tokens either before or after it emits its log:

- **pre-settle** logs (the call moves its tokens, then emits): Placed, Take, Deposit, Withdraw, FeesCollected;
- **post-settle** logs (the call emits, then moves its tokens): Claimed, Cancelled, Modified, BatchUpdated, Ops.

A call that emits two logs (a cancel's Claimed and Cancelled, a modify's Claimed and Modified) moves its tokens after
the second. Every other book log (a listing, a config change, PoolWarmed, a setting, Flash) belongs to a call that
moves no token. 7.4 uses the same two kinds.

**A multicall TAKE op** (3.1.3) logs its `Take` and a REST's `Placed` before any token moves; the stream moves its
tokens, netted per token, after its last log: its `Ops`, or, for a stream of TAKE ops alone, which logs no `Ops`, its
last TAKE's log. Without an `Ops` after them, the logs do not tell such a `Take` or `Placed` from one of `take`,
`takeThenRest` or `place`. So, as a candidate of a Transfer that follows it, a `Take` or `Placed` whose caller is
no listed router counts as post-settle too, here and in 7.4. A router never sends a multicall, so the takes of every
listed router stay pre-settle: a route's next hop is never read as settling the hop before it, a take of one router
right after one of another keeps its known flows, and no Transfer after a router take is read as that take's.

**Transfers of value 0.** No book call moves an amount of 0 (v1-core `8ae05c4`): a push of 0 sends nothing
(`_push`), a deposit of 0 reverts, a settle pulls only a shortfall above 0 (`_fund`, a multicall's `_commit`), a take's
`paid` and `got` are above 0, and a release pushes only what is above 0. Most tokens, however, let anyone log a
Transfer of 0 from or to any address, the book included: `transferFrom(from, to, 0)` needs no allowance. So a fetched
Transfer of value 0 is left out of everything here and in 7.4: it is in no take's window, it has no candidate, it
writes no row, and no rule counts it.

**Flash.** The deployed `flash` (core `OloBookExt`) moves no token: it credits the borrower's book account, calls the
borrower back, and debits the account again before it emits `Flash`. It does not hold the book's lock during the
callback, so the callback may call any book entry. Those calls are ordinary calls with their own logs, Transfers and
windows, and they appear between the previous book log and the `Flash`. Every
settling entry does hold the lock through its own settle, so the window rules below hold inside a flash's callback as
everywhere else.

**A take's flows.** For a router take `L`, let `W(L)` be the transaction's fetched Transfers (F8, F9) of a value
above 0 after L's previous book log (1.3; from the transaction's start when there is none) and before `L`, in position
order:

1. **Output.** When the last Transfer of `W(L)` is `Transfer(book → x)` of L's output token with value `got`, then
   `out_to = x`; of a take with an event only when `x` is whom the trade pays: the recipient that the event names, or
   the router for native ETH out. Otherwise `out_to` is null: the output went to the router's account.
2. **Input.** Let `T` be the Transfer of `W(L)` just before the one step 1 matched, or the last of `W(L)` when step 1
   matched none. When `T` is `Transfer(y → book)` of L's input token with value `paid`, then `in_from = y`. Otherwise
   `in_from` is null: the input came from the router's account.
3. **Known, of a take with an event.** The event names the sender, and which takes the sender paid follows from their
   tokens: those that do all pay one token, the swap's first take is one of them, since a route holds nothing before it,
   and every other token a take pays is one that an earlier take gave (OI 4.5; `docs/OLO_ROUTER.md`, "Several takes").
   What another call left in `W(L)` comes before L's own Transfers, so it is not looked at.
   - **L pays the token that the swap's first take pays, and no take of the swap before L gave it:** the sender paid it,
     since the route holds none. `flows_known = true` when step 2 matched a Transfer from the sender, or from the router
     for native ETH in.
   - **L pays that token after a take of the swap gave it,** on a route that comes back to the token it began with:
     `flows_known = false`, whatever the steps matched. The sender or the route paid it, and no log tells which: a
     Transfer into the book of exactly `paid` can be one that the trade's own rules had made.
   - **L pays another token:** what the route held paid it, so `in_from` is null whatever step 2 found.
     `flows_known = true` when step 1 matched or `W(L)` is empty. (A push that another call made just before, of L's
     output token, of exactly `got` and to the one whom the trade pays, would be read as L's when L's own output stayed
     with the router. The trade's own rules would have to make it, and the row that is wrong then is that trade's alone,
     its sender's own. SYNC.md 5.4 shows the router's account as a `mismatch`, by which no other trade's row is read
     differently: ALGORITHMS.md 10.1.)
4. **Known, of a take without an event.**
   - When L's previous book log is absent, or is neither post-settle nor a `Take` or `Placed` whose caller is no listed
     router, every Transfer of `W(L)` is L's. `flows_known = true` when steps 1 and 2 matched every Transfer of `W(L)`:
     none, one or both. Any other Transfer in `W(L)` makes `flows_known = false`. Examples are a token that logs its
     transfer differently from the amount the book moved (a fee on transfer out), and a plain transfer to the book's
     address.
   - When L's previous book log is post-settle, or a `Take` or `Placed` whose caller is no listed router (a multicall
     TAKE op's, above), that call's Transfers may come first in `W(L)`, and a single match could be one of them.
     `flows_known = true` only when both steps matched: L's two Transfers, in settle order, end the window. Otherwise
     `flows_known = false`.
5. When `flows_known = false`, `in_from` and `out_to` are null.

`in_from`, `out_to` and `flows_known` are written on L's `takes` row, with the swap it is a part of (`swap_log_index`,
SCHEMA.md 4.1). They are null on every take that is no router take. SYNC.md 5.4 checks them against each router's book
balance read from the chain.

**Output that waited.** A trade can name rules, which may have the output of its takes wait in the router's account and
say at its end how much of it stays there (`docs/OLO_ROUTER.md`, "Rules"). Such a take logs no output Transfer: its
`out_to` is null. The router pays the rest, all in one, by the book's `Withdraw(user = the router, to, amount)` after
the swap's last take and before its event, so a Withdraw of the router's there pays the recipient: `to` is the
recipient, or the router itself, which unwraps it. There is none when all of it stays.

Any other Withdraw of a router's pays no recipient: one after a swap's event and before the router's next take or event,
or after the takes of a swap without one, sends back to the sender what the route left over; and one that the router's
next log, a `Swept` whose `account` is above 0, follows is the sweep's, no swap's. No take's flows include a Withdraw;
SYNC.md 5.4 counts each once, as the Withdraw it is.

**What a swap gave.** Of a swap with an event, what it gave of a token is `got` of each of its takes that give it, less
`paid` of each that pays with it and whose `in_from` is null, less the swap's Withdraws of it after its event. A trade
sends back all that its route still holds, so this is 0 of every token but that of its output, and of that one too when
no take gave the recipient any. Of its output the book **paid the recipient** `got` of each take whose `out_to` is set,
and the Withdraw of the output that waited. The rest stayed in the router's account by the trade's rules, which no log
says. ALGORITHMS.md 10.1 gives it as the swap's `kept`, by the logs alone, whichever rules a trade named and however
they reckon.

**The swap's row** (`swaps`, SCHEMA.md 4.10) is written for each swap of the transaction, in log order, with the amounts
of ALGORITHMS.md 10.1. A swap that moved nothing writes none: a `TradedOnBook` with no take, and a `Traded` with no take
whose amounts are both 0.

### 7.4 Broker transfers

A registered clone's money moves between its owner's wallet and the book only inside the clone's own book calls
(v1-periphery's Broker, 3.4):

- **Into the book.** A clone call sent with AUTO pays what the clone's account lacks from the owner's wallet: the book
  calls the clone back, and the clone moves the amount as `Transfer(owner → book)`. This covers place, modify, take,
  take-then-rest, the batch calls, the owner's `depositToBook` (a multicall DEPOSIT), and a Stream (the book's
  multicall, TAKE ops included, whose Transfers follow the stream's last log: 7.3).
- **Out of the book.** There are two cases:
  - The owner's `withdraw` is the book's `withdrawTo(token, amount, owner)`. It logs `Transfer(book → owner)`, then
    `Withdraw(user = clone, to = owner)`.
  - A claim or a cancel settled to the owner's wallet (OwnerWallet) is the book's `settlePositionToAddress(…, owner)`.
    It logs `Claimed`, `Cancelled` or `BatchUpdated` with the clone as maker, then `Transfer(book → owner)`.

Other calls in the same transaction can move tokens between the same two addresses: the owner's own book calls, a
router swap the owner pays or receives, and the owner's other clones. Another owner's clone can act in the
transaction too: a bulk's Flip op (v1-periphery's Broker) calls a strategy, whose flip logs its own clone's book calls
inside the bulk, before the take the Flip op feeds. So each Transfer is first assigned to the book call that moved
it. It counts for a clone only when that call is the clone's.

**The call that moved a Transfer.** A book call's Transfers lie between the book logs around it (7.3): before its log
when the log is pre-settle, after it when the log is post-settle. The lock keeps any other book log from coming between
them. Take a fetched Transfer `T` (F8, F9) of a registered token and of a value above 0 (a Transfer of value 0 is no
book call's, 7.3), and let `o` be its counterparty: `from` for a Transfer into the book, `to` for one out of it. Let
`b` be the transaction's last book log before `T` and `a` its first book log after `T`; either may be absent. T's
**candidates** are `b` when it is post-settle or a `Take` or `Placed` whose caller is no listed router (a multicall TAKE
op's settles after it; a router sends none, 7.3), and `a` when it is pre-settle. Each is kept only when it can have
moved `T`:

| Log | Can move |
| --- | --- |
| Placed | into the book: the market's base or quote |
| Take | into the book: its input token; out of the book: its output token, value `got` |
| Deposit(user, token, amount) | into the book: `token` from `user`, value `amount` |
| Withdraw(user, token, to, amount) | out of the book: `token` to `to`, value `amount` |
| FeesCollected(token, to, amount) | out of the book: `token` to `to`, value `amount` |
| Claimed, Cancelled | out of the book: the market's base or quote |
| Modified, BatchUpdated | either way: the market's base or quote |
| Ops | either way: any token |

A clone's call moves money only between the book and the clone's owner's wallet (VERIFICATION.md 1, A8): its pay
callback pulls from the owner, its `withdraw` is the book's `withdrawTo` the owner, and an OwnerWallet release is
`settlePositionToAddress` to the owner, the owner its code holds. So a log whose caller (below) is a registered clone
`d` can move `T` only when `o = owner(d)`.

A Deposit, a Withdraw, a FeesCollected, or a Take with an output Transfer moves that Transfer last, just before it
emits. So when `a` is one of these and can move `T`, and `T` is the last fetched Transfer of a value above 0 before
`a` and matches exactly what `a` names, `a` is T's only candidate. "Exactly" means the same token, address and amount
for a Deposit, Withdraw or FeesCollected, and the output token with value `got` for a Take.

A candidate's **caller** is the address its log names as acting:

- `maker`: Placed, Claimed, Cancelled, Modified, BatchUpdated, Ops;
- `taker`: Take;
- `user`: Deposit, Withdraw.

FeesCollected has no caller. A Flash is never a candidate: it moves no token (7.3).

**One pull per token.** A book call asks its caller for each token it pulls once (a route: once per FROM_PAYER hop,
each its own call), and a registered clone's pay callback makes that pull in one Transfer from the clone's owner, a
router's in one Transfer from the payer, or from that router itself for native ETH in (VERIFICATION.md 1, A11). A
post-settle call makes its Transfers right after its last log, and a pre-settle call right before its log. No other
book call comes in between (A4), but code that its token transfers call can run there and send tokens to the book: a
token's hook, and for a router take the recipient of its output push, which comes before the take's log. A Transfer
from `o` of a value above 0 still needs o's own code or a contract `o` approved. So, for a Transfer `T` into the book,
call **another pull** any other fetched Transfer into the book of T's token and of a value above 0 whose `from` is
T's `from`, or, for a call of a listed router, that router itself. Then:

- when the caller of `b` is a registered clone, `b` is dropped if another pull lies between `b` and `T`: b's pull of
  that token from `o`, if it made one, is the first after it;
- when the caller of `a` is a registered clone or a listed router, `a` is dropped if another pull lies between `T` and
  `a`: a's pull is the last before it.

A Transfer this leaves without a candidate is one no book call made, such as a plain transfer to the book's address
that the owner's own wallet sends in the transaction, right after its clone's call or right before it.

**Rows.** For each registered clone `c` with `owner(c) = o` that is the caller of one of T's candidates, the epilogue
writes one `broker_transfers` row. Its columns are:

- `clone` = `c`, `owner` = `o`, the token, `amount` = T's value;
- `direction`: 0 into the book (a **deposit**), 1 out of it (a **withdrawal**);
- `attributed`:
  - `true` when every candidate's caller is `c`: `T` is c's;
  - `false` otherwise. Another caller's call could also have moved `T`, so it is unknown whether `T` is c's.
- `value_quote`: ALGORITHMS.md 11.2.

A Transfer with no such clone is not a Broker transfer and writes no row. Examples are the owner's own calls, a swap the
owner paid, and a plain transfer to the book that no clone's call is a candidate of.

The logs cannot tell a clone's pull from a plain transfer of the owner's own tokens to the book that comes right after
the clone's post-settle log or its `Take` or `Placed`, or right before its pre-settle log, when the clone's call made
no pull of that token on the transfer's side of its log: its account paid, or the log is a `Take` or `Placed`, whose
pull comes before it in a single call and after the stream's last log in a multicall (A10). Nor can they when the
owner's own code sends the owner's tokens to the book inside a call's settle: run by a token's hook in the clone's
settle, or as the recipient of a swap the owner pays in the same transaction. Such a Transfer, which the clone's call
did not make, gets a row with `attributed = true`. Inside the clone's settle it also takes the true pull's place: after
the clone's post-settle log, the owner's Transfer from the hook comes first and is read as the clone's, and the
clone's own pull after it loses its row. Where reconciliation runs, the clone's pair then shows a `mismatch` (SYNC.md
5.4) unless the amounts cancel, since the clone's book balance did not take what was read (VERIFICATION.md 2, S8).

**Totals.** Once the transaction's rows are written, they update the clone's Hosting totals (state: `hosting_totals`
per clone and token, `brokers.unknown_transfers`):

- A row with `attributed = true` adds its amount to its token's `deposited` or `withdrawn`, each held at `2^256 − 1`
  (1.5), and its value as ALGORITHMS.md 11.2 sets out.
- A row with `attributed = false` adds 1 to `brokers.unknown_transfers` and changes no total. From then on the clone's
  PnL is unknown (ALGORITHMS.md 11.3).

SYNC.md 5.4 checks the attributed rows of every clone against its book balance read from the chain, batch by batch. A
wrong attribution shows there as a mismatch. VERIFICATION.md says how these rules are checked.

A Transfer counted here is never counted again. The clone's `Deposited` and `Withdrew`, and the book's `Deposit` and
`Withdraw` of the same money, are not counted (OI 4.5, BROKER_HOSTING "Downstream").

### 7.5 Home market of a clone

A clone's **home market** is the market of its first pool order record (its first `Placed` or Ops PLACE). It is set
then and never changed. `brokers.home_market_id` keeps it and `brokers.home_tick` keeps that record's placed tick.
Transfers made before it is set are valued in the epilogue of the transaction that sets it (ALGORITHMS.md 11.2).

### 7.6 Book checks over the transaction

Checks that need the whole transaction, on book state (a failure pauses the chain, 1.5): every market listed in the
transaction with C bit 170 set has had its `ProprietaryMarketListed` (4.2).

## 8. Block prologue

**The sources.** When a block's input has `sources` (SYNC.md 7.9), the state's lists are set to them, whole, as the
first change the block makes, and the rest of the block goes by them.

Then, before the logs of each applied block (SYNC.md 6.1) are applied, a block without logs included:

1. **Saved vs taking references** for the block's placements: for every `Placed` and Ops PLACE among the block's
   logs, the reference is computed from the state as it stands now, which is the end of the previous block
   (ALGORITHMS.md 8.2). Batch posts get none.
2. **Hourly wallet values**: when this block's timestamp is at or past the next whole UTC hour `H` after the previous
   applied block's timestamp, the value of every owner's open orders and of its JIT orders per market is written for
   hour `H` from the state as it stands now (ALGORITHMS.md 9.2), 7.3's "now" being `H`, into `wallet_hourly`; this
   deployment's rows of hours before `H − 23h` are deleted, so it holds the 24 whole hours `H − 23h .. H` (each chain's
   `H` is its own block time). When several whole hours passed between two blocks, each of them is written from that
   same state, 7.3's "now" being that hour.

The prologue reads the state; it writes no order or market state.
