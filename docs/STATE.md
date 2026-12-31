# State

What the indexing service holds in memory, how it is changed and undone, how it is loaded at a start, and the snapshot
and state-hash formats. The types are `olobook-core`'s (v1-sdk `crates/olobook-core`); the service, a follower and a
thick SDK hold the same state. EVENTS.md says how each log changes it; SCHEMA.md how it is persisted.

## 1. Principles

- **One state, three forms.** The in-memory state (2 to 5), the current-state tables (SCHEMA.md 3) and the snapshot
  (8) hold the same information. Each can be built from either other, and the conversions are exact.
- **Deterministic.** Applying the same logs (with the same transaction senders) to the same state gives
  the same state, on any machine: no wall clock, no randomness, no iteration over an unordered container where order
  matters (every map that is iterated is a `BTreeMap`).
- **Exact integers.** Amounts are `U256` (alloy's `primitives::U256`); arithmetic that can exceed 256 bits (a price
  product) uses `num_bigint::BigUint` / `BigInt` and is reduced before it is stored.

## 2. Types

Normative Rust definitions (field names are the contract; helper methods are not). The value types (`PoolOrder`,
`BatchSlot`, `Market` and the rest) keep these field names, their order and their encoding (8.1). `BookState` and
`DeploymentState` MAY keep their fields private, readable only through read-only accessors of the same names; every
write to them goes through the journal (6). A market or token id, tick, position, version, slot or `Ordinal` MAY be a
`#[repr(transparent)]` newtype of the type given here, with exactly that type's encoding. Neither changes the
contract: the names and the order below are what the encoding, the hashes (9.1) and the tables (SCHEMA.md) follow.

```rust
pub type Address = alloy_primitives::Address;
pub type B256 = alloy_primitives::B256;
pub type U256 = alloy_primitives::U256;

/// A log position and a part of it (EVENTS.md 1.2).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ordinal { pub block: u64, pub log_index: u32, pub sub_index: u32 }

pub struct BookState {
    pub chain_id: u64,
    pub book: Address,
    pub sources: Sources,                                              // the periphery contracts read and applied
    pub settings: BookSettings,
    pub pair_defaults: BTreeMap<(Address, Address), PairDefaults>,   // (token0, token1), token0 < token1
    pub tokens: BTreeMap<u32, Token>,                                  // by token id
    pub token_ids: HashMap<Address, u32>,                              // inverse of `tokens`, never iterated or encoded (8.1)
    pub markets: BTreeMap<u32, Market>,                                // by market id
    pub fee_pots: BTreeMap<u32, U256>,                                 // by quote token id; a pot of 0 has no entry (8.1)
    pub brokers: BTreeMap<Address, Broker>,                            // registered clones (EVENTS.md 2.1); empty without a BrokerFactory
    pub strategies: BTreeMap<Address, FlipStrategy>,                   // by strategy address
    pub pairs: BTreeMap<(Address, u32), FlipPair>,                     // (strategy, pair id): the live pairs, across a move's versions (EVENTS.md 5.6)
    pub bindings: BTreeMap<(Address, u32, u16, u32), u32>,             // (strategy, market id, version, pos) -> pair id: legPairOf (EVENTS.md 5.6)
    pub cursor: Cursor,
}

/// The optional sources (EVENTS.md 1.1), in the configuration's order, the last of a list the current one (CONFIG.md
/// 5). They change only at the beginning of a block (EVENTS.md 8, "The sources").
pub struct Sources {
    pub routers: Vec<Address>,
    pub broker_factories: Vec<Address>,
    pub flip_factories: Vec<FlipFactory>,   // the FlipStrategyFactories
}

pub struct FlipFactory {
    pub address: Address,
    pub broker_factory: Address,       // the BrokerFactory whose clones it serves
}

pub struct BookSettings {
    pub owner: Address,
    pub pending_owner: Option<Address>,
    pub fee_recipient: Address,
    pub listing_fee: U256,             // native wei
    pub global_fee_floor_ppm: u32,
    pub global_maker_bps: u32,
    pub native_fees: U256,
}

pub struct PairDefaults { pub floor_ppm: u32, pub floor_set: bool, pub maker_bps: u32, pub share_set: bool }

pub struct Token {
    pub address: Address,
    pub symbol: Option<String>,
    pub name: Option<String>,
    pub decimals: Option<u8>,
    pub registered_block: u64,
    pub metadata_block: u64,           // the block the metadata was read at, 0 until it is; not hashed (9.1)
}

pub struct Market {
    pub market_id: u32,
    pub key: U256,                     // K
    pub base_id: u32,
    pub quote_id: u32,
    pub spacing: u32,                  // 1, 10, 100, 1000
    pub min_quote: U256,
    pub proprietary: bool,
    pub proprietary_lister: Option<Address>,
    pub proprietary_policy: Option<Address>,
    pub current_version: u16,
    pub listing_fee_paid: U256,
    pub listed: Ordinal,               // sub_index 0
    pub listed_tx: B256,
    pub listed_time: u64,              // unix seconds
    pub versions: BTreeMap<u16, Version>,
    pub window: TakeWindow,            // 4.1
}

pub struct Version {
    pub version: u16,
    pub fee_ppm: u32,
    pub maker_bps: u32,
    pub cause: VersionCause,           // Listing, Fee, Share
    pub made: Ordinal,
    pub made_tx: B256,
    pub made_time: u64,
    pub warm_ranges: Vec<WarmRange>,   // by (made, from) ascending (EVENTS.md 4.5)
    pub positions: BTreeMap<u32, PoolOrder>,              // the latest incarnation at each written position
    pub slots: BTreeMap<(Address, u16), BatchSlot>,      // by (maker, slot)
}

pub struct WarmRange { pub from: u32, pub n: u64, pub made: Ordinal }   // from + n <= 2^32 (EVENTS.md 4.5)

pub struct PoolOrder {                 // the columns of pool_orders (SCHEMA.md 3.5)
    pub pos: u32,
    pub incarnation: u32,
    pub maker: Address,
    pub owner: Address,
    pub is_bid: bool,
    pub tick: u32,
    pub q: u8,
    pub placed_tick: u32,
    pub placed_amount: U256,
    pub open: U256,
    pub unclaimed: U256,
    pub filled_total: U256,
    pub claimed_total: U256,
    pub proceeds_base_total: U256,     // per token (EVENTS.md 1.7)
    pub proceeds_quote_total: U256,
    pub refunded_base_total: U256,
    pub refunded_quote_total: U256,
    pub maker_part_total: U256,
    pub status: PoolStatus,            // Open, PartiallyFilled, Filled, Claimed, Cancelled
    pub modifications: u32,
    pub queue: Option<Ordinal>,        // kept when the record ends (EVENTS.md 1.8)
    pub crossing: Option<bool>,
    pub svt: Option<SvtReference>,     // ALGORITHMS.md 8
    pub last_fill: Option<FillRef>,    // the latest fill (EVENTS.md 4.11)
    pub created: Ordinal,
    pub created_tx: B256,
    pub created_time: u64,
    pub closed: Option<(Ordinal, u64)>,   // the ending log's position (sub_index 0) and time (EVENTS.md 1.8)
    pub pair: Option<(Address, u32)>,  // (strategy, pair id): the pair it was placed for (EVENTS.md 5.6), never changed
}

pub struct FillRef {
    pub ordinal: Ordinal,              // the Take's block and log, the record's index in it
    pub time: u64,                     // the Take's block time
    pub tx: B256,                      // the Take's transaction
}

pub struct SvtReference {
    pub best_tick: u32,
    pub walk_base: U256,
    pub walk_quote: Decimal,           // exact: num / 10^exp (ALGORITHMS.md 8.2)
}
pub struct Decimal { pub num: BigUint, pub exp: u32 }

pub struct BatchSlot {
    pub maker: Address,
    pub slot: u16,
    pub word: U256,                    // W, as the chain holds it
    pub set: U256,                     // B
    pub update_count: u32,
    pub orders: [Option<BatchOrder>; 4],   // the latest incarnation at each index (live or ended)
}

pub struct BatchOrder {                // the columns of batch_orders (SCHEMA.md 3.6), without the slot's key
    pub idx: u8,
    pub incarnation: u32,
    pub owner: Address,
    pub is_bid: bool,
    pub tick: u32,
    pub q: u8,
    pub placed_tick: u32,
    pub placed_amount: U256,
    pub open: U256,
    pub unclaimed: U256,
    pub filled_total: U256,
    pub claimed_total: U256,
    pub proceeds_base_total: U256,     // per token (EVENTS.md 1.7)
    pub proceeds_quote_total: U256,
    pub refunded_base_total: U256,
    pub refunded_quote_total: U256,
    pub maker_part_total: U256,
    pub status: BatchStatus,           // Open, PartiallyFilled, Filled, Settled, Cancelled
    pub modifications: u32,
    pub queue: Option<Ordinal>,        // None once the record ends (EVENTS.md 1.8)
    pub crossing: Option<bool>,
    pub last_fill: Option<FillRef>,    // as PoolOrder
    pub created: Ordinal,
    pub created_tx: B256,
    pub created_time: u64,
    pub closed: Option<(Ordinal, u64)>,   // as PoolOrder
}

pub struct Broker {
    pub clone: Address,
    pub owner: Address,
    pub paused: bool,
    pub home_market_id: Option<u32>,
    pub home_tick: Option<u32>,         // the home-setting record's placed tick (EVENTS.md 7.5)
    pub unknown_transfers: u32,         // broker_transfers rows with attributed = false (EVENTS.md 7.4)
    pub created_block: u64,
    pub created_time: u64,
    pub factory: Address,               // the BrokerFactory whose BrokerCreated registered it (EVENTS.md 2.1)
    pub delegates: BTreeMap<Address, Delegate>,
    pub hosting: BTreeMap<u32, HostingTotal>,   // hosting_totals, by token id (ALGORITHMS.md 11.2)
}

pub struct HostingTotal {
    pub deposited: U256,
    pub withdrawn: U256,
    pub deposited_value: Option<U256>,  // None before the home market, for a token not of it, or past 256 bits
    pub withdrawn_value: Option<U256>,
}

pub struct Delegate {
    pub generation: u64,
    pub expiry: u64,
    pub actions: u16,
    pub all_markets: bool,
    pub retired: bool,
    pub market_permissions: BTreeMap<u32, bool>,
    pub inflow: BTreeMap<Address, Inflow>,
}
pub struct Inflow { pub remaining: U256, pub set: bool }

pub struct FlipStrategy {
    pub strategy: Address,
    pub broker: Address,               // a registered clone (EVENTS.md 5.5), which may have several strategies
    pub owner: Address,
    pub enabled: bool,                 // the policy (EVENTS.md 5.6)
    pub min_eligible_filled: U256,
    pub retired_flips: u64,            // the flips of its cancelled pairs, and their round trips, each pair's at its
    pub retired_round_trips: u64,      // PairCancelled (ALGORITHMS.md 11.4)
    pub created_block: u64,
    pub factory: Address,              // the FlipStrategyFactory whose StrategyCreated registered it (EVENTS.md 2.1)
}

pub struct FlipPair {                  // EVENTS.md 5.6; BROKER_HOSTING "FlipStrategy"
    pub strategy: Address,
    pub pair_id: u32,
    pub market_id: u32,
    pub version: u16,                  // the version it lives in; a move raises it, the pair and its counts going on
    pub bid_pos: u32,
    pub ask_pos: u32,
    pub bid_tick: u32,
    pub ask_tick: u32,
    pub bid_flips: u64,                // its Flipped logs that grew the bid leg (ALGORITHMS.md 11.4)
    pub ask_flips: u64,                // and the ask leg
}

pub struct Cursor {
    pub block: u64,
    pub hash: B256,
    pub time: u64,
    pub finalized_block: u64,
    pub finalized_hash: B256,
}

pub struct TakeWindow {                // 4.1
    pub takes: VecDeque<WindowTake>,   // oldest first
    pub before: Option<WindowTake>,    // the last take dropped from the front
}

pub struct WindowTake {
    pub ordinal: Ordinal,              // sub_index 0
    pub time: u64,
    pub version: u16,
    pub is_buy: bool,
    pub base: U256,
    pub quote: U256,
    pub fee: U256,
    pub first_tick: u32,
    pub last_tick: u32,
}
```

The indexing service holds, per deployment, the core's `DeploymentState`: the `BookState` and two tables beside it (the
block prologue writes `hourly`, EVENTS.md 8), in memory so that every write has its previous value at hand for undo
(6) without reading the database:

```rust
pub struct DeploymentState {
    pub book: BookState,
    pub accounts: BTreeMap<(Address, u32), Account>,     // book_accounts (SCHEMA.md 3.7), by (owner, token id)
    pub hourly: BTreeMap<(Address, u32, u64), U256>,     // wallet_hourly (SCHEMA.md 4.5), by (owner, market, hour)
}

pub struct Account {
    pub balance: Option<U256>,         // None: never read
    pub read_block: Option<u64>,
    pub touched_block: u64,
}
```

Invariants (checked by `verify`, 9.2, and in debug builds after every block):

- a position or batch index holds at most one live record, its latest incarnation; an older incarnation is never in
  memory (its row stays in the database);
- `claimed_total + unclaimed = filled_total` on every record;
- a slot's `orders` agree with its `word` and `set` at every live index (tick, q, open, side, base);
- `token_ids` is the inverse of `tokens`; every market's base and quote ids are in `tokens`.

## 3. Derived views

Kept by the reducer incrementally, never persisted (rebuilt at load, 7):

- **Order book per market**: for each side, a `BTreeMap<tick, Level>` over every version's live orders with `open > 0`;
  a `Level` holds the total open base and the orders in queue order (5.1). A pool order and a batch sub-order are both
  book orders.
- **Owner index**: `HashMap<Address, BTreeSet<OrderRef>>` from owner to its live records (for the hourly values and the
  account reads that the follower serves from memory).
- **Crossing index per market**: the resting tops and the crossing orders by tick (5.2).
- **Strategies per clone**: a clone's strategies, by address.
- **Filled pairs per market**: the live pairs whose position for a leg holds a record on that leg's side, at its tick,
  with `unclaimed > 0`, each by the side and tick of its other leg, the one a flip would grow; at one tick by strategy,
  then pair id. Every pair with a flip-pending leg is among them (ALGORITHMS.md 7.3). Whether a leg is flip-pending is
  judged when it is read, since that also depends on the clone, the strategy's seat and the time.

## 4. Windows

### 4.1 Take window

Per market, the takes of the last 24 hours, oldest first (`TakeWindow`, 2). After each applied block (SYNC.md 6.1), in
every market (with or without takes in the block, since block time moves on), entries with `time ≤ block_time − 86,400`
are dropped from the front; the last entry dropped is kept as the window's `before` (one entry, or none), the reference
of the 24h change and of the first price-line segment (ALGORITHMS.md 3, 5). Both the drops and the new `before` are
changes of the block, undone like any other (6.1). It is part of the state: it is in the snapshot (8) and loaded at a
start from `takes` (7: the takes of the last 24 hours and the latest one before them, per market). It is what clients
compute the market numbers from (ALGORITHMS.md 2 to 5).

### 4.2 Events window

Per deployment, the `block` messages of the last `events_window_secs` (CONFIG.md; default 3,600) of block time,
oldest first, as published (SYNC.md 6.3). A rollback drops the blocks above its target from it. A follower keeps it
from the messages it applies. It serves `/events` and
stream resumes. It is not part of the state: it is not in a snapshot, not persisted, and a start begins it empty (a
client that resumes across a restart from a block the new window lacks is told to reload the snapshot). A takeover
empties it too when the follower's last applied block is not the loaded cursor's (SYNC.md 7.3).

## 5. Queue order and crossing classes

### 5.1 Queue order

Book orders at one tick and side of a market (every version) are ordered by `queue` ascending (OI 7). `None` sorts
before every `Some`. Ties (only between `None`s): pool before batch; pool by `(version, pos)`; batch by `(version,
maker, slot, idx)`. A pool order's `queue` is set by its Placed (or PLACE) ordinal and reset by a Modified that moves
its tick or raises its stored amount above its open amount (EVENTS.md 4.9); a batch sub-order's by OI 7.

### 5.2 Crossing classes

Each live book order is **crossing** or **resting**, classed as follows. Ticks are compared
as they are (pre-fee), over every version of the market. After each **event** (a pool event, a whole Ops stream, a Take,
a BatchUpdated), with `pending` the orders the event placed or gave a new `queue`:

1. **Tops.** From the live orders not in `pending`: `bid` = the highest tick of a resting bid, `ask` = the lowest tick
   of a resting ask (none when there is none).
2. **Arrivals.** For each order of `pending` in queue order: a bid is crossing iff `ask` exists and `tick > ask`; an
   ask iff `bid` exists and `tick < bid`. A resting arrival updates `bid` or `ask` before the next.
3. **Release.** For each crossing order in queue order (all of them, not only `pending`): a bid with no `ask` or `tick
   ≤ ask` becomes resting and raises `bid` if higher; an ask with no `bid` or `tick ≥ bid` becomes resting and lowers
   `ask` if lower.

An order that leaves the book (open 0) loses its class (`crossing = None` on its record when it ends; a live record with
`open = 0` and `unclaimed > 0` keeps its last class but is not in the book). Equal ticks never cross. The service runs
this incrementally per market: only the arrivals and the crossing orders that a change of
the tops can release are visited.

## 6. Undo

Every mutation of the state while a block is applied goes through one function, which records what the block changed
in three lists. The memory and the database are not keyed alike (memory holds one record per position, the database a
row per incarnation), so each has its own list, and both are filled by the same call.

### 6.1 Changes

**Memory entities.** An entity is one of: book settings; a pair default; a token; a market (without its versions and
window); a version (without its warm ranges, positions and slots); a warm range list of a version; a position's record
(by market, version, pos: the latest incarnation, whatever its number); a batch slot (by market, version, maker, slot,
with its `orders`); a fee pot; a broker (without delegates and Hosting totals); a delegate; a Hosting total (by clone
and token); a strategy; a flip pair; a leg binding; the sources, one entity whole; an account
(`DeploymentState.accounts`); an hourly value (`DeploymentState.hourly`). 6.2 gives each kind's key and value. A change
is `(entity key, previous value or Absent)`, recorded the first time the entity changes in the block. `Absent` is an
entity that does not exist: a fee pot of 0, a pair default with neither part set and an hourly value of 0 do not exist
(8.1), nor does an empty warm range list (9.1). A position whose incarnation 1 ended in an earlier block and that gets
incarnation 2, then 3, in this block records one change: its previous value, incarnation 1's record.

**Database rows.** A row change is `(table, full primary key, previous row or Absent)`, recorded the first time that
physical row is written in the block (insert, update or delete), for every current-state table of SCHEMA.md 3 and
`wallet_hourly`. The primary key is the table's, incarnation included: the same position above records `(pool_orders,
(m, v, pos, 2), Absent)` and `(pool_orders, (m, v, pos, 3), Absent)`, and, when incarnation 1's row was changed in the
block too (it ended in it), `(pool_orders, (m, v, pos, 1), its previous row)`. The previous row comes from memory:
every row a block writes is the image of a memory entity before or after one of its changes, or, for a batch call that
ends an index's record and rests a new incarnation there in the same log (EVENTS.md 4.12), the ended old record, whose
previous row is the slot's record before the call. No other older incarnation is written, and no read of the database
is needed. The sources are one entity with a row for each entry of their lists: a change of them writes, by `(role,
place)` ascending, each row that differs from the one before it. History tables are not listed: their rows are deleted
by block number (6.3).

**Take windows.** Per market whose window changed in the block: the number of takes appended, every take dropped from
the front (in order), and the previous `before`.

**The cursor.** Every block's record holds the cursor before the block: the `block`, `hash` and `time` of the block
applied before it. A rollback sets them back from it (6.3). `finalized_block` and `finalized_hash` are no block's
change and are not in any record: the holder of the state moves them forward when a block becomes final (the writer at
a commit, SYNC.md 4.1; a follower or a client at a `finalized` message, API.md 4.3), never back, and drops the records
at or below them then. A rollback leaves them as they are: it never goes below them (SYNC.md 4.3).

`book_accounts` rows are written by two kinds of change, each in its own block's list: a block's events touching a
pair (its `touched_block`, inserting the row when the pair is new) in that block; a batch's balance reads
(`balance`, `read_block`, SYNC.md 5.1) in the batch's last block. `wallet_hourly` inserts and trims are changes of the
block whose prologue made them (EVENTS.md 8).

The derived views (3) are updated by the same mutation function, so undoing a change updates them too.

### 6.2 The undo record

A block's undo record is, in the canonical encoding (8.1), then zstd-compressed (level 3):

```
UndoRecord {
  cursor:  (u64 block, B256 hash, u64 time)                               the cursor before the block (6.1)
  memory:  Vec<(u8 entity_kind, bytes key, Option<bytes previous>)>    in the order recorded
  rows:    Vec<(u8 table, bytes primary_key, Option<bytes previous_row>)>   in the order recorded
  windows: Vec<(u32 market_id, u32 appended, Vec<WindowTake> dropped, Option<WindowTake> before)>
}
```

**Memory entities.** `key` and `previous` are the canonical encodings of the entity's key and value:

| `entity_kind` | Entity | Key | Value |
| --- | --- | --- | --- |
| 1 | book settings | none (0 bytes) | `BookSettings` |
| 2 | pair default | `(Address token0, Address token1)` | `PairDefaults` |
| 3 | token | `u32` token id | `Token` |
| 4 | market | `u32` market id | `Market` without `versions` and `window` |
| 5 | version | `(u32 market id, u16 version)` | `Version` without `warm_ranges`, `positions` and `slots` |
| 6 | warm range list of a version | `(u32 market id, u16 version)` | `Vec<WarmRange>` |
| 7 | position record | `(u32 market id, u16 version, u32 pos)` | `PoolOrder` |
| 8 | batch slot | `(u32 market id, u16 version, Address maker, u16 slot)` | `BatchSlot` |
| 9 | fee pot | `u32` token id | `U256` |
| 10 | broker | `Address` clone | `Broker` without `delegates` and `hosting` |
| 11 | delegate | `(Address clone, Address who)` | `Delegate` |
| 12 | strategy | `Address` strategy | `FlipStrategy` |
| 13 | account | `(Address owner, u32 token id)` | `Account` |
| 14 | hourly value | `(Address owner, u32 market id, u64 hour)` | `U256` |
| 15 | Hosting total | `(Address clone, u32 token id)` | `HostingTotal` |
| 16 | flip pair | `(Address strategy, u32 pair id)` | `FlipPair` |
| 17 | leg binding | `(Address strategy, u32 market id, u16 version, u32 pos)` | `u32` pair id |
| 18 | sources | none (0 bytes) | `Sources` |

A type "without" some fields is its other fields, in the order section 2 declares them.

**Database rows.**

| `table` | Table | | `table` | Table |
| --- | --- | --- | --- | --- |
| 1 | `book_settings` | | 9 | `batch_orders` |
| 2 | `pair_defaults` | | 10 | `book_accounts` |
| 3 | `tokens` | | 11 | `fee_pots` |
| 4 | `markets` | | 12 | `brokers` |
| 5 | `market_versions` | | 13 | `broker_delegates` |
| 6 | `warm_ranges` | | 14 | `flip_strategies` |
| 7 | `pool_orders` | | 15 | `wallet_hourly` |
| 8 | `batch_slots` | | 16 | `hosting_totals` |
| | | | 17 | `flip_pairs` |
| | | | 18 | `flip_leg_bindings` |
| | | | 19 | `sources` |

`primary_key` is the table's primary key columns and `previous_row` all its columns, each in DDL order, `dep` left
out, each column encoded (8.1) as:

| Column | Encoded as |
| --- | --- |
| `bytea` holding an address | `Address` |
| `bytea` holding a hash or a 256-bit word | 32 bytes |
| `numeric(78,0)` | `U256` |
| `numeric(20,0)` | `u64` |
| `numeric` (`svt_walk_quote_num`) | `BigUint` |
| `bigint`, `integer`, `smallint` | the integer type of the section 2 field the column holds: `u64` for a block number, `u32` for a log or sub index, `u16` for a version or a slot, `u8` for q, `idx`, `decimals` and an enumeration's code (SCHEMA.md 1.3, `sources.role` among them); `warm_ranges.n` is `u64`, `svt_walk_quote_exp`, `sources.place` and `pool_orders.pair_id` `u32` |
| `boolean` | `bool` |
| `text` | `String` |
| `timestamptz` | `u64`, unix seconds |
| `jsonb` | the map of its section 2 field: `market_permissions` a `BTreeMap<u32, bool>`, `inflow` a `BTreeMap<Address, Inflow>` |
| a column that allows `NULL` | `Option` of the above, one per column |

`dep` is left out: it is the database's own number for the deployment (SCHEMA.md 2.1), not part of the state.
`olobook-core`, which builds the record, never sees it; the record is stored in that deployment's own `tail_blocks`
row, and its rows are restored under that row's `dep`.

The record is stored in `tail_blocks.undo` and kept in the in-memory journal. The journal holds the change of a warm
range list (kind 6) as the list's length before the block: only a `PoolWarmed` writes a list, adding to its end
(EVENTS.md 4.5), so the previous value is the first ranges of the list the state holds. The record has the previous list
in full, as any other previous value.

### 6.3 Applying it

A rollback to block `to` applies the undo records of the blocks above `to`, newest block first; inside a record, each
list from its last entry to its first:

- **memory**: each entity set to its previous value; `Absent` removes it. A position gets back the record it had
  before the block, so a position reused in the block shows its earlier incarnation again;
- **windows**: per market, remove the last `appended` takes, push the `dropped` takes back on the front in reverse
  order, set `before` to the recorded one;
- **rows** (SCHEMA.md 6): each `previous_row` upserted by its full primary key, each `Absent` deleted by it. Every
  physical row the block wrote is restored or deleted, so a restart that loads the latest incarnation of each position
  (7) cannot pick an orphaned block's order;
- **cursor**: `block`, `hash` and `time` set to the record's `cursor`. The last record applied is that of the lowest
  block above `to`, so they end as `to`'s. `finalized_block` and `finalized_hash` are left as they are (6.1);
- then history rows with `block_number > to` are deleted from every history table.

## 7. Loading at a start

The writer (and `verify`) loads a deployment's state from the database at its cursor:

1. `chain_cursor` → `Cursor`; `sources` (each role's rows in `ORDER BY place`: the list's order, 2) →
   `BookState.sources`; `book_settings`, `pair_defaults`, `tokens`, `markets`, `market_versions`, `warm_ranges`
   (each version's in `ORDER BY block_number, log_index, from_pos`: the list's order, 2),
   `fee_pots`, `brokers`, `broker_delegates`, `hosting_totals`, `flip_strategies`, `flip_pairs`,
   `flip_leg_bindings` → their types; `book_accounts` →
   `DeploymentState.accounts`; `wallet_hourly` → `DeploymentState.hourly`;
2. `pool_orders`: for each `(market_id, version, pos)` its row of the highest incarnation (`SELECT DISTINCT ON (dep,
   market_id, version, pos) ... ORDER BY dep, market_id, version, pos, incarnation DESC`);
3. `batch_slots`, and per slot index its row of the highest incarnation of `batch_orders`;
4. the take windows: per market, the union of `takes` and `take_window_seeds` (SCHEMA.md 3.10) with `block_time >
   cursor.time − 86,400` in position order, and the latest of either at or before that time as `before`;
5. the derived views (3) from the records, in queue order;
6. the journal from `tail_blocks` (each row's `undo`), oldest first. Since the journal keeps only a warm range list's
   length (6.2), each record's previous list must be what the state's list began with. `Absent` counts as the list of
   length 0; a list given is not empty (6.1) and is a beginning of that version's list in the state; and none is
   shorter than the one in an older record of that version. Other records are refused.

Then the checks of SYNC.md 7.3. The loaded state's full hash (9) is logged.

## 8. Snapshots

A snapshot is the state at one block, in the canonical encoding: everything section 2 holds (the take windows and
their `before` included), the `wallet_hourly` rows of the last 24 hours, the `(owner, token id, touched_block)` of
every `book_accounts` row (balances are read anew after an import, SYNC.md 5.1), and the carries of the lifetime
numbers that sum over history (8.6). Loading it gives the same state a start from the database gives at that block;
the history rows before it are not in it, and 8.6 says what that changes.

- A **daily export** (8.2) is taken at a finalized block. Only an exported snapshot can be imported (8.3).
- An **API snapshot** (API.md 4.1) is taken at the published view's block, which may not be finalized yet: a client
  (a follower, a thick SDK) applies `rollback` messages to it like any other state.

### 8.1 Canonical encoding

Every value has exactly one encoding:

| Type | Encoding |
| --- | --- |
| `bool` | 1 byte, 0 or 1 |
| `u8`, `u16`, `u32`, `u64` | big-endian, 1, 2, 4, 8 bytes |
| `U256`, `B256` | 32 bytes big-endian |
| `Address` | 20 bytes |
| `BigUint` | `u32` byte length, then the big-endian bytes without leading zeros (0: length 0) |
| `Decimal` | `BigUint num`, then `u32 exp` |
| `String` | `u32` byte length, then UTF-8 |
| `bytes` (an undo record's keys and rows, 6.2) | `u32` byte length, then the bytes |
| `Option<T>` | `u8` 0 (none), or 1 then `T` |
| `Vec<T>`, `VecDeque<T>`, arrays | `u32` count, then each element |
| `BTreeMap<K, V>` | `u32` count, then each `(K, V)` in ascending key order |
| a tuple `(A, B, …)` | each element in order, nothing before or between them |
| enums | `u8`, the codes of SCHEMA.md 1.3 (`VersionCause` 0 listing, 1 fee, 2 share) |
| a struct | its fields in the order section 2 declares them |

Three values of these rules, written out (`‖` joins bytes; an address is its 20 bytes):

| Value | Encoding |
| --- | --- |
| `Sources` of the routers `R1`, `R2`, the BrokerFactory `B1` and the FlipStrategyFactory `F1` that serves it | `00000002 ‖ R1 ‖ R2 ‖ 00000001 ‖ B1 ‖ 00000001 ‖ F1 ‖ B1` (112 bytes) |
| `Sources` with no source | `00000000 ‖ 00000000 ‖ 00000000` |
| `PoolOrder.pair`, of the strategy `S` and pair 7; none | `01 ‖ S ‖ 00000007`; `00` |

`Ordinal` is `u64, u32, u32`. Floating point never appears. `BookState.token_ids` is not encoded: it is the inverse
of `tokens`, and a decoder rebuilds it from them.

One state has one encoding, so nothing in it stands for nothing and nothing has two forms:

- a fee pot of 0 has no entry in `fee_pots` (a pot that reaches 0 is removed, and adding 0 to a pot that has none
  creates none); a pair with neither its floor nor its share set has no entry in `pair_defaults` (EVENTS.md 4.16); an
  hourly value of 0 has no entry in `DeploymentState.hourly` (ALGORITHMS.md 9.2);
- `pending_owner` is `None`, never `Some` of the zero address (EVENTS.md 4.16 stores a proposal of 0 as none);
- a pair default's key has `token0 < token1`;
- the snapshot's lists (8.4) are in ascending order of their keys, with no entry that stands for nothing.

A decoder refuses bytes that are not the encoding of a value: trailing bytes; a `bool` or an `Option` tag other than
0 or 1; a `BigUint` with a leading zero byte; a `String` that is not UTF-8; an enum code that names nothing; map keys,
or a snapshot list's keys, that do not strictly ascend; an array whose count is not its length (4, a slot's
`orders`); a fee pot or an hourly value of 0; a pair default with neither part set, or with `token0 ≥ token1`; a
`pending_owner` of `Some` zero address. An import refuses more (8.3 step 4).

### 8.2 Export

Daily per deployment, by the writer, while the deployment is `live` (SYNC.md 5.1; a backfill exports nothing), when
`snapshots.export` is configured. Day D's export time is `T` = D at `snapshots.export.at` (default `00:00Z`). Day D's
export is **done** when the stack's manifest (8.5) names a block whose time is `≥ T` and the published pointer owes
it nothing ("Publishing", below): it names that manifest, or it is another stack's, or there is none and `publish` is
not set (CONFIG.md 3.3). The writer reads both from S3 at its start, and knows them from its own writes after.

The `export-snapshot` command (SYNC.md 7.4) runs an export at once: its target is the deployment's finalized block at
the moment the command takes it, between two of the deployment's batches, with no commit awaited and whatever that
block's time; its clone is taken as step 2 below, and it is built and published as below. A deployment runs one export
at a time, the daily one or a command's. A command's export whose block's time is `≥ T` counts for day D like any
other.

**The target**, taken right after a commit, before the next batch is applied:

1. The first commit after which the finalized block (`chain_cursor.finalized_number` and `finalized_hash`, the
   deployment's confirmed block `fc`, SYNC.md 4.1) has a time `≥ T`, while the stack's manifest for day D is not
   written, takes it as the target `X`. In `live` every tail block is applied, so `X` is an applied block and its time
   is known. Waiting for the finalized block itself, not the head, to pass `T` makes the manifest, once written, count
   for day D.
2. The writer clones the in-memory state (a full copy of its served state, SYNC.md 6.3: the pipeline then goes on)
   together with the journal's entries above `X`. Those are all tail blocks, so the journal holds every one of them
   (SYNC.md 4.1). It applies them to the clone, newest block first: the clone is the state at `X`. Its cursor's
   `finalized_block` and `finalized_hash` are `X`'s own: `X` is the finalized block when the clone is taken, and
   taking the clone back to `X` leaves them as they were (6.3). So the snapshot's cursor is `X`'s block, hash and time,
   finalized at `X`, which is the cursor an import of it starts from (8.3 step 5): an imported state encodes to the
   very snapshot it came from (8.4; ACCEPTANCE.md 1, 4).

Nothing is written for the target and nothing is held: the clone has all it needs.

**Building and publishing**, in the background, from the clone:

1. compute the carries at `X` (8.6) from the database (rows at or below `X` are final, so a read now gives the same
   answer as a read at `X`): the clones of `mismatch_carry` and those with an `account_mismatches` row with
   `block_number ≤ X`. They are read in one
   `REPEATABLE READ` transaction that also checks that the deployment is not `resyncing` (`chain_cursor.status <> 3`)
   and that its generation is the clone's: a resync deletes those rows long before its new generation shows (SYNC.md
   7.4), so either check failing abandons the export;
2. encode the snapshot file (8.4), compress it with zstd level 19, compute its SHA-256 `h`;
3. upload it to the immutable object
   `s3://<bucket>/<chainId>/<book>/stacks/<stack>/snapshots/<X>-<blockHash>-<h>.snap.zst` with
   `If-None-Match: *` (S3 conditional write), with no tag (retention, below): an object of that name already there
   has the same content (its name holds the hash), so a "precondition failed" answer is success; then read back its
   size and SHA-256 and compare. Objects are never overwritten; an object a manifest names is never replaced;
4. write the stack's manifest (8.5) **monotonically**: read `<chainId>/<book>/stacks/<stack>/latest.json` (`stack` from
   CONFIG.md 3.3: each stack of a rebuild has its own, so two stacks never share a manifest or an object, and deleting
   one stack's prefix never touches the other's, SYNC.md 7.7) and its ETag; when it names a block `≥ X`, write nothing;
   else `PUT` the new manifest with `If-Match: <ETag>` (or `If-None-Match: *` when there is none); on a precondition
   failure, read it again and repeat the comparison. A deposed writer can thus never move the manifest back, and two
   writers cannot both win. Right before the `PUT`, the writer checks that the deployment's generation is still the
   clone's and that it is not `resyncing` (a resync that has begun since abandons the export, SYNC.md 7.4) and clears
   the expiry tag of the object the manifest is to name (`DeleteObjectTagging`; retention, below), so a manifest never
   names an object that carries it.

**Publishing.** Step 4 is followed by writing the stack's signed manifest to the **published pointer**
`<chainId>/<book>/latest.json`, by the same compare-and-write (`If-Match` the ETag just read, or `If-None-Match: *`
when there is none; on a precondition failure, read it again and decide again), but only while the pointer is the
stack's own: it names a manifest of the same `stack` at a lower block, or there is none and `publish` is set (CONFIG.md
3.3). An export never replaces another stack's pointer, whatever its block and whatever `publish` says, so a stack
that no longer serves, or one late with a write or started again, cannot move it back. The pointer moves from one stack
to another only by `publish-stack`, run explicitly at a switch of a rebuild (SYNC.md 7.7 step 4), which writes its
stack's manifest there by the same compare-and-write whichever stack's the pointer names. Right before a write, the
expiry tag of the object it is to name is cleared, as for the manifest. A commit that finds day D's manifest written
but the pointer still owed that manifest (a stop between the two writes) writes only the pointer: nothing is built
again.

**Failures.** A failure or a stop at any step leaves the previous manifest, naming a complete object, and the clone is
dropped. Since day D's export is still not done, the next commit does what is missing: a new target, its own finalized
block, when the manifest is not written, else the pointer alone; after a restart, the first commit does. A day whose
export has not succeeded after `snapshots.export.max_attempts` (CONFIG.md) raises an alert and waits for the next day.

**Retention.** Only a superseded snapshot object expires. An object is uploaded with no tag (step 3). Once neither its
stack's manifest nor the published pointer names it, the writer gives it the object tag `olobook-retention=superseded`,
and the bucket's lifecycle rule deletes the objects with that tag 30 days after their upload (a rule the deployer sets
on the bucket; S3 counts a rule's days from an object's creation, so one superseded when older than that goes at the
rule's next run). The rule matches the tag, not a key prefix: every key starts with `<chainId>/<book>/`, which no prefix
filter can name in advance. The stack manifests and the published pointer carry no tag and never expire: each is
rewritten in place and is where every import starts (8.3).

- **When.** Right after a write that stops naming an object `P`: step 4 replacing the stack manifest's `P`, or a
  pointer write replacing the pointer's `P`. The writer then reads the other of the two (the pointer, or its stack's
  manifest) and tags `P` when neither names it. It tags only objects under its own stack's prefix, never another
  stack's.
- **Sweep.** After each export of the stack that succeeds (its manifest written, and the pointer when it is the stack's
  to write, "Publishing"), the writer lists its stack's `snapshots/` prefix and tags every untagged object that neither
  its manifest nor the pointer names and that was uploaded more than 24 hours ago: objects a failed or interrupted
  export left unnamed, and objects whose tagging failed. The 24 hours spare an object that an export still running is
  about to name. A pointer that does not read (an error, or bytes that are no manifest) tags nothing, as for "When":
  what it names is not known.
- **Failures.** A tagging that fails, or a stop before it, leaves the object untagged: it only stays longer, until the
  next sweep, a day later while exports succeed. An object is tagged only when neither its stack's manifest nor the
  pointer names it, and neither names it again after: the manifest only moves to a higher block (step 4), and the
  pointer only ever names a stack's current manifest object (after a switch back too, SYNC.md 7.7), which that stack has
  not tagged. Even so, every write of a manifest or of the pointer first clears the tag of the object it names (step 4,
  "Publishing"), so a named object is left tagged only when a tagging lands between that clear and the write itself: a
  `publish-stack` run (SYNC.md 7.7 step 4) that writes its stack's manifest as it read it while the stack's export,
  which still found another stack's pointer, wrote a newer manifest and tagged the object of the one it replaced, the
  very one the run writes. The run reads the stack's manifest again after its write and writes the newer one, so the
  pointer is left naming a tagged object only when the run fails before that second write: it exits 1 and is run again,
  and the stack's next export moves the pointer on in any case, both long before the lifecycle's 30 days from the
  object's upload. So the object the pointer names is not deleted while exports or a run of `publish-stack` succeed
  within those days; a day without an export raises the alert above.

### 8.3 Import

1. read `latest.json`; check its signature with `snapshot_pubkey`, its `format` and `reducerVersion` (equal to this
   build's), its `chainId` and `book`, and the book's entry of its `sources` (equal to the config's address and start
   block). The snapshot's state holds the other sources, which need not be the config's (SYNC.md 7.9);
2. download the snapshot, the manifest's `object` key under the manifest URL's prefix before `<chainId>/<book>/` (the
   bucket's root, or the distribution in front of it), and check its size and SHA-256;
3. read the agreed header of block `block` from the chain and check its hash against the manifest's;
4. decode, refusing what 8.1 refuses and also bytes that are no state:
   - a header (8.4: `block`, `blockHash`, `blockTime`) other than the BookState's `cursor`;
   - a value whose own key fields differ from its key (a market's `market_id`, a version's `version`, a pool record's
     `pos`, a slot's `maker` and `slot`, a batch record's `idx` and its place in `orders`, a broker's `clone`, a
     strategy's `strategy`, a pair's `strategy` and `pair_id`);
   - two tokens of one address;
   - a take window whose takes do not strictly ascend by ordinal;
   - a version's warm ranges that do not strictly ascend by `(made, from)` (2);

   then check the full hash (9.1) against the manifest's `stateHash`;
5. in one transaction, the same one that writes the `deployments` row (SYNC.md 7.1): the state tables;
   `wallet_hourly`; the `book_accounts` pairs (balances null); `take_window_seeds` from every market's window takes and
   `before`; `mismatch_carry` from the carries;
   `deployments.history_from_block = block + 1` and `history_from_time` = the block's time (8.6), and
   `deployments.imported_block = block` (SCHEMA.md 2.1);
   `chain_cursor` at `block` (its hash, time, finalized block = `block`: the snapshot's own cursor, 8.2);
6. sync on from `block + 1` (SYNC.md 7.1). Once live, the state is compared with the chain (9.2).

### 8.4 File layout

```
magic        4 bytes  "OLOS"
format       u16      1
reducer      u32      REDUCER_VERSION
chainId      u64
book         Address
block        u64
blockHash    B256
blockTime    u64
sections     the BookState (section 2, `cursor` last; each market's take window inside it; no `token_ids`, 8.1), then
             walletHourly  Vec<(Address, u32, u64, U256)>   (owner, market, hour as unix seconds, value)
             accounts      Vec<(Address, u32, u64)>          (owner, token id, touched_block)
             mismatchCarry Vec<Address>                      (clones, ascending)
```

Each list is in ascending order of its key: `walletHourly` by `(owner, market, hour)`, `accounts` by `(owner, token
id)`, `mismatchCarry` by clone. `walletHourly` holds no value of 0. A strategy's flips and round trips need no carry:
they are counted per pair in the state (`FlipPair`, ALGORITHMS.md 11.4).

Every snapshot is of the whole book (v1, API.md 4.1). An API snapshot carries the same sections as an export, its
carries read at its block.

### 8.5 Manifest

`latest.json`, UTF-8 JSON:

```json
{
  "format": 1,
  "reducerVersion": 7,
  "chainId": 56,
  "book": "0x1111111111111111111111111111111111111111",
  "block": 2000000,
  "blockHash": "0x…",
  "blockTime": 1700092800,
  "stateHash": "0x…",
  "sources": { "book": { "address": "0x11111111…", "startBlock": 1000000 } },
  "historyFrom": { "block": 1000000, "time": 1699600000 },
  "stack": "r7-e1-a",
  "object": "56/0x1111…/stacks/r7-e1-a/snapshots/2000000-0x<blockHash>-0x<sha256>.snap.zst",
  "size": 123456789,
  "sha256": "0x…",
  "createdAt": "2023-11-16T00:03:12Z",
  "signature": "0x…"
}
```

`stack` is the stack that made it (CONFIG.md 3.3). `object` is the immutable object of 8.2 step 4 (its name holds the
block, the block hash and the content's SHA-256).
`sources` names the book and its start block; `historyFrom` is the exporting deployment's coverage (SCHEMA.md 2.1), so
the carries are known to cover everything before it. `signature` is the KMS key's ECDSA P-256 signature (DER, hex) over
the SHA-256 of the manifest's canonical JSON without the `signature` member (keys sorted, no whitespace, RFC 8785). RFC
8785 writes a number as an IEEE 754 double, so every number in the manifest is an integer of at most 2^53 − 1; a
manifest with a larger one is neither signed nor accepted.

### 8.6 History coverage and carries

A deployment imported at block S has no history rows at or before S. Every number and list is in one of four kinds:

| Kind | Examples | After an import |
| --- | --- | --- |
| **State** | the book, the sources, order records (their lifetime totals included: filled, claimed, proceeds, rebates paid; and the pair each was placed for), Saved vs taking references, balances, Broker and strategy state, a strategy's live pairs and the counts of its cancelled ones (so its flips and round trips), a Hosting's deposit and withdrawal totals and their values (`hosting_totals`), take windows, hourly values | complete: in the snapshot |
| **Lifetime sums over history** | whether a clone's money ever failed to add up (ALGORITHMS.md 11.3) | complete: the snapshot's carry (`mismatch_carry`) plus the rows after S |
| **History lists and windows over history** | takes, fills, History rows, claims and cancels, batch calls, swaps, transfers listed one by one, closed orders' rows, a pair's hosting and updates (`flip_pair_events`); the 24-hour rebate, its 15-minute cells, Saved vs taking of the last 24 hours, APR | partial until they reach past S: lists start at `history_from_block`; a 24-hour number is complete only when `history_from_time ≤ now − 86,400` |
| **Sums over every order record** | the rebates an owner's records were ever paid (ALGORITHMS.md 6, lifetime paid) | unknown: the records that ended before S are not held, and no carry stands in for them; `deployments.imported_block` marks the import (SCHEMA.md 2.1) |

The API never reports a partial number as complete: every response carries the coverage (`meta.historyFrom`, API.md
1.3), and a 24-hour number whose window starts before `history_from_time` is null with the reason (API.md 6.4,
ALGORITHMS.md 1.5). An export carries the lifetime sums forward (8.2), so coverage never shrinks along a chain of
imports: carries always cover everything before the importing deployment's `history_from_block`.

## 9. State hashes and verification

### 9.1 Hashes

Two hashes of the state, each the sum modulo 2^256 of the terms `keccak256(tag u8 | key | value)` of its entities,
each term read as a big-endian 256-bit integer, so a change updates it in constant time (subtract the entity's old
term, add the new). `key` and `value` are the canonical encodings (8.1) of the table below; a key of "none" is 0 bytes.
The terms of a version's warm ranges (tags 5 and 31) cover its whole list, so a block that adds to it computes them
once, at its end, however many ranges it adds.

- **book hash**: the terms of tags 0 to 9, what the chain itself holds (OI 5.1);
- **full hash**: the terms of tags 0 to 9 and 20 to 36, everything else the state holds added.

| Tag | Entity | Key | Value | In |
| --- | --- | --- | --- | --- |
| 0 | book settings | none | `BookSettings` without `native_fees`: `(owner, pending_owner, fee_recipient, listing_fee, global_fee_floor_ppm, global_maker_bps)` | both |
| 1 | pair default | `(Address token0, Address token1)` | `PairDefaults` | both |
| 2 | token | `u32` token id | `Address` | both |
| 3 | market | `u32` market id | `(U256 key, u32 base_id, u32 quote_id, u32 spacing, U256 min_quote, bool proprietary, u16 current_version)` | both |
| 4 | version | `(u32 market id, u16 version)` | `(u32 fee_ppm, u32 maker_bps)` | both |
| 5 | warm ranges of a version | `(u32 market id, u16 version)` | `Vec<(u32 from, u64 n)>`, in the list's order: `(made, from)` ascending (2) | both |
| 6 | written position | `(u32 market id, u16 version, u32 pos)` | `U256`, the position's word as the chain holds it (OI 2, 5.1: tick, q, open units, filled units, side, USED, and in its owner field the record's `maker` as logged, not its attributed `owner`; a dead word's bits as OI 2; SCHEMA.md 3.5) | both |
| 7 | batch slot's words | `(u32 market id, u16 version, Address maker, u16 slot)` | `(U256 word, U256 set)` | both |
| 8 | fee pot | `u32` token id | `U256` | both |
| 9 | native fees | none | `U256`, `native_fees` | both |
| 20 | pool record | `(u32 market id, u16 version, u32 pos)` | `PoolOrder` | full |
| 21 | batch slot | `(u32 market id, u16 version, Address maker, u16 slot)` | `BatchSlot`, whole: `(maker, slot, word, set, update_count, orders)` (its `word` and `set` are tag 7's too) | full |
| 22 | broker | `Address` clone | `Broker` without `delegates` and `hosting` | full |
| 23 | delegate | `(Address clone, Address who)` | `Delegate` | full |
| 24 | strategy | `Address` strategy | `FlipStrategy` | full |
| 25 | take of a window | `(u32 market id, Ordinal ordinal)` | `WindowTake` | full |
| 26 | Hosting total | `(Address clone, u32 token id)` | `HostingTotal` | full |
| 27 | a window's `before` | `u32` market id | `WindowTake` | full |
| 28 | a market's listing | `u32` market id | `(Option<Address> proprietary_lister, Option<Address> proprietary_policy, U256 listing_fee_paid, Ordinal listed, B256 listed_tx, u64 listed_time)` | full |
| 29 | a version's making | `(u32 market id, u16 version)` | `(VersionCause cause, Ordinal made, B256 made_tx, u64 made_time)` | full |
| 30 | a token's registration | `u32` token id | `u64`, `registered_block` | full |
| 31 | the making of a version's warm ranges | `(u32 market id, u16 version)` | `Vec<Ordinal>`: each range's `made`, in the order of tag 5's list | full |
| 32 | hourly value (`DeploymentState.hourly`) | `(Address owner, u32 market id, u64 hour)` | `U256` | full |
| 33 | account (`DeploymentState.accounts`) | `(Address owner, u32 token id)` | `u64`, `touched_block` | full |
| 34 | flip pair | `(Address strategy, u32 pair id)` | `FlipPair` | full |
| 35 | leg binding | `(Address strategy, u32 market id, u16 version, u32 pos)` | `u32` pair id | full |
| 36 | sources | none | `Sources` | full |

Which entities have a term: tags 0, 9 and 36, always one; 2 and 30, each token; 3 and 28, each market; 4 and 29, each
version; 5 and 31, each version with at least one warm range; 6 and 20, each position with a record (a position only
warmed has none: its USED bit is in tag 5); 7 and 21, each slot; 8, each fee pot (never 0, 8.1); 1, each pair default;
22 to 24 and 26, each broker, delegate, strategy and Hosting total; 25, each take of a take window; 27, each window with
a `before`; 32, each hourly value (never 0, ALGORITHMS.md 9.2); 33, each account; 34, each live pair; 35, each
binding. A window is not one entity: each take
is, so an append or a drop changes one term, not the whole window.

Every field of `DeploymentState` (its `BookState` included), and of every type it holds, is in at least one hash,
except:

- `chain_id` and `book`: they name the deployment the state is of. A snapshot's header and its manifest carry them,
  and an import checks them (8.3).
- `token_ids`: the inverse of `tokens` (8.1).
- a token's `symbol`, `name`, `decimals` and `metadata_block`: they are read at a block that depends on when
  the writer came to the token, and may be set in a later block than the one that registered it, so two replays of the
  same logs made at different times can hold different values, and the hashes must be equal for equal logs (SYNC.md
  5.3).
- `cursor`: the block the hashes are taken at, published beside them (API.md 4.3); its finalized part moves without a
  block (6.1).
- an account's `balance` and `read_block`: the writer's reads at the head (SYNC.md 5.1), which a follower does not
  make (SYNC.md 7.5). Its `touched_block` is in tag 33: `olobook-core` sets it as it applies a block, for every holder
  of the state alike (EVENTS.md 1.6, SYNC.md 5.1 step 1).

Both hashes are published with each block (API.md 4.3), each sum written as its 32 bytes, big-endian (`bookHash` and
`fullHash`, a `hash` of API.md 1.2; the manifest's `stateHash` is the full hash, 8.5): a thick SDK checks the book
hash, a follower the full hash. The sum is a consistency check between honest implementations, not a commitment
against an adversary.

### 9.2 Verification against the chain

After catching up and then every `verify_every_blocks` (CONFIG.md, default 10,000) blocks, the writer compares its
state with the chain, in the background, at one **pinned view**, `(generation, fc, fc's hash)`: `fc` is what the
verification goes by (SYNC.md 4.1), and no rollback goes below it (SYNC.md 4.3), so a reorg of the tail never abandons
the pass. Its steps:

1. It takes the published view's generation and a clone of its state, a full copy of the served state (SYNC.md 6.3),
   so the pipeline keeps running, and takes the clone back to `fc` with the journal's entries above `fc`, as an
   export's is (8.2, "The target", step 2).
2. It reads, by `eth_call` agreed (SYNC.md 3) at `fc` by its hash (EIP-1898, `requireCanonical: true`): every market's
   `configOf`, every live position's `orderWord`, every live slot's `batchOf`, `balanceOf(id, address(0))` of every
   registered token, 0 included (a token with no pot entry, 8.1, expects 0), the settings (`owner`, `pendingOwner`,
   `feeRecipient`, `listingFeeCurrent`, `pairDefaultsOf` of each known pair, and `pairDefaultsOf(address(0),
   address(1))`, a pair no listing can have, expected like any pair (its own floor or share where the owner set one,
   else the global ones), so the global floor and share are read even when no pair has defaults).
3. It compares those with the clone's answers, each the getter's own: `pairDefaultsOf` gives the pair's floor and
   share as a listing meets them, each the pair's own when set (0 included) and the global one when not (OLO_INDEXING
   1.7), while the clone holds the pair's own only. A market, live position or live slot the clone gives no answer for
   (no C of its version, or no word) is a difference too, since every one of them is compared; so are the four
   settings reads when the clone holds no settings, and no `pairDefaultsOf` is then read, since its answer rests on
   them.

A difference pauses the deployment with reason `verify_mismatch` and the list of differences (SYNC.md 6.4). A read
refused because `fc` is not canonical, or a resync of the deployment (SYNC.md 7.4), abandons the pass with no verdict;
the next pass pins a new view. The state at `fc` and the chain at `fc` are thus always compared, never a state with a
chain that has moved on.

The `verify` command (SYNC.md 7.4) runs the same pass from outside: it reads the service's snapshot over the API
(API.md 4.1), which names its `(generation, block, hash)`, and compares it with the chain at that block. It writes
nothing and takes no lock, so it runs beside a live writer, as the rebuild's readiness check needs (SYNC.md 7.7).
