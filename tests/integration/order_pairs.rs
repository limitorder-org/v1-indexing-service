//! An order's pair as the query reads it (EVENTS.md 5.6, "An order's pair"; API.md 3.1): rows written as the service
//! holds them, each case's answer written from the rule.

use alloy_primitives::Address;
use olobook_indexer::store::rows::read_pairs::{self, OrderPair, RecordKey};
use sqlx::PgConnection;

use crate::support::pg::TestDb;

const DEP: i16 = 1;
const MARKET: i64 = 3;
/// Two clones with a strategy each, of one owner, and a wallet with none.
const CLONE: Address = Address::repeat_byte(0xc1);
const OTHER_CLONE: Address = Address::repeat_byte(0xc2);
const WALLET: Address = Address::repeat_byte(0x0b);
const OWNER: Address = Address::repeat_byte(0x0a);
const STRATEGY: Address = Address::repeat_byte(0x5a);
const OTHER_STRATEGY: Address = Address::repeat_byte(0x5b);

/// A pool record as `pool_orders` holds it: its key, its maker, side and placed tick, and the log that created it.
#[derive(Clone, Copy)]
struct Order {
    maker: Address,
    market: i64,
    version: i32,
    pos: i64,
    incarnation: i32,
    is_bid: bool,
    placed_tick: i32,
    tick: i32,
    block: i64,
    log: i32,
    tx: u8,
}

/// The clone's bid at position 9, tick 100, created by log 1 of transaction 1 in block 40.
const ORDER: Order = Order {
    maker: CLONE,
    market: MARKET,
    version: 1,
    pos: 9,
    incarnation: 1,
    is_bid: true,
    placed_tick: 100,
    tick: 100,
    block: 40,
    log: 1,
    tx: 1,
};

/// A `flip_pair_events` row: a `PairSet` (kinds 0 to 2) or a `PairCancelled` (3), its legs as (position, tick).
#[derive(Clone, Copy)]
struct Set {
    strategy: Address,
    pair: i64,
    kind: i16,
    market: i64,
    version: i32,
    bid: (i64, i32),
    ask: (i64, i32),
    block: i64,
    log: i32,
    tx: u8,
}

/// Pair 0 hosted in `ORDER`'s transaction, its bid leg at `ORDER`'s position and tick.
const SET: Set = Set {
    strategy: STRATEGY,
    pair: 0,
    kind: 0,
    market: MARKET,
    version: 1,
    bid: (9, 100),
    ask: (10, 200),
    block: 40,
    log: 2,
    tx: 1,
};

/// A `flips` row: the `Flipped` that grew a leg.
#[derive(Clone, Copy)]
struct Flip {
    strategy: Address,
    pair: i64,
    market: i64,
    version: i32,
    pos: i64,
    incarnation: i32,
    block: i64,
    log: i32,
    tx: u8,
}

/// Pair 0's flip in `ORDER`'s transaction, resting `ORDER`'s record.
const FLIP: Flip = Flip {
    strategy: STRATEGY,
    pair: 0,
    market: MARKET,
    version: 1,
    pos: 9,
    incarnation: 1,
    block: 40,
    log: 3,
    tx: 1,
};

fn key(o: &Order) -> RecordKey {
    (o.market, o.version, o.pos, o.incarnation)
}

fn bound(pair_id: u32) -> OrderPair {
    OrderPair::Bound {
        strategy: STRATEGY,
        pair_id,
    }
}

async fn write_order(conn: &mut PgConnection, o: &Order) {
    sqlx::query(
        "INSERT INTO pool_orders (dep, market_id, version, pos, incarnation, maker, owner, is_bid, tick, q,
           placed_tick, placed_amount, open, unclaimed, filled_total, claimed_total, proceeds_base_total,
           proceeds_quote_total, refunded_base_total, refunded_quote_total, maker_part_total, status, modifications,
           created_block, created_log_index, created_sub_index, created_tx, created_time)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 0, $10, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, $11, $12, 0, $13,
           to_timestamp(1800000000))",
    )
    .bind(DEP)
    .bind(o.market)
    .bind(o.version)
    .bind(o.pos)
    .bind(o.incarnation)
    .bind(o.maker.as_slice())
    .bind(OWNER.as_slice())
    .bind(o.is_bid)
    .bind(o.tick)
    .bind(o.placed_tick)
    .bind(o.block)
    .bind(o.log)
    .bind([o.tx; 32].as_slice())
    .execute(conn)
    .await
    .unwrap();
}

async fn write_set(conn: &mut PgConnection, e: &Set) {
    sqlx::query(
        "INSERT INTO flip_pair_events (dep, block_number, log_index, block_time, tx_hash, strategy, clone, owner,
           pair_id, kind, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick, bid_amount, ask_amount)
         VALUES ($1, $2, $3, to_timestamp(1800000000), $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, 1, 1)",
    )
    .bind(DEP)
    .bind(e.block)
    .bind(e.log)
    .bind([e.tx; 32].as_slice())
    .bind(e.strategy.as_slice())
    .bind(CLONE.as_slice())
    .bind(OWNER.as_slice())
    .bind(e.pair)
    .bind(e.kind)
    .bind(e.market)
    .bind(e.version)
    .bind(e.bid.0)
    .bind(e.ask.0)
    .bind(e.bid.1)
    .bind(e.ask.1)
    .execute(conn)
    .await
    .unwrap();
}

async fn write_flip(conn: &mut PgConnection, f: &Flip) {
    sqlx::query(
        "INSERT INTO flips (dep, block_number, log_index, block_time, tx_hash, strategy, caller, pair_id, market_id,
           version, from_version, leg_pos, leg_incarnation, leg_tick, leg_is_bid, leg_amount, grown_by, round_trip)
         VALUES ($1, $2, $3, to_timestamp(1800000000), $4, $5, $6, $7, $8, $9, $9, $10, $11, 100, true, 1, 1, false)",
    )
    .bind(DEP)
    .bind(f.block)
    .bind(f.log)
    .bind([f.tx; 32].as_slice())
    .bind(f.strategy.as_slice())
    .bind(OWNER.as_slice())
    .bind(f.pair)
    .bind(f.market)
    .bind(f.version)
    .bind(f.pos)
    .bind(f.incarnation)
    .execute(conn)
    .await
    .unwrap();
}

/// A deployment with both clones' strategies and these rows; `imported` its `imported_block`.
async fn written(
    imported: Option<i64>,
    orders: &[Order],
    sets: &[Set],
    flips: &[Flip],
) -> Option<TestDb> {
    let db = TestDb::new().await?;
    let mut conn = db.pool.acquire().await.unwrap();
    // the book's rows alone: no market and no broker behind them
    sqlx::query("SET session_replication_role = replica")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO deployments (dep, chain_id, book, book_start_block, history_from_block, history_from_time,
           imported_block)
         VALUES ($1, 31337, decode(repeat('bb', 20), 'hex'), 1, 1, to_timestamp(0), $2)",
    )
    .bind(DEP)
    .bind(imported)
    .execute(&mut *conn)
    .await
    .unwrap();
    for (strategy, broker) in [(STRATEGY, CLONE), (OTHER_STRATEGY, OTHER_CLONE)] {
        sqlx::query(
            "INSERT INTO flip_strategies (dep, strategy, broker, owner, enabled, min_eligible_filled, retired_flips,
               retired_round_trips, created_block)
             VALUES ($1, $2, $3, $4, true, 0, 0, 0, 1)",
        )
        .bind(DEP)
        .bind(strategy.as_slice())
        .bind(broker.as_slice())
        .bind(OWNER.as_slice())
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    for o in orders {
        write_order(&mut conn, o).await;
    }
    for e in sets {
        write_set(&mut conn, e).await;
    }
    for f in flips {
        write_flip(&mut conn, f).await;
    }
    sqlx::query("SET session_replication_role = origin")
        .execute(&mut *conn)
        .await
        .unwrap();
    drop(conn);
    Some(db)
}

async fn pairs_of(db: &TestDb, records: &[RecordKey]) -> Vec<OrderPair> {
    let mut conn = db.pool.acquire().await.unwrap();
    read_pairs::order_pairs(&mut conn, DEP, records)
        .await
        .unwrap()
}

/// Writes the rows and reads every order's pair, in `orders`' order.
async fn read(orders: &[Order], sets: &[Set], flips: &[Flip]) -> Option<Vec<OrderPair>> {
    let db = written(None, orders, sets, flips).await?;
    let keys: Vec<RecordKey> = orders.iter().map(key).collect();
    Some(pairs_of(&db, &keys).await)
}

/// Spec: EVENTS 5.6 (the pair is the record's, its incarnation included, not the position's)
#[tokio::test]
async fn each_incarnation_of_a_position_has_its_own_pair() {
    let again = Order {
        incarnation: 2,
        block: 42,
        tx: 2,
        ..ORDER
    };
    let second = Set {
        pair: 1,
        block: 42,
        tx: 2,
        ..SET
    };
    let Some(got) = read(&[ORDER, again], &[SET, second], &[]).await else {
        return;
    };
    assert_eq!(got, [bound(0), bound(1)]);
}

/// Spec: EVENTS 5.6 (a pair log binds the record that holds the position: placed, cancelled and hosted in one
/// transaction, the hosted record alone is the pair's; hosted and then replaced, the first record alone)
#[tokio::test]
async fn a_pair_log_names_the_record_that_holds_its_position() {
    let hosted = Order {
        incarnation: 2,
        log: 3,
        ..ORDER
    };
    let after = Set { log: 4, ..SET };
    let Some(got) = read(&[ORDER, hosted], &[after], &[]).await else {
        return;
    };
    assert_eq!(got, [OrderPair::Unbound, bound(0)]);
    let replaced = Order {
        incarnation: 2,
        log: 5,
        ..ORDER
    };
    let Some(got) = read(&[ORDER, replaced], &[SET], &[]).await else {
        return;
    };
    assert_eq!(got, [bound(0), OrderPair::Unbound]);
    // the next record created in a later block, at a lower log index than the pair log: the first keeps its pair
    let later = Order {
        incarnation: 2,
        block: 41,
        log: 0,
        tx: 2,
        ..ORDER
    };
    // and the next incarnations of another position, market or version do not count
    let elsewhere = [
        Order {
            pos: 11,
            incarnation: 2,
            log: 0,
            ..ORDER
        },
        Order {
            market: MARKET + 1,
            incarnation: 2,
            log: 0,
            ..ORDER
        },
        Order {
            version: 2,
            incarnation: 2,
            log: 0,
            ..ORDER
        },
    ];
    let mut orders = vec![ORDER, later];
    orders.extend(elsewhere);
    let Some(got) = read(&orders, &[SET], &[]).await else {
        return;
    };
    assert_eq!(got.first(), Some(&bound(0)));
}

/// Spec: EVENTS 5.6 (nothing changes an order's pair: an amend moves the order to another tick; a move to a newer
/// version puts the pair's id on the new orders, bound by `Flipped` or by `PairSet`)
#[tokio::test]
async fn an_amended_leg_and_a_moved_pair_keep_the_pair() {
    let amended = Order { tick: 150, ..ORDER };
    let flipped_to = Order {
        version: 2,
        block: 50,
        tx: 2,
        ..ORDER
    };
    let moved_to = Order {
        version: 2,
        pos: 10,
        is_bid: false,
        placed_tick: 200,
        tick: 200,
        block: 50,
        tx: 2,
        ..ORDER
    };
    let moved = Set {
        kind: 2,
        version: 2,
        block: 50,
        log: 6,
        tx: 2,
        ..SET
    };
    let flip = Flip {
        version: 2,
        block: 50,
        tx: 2,
        ..FLIP
    };
    let updated = Set {
        kind: 1,
        bid: (9, 150),
        block: 45,
        tx: 3,
        ..SET
    };
    let orders = [amended, flipped_to, moved_to];
    let Some(got) = read(&orders, &[SET, updated, moved], &[flip]).await else {
        return;
    };
    assert_eq!(got, [bound(0), bound(0), bound(0)]);
}

/// Spec: EVENTS 5.6 (an order the clone placed itself where a live pair's leg would rest is of no pair; an order its
/// pair left behind is still of that pair)
#[tokio::test]
async fn a_plain_order_at_an_empty_leg_has_none_and_a_leg_left_behind_keeps_its_pair() {
    // pair 0 hosted in block 30 with its bid leg empty; the clone's own order rests there in block 40
    let hosted_before = Set {
        block: 30,
        tx: 9,
        ..SET
    };
    let Some(got) = read(&[ORDER], &[hosted_before], &[]).await else {
        return;
    };
    assert_eq!(got, [OrderPair::Unbound]);
    let cancelled = Set {
        kind: 3,
        block: 45,
        tx: 3,
        ..SET
    };
    let Some(got) = read(&[ORDER], &[SET, cancelled], &[]).await else {
        return;
    };
    assert_eq!(got, [bound(0)]);
}

/// Spec: EVENTS 5.6 (only a `PairSet` or a `Flipped` of the maker's strategy, in the creating transaction after the
/// record's log, that names the record binds it); SCHEMA 4.9 (kind 3 is a cancel)
#[tokio::test]
async fn a_pair_log_that_does_not_name_the_record_binds_nothing() {
    // each differs from the binding log in one thing alone
    let near = [
        Set {
            market: MARKET + 1,
            ..SET
        },
        Set { version: 2, ..SET },
        Set {
            bid: (8, 100),
            ..SET
        },
        Set {
            bid: (9, 101),
            ..SET
        },
        Set {
            bid: (8, 100),
            ask: (9, 100),
            ..SET
        },
        Set { log: 0, ..SET },
        Set { block: 41, ..SET },
        Set { tx: 2, ..SET },
        Set {
            strategy: OTHER_STRATEGY,
            ..SET
        },
        Set { kind: 3, ..SET },
    ];
    for (pair, set) in (0..).zip(near) {
        let set = Set { pair, ..set };
        let Some(got) = read(&[ORDER], &[set], &[]).await else {
            return;
        };
        assert_eq!(got, [OrderPair::Unbound], "PairSet case {pair}");
    }
}

/// Spec: EVENTS 5.6 (an empty leg a flip rests is bound by `Flipped`, which names its record)
#[tokio::test]
async fn a_flip_binds_the_record_it_names() {
    let Some(got) = read(&[ORDER], &[], &[FLIP]).await else {
        return;
    };
    assert_eq!(got, [bound(0)]);
    let near = [
        Flip {
            market: MARKET + 1,
            ..FLIP
        },
        Flip { version: 2, ..FLIP },
        Flip { pos: 8, ..FLIP },
        Flip {
            incarnation: 2,
            ..FLIP
        },
        Flip { block: 41, ..FLIP },
        Flip { tx: 2, ..FLIP },
        Flip {
            strategy: OTHER_STRATEGY,
            ..FLIP
        },
    ];
    for (pair, flip) in (0..).zip(near) {
        let flip = Flip { pair, ..flip };
        let Some(got) = read(&[ORDER], &[], &[flip]).await else {
            return;
        };
        assert_eq!(got, [OrderPair::Unbound], "Flipped case {pair}");
    }
}

/// Spec: EVENTS 5.6 (an ask's pair names it on the ask side, at its tick); API 3.1 (null for an order of none: a
/// wallet's own, which no strategy serves, and another clone's)
#[tokio::test]
async fn an_ask_is_named_on_its_side_and_only_a_clones_order_has_a_pair() {
    let ask = Order {
        pos: 10,
        is_bid: false,
        placed_tick: 200,
        tick: 200,
        ..ORDER
    };
    let Some(got) = read(&[ask], &[SET], &[]).await else {
        return;
    };
    assert_eq!(got, [bound(0)]);
    let near = [
        Set {
            ask: (11, 200),
            ..SET
        },
        Set {
            ask: (10, 201),
            ..SET
        },
        Set {
            bid: (10, 200),
            ask: (11, 200),
            ..SET
        },
    ];
    for set in near {
        let Some(got) = read(&[ask], &[set], &[]).await else {
            return;
        };
        assert_eq!(got, [OrderPair::Unbound]);
    }
    for maker in [WALLET, OTHER_CLONE] {
        let order = Order { maker, ..ORDER };
        let Some(got) = read(&[order], &[SET], &[FLIP]).await else {
            return;
        };
        assert_eq!(got, [OrderPair::Unbound]);
    }
}

/// Spec: EVENTS 5.6 (the pair whose log bound the position: of two pairs naming one position in one transaction, on
/// opposite sides or at different ticks, the one that names the order's side and tick, whichever logs first)
#[tokio::test]
async fn of_two_pairs_naming_one_position_the_one_with_its_side_and_tick_binds() {
    let bid = Order { pos: 10, ..ORDER };
    let ask = Order {
        pos: 10,
        incarnation: 2,
        is_bid: false,
        block: 42,
        tx: 2,
        ..ORDER
    };
    // position 10 at tick 100: the bid of one pair and the ask of the other, in both log orders
    let as_ask = Set {
        bid: (8, 100),
        ask: (10, 100),
        ..SET
    };
    let as_bid = Set {
        pair: 1,
        bid: (10, 100),
        ask: (11, 200),
        log: 3,
        ..SET
    };
    let then_bid = Set {
        pair: 2,
        bid: (10, 100),
        ask: (11, 200),
        block: 42,
        tx: 2,
        ..SET
    };
    let then_ask = Set {
        pair: 3,
        bid: (8, 100),
        ask: (10, 100),
        block: 42,
        log: 3,
        tx: 2,
        ..SET
    };
    let sets = [as_ask, as_bid, then_bid, then_ask];
    let Some(got) = read(&[bid, ask], &sets, &[]).await else {
        return;
    };
    assert_eq!(got, [bound(1), bound(3)]);
    // one side, two ticks
    let low = ORDER;
    let high = Order { pos: 12, ..ORDER };
    let sets = [
        Set {
            bid: (9, 101),
            ..SET
        },
        Set {
            pair: 1,
            log: 3,
            ..SET
        },
        Set {
            pair: 2,
            bid: (12, 100),
            log: 4,
            ..SET
        },
        Set {
            pair: 3,
            bid: (12, 101),
            log: 5,
            ..SET
        },
    ];
    let Some(got) = read(&[low, high], &sets, &[]).await else {
        return;
    };
    assert_eq!(got, [bound(1), bound(2)]);
}

/// Spec: EVENTS 5.6 (a `PairSet` binds each leg that has a record bound by no earlier log: of two logs that name the
/// record on its side at its tick, the first)
#[tokio::test]
async fn the_first_log_that_names_the_record_binds_it() {
    let second = Set {
        pair: 1,
        log: 4,
        ..SET
    };
    let Some(got) = read(&[ORDER], &[second, SET], &[]).await else {
        return;
    };
    assert_eq!(got, [bound(0)]);
    let flip = Flip {
        pair: 2,
        log: 3,
        ..FLIP
    };
    let later = Set {
        pair: 1,
        log: 4,
        ..SET
    };
    let Some(got) = read(&[ORDER], &[later], &[flip]).await else {
        return;
    };
    assert_eq!(got, [bound(2)]);
    let earlier = Set {
        pair: 1,
        log: 2,
        ..SET
    };
    let Some(got) = read(&[ORDER], &[earlier], &[flip]).await else {
        return;
    };
    assert_eq!(got, [bound(1)]);
}

/// Spec: STATE 8.6 (a record created up to the import has no pair logs behind it), SCHEMA 2 (`imported_block`); a
/// record the service does not hold is of no pair
#[tokio::test]
async fn a_record_up_to_the_import_is_marked_and_an_unheld_one_is_unbound() {
    let after = Order {
        pos: 11,
        block: 41,
        ..ORDER
    };
    let named = Set {
        bid: (11, 100),
        block: 41,
        ..SET
    };
    let Some(db) = written(Some(40), &[ORDER, after], &[SET, named], &[]).await else {
        return;
    };
    let unheld = Order { pos: 12, ..ORDER };
    let got = pairs_of(&db, &[key(&unheld), key(&after), key(&ORDER)]).await;
    assert_eq!(got, [OrderPair::Unbound, bound(0), OrderPair::Imported]);
}
