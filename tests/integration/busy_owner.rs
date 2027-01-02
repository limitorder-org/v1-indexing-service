//! The reads behind an owner's History and rebates (API.md 6.3, 6.4) for one that replaces its quotes every few blocks:
//! of the many rows that it writes, they read those that settled fills or ended an order alone, by the indexes that
//! hold these (SCHEMA.md 3.5, 3.6, 4.3).

use alloy_primitives::{Address, U256};
use olobook_indexer::store::StoreError;
use olobook_indexer::store::rows::read_account::{self, Source};
use olobook_indexer::store::rows::read_closed;
use olobook_indexer::store::rows::read_events::{self, EventsQuery};
use sqlx::PgConnection;

use crate::round_trip::scenario_a;
use crate::support::pg::TestDb;

/// The batch calls written, and every how many of them one paid fills.
const CALLS: i32 = 4_000;
const PAID_EVERY: i32 = 100;
/// The pool orders written, each modified without fills and then ended: cancelled, or claimed, one in `PAID_EVERY`.
const ORDERS: i32 = 2_000;

/// An owner of its own, and the clone that holds its orders.
const OWNER: Address = Address::repeat_byte(0xe1);
const CLONE: Address = Address::repeat_byte(0xe2);

/// Writes the rows of `CALLS` replaces of a quote of two sub-orders, one a block from block 1,001 on (EVENTS.md 4.12:
/// each ends the two orders before it and rests two new ones), and of `ORDERS` pool orders, a modify and an end each,
/// beside them.
async fn write(db: &TestDb) {
    let of = format!("decode('{CLONE:x}', 'hex') AS maker, decode('{OWNER:x}', 'hex') AS owner");
    let rows = format!(
        "CREATE TEMP TABLE calls AS
           SELECT dep, {of}, i, 1000 + i AS block, block_time, (i % {PAID_EVERY} = 0)::int AS paid
             FROM chain_cursor, generate_series(1, {CALLS}) i;
         CREATE TEMP TABLE orders AS SELECT * FROM calls WHERE i <= {ORDERS};
         INSERT INTO batch_slots (dep, market_id, version, maker, slot, word, set, update_count)
           SELECT dep, 3, 1, maker, 1, sha256('w'), sha256('s'), i FROM calls WHERE i = {CALLS};
         INSERT INTO batch_updates (dep, block_number, log_index, block_time, tx_hash, market_id, version, maker, owner,
                                    slot, kind, acted, word_before, set_before, word_after, set_after, fee, maker_part)
           SELECT dep, block, 4, block_time, sha256('c'), 3, 1, maker, owner, 1, 1, 3, sha256('w'), sha256('s'),
                  sha256('w'), sha256('s'), 20 * paid, 10 * paid
             FROM calls;
         -- the ended orders' rows (seq 0), the first of them paid in a call that settles, and the new orders' (seq 1)
         INSERT INTO order_events (dep, block_number, log_index, sub_index, seq, block_time, tx_hash, call_log_index,
                                   kind, market_id, version, slot, idx, incarnation, maker, owner, is_bid_before,
                                   is_bid_after, open_before, open_after, filled_paid, proceeds, fee, maker_part,
                                   refund, escrow, give_back)
           SELECT dep, block, 4, idx, seq, block_time, sha256('c'), 4, 11, 3, 1, 1, idx, i + seq, maker, owner,
                  CASE WHEN seq = 0 THEN idx = 0 END, CASE WHEN seq = 1 THEN idx = 0 END, 100 * (1 - seq), 100 * seq,
                  5 * settled, 50 * settled, 20 * settled, 10 * settled, 0, 0, 0
             FROM calls, generate_series(0, 1) idx, generate_series(0, 1) seq,
                  LATERAL (SELECT paid * (idx = 0 AND seq = 0)::int AS settled) s;
         INSERT INTO batch_orders (dep, market_id, version, maker, slot, idx, incarnation, owner, is_bid, tick, q,
                                   placed_tick, placed_amount, open, unclaimed, filled_total, claimed_total,
                                   proceeds_base_total, proceeds_quote_total, refunded_base_total,
                                   refunded_quote_total, maker_part_total, status, modifications, created_block,
                                   created_log_index, created_tx, created_time, closed_block, closed_log_index,
                                   closed_time)
           SELECT dep, 3, 1, maker, 1, idx, i, owner, idx = 0, 1, 0, 1, 100, 0, 0, 0, 0, 0, 0, 0, 0,
                  10 * paid * (idx = 0)::int, 4, 0, block - 1, 4, sha256('c'), block_time, block, 4, block_time
             FROM calls, generate_series(0, 1) idx;
         -- each pool order's modify, which paid nothing, and its cancel, or its claim
         INSERT INTO order_events (dep, block_number, log_index, sub_index, seq, block_time, tx_hash, call_log_index,
                                   kind, market_id, version, pos, incarnation, maker, owner, is_bid_before, open_before,
                                   open_after, filled_paid, proceeds, fee, maker_part, refund, escrow, give_back)
           SELECT dep, block, 6 + step, 0, 0, block_time, sha256('p'), 6 + step,
                  CASE WHEN step = 0 THEN 2 WHEN paid = 1 THEN 0 ELSE 1 END, 3, 1, 500000 + i, 1, maker, owner, true,
                  100, 0, 5 * paid * step, 5 * paid * step, 6 * paid * step, 3 * paid * step, 0, 0, 0
             FROM orders, generate_series(0, 1) step;
         INSERT INTO pool_orders (dep, market_id, version, pos, incarnation, maker, owner, is_bid, tick, q, placed_tick,
                                  placed_amount, open, unclaimed, filled_total, claimed_total, proceeds_base_total,
                                  proceeds_quote_total, refunded_base_total, refunded_quote_total, maker_part_total,
                                  status, modifications, created_block, created_log_index, created_sub_index,
                                  created_tx, created_time, closed_block, closed_log_index, closed_time)
           SELECT dep, 3, 1, 500000 + i, 1, maker, owner, true, 1, 0, 1, 100, 0, 0, 0, 0, 0, 0, 0, 0, 3 * paid, 4, 1,
                  block - 1, 6, 0, sha256('p'), block_time, block, 7, block_time
             FROM orders;"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(rows))
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("VACUUM ANALYZE")
        .execute(&db.pool)
        .await
        .unwrap();
}

/// What `read` answers in a transaction of its own, its queries planned as `plans` says, and the rows of `tables` (a
/// pattern of their names, the partitions' too) that it read: the connection's count after it less the one before,
/// which can hold earlier transactions' too.
async fn counted<T>(
    (db, plans): (&TestDb, &str),
    tables: &str,
    read: impl AsyncFnOnce(&mut PgConnection) -> Result<T, StoreError>,
) -> (T, i64) {
    let mut tx = db.pool.begin().await.unwrap();
    sqlx::query("SELECT set_config('plan_cache_mode', $1, true)")
        .bind(plans)
        .execute(&mut *tx)
        .await
        .unwrap();
    let before = rows_read(&mut tx, tables).await;
    let answer = read(&mut tx).await.unwrap();
    let after = rows_read(&mut tx, tables).await;
    tx.rollback().await.unwrap();
    (answer, after - before)
}

async fn rows_read(conn: &mut PgConnection, tables: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT sum(coalesce(seq_tup_read, 0) + coalesce(idx_tup_fetch, 0))::bigint FROM pg_stat_xact_user_tables
          WHERE relname ~ $1",
    )
    .bind(tables)
    .fetch_one(conn)
    .await
    .unwrap()
}

/// Spec: SCHEMA 4.3 (`order_events_owner_settles`, `order_events_owner_batch_settles`), 3.5, 3.6
/// (`pool_orders_owner_paid`, `batch_orders_owner_paid`); API 6.3 (the sources of an owner's claims, cancels and batch
/// settles, each read by its index), 6.4 (the settled group; `lifetime.paid`, the sum over the ended records)
///
/// Of the owner's 20,000 `order_events` rows, 4,000 batch calls and 10,000 ended orders, a page of 10 reads some tens,
/// whether PostgreSQL plans a query for its parameters or, as it may from a connection's sixth run of it on, without
/// them.
#[tokio::test]
async fn an_owner_that_replaces_its_quotes_has_its_settles_read_alone() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    write(&db).await;
    for plans in ["force_custom_plan", "force_generic_plan"] {
        reads_its_settles_alone((&db, plans), deployment.dep).await;
    }
}

/// The reads of [`OWNER`]'s settles and paid orders, what each answers and how many rows it reads.
async fn reads_its_settles_alone(of: (&TestDb, &str), dep: i16) {
    let events = |kinds: &[i16], paid_kinds: &[i16]| EventsQuery {
        dep,
        owner: OWNER,
        kinds: kinds.to_vec(),
        paid_kinds: paid_kinds.to_vec(),
        markets: Some(vec![3]),
        at_most: (i64::MAX, i32::MAX, i32::MAX, 1),
        floor: 0,
        limit: 10,
    };
    let source = Source {
        dep,
        owner: OWNER,
        markets: None,
        floor: 0,
        limit: 10,
    };
    // the blocks of the newest 10 rows when there is one every `step` blocks up to the `last` written
    let newest = |step: i32, last: i32| -> Vec<u64> {
        let blocks = (0..10).map(|n| u64::try_from(1_000 + last - n * step).unwrap());
        blocks.collect()
    };
    let u = U256::from::<u64>;

    // the History's claims and cancels, and the rebates' claims, which pass over the cancels
    let history = events(&[0, 1], &[2]);
    let (ended, read) = counted(of, "^order_events", async |conn| {
        read_events::owner_events(conn, &history).await
    })
    .await;
    let blocks: Vec<u64> = ended.iter().map(|e| e.block_number).collect();
    assert_eq!(blocks, newest(1, ORDERS));
    assert_eq!(read, 10, "{}: rows read for 10 claims and cancels", of.1);
    let rebates = events(&[], &[0, 1, 2]);
    let (claims, read) = counted(of, "^order_events", async |conn| {
        read_events::owner_events(conn, &rebates).await
    })
    .await;
    let blocks: Vec<u64> = claims.iter().map(|e| e.block_number).collect();
    assert_eq!(blocks, newest(PAID_EVERY, ORDERS));
    assert!(read <= i64::from(ORDERS), "{read} rows read for 10 claims");

    // the batch settles of both: a row a settle of each table, and what a sort by groups of 32 rows takes beyond
    let tables = "^(order_events|batch_updates)";
    let (settles, read) = counted(of, tables, async |conn| {
        read_account::batch_settles(conn, &source, (i64::MAX, i32::MAX)).await
    })
    .await;
    let blocks: Vec<u64> = settles.iter().map(|s| s.block_number).collect();
    assert_eq!(blocks, newest(PAID_EVERY, CALLS));
    for settle in &settles {
        assert_eq!((settle.orders, settle.base), (1, u(50)), "a bid's");
        assert_eq!(
            (settle.quote, settle.fee, settle.maker_part),
            (u(0), u(20), u(10))
        );
    }
    assert!(read <= 50, "{read} rows read for the History's 10");
    let (settles, read) = counted(of, tables, async |conn| {
        read_events::batch_settles(conn, &rebates).await
    })
    .await;
    let blocks: Vec<u64> = settles.iter().map(|s| s.block).collect();
    assert_eq!(blocks, newest(PAID_EVERY, CALLS));
    for settle in &settles {
        assert_eq!(
            (settle.orders, settle.filled, settle.maker_part),
            (1, u(5), Some(u(10)))
        );
    }
    assert!(read <= 50, "{read} rows read for the rebates' 10");

    // the rebates paid ever: 40 sub-orders' of 10 and 20 pool orders' of 3
    let (paid, read) = counted(of, "^(pool|batch)_orders", async |conn| {
        read_closed::closed_rebates_paid(conn, dep, OWNER, &[3]).await
    })
    .await;
    assert_eq!(paid, Some(u(40 * 10 + 20 * 3)));
    assert!(
        read <= 60,
        "{read} ended orders read for the 60 that were paid"
    );
}
