//! The hourly wallet values' trim in the database (EVENTS.md 8; SCHEMA.md 6 step 5): a batch that crosses a whole hour
//! `H` leaves this deployment no row of an hour before `H − 23h`, and another deployment's rows untouched.

use alloy_primitives::{B256, keccak256};
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::run_final;
use olobook_indexer::view::Publisher;
use std::collections::BTreeMap;

use crate::sample_batch::{FIXTURE, first_start, pool_of};
use crate::support::fake_chain::{StreamBlock, read_stream};
use crate::support::pg::TestDb;

const HOUR: u64 = 3_600;

/// A block without logs after the stream's last, its time `time`.
fn empty_block_after(last: &StreamBlock, time: u64) -> StreamBlock {
    StreamBlock {
        number: last.number + 1,
        hash: format!("{:#x}", keccak256(b"a block past the hour")),
        parent_hash: last.hash.clone(),
        time,
        logs: Vec::new(),
        senders: BTreeMap::new(),
    }
}

/// Inserts an hourly row of `dep` for the hour starting at `hour`.
async fn insert_hourly(db: &TestDb, dep: i16, owner: &[u8], hour: u64) {
    sqlx::query(
        "INSERT INTO wallet_hourly (dep, owner, market_id, hour, value) VALUES ($1, $2, 1, to_timestamp($3), 1000)",
    )
    .bind(dep)
    .bind(owner)
    .bind(i64::try_from(hour).unwrap())
    .execute(&db.pool)
    .await
    .unwrap();
}

/// The hours (unix seconds) of `dep`'s rows.
async fn hours_of(db: &TestDb, dep: i16) -> Vec<u64> {
    let hours: Vec<i64> = sqlx::query_scalar(
        "SELECT extract(epoch FROM hour)::bigint FROM wallet_hourly WHERE dep = $1 ORDER BY hour",
    )
    .bind(dep)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    hours
        .into_iter()
        .map(|h| u64::try_from(h).unwrap())
        .collect()
}

/// Spec: EVENTS 8 (prologue step 2: at the first block at or past the next whole hour H, every owner's open orders'
/// value is written for H, and this deployment's rows of hours before H − 23h are deleted, so it holds H − 23h .. H);
/// SCHEMA 6 step 5 (the trim is the core's deletes, each by its full key, dep included); STATE 6.1, 7
#[tokio::test]
async fn a_batch_past_the_hour_trims_only_this_deployments_old_hours() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let last = stream.last().unwrap().clone();
    // H: the next whole UTC hour after the stream's last block; the appended block is past it
    let h = (last.time / HOUR + 1) * HOUR;
    stream.push(empty_block_after(&last, h + 5));
    let (deployment, state, view) = first_start(&db, &stream).await;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let rpc = pool_of(&stream);
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let (_, result) = run_final(
        &db.pool,
        &rpc,
        &mut sizer,
        &deployment,
        &publisher,
        state,
        last.number,
    )
    .await;
    result.unwrap();
    assert!(
        hours_of(&db, deployment.dep).await.is_empty(),
        "no hour crossed yet"
    );

    // rows of an hour before H − 23h and of H − 23h, for this deployment and for another one
    let owner = B256::repeat_byte(0x11);
    let other = deployment.dep + 1;
    for dep in [deployment.dep, other] {
        insert_hourly(&db, dep, &owner[..20], h - 24 * HOUR).await;
        insert_hourly(&db, dep, &owner[..20], h - 23 * HOUR).await;
    }
    let mut conn = db.pool.acquire().await.unwrap();
    let state = olobook_indexer::store::load::state(&mut conn, deployment.dep, deployment.config)
        .await
        .unwrap()
        .unwrap();
    drop(conn);
    // a restart: the state loaded from the database, its publisher's served state the loaded one
    let publisher = Publisher::new((*publisher.view()).clone(), state.clone(), 3_600);
    let past = last.number + 1;
    let (state, result) = run_final(
        &db.pool,
        &rpc,
        &mut sizer,
        &deployment,
        &publisher,
        state,
        past,
    )
    .await;
    result.unwrap();

    let hours = hours_of(&db, deployment.dep).await;
    assert!(
        hours.iter().all(|hour| *hour >= h - 23 * HOUR),
        "no hour before H − 23h: {hours:?}"
    );
    assert!(hours.contains(&(h - 23 * HOUR)), "H − 23h is kept");
    assert!(hours.contains(&h), "H is written");
    assert_eq!(
        hours_of(&db, other).await,
        vec![h - 24 * HOUR, h - 23 * HOUR],
        "another deployment's rows stay"
    );
    crate::sample_batch::assert_loads_back(&db, &deployment, &state).await;
}
