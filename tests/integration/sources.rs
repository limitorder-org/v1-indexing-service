//! The lists of sources in the database (SCHEMA.md 3.11; STATE.md 2, 6.1): what a first start writes, a block that
//! changes them, and the rollback of such a block.

use alloy_primitives::{Address, B256};
use olobook_core::state::{BlockInput, DeploymentState, FlipFactory, Sources};
use olobook_indexer::apply::AppliedBlock;
use olobook_indexer::store::Held;
use std::collections::BTreeMap;

use crate::rollback::{commit_applied, expected_at, final_up_to, roll_back};
use crate::sample_batch::{FIXTURE, assert_loads_back, devnet_sources};
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

/// A row of `sources`: its role, its place, its address and the BrokerFactory it serves.
type Row<A = Address> = (i16, i32, A, Option<A>);

/// The rows of `sources`, by role and place.
async fn stored(db: &TestDb) -> Vec<Row> {
    let rows: Vec<Row<Vec<u8>>> = sqlx::query_as(
        "SELECT role, place, address, broker_factory FROM sources ORDER BY role, place",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    rows.into_iter()
        .map(|(role, place, address, factory)| {
            let factory = factory.map(|f| Address::from_slice(&f));
            (role, place, Address::from_slice(&address), factory)
        })
        .collect()
}

/// Applies a block without logs right above the state's cursor, from which on the lists are `sources`.
fn change(state: &mut DeploymentState, sources: &Sources) -> AppliedBlock {
    let cursor = *state.book().cursor();
    let (number, time) = (cursor.block + 1, cursor.time + 1);
    let hash = B256::with_last_byte(u8::try_from(number % 251).unwrap());
    let senders = BTreeMap::new();
    let input = BlockInput {
        number,
        hash,
        time,
        sources: Some(sources),
        logs: &[],
        senders: &senders,
    };
    let output = state.apply_block(&input).unwrap();
    AppliedBlock {
        number,
        hash,
        parent_hash: Some(cursor.hash),
        time,
        logs: Vec::new(),
        senders,
        sources: Some(sources.clone()),
        output,
    }
}

/// Spec: SCHEMA 3.11 (one row for each entry of the three lists, the places of a role from 0; the first start writes
/// them, and a block that changes the lists the rows that differ), 1.3 (`sources.role`); STATE 2 (a list's order), 6.1
/// (the sources' rows in a block's undo), 7 step 1; SYNC 4.3
#[tokio::test]
async fn a_change_of_the_lists_is_stored_and_rolled_back() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let (mut tail, _, _) = final_up_to(db, &stream, stream[stream.len() / 2].number).await;
    let first = devnet_sources();
    let (r1, b1, f1) = (
        first.routers[0],
        first.broker_factories[0],
        first.flip_factories[0].address,
    );
    let configured = [(0, 0, r1, None), (1, 0, b1, None), (2, 0, f1, Some(b1))];
    assert_eq!(stored(&tail.db).await, configured, "the first start's");

    // a second set listed before the current one, then its router made the current one
    let [r2, b2, f2, f3] = [0x52, 0xb2, 0xf2, 0xf3].map(Address::repeat_byte);
    let serving = |address, broker_factory| FlipFactory {
        address,
        broker_factory,
    };
    let added = Sources {
        routers: vec![r2, r1],
        broker_factories: vec![b2, b1],
        flip_factories: vec![serving(f3, b2), serving(f2, b1), serving(f1, b1)],
    };
    let reordered = Sources {
        routers: vec![r1, r2],
        ..added.clone()
    };
    let held = Held::new(&tail.db.pool);
    let factories = [
        (1, 0, b2, None),
        (1, 1, b1, None),
        (2, 0, f3, Some(b2)),
        (2, 1, f2, Some(b1)),
        (2, 2, f1, Some(b1)),
    ];
    for (sources, routers) in [(&added, [r2, r1]), (&reordered, [r1, r2])] {
        let from = *tail.state.book().cursor();
        let block = change(&mut tail.state, sources);
        commit_applied(
            &held,
            &tail.state,
            std::slice::from_ref(&block),
            expected_at(&tail.deployment, from.block, from.hash),
            tail.cursor(block.number, block.hash, block.time),
        )
        .await;
        tail.applied.push(block);
        let mut rows: Vec<Row> = vec![(0, 0, routers[0], None), (0, 1, routers[1], None)];
        rows.extend(factories);
        assert_eq!(stored(&tail.db).await, rows);
        assert_loads_back(&tail.db, &tail.deployment, &tail.state).await;
    }

    roll_back(&tail).await;
    assert_eq!(stored(&tail.db).await, configured, "both blocks undone");
    assert_loads_back(&tail.db, &tail.deployment, &tail.before).await;
}
