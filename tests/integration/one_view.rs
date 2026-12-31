//! A read whose rows or window move while it runs (API.md 1.3): an events page and a snapshot each come from the view
//! their meta names, whatever is committed or published in between.

use alloy_primitives::{Address, B256, U256};
use olobook_core::state::{DeploymentState, Sources};
use olobook_indexer::view::{
    BlockMessage, MessageSources, PublishedView, Publisher, RollbackMessage,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::api::{acceptance_chain, get, server, tls};
use crate::support::pg::TestDb;

/// Publishes an empty block `(number, hash)` after the served state's cursor, its message with the hashes the core
/// gives the state after it (as a writer's publish carries them, SYNC.md 6.3), under `view`, else the block's own.
fn publish(publisher: &Publisher, block: (u64, B256), view: Option<PublishedView>) {
    publish_with(publisher, block, view, (BTreeMap::new(), None));
}

/// As `publish`, the block's message with `senders` and `sources`.
pub(crate) fn publish_with(
    publisher: &Publisher,
    (number, hash): (u64, B256),
    view: Option<PublishedView>,
    (senders, sources): (BTreeMap<B256, Address>, Option<Sources>),
) {
    let mut state = publisher.with_served(|served| served.state().clone());
    let cursor = *state.book().cursor();
    let time = cursor.time + 1;
    let input = olobook_core::state::BlockInput {
        number,
        hash,
        time,
        sources: sources.as_ref(),
        logs: &[],
        senders: &senders,
    };
    let output = state.apply_block(&input).unwrap();
    let message = BlockMessage {
        kind: "block",
        number,
        hash,
        time,
        parent_hash: Some(cursor.hash),
        finalized: false,
        logs: Vec::new(),
        senders,
        tokens: Vec::new(),
        sources: sources.as_ref().map(MessageSources::from),
        book_hash: B256::from(output.hashes.book.to_be_bytes::<32>()),
        full_hash: B256::from(output.hashes.full.to_be_bytes::<32>()),
    };
    let view = view.unwrap_or_else(|| PublishedView {
        block: number,
        hash,
        time,
        chain_head: number,
        ..(*publisher.view()).clone()
    });
    publisher.publish(&[message], None, view).unwrap();
}

/// Sets the durable cursor to `(block, hash)`: a commit of that block.
pub(crate) async fn commit(db: &TestDb, (block, hash): (u64, B256)) {
    sqlx::query("UPDATE chain_cursor SET block_number = $1, block_hash = $2")
        .bind(i64::try_from(block).unwrap())
        .bind(hash.as_slice())
        .execute(&db.pool)
        .await
        .unwrap();
}

/// Spec: API 4.2 (a page of the blocks after the client's, up to the response's view), 1.3 (every value of a response
/// comes from the view its meta names: a window whose block at the view's height is another branch's, a rollback and
/// the blocks after it published while the view and the cursor still name the old one, starts the read again, and after
/// 20 attempts the answer is `503 busy`, never the old view's meta over the new branch's blocks)
#[tokio::test]
async fn an_events_page_is_of_the_view_its_meta_names() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let publisher = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let start = (*publisher.view()).clone();
    let (c, hc) = (start.block, start.hash);
    let [a1, a2, b1, b2] = [0xa1, 0xa2, 0xb1, 0xb2].map(B256::repeat_byte);
    publish(&publisher, (c + 1, a1), None);
    publish(&publisher, (c + 2, a2), None);
    commit(&db, (c + 2, a2)).await;
    let url = format!(
        "{base}/v1/31337/events?after={c}&hash={hc:#x}&generation={}&limit=1",
        start.generation
    );
    let page = |body: &Value| {
        (
            body["meta"]["syncedHash"].as_str().map(str::to_owned),
            body["blocks"][0]["hash"].as_str().map(str::to_owned),
            body["next"].as_u64(),
        )
    };
    let hex = |hash: B256| Some(format!("{hash:#x}"));
    let (status, body) = get(&url).await;
    assert_eq!(
        (status, page(&body)),
        (200, (hex(a2), hex(a1), Some(c + 1))),
        "branch A, the view's"
    );

    // a rollback and branch B published, the view and the cursor still at A's block
    let unmoved = (*publisher.view()).clone();
    let rollback = RollbackMessage {
        kind: "rollback",
        to_block: c,
        to_hash: hc,
    };
    publisher.rollback(&rollback, unmoved.clone()).unwrap();
    publish(&publisher, (c + 1, b1), Some(unmoved.clone()));
    publish(&publisher, (c + 2, b2), Some(unmoved));
    let (status, body) = get(&url).await;
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (503, Some("busy")),
        "{body}"
    );

    // the view and the cursor at B's block
    commit(&db, (c + 2, b2)).await;
    publisher.update_view(|view| view.hash = b2);
    let (status, body) = get(&url).await;
    assert_eq!(
        (status, page(&body)),
        (200, (hex(b2), hex(b1), Some(c + 1))),
        "branch B, the view's"
    );
    cancel.cancel();
}

/// Spec: API 4.2, 7 (a page of blocks that would exceed 16 MiB of JSON is cut, `next` given, with at least one block)
#[tokio::test]
async fn an_events_page_is_cut_at_16_mib() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let publisher = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let start = (*publisher.view()).clone();
    let (c, hc) = (start.block, start.hash);
    let hash = |n: u64| B256::repeat_byte(0xa0 + u8::try_from(n).unwrap());
    // a sender is 113 bytes of JSON and its separator: `"0x` and 64 digits, `":"0x` and 40 digits, `"`
    let of = |mib: u64| {
        let senders =
            (0..mib * 1024 * 1024 / 114).map(|n| (B256::from(U256::from(n)), Address::ZERO));
        senders.collect::<BTreeMap<_, _>>()
    };
    for (n, mib) in [(1, 7), (2, 7), (3, 7), (4, 17), (5, 0)] {
        publish_with(&publisher, (c + n, hash(n)), None, (of(mib), None));
    }
    commit(&db, (c + 5, hash(5))).await;
    let mut pages = Vec::new();
    let (mut after, mut at) = (c, hc);
    loop {
        let url = format!(
            "{base}/v1/31337/events?after={after}&hash={at:#x}&generation={}",
            start.generation
        );
        let answer = reqwest::get(&url).await.unwrap();
        assert_eq!(answer.status().as_u16(), 200);
        let bytes = answer.bytes().await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let blocks = body["blocks"].as_array().unwrap().iter();
        let numbers: Vec<u64> = blocks.map(|b| b["number"].as_u64().unwrap() - c).collect();
        assert!(
            bytes.len() <= 16 * 1024 * 1024 || numbers.len() == 1,
            "{} bytes for blocks {numbers:?}",
            bytes.len()
        );
        let next = body["next"].as_u64();
        pages.push((numbers, next.map(|next| next - c)));
        let Some(next) = next else { break };
        (after, at) = (next, hash(next - c));
    }
    assert_eq!(
        pages,
        [
            (vec![1, 2], Some(2)),
            (vec![3], Some(3)),
            (vec![4], Some(4)),
            (vec![5], None)
        ]
    );
    cancel.cancel();
}

/// Spec: API 4.1 (the snapshot's carries are read at its view), 1.3 (in the transaction that found the database at the
/// view: a snapshot never holds the view's state with the carries of rows committed since, another branch's at the
/// same height), STATE 8.4, 8.6
#[tokio::test]
async fn a_snapshots_carries_are_of_its_view() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let served = api.registry.get("31337").unwrap();
    let (dep, view) = (served.target.dep, served.publisher.view());
    // another branch at the view's block, committed and undone over and over: its rows carry a clone's mismatch
    let flipping = tokio::spawn({
        let pool = db.pool.clone();
        async move {
            let clone = Address::repeat_byte(0xc1);
            for (hash, carried) in [(B256::repeat_byte(0xb0), true), (view.hash, false)]
                .into_iter()
                .cycle()
            {
                let mut tx = pool.begin().await.unwrap();
                sqlx::query("UPDATE chain_cursor SET block_hash = $1")
                    .bind(hash.as_slice())
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                let carry = if carried {
                    "INSERT INTO mismatch_carry (dep, clone) VALUES ($1, $2)"
                } else {
                    "DELETE FROM mismatch_carry WHERE dep = $1 AND clone = $2"
                };
                sqlx::query(carry)
                    .bind(dep)
                    .bind(clone.as_slice())
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            }
        }
    });
    let config = acceptance_chain().core_config();
    let mut answered = 0;
    for _ in 0..100 {
        // encoded anew for every request
        *served.snapshot.lock().unwrap() = None;
        let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
            .await
            .unwrap();
        if response.status().as_u16() != 200 {
            continue;
        }
        let raw = zstd::stream::decode_all(&response.bytes().await.unwrap()[..]).unwrap();
        let (_, carries) = DeploymentState::import_snapshot(config, &raw).unwrap();
        assert!(
            carries.mismatches.is_empty(),
            "the other branch's carry: {:?}",
            carries.mismatches
        );
        answered += 1;
    }
    flipping.abort();
    assert!(answered >= 10, "{answered} snapshots answered");
    cancel.cancel();
}
