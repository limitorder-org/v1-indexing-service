//! Reads over HTTP while blocks are published (API.md 1.3, 4.1, 6.2) on scenario A's committed state: a read whose
//! served state moved during it answers from the new view rather than `503 busy`, and a snapshot's hash headers are
//! those of its own state.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;
use olobook_indexer::api::state::ApiState;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Deployment, run_final};
use olobook_indexer::rpc::agree::Pool;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::api::{get, serving, tls};
use crate::orders::expected;
use crate::round_trip::scenario_a_then;
use crate::support::fake_chain::FakeChain;
use crate::support::pg::TestDb;

/// Scenario A served live, with blocks left that [`Chain::publish_next`] commits and publishes one at a time, as the
/// live mode does (SYNC.md 10.6).
struct Chain {
    base: String,
    api: Arc<ApiState>,
    cancel: CancellationToken,
    deployment: Deployment,
    rpc: Pool<FakeChain>,
    working: tokio::sync::Mutex<Working>,
}

/// The working state, the blocks still to publish and the batches' range sizer.
struct Working {
    state: Option<DeploymentState>,
    left: std::collections::VecDeque<u64>,
    sizer: RangeSizer,
}

impl Chain {
    /// Scenario A served up to all but its last `held` blocks, with `extra` blocks without logs after it.
    async fn new(db: &TestDb, (held, extra): (usize, u64)) -> Self {
        let (deployment, state, _, left) = scenario_a_then(db, (held, extra)).await;
        let (base, api, cancel) = serving(db, (&deployment, state.clone()), None, 0).await;
        Chain {
            base,
            api,
            cancel,
            deployment,
            rpc: left.rpc,
            working: tokio::sync::Mutex::new(Working {
                state: Some(state),
                left: left.blocks.into(),
                sizer: RangeSizer::new(5_000, 100_000),
            }),
        }
    }

    /// Commits the next block left and publishes it to the served deployment (SYNC.md 6.2, 6.3).
    async fn publish_next(&self, db: &TestDb) {
        let served = self.api.registry.get("31337").unwrap();
        let mut working = self.working.lock().await;
        let Working { state, left, sizer } = &mut *working;
        let before = state.take().unwrap();
        let next = left.pop_front().unwrap();
        let (after, result) = run_final(
            &db.pool,
            &self.rpc,
            sizer,
            &self.deployment,
            &served.publisher,
            before,
            next,
        )
        .await;
        result.unwrap();
        *state = Some(after);
    }
}

/// Waits until a session of the test database waits on a lock: the request's query behind the test's `LOCK TABLE`.
async fn waiting_on_a_lock(db: &TestDb) {
    let waiting = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
            )
            .fetch_one(&db.pool)
            .await
            .unwrap();
            if waiting > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the request never reached its query");
}

/// Runs `request` while the tables `lock` names are locked; once its query waits on them, commits and publishes the next block, then
/// lets the query go on: the block lands after the read's database snapshot and before its read of the served state.
async fn during_a_publish<R: Send + 'static>(
    (db, chain): (&TestDb, &Chain),
    lock: &'static str,
    request: impl Future<Output = R> + Send + 'static,
) -> R {
    let mut locked = db.pool.begin().await.unwrap();
    sqlx::query(lock).execute(&mut *locked).await.unwrap();
    let request = tokio::spawn(request);
    waiting_on_a_lock(db).await;
    tokio::time::timeout(Duration::from_secs(30), chain.publish_next(db))
        .await
        .expect("the block's commit waited on the test's lock");
    locked.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("the request was answered")
        .unwrap()
}

/// Spec: API 1.3 (a read of the served state that finds a block published since the view drops what the response read
/// and starts again from the published view: the answer is the new view's, not `503 busy`), 6.2 (closed orders read
/// from the database in the response's transaction)
#[tokio::test]
async fn a_closed_orders_read_during_a_publish_answers_the_new_view() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let chain = Chain::new(&db, (0, 1)).await;
    let owner = expected().1["actors"]["O"].as_str().unwrap().to_lowercase();
    let url = format!(
        "{}/v1/31337/accounts/{owner}/orders?status=closed",
        chain.base
    );
    let (status, before) = get(&url).await;
    assert_eq!(status, 200, "{before}");
    let request = async move { get(&url).await };
    let (status, during) = during_a_publish(
        (&db, &chain),
        "LOCK TABLE pool_orders, batch_orders IN ACCESS EXCLUSIVE MODE",
        request,
    )
    .await;
    assert_eq!(status, 200, "{during}");
    let block = before["meta"]["syncedBlock"].as_u64().unwrap();
    assert_eq!(during["meta"]["syncedBlock"], block + 1, "the new view's");
    assert_eq!(
        during["orders"], before["orders"],
        "a block without logs leaves the orders as they were"
    );
    chain.cancel.cancel();
}

/// Spec: API 1.3 (a read of the served state that finds a block published since the view drops what the response read
/// and starts again from the published view), 5.1, 5.2, 6.1, 6.3, 6.4, 6.6 (each list's or account's rows read from the
/// database in the response's transaction, then rendered at the served state)
#[tokio::test]
async fn every_read_of_rows_then_the_served_state_during_a_publish_answers_the_new_view() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let d = expected().1;
    let lower = |name: &str| d[name].as_str().unwrap().to_lowercase();
    let (owner, clone) = (
        d["actors"]["O"].as_str().unwrap().to_lowercase(),
        lower("clone"),
    );
    let reads = [
        (
            format!("accounts/{owner}/balances"),
            "LOCK TABLE book_accounts IN ACCESS EXCLUSIVE MODE",
        ),
        (
            format!("accounts/{owner}/history"),
            "LOCK TABLE fills IN ACCESS EXCLUSIVE MODE",
        ),
        (
            format!("accounts/{owner}/rebates?market=3"),
            "LOCK TABLE fills IN ACCESS EXCLUSIVE MODE",
        ),
        (
            format!("hostings/{clone}"),
            "LOCK TABLE broker_transfers IN ACCESS EXCLUSIVE MODE",
        ),
        (
            "takes".to_owned(),
            "LOCK TABLE takes IN ACCESS EXCLUSIVE MODE",
        ),
        (
            "fills".to_owned(),
            "LOCK TABLE fills IN ACCESS EXCLUSIVE MODE",
        ),
    ];
    let chain = Chain::new(&db, (0, u64::try_from(reads.len()).unwrap())).await;
    for (path, lock) in reads {
        let url = format!("{}/v1/31337/{path}", chain.base);
        let (status, before) = get(&url).await;
        assert_eq!(status, 200, "{path}: {before}");
        let request = async move { get(&url).await };
        let (status, during) = during_a_publish((&db, &chain), lock, request).await;
        assert_eq!(status, 200, "{path}: {during}");
        let block = before["meta"]["syncedBlock"].as_u64().unwrap();
        assert_eq!(
            during["meta"]["syncedBlock"],
            block + 1,
            "{path}: the new view's"
        );
    }
    chain.cancel.cancel();
}

/// A snapshot's block and hash headers, and the block and hashes of the state its body imports to (STATE.md 8.3).
async fn snapshot_of(
    base: &str,
    chain: &Chain,
) -> (u16, Option<((String, String), (String, String))>) {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    let status = response.status().as_u16();
    if status != 200 {
        return (status, None);
    }
    let header = |name: &str| response.headers()[name].to_str().unwrap().to_owned();
    let headers = (
        header("x-olobook-block"),
        format!(
            "{}/{}",
            header("x-olobook-book-hash"),
            header("x-olobook-full-hash")
        ),
    );
    let bytes = response.bytes().await.unwrap();
    let raw = zstd::stream::decode_all(&bytes[..]).unwrap();
    let served = chain.api.registry.get("31337").unwrap();
    let config = served.publisher.with_served(|s| *s.state().config());
    let (imported, _carries) = DeploymentState::import_snapshot(config, &raw).unwrap();
    let word =
        |value: alloy_primitives::U256| format!("{:#x}", B256::from(value.to_be_bytes::<32>()));
    let hashes = imported.hashes();
    let state = (
        imported.book().cursor().block.to_string(),
        format!("{}/{}", word(hashes.book), word(hashes.full)),
    );
    (status, Some((headers, state)))
}

/// Spec: API 1.3 (a block published before the snapshot's copy of the served state starts the read again from the
/// published view), 4.1 (the file at the published view's block; its hash headers the file's state's); STATE 8.3, 8.6
/// (the carries read at the block)
#[tokio::test]
async fn a_snapshot_read_during_a_publish_answers_the_new_view() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let chain = Arc::new(Chain::new(&db, (0, 1)).await);
    let block = chain
        .api
        .registry
        .get("31337")
        .unwrap()
        .publisher
        .view()
        .block;
    let (base, read) = (chain.base.clone(), Arc::clone(&chain));
    let request = async move { snapshot_of(&base, &read).await };
    let (status, snapshot) = during_a_publish(
        (&db, &chain),
        "LOCK TABLE mismatch_carry, account_mismatches IN ACCESS EXCLUSIVE MODE",
        request,
    )
    .await;
    assert_eq!(status, 200);
    let (headers, state) = snapshot.unwrap();
    assert_eq!(headers.0, (block + 1).to_string(), "the new view's block");
    assert_eq!(headers, state, "the headers name the file's state");
    chain.cancel.cancel();
}

/// Scenario A's own blocks published back to back while snapshots are asked for: each changes the state's hashes.
const HELD: usize = 30;
/// How many ask at once.
const ASKERS: usize = 8;
/// The runs, each on a database of its own: a run publishes a block while a file is encoded about three times in four.
const ROUNDS: usize = 5;

/// A snapshot's block, book hash and full hash headers.
async fn headers_of(base: &str) -> (u64, String, String) {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let header = |name: &str| response.headers()[name].to_str().unwrap().to_owned();
    (
        header("x-olobook-block").parse().unwrap(),
        header("x-olobook-book-hash"),
        header("x-olobook-full-hash"),
    )
}

/// One run: snapshots asked for while scenario A's last `HELD` blocks are published back to back; the headers of each
/// answer, and the state hashes of each block, as its `block` message carries them or, for the block the server
/// starts at, as its state has them.
async fn asked_while_published(
    db: &TestDb,
) -> (Vec<(u64, String, String)>, BTreeMap<u64, (String, String)>) {
    let chain = Chain::new(db, (HELD, 0)).await;
    let served = chain.api.registry.get("31337").unwrap();
    let word =
        |value: alloy_primitives::U256| format!("{:#x}", B256::from(value.to_be_bytes::<32>()));
    let start = served.publisher.view().block;
    let at_start = served.publisher.with_served(|s| s.state().hashes());
    let done = AtomicBool::new(false);
    let publishing = async {
        for _ in 0..HELD {
            chain.publish_next(db).await;
        }
        done.store(true, Ordering::SeqCst);
    };
    let asker = || async {
        let mut answers = Vec::new();
        while !done.load(Ordering::SeqCst) {
            answers.push(headers_of(&chain.base).await);
        }
        answers
    };
    let asking = futures_util::future::join_all((0..ASKERS).map(|_| asker()));
    let (_, answers) = tokio::time::timeout(Duration::from_secs(120), async {
        tokio::join!(publishing, asking)
    })
    .await
    .expect("the publishes and the snapshots ended");
    let mut published: BTreeMap<u64, (String, String)> = served
        .publisher
        .window()
        .into_iter()
        .map(|b| {
            let message: Value = serde_json::from_str(&b.json).unwrap();
            let hash = |name: &str| message[name].as_str().unwrap().to_owned();
            (b.number, (hash("bookHash"), hash("fullHash")))
        })
        .collect();
    published.insert(start, (word(at_start.book), word(at_start.full)));
    assert_eq!(published.len(), HELD + 1);
    chain.cancel.cancel();
    (answers.into_iter().flatten().collect(), published)
}

/// Spec: API 4.1 (`x-olobook-book-hash` and `x-olobook-full-hash` are the hashes of the file's state, at
/// `x-olobook-block`, whatever is published while the file is encoded), 4.3 (a `block` message carries the state
/// hashes after its block), 1.3
#[tokio::test]
async fn a_snapshots_headers_name_its_state_while_blocks_are_published() {
    tls();
    let (mut answered, mut apart) = (0, Vec::new());
    for _ in 0..ROUNDS {
        let Some(db) = TestDb::new().await else {
            return;
        };
        let (answers, published) = asked_while_published(&db).await;
        answered += answers.len();
        apart.extend(answers.into_iter().filter(|(block, book, full)| {
            published.get(block) != Some(&(book.clone(), full.clone()))
        }));
    }
    assert!(
        apart.is_empty(),
        "{} of {answered} snapshots' headers name another state: {apart:?}",
        apart.len()
    );
    assert!(answered > 0, "no snapshot was answered");
}
