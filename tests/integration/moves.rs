//! Reads over HTTP while blocks are published (API.md 1.3, 4.1, 6.2) on scenario A's committed state: a read whose
//! served state moved during it answers from the new view rather than `503 busy`, and a snapshot's hash headers are
//! those of its own state.

use alloy_primitives::B256;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::Response;
use olobook_core::state::{DeploymentState, StateHashes};
use olobook_indexer::api::error::ApiError;
use olobook_indexer::api::snapshot::snapshot;
use olobook_indexer::api::state::ApiState;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Deployment, run_final};
use olobook_indexer::rpc::agree::Pool;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::{Arc, mpsc};
use std::task::Poll;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::api::{get, serving, tls};
use crate::one_view::commit;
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

    /// The working state's hashes, after the last block published.
    async fn hashes(&self) -> StateHashes {
        self.working.lock().await.state.as_ref().unwrap().hashes()
    }
}

/// Waits until a session of the test database waits on a lock: the request's query behind the test's `LOCK TABLE`.
pub(crate) async fn waiting_on_a_lock(db: &TestDb) {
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

/// A state's block, and its book and full hashes as the snapshot's headers write them (API.md 4.1).
type Named = (String, String);

/// What a snapshot's block and hash headers name, and the state its body imports to (STATE.md 8.3).
fn named_and_held(chain: &Chain, headers: &HeaderMap, body: &[u8]) -> (Named, Named) {
    let header = |name: &str| headers[name].to_str().unwrap().to_owned();
    let named = (
        header("x-olobook-block"),
        format!(
            "{}/{}",
            header("x-olobook-book-hash"),
            header("x-olobook-full-hash")
        ),
    );
    let raw = zstd::stream::decode_all(body).unwrap();
    let served = chain.api.registry.get("31337").unwrap();
    let config = served.publisher.with_served(|s| *s.state().config());
    let (imported, _carries) = DeploymentState::import_snapshot(config, &raw).unwrap();
    let held = (
        imported.book().cursor().block.to_string(),
        hashes_text(imported.hashes()),
    );
    (named, held)
}

/// The book and full hashes as the snapshot's headers write them.
fn hashes_text(hashes: StateHashes) -> String {
    let word =
        |value: alloy_primitives::U256| format!("{:#x}", B256::from(value.to_be_bytes::<32>()));
    format!("{}/{}", word(hashes.book), word(hashes.full))
}

/// A snapshot asked for over HTTP: its status, and when it is 200 what [`named_and_held`] reads.
async fn snapshot_of(base: &str, chain: &Chain) -> (u16, Option<(Named, Named)>) {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    let status = response.status().as_u16();
    if status != 200 {
        return (status, None);
    }
    let headers = response.headers().clone();
    let body = response.bytes().await.unwrap();
    (status, Some(named_and_held(chain, &headers, &body)))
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

/// The snapshot's handler, polled by the test alone, up to the encoding of its file: the copy of the served state is
/// taken, and the file is not encoded, as the runtime's one blocking thread is held until the returned sender is
/// dropped.
async fn up_to_the_encoding(
    (db, chain): (&TestDb, &Chain),
) -> (
    Pin<Box<impl Future<Output = Result<Response, ApiError>>>>,
    mpsc::Sender<()>,
) {
    // the request waits for its carries, the last it reads of the database, behind the test's lock
    let mut locked = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE mismatch_carry, account_mismatches IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *locked)
        .await
        .unwrap();
    let mut request = Box::pin(snapshot(
        State(Arc::clone(&chain.api)),
        Path("31337".to_owned()),
        Query(Vec::new()),
    ));
    tokio::select! {
        _ = &mut request => panic!("answered before its carries were read"),
        () = waiting_on_a_lock(db) => {}
    }
    let (release, held) = mpsc::channel::<()>();
    drop(tokio::task::spawn_blocking(move || held.recv()));
    locked.rollback().await.unwrap();
    // the poll that gives the request's connection back copies the served state and asks for the encoding
    let copied = async {
        while db.pool.num_idle() < usize::try_from(db.pool.size()).unwrap() {
            let polled = poll_fn(|cx| Poll::Ready(request.as_mut().poll(cx))).await;
            assert!(polled.is_pending(), "answered before its file was encoded");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), copied)
        .await
        .expect("the request never ended its transaction");
    (request, release)
}

/// Spec: API 4.1 (the file at the published view's block; `x-olobook-book-hash` and `x-olobook-full-hash` are the
/// hashes of the file's state, whatever is published while it is encoded, in the answer it is encoded for and in one
/// from the cache), 1.3; STATE 8.3 (the state the file holds)
#[test]
fn a_snapshots_headers_name_its_state_when_a_block_is_published_while_it_is_encoded() {
    tls();
    // one blocking thread: while the test holds it, no file is encoded
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let Some(db) = TestDb::new().await else {
            return;
        };
        // scenario A's last two blocks are left: the first of them changes both hashes
        let chain = Chain::new(&db, (2, 0)).await;
        let publisher = Arc::clone(&chain.api.registry.get("31337").unwrap().publisher);
        let (view, before) = (publisher.view(), chain.hashes().await);
        let (request, release) = up_to_the_encoding((&db, &chain)).await;
        drop(release);
        chain.publish_next(&db).await;
        let after = chain.hashes().await;
        assert!(publisher.view().block > view.block, "a block was published");
        assert!(before.book != after.book && before.full != after.full);

        let response = tokio::time::timeout(Duration::from_secs(30), request)
            .await
            .expect("the request was answered")
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        let headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let (named, held) = named_and_held(&chain, &headers, &body);
        assert_eq!(held, (view.block.to_string(), hashes_text(before)));
        assert_eq!(named, held, "the headers name the file's state");

        // the view and the cursor at the file's block again, the served state after it: only the cache has the file
        commit(&db, (view.block, view.hash)).await;
        publisher.update_view(|current| *current = (*view).clone());
        let (status, cached) = snapshot_of(&chain.base, &chain).await;
        assert_eq!(status, 200, "answered from the cache");
        let (named, held) = cached.unwrap();
        assert_eq!(held, (view.block.to_string(), hashes_text(before)));
        assert_eq!(named, held, "a cached file's headers name its state");
        chain.cancel.cancel();
    });
}
