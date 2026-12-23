//! The live mode end to end on the devnet chain (SYNC.md 10; ACCEPTANCE.md 6, L2's assertion; the design's main
//! assertion): a deployment synced by catch-up rounds to a block of the chain, then by the live mode, block by block,
//! as a scripted `newHeads` source sends each head and the provider serves it; against a reference synced by catch-up
//! rounds alone. The chain is the devnet excerpt laid on consecutive numbers (`contiguous`), so that the live mode
//! reads every block on its own. Expected values: the reference's full hash at every block both applied, the oracle's
//! book hash at every block of the stream (tests/fixtures/README.md), and the reference's tables at the end.

use alloy_primitives::B256;
use olobook_indexer::clock::SystemClock;
use olobook_indexer::config::{ChainConfig, Finality, FinalityTag};
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::Context;
use olobook_indexer::pipeline::control::Hooks;
use olobook_indexer::pipeline::live::Live;
use olobook_indexer::pipeline::pending::Pending;
use olobook_indexer::pipeline::round::{Pipeline, Step};
use olobook_indexer::pipeline::run::{self, Waits};
use olobook_indexer::rpc::Provider;
use olobook_indexer::rpc::agree::{Pool, Settings};
use olobook_indexer::store::Held;
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::store::partitions::Months;
use olobook_indexer::view::Publisher;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use crate::sample_batch::{FIXTURE, first_start};
use crate::support::fake_chain::{StreamBlock, contiguous, read_stream};
use crate::support::heads::HeadSource;
use crate::support::pg::TestDb;
use crate::support::scripted::Scripted;

/// The devnet's chain id.
const CHAIN_ID: u64 = 31_337;

const WAITS: Waits = Waits {
    poll: Duration::from_millis(50),
    max_disagreement_secs: 30,
};

/// The tables compared at the end (SCHEMA.md 3, 4; ACCEPTANCE.md 1, "What 'equal' means"), with the columns that are a
/// process's own reads left out. `account_mismatches` is not compared: its rows are the reconciliation against the
/// balances a live batch reads, which a backfill batch does not (SYNC.md 5.1, 5.4).
pub(crate) const TABLES: [(&str, &[&str]); 26] = [
    ("book_settings", &[]),
    ("pair_defaults", &[]),
    ("tokens", &["metadata_block"]),
    ("markets", &[]),
    ("market_versions", &[]),
    ("warm_ranges", &[]),
    ("pool_orders", &[]),
    ("batch_slots", &[]),
    ("batch_orders", &[]),
    ("book_accounts", &["balance", "read_block"]),
    ("fee_pots", &[]),
    ("brokers", &[]),
    ("broker_delegates", &[]),
    ("hosting_totals", &[]),
    ("flip_strategies", &[]),
    ("flip_pairs", &[]),
    ("flip_leg_bindings", &[]),
    ("wallet_hourly", &[]),
    ("takes", &[]),
    ("fills", &[]),
    ("order_events", &[]),
    ("batch_updates", &[]),
    ("broker_transfers", &[]),
    ("flips", &[]),
    ("flip_pair_events", &[]),
    ("anomalies", &[]),
];

/// The devnet excerpt on consecutive numbers.
pub(crate) fn devnet_chain() -> Vec<StreamBlock> {
    contiguous(&read_stream(&format!("{FIXTURE}/blocks.jsonl")))
}

/// One agreeing provider over `scripted`, its finality the tag.
pub(crate) fn pool(scripted: &Scripted) -> Arc<Pool<Scripted>> {
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    // labelled by the chain, as the writer's pools are: the metrics they set say which chain (SYNC.md 9)
    Arc::new(
        Pool::new(
            vec![Provider::new(0, scripted.clone())],
            settings,
            Arc::new(SystemClock),
        )
        .labeled(&olobook_indexer::metrics::chain(CHAIN_ID)),
    )
}

/// The devnet chain's config with `rpc_ws` the scripted source, the finalized block read every 500 ms.
pub(crate) fn chain_config(ws: &str) -> ChainConfig {
    let text = format!(
        "[database]\nurl = \"postgres://h/d\"\n[[chains]]\nchain_id = {CHAIN_ID}\nname = \"devnet\"\n\
         rpc_http = [\"http://unused\"]\nrpc_ws = [\"{ws}\"]\n[chains.fetch]\npoll_ms = 100\n\
         [chains.live]\nfinalized_poll_ms = 500\n[chains.book]\naddress = \"0x{}\"\nstart_block = 1\n",
        "11".repeat(20)
    );
    olobook_indexer::config::parse(&text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

/// Each published block's book and full hash, and every message in order, as a subscriber receives them.
#[derive(Clone, Default)]
pub(crate) struct Received {
    pub(crate) hashes: Arc<Mutex<BTreeMap<u64, (B256, B256)>>>,
    pub(crate) messages: Arc<Mutex<Vec<Value>>>,
}

/// Subscribes to `publisher` from now on.
pub(crate) fn receive(publisher: &Publisher) -> Received {
    let received = Received::default();
    let mut stream = publisher.subscribe();
    let into = received.clone();
    tokio::spawn(async move {
        while let Ok(message) = stream.recv().await {
            let message: Value = serde_json::from_str(&message).unwrap();
            if message["type"] == "block" {
                let hash = |name: &str| message[name].as_str().unwrap().parse::<B256>().unwrap();
                into.hashes.lock().unwrap().insert(
                    message["number"].as_u64().unwrap(),
                    (hash("bookHash"), hash("fullHash")),
                );
            }
            into.messages.lock().unwrap().push(message);
        }
    });
    received
}

/// The durable cursor's block.
pub(crate) async fn cursor(db: &TestDb, dep: i16) -> u64 {
    let block: i64 = sqlx::query_scalar("SELECT block_number FROM chain_cursor WHERE dep = $1")
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    u64::try_from(block).unwrap()
}

/// Waits until the durable cursor is at `block`, at most 30 s.
pub(crate) async fn until_cursor(db: &TestDb, dep: i16, block: u64) {
    let start = Instant::now();
    while cursor(db, dep).await != block {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "the cursor is still {} below {block}",
            cursor(db, dep).await
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The durable confirmed block `fc` and its hash.
pub(crate) async fn confirmed(db: &TestDb, dep: i16) -> (u64, B256) {
    let (number, hash): (i64, Vec<u8>) =
        sqlx::query_as("SELECT finalized_number, finalized_hash FROM chain_cursor WHERE dep = $1")
            .bind(dep)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    (u64::try_from(number).unwrap(), B256::from_slice(&hash))
}

/// Waits until the durable `fc` is `block`, at most 30 s.
pub(crate) async fn until_confirmed(db: &TestDb, dep: i16, block: u64) {
    let start = Instant::now();
    loop {
        let fc = confirmed(db, dep).await.0;
        if fc == block {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "fc is {fc}, not {block}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Waits until a published message `matches`, at most 30 s: the stream's receiver runs beside the task, a moment behind
/// its publishes; every message published before it has come too.
pub(crate) async fn until_message(h: &Harness, matches: impl Fn(&Value) -> bool) {
    let start = Instant::now();
    loop {
        let seen = h.received.messages.lock().unwrap().iter().any(&matches);
        if seen {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "no such message");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether `message` is the `block` message of `number` on `hash`.
pub(crate) fn is_block(message: &Value, number: u64, hash: &str) -> bool {
    message["type"] == "block"
        && message["number"] == serde_json::json!(number)
        && message["hash"].as_str() == Some(hash.to_lowercase().as_str())
}

/// Waits until the header of block `number` was read by its number more than `before` times, at most 30 s.
pub(crate) async fn until_header_read(h: &Harness, number: u64, before: usize) {
    let start = Instant::now();
    while h.scripted.header_reads(number) <= before {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "no read of block {number}'s header"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Each table's rows, as JSON ordered by their text, the columns left out removed.
pub(crate) async fn tables(db: &TestDb) -> BTreeMap<&'static str, Vec<Value>> {
    let mut out = BTreeMap::new();
    for (table, left_out) in TABLES {
        let mut statement = String::from("SELECT r FROM (SELECT to_jsonb(t)");
        for column in left_out {
            statement.push_str(&format!(" - '{column}'"));
        }
        statement.push_str(&format!(" AS r FROM {table} t) s ORDER BY r::text"));
        let rows: Vec<Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(statement))
            .fetch_all(&db.pool)
            .await
            .unwrap();
        out.insert(table, rows);
    }
    out
}

/// A deployment synced from the chain's start to its end by catch-up rounds alone.
pub(crate) struct Synced {
    pub(crate) db: TestDb,
    pub(crate) received: Received,
}

pub(crate) async fn reference(chain: &[StreamBlock]) -> Option<Synced> {
    let db = TestDb::new().await?;
    let (deployment, state, view) = first_start(&db, chain).await;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let received = receive(&publisher);
    let scripted = Scripted::new(chain);
    let rpc = pool(&scripted);
    let (held, months) = (Held::new(&db.pool), Months::default());
    let mut pipeline = Pipeline {
        context: Context {
            pool: &db.pool,
            rpc: &rpc,
            deployment: &deployment,
            publisher: &publisher,
            cancel: CancellationToken::new(),
            held: &held,
            months: &months,
            pending: &Pending::default(),
        },
        sizer: RangeSizer::new(5_000, 100_000),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency: 1,
    };
    let mut state = state;
    loop {
        let (next, step) = pipeline.step(state).await;
        state = next;
        if step.unwrap() == Step::Idle {
            break;
        }
    }
    let last = chain.last().unwrap().number;
    until_cursor(&db, deployment.dep, last).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    Some(Synced { db, received })
}

/// A deployment of the devnet chain first-started, its provider serving the chain up to `chain[caught]`, its heads a
/// scripted source, its config `chain_config` with `extra` keys of `[chains.live]` appended.
pub(crate) struct Harness {
    pub(crate) db: TestDb,
    pub(crate) deployment: olobook_indexer::pipeline::batch::Deployment,
    state: Option<olobook_core::state::DeploymentState>,
    pub(crate) publisher: Publisher,
    pub(crate) received: Received,
    pub(crate) scripted: Scripted,
    pub(crate) source: HeadSource,
    pub(crate) rpc: Arc<Pool<Scripted>>,
    config: ChainConfig,
    /// The task's turns: its rounds and the live mode's loop (API.md 2.2, the hook before each).
    pub(crate) turns: Arc<std::sync::atomic::AtomicU64>,
    /// The task starts under an `rpc_unavailable` pause (SYNC.md 7.3).
    pub(crate) unavailable: bool,
}

pub(crate) async fn harness(chain: &[StreamBlock], caught: usize, extra: &str) -> Option<Harness> {
    // the recorder before the task: the gauges it sets as it enters the live mode are recorded
    crate::support::metrics::recorder();
    let db = TestDb::new().await?;
    let (deployment, state, view) = first_start(&db, chain).await;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let received = receive(&publisher);
    let scripted = Scripted::new(&chain[..=caught]);
    let rpc = pool(&scripted);
    let source = HeadSource::start(CHAIN_ID).await;
    let mut config = chain_config(&source.url);
    if !extra.is_empty() {
        let text = format!(
            "[database]\nurl = \"postgres://h/d\"\n[[chains]]\nchain_id = {CHAIN_ID}\nname = \"devnet\"\n\
             rpc_http = [\"http://unused\"]\n[chains.live]\nfinalized_poll_ms = 500\n{extra}\n\
             [chains.book]\naddress = \"0x{}\"\nstart_block = 1\n",
            "11".repeat(20)
        );
        let parsed = olobook_indexer::config::parse(&text, &BTreeMap::<String, String>::new())
            .unwrap()
            .chains
            .remove(0);
        config.live = parsed.live;
    }
    Some(Harness {
        db,
        deployment,
        state: Some(state),
        publisher,
        received,
        scripted,
        source,
        rpc,
        config,
        turns: Arc::default(),
        unavailable: false,
    })
}

impl Harness {
    /// Runs the deployment's task, catch-up rounds then the live mode, beside `driver`, which gets the task's shutdown
    /// to fire once it is done; the task's end.
    pub(crate) async fn run<F, Fut>(
        &self,
        (state, controls): (
            olobook_core::state::DeploymentState,
            Option<&mut tokio::sync::mpsc::Receiver<olobook_indexer::pipeline::control::Control>>,
        ),
        driver: F,
    ) -> Result<olobook_indexer::pipeline::run::Ended, olobook_indexer::pipeline::batch::BatchError>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let cancel = CancellationToken::new();
        let live = Live {
            rpc: Arc::clone(&self.rpc),
            heads: olobook_indexer::live::heads::spawn(
                Arc::clone(&self.rpc),
                &self.config,
                &cancel,
            ),
            settings: self.config.live_settings(),
        };
        let (held, months) = (Held::new(&self.db.pool), Months::default());
        let pending = Pending::default();
        pending.spawn(Arc::clone(&self.rpc), cancel.child_token());
        let mut pipeline = Pipeline {
            context: Context {
                pool: &self.db.pool,
                rpc: &self.rpc,
                deployment: &self.deployment,
                publisher: &self.publisher,
                cancel: cancel.clone(),
                held: &held,
                months: &months,
                pending: &pending,
            },
            sizer: RangeSizer::new(5_000, 100_000),
            status: CursorStatus::Backfill,
            reconcile_in_backfill: false,
            unavailable: self.unavailable,
            concurrency: 1,
        };
        let turns = Arc::clone(&self.turns);
        let on_round = move || {
            turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        };
        let mut hooks = Hooks::none(&on_round);
        hooks.controls = controls;
        let task = run::run(
            &mut pipeline,
            state,
            &SystemClock,
            (WAITS, Some(&live)),
            &cancel,
            &mut hooks,
        );
        let ((_, ended), ()) = tokio::join!(task, driver(cancel.clone()));
        ended
    }

    /// The state the deployment was first-started at, to run it from.
    pub(crate) fn take_state(&mut self) -> olobook_core::state::DeploymentState {
        self.state.take().unwrap()
    }

    /// Serves the chain up to `chain[at]` and sends its head.
    pub(crate) fn grow(&self, chain: &[StreamBlock], at: usize) {
        self.scripted.serve(&chain[..=at]);
        self.source.send(&chain[at]);
    }

    /// Waits until the head source has a subscriber.
    pub(crate) async fn subscribed(&self) {
        let start = Instant::now();
        while self.source.subscribes() == 0 {
            assert!(start.elapsed() < Duration::from_secs(30), "no subscriber");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// A deployment synced by catch-up rounds to the chain's block `chain[caught]`, then by the live mode block by block:
/// each block served, then its head pushed, then the cursor awaited at it.
async fn live(chain: &[StreamBlock], caught: usize) -> Option<Synced> {
    let mut harness = harness(chain, caught, "").await?;
    let state = harness.take_state();
    let h = &harness;
    let dep = h.deployment.dep;
    let ended = h
        .run((state, None), |cancel| async move {
            until_cursor(&h.db, dep, chain[caught].number).await;
            h.subscribed().await;
            for (at, block) in chain.iter().enumerate().skip(caught + 1) {
                h.grow(chain, at);
                until_cursor(&h.db, dep, block.number).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            cancel.cancel();
        })
        .await;
    ended.unwrap();
    Some(Synced {
        db: harness.db,
        received: harness.received,
    })
}

/// Spec: SYNC 10.4 (for any block, the per-block fetch and a catch-up round yield the same applied input and therefore
/// the same state hashes), 10.1 (a round at its head in `live` status hands over to the live mode), 10.3 (each new
/// head is fetched on its own), 10.6; ACCEPTANCE 6 (L2: at every block both applied the same full hash; at the end,
/// equal tables)
#[tokio::test]
async fn the_live_mode_and_catch_up_rounds_reach_the_same_states() {
    let chain = devnet_chain();
    let Some(reference) = reference(&chain).await else {
        return;
    };
    let caught = chain.iter().position(|block| block.number == 20).unwrap();
    let live = live(&chain, caught).await.unwrap();
    let (by_live, by_reference) = (
        live.received.hashes.lock().unwrap().clone(),
        reference.received.hashes.lock().unwrap().clone(),
    );
    let after: Vec<u64> = chain[caught + 1..]
        .iter()
        .map(|block| block.number)
        .collect();
    assert!(
        after.iter().all(|number| by_live.contains_key(number)),
        "the live mode applies every block"
    );
    let both: Vec<u64> = by_reference
        .keys()
        .filter(|number| by_live.contains_key(number))
        .copied()
        .collect();
    assert!(both.len() > 20, "{both:?}");
    for number in both {
        assert_eq!(
            by_live[&number].1, by_reference[&number].1,
            "the full hash at block {number}"
        );
    }
    assert_eq!(tables(&live.db).await, tables(&reference.db).await);
}

/// Spec: SYNC 10.4 (the per-block fetch yields the input a catch-up round yields: the oracle's book hash at every block
/// of the stream the live mode applied, tests/fixtures/devnet-head)
#[tokio::test]
async fn the_live_mode_reaches_the_oracles_book_hashes() {
    let chain = devnet_chain();
    let caught = chain.iter().position(|block| block.number == 20).unwrap();
    let Some(live) = live(&chain, caught).await else {
        return;
    };
    let oracle: Vec<Value> = std::fs::read_to_string(format!("{FIXTURE}/ts-book-hashes.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let by_live = live.received.hashes.lock().unwrap().clone();
    let mut checked = 0;
    for line in oracle
        .iter()
        .filter(|line| line["block"].as_u64().unwrap() > 20)
    {
        let number = line["block"].as_u64().unwrap();
        let expected: B256 = line["bookHash"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            by_live[&number].0, expected,
            "the book hash at block {number}"
        );
        checked += 1;
    }
    assert!(checked > 20);
}
