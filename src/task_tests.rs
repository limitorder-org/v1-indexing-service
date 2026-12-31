//! Tests of a deployment's task: the log line of a verification that cannot start (STATE.md 9.2; SYNC.md 9), and what a
//! run of the pipeline ends as it ends (SYNC.md 5.3).

use super::*;
use crate::fetch::FetchedBlock;
use alloy_primitives::{Address, B256, address};
use olobook_core::protocol::events::RawLog;
use olobook_core::state::DeploymentConfig;
use olobook_core::state::types::Cursor;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

const BOOK: Address = address!("0xe7f1725e7734ce288f8367e1bb143e90bb3f0512");

/// A subscriber's output, kept.
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Kept {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The config of one chain whose provider is at `rpc`, on a database never reached.
fn config(rpc: &str) -> crate::config::Config {
    let text = format!(
        "[database]\nurl = \"{NONE}\"\n[[chains]]\nchain_id = 31337\nname = \"anvil\"\n\
         rpc_http = [\"{rpc}\"]\n  [chains.book]\n  address = \"{BOOK:#x}\"\n  start_block = 1\n"
    );
    crate::config::parse(&text, &BTreeMap::<String, String>::new()).unwrap()
}

const NONE: &str = "postgres://localhost:1/none";

fn share() -> TaskShare {
    TaskShare {
        shared: Shared {
            registry: Arc::default(),
            liveness: Arc::default(),
            clock: Arc::new(SystemClock),
            role: Arc::new(std::sync::RwLock::new(crate::api::state::Role::Writer)),
            controls: Arc::default(),
            streams: Arc::default(),
        },
        path: "31337".to_owned(),
        tried: Arc::default(),
        total: 1,
        export: None,
        months: Arc::default(),
    }
}

/// Spec: STATE 9.2 (step 1: the pass compares the state's clone taken back to `fc`, so there is none when the journal
/// cannot take it back); SYNC 9 (its log line has its `chain` and its `block`)
#[tokio::test]
async fn a_pass_the_journal_cannot_take_back_to_fc_is_logged_with_its_chain() {
    drop(rustls::crypto::ring::default_provider().install_default());
    // a database and a provider never reached: the pass ends before its first read
    let config = config("http://127.0.0.1:1");
    let chain = config.chains.first().unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy(NONE)
        .unwrap();
    let rpc = Arc::new(crate::writer::providers(chain, &reqwest::Client::new()).unwrap());
    let share = share();
    let (sender, _controls) = mpsc::channel(CONTROL_QUEUE);
    let cancel = CancellationToken::new();
    let running = Running {
        handover: None,
        prepared: Mutex::new(None),
        verifying: Arc::default(),
        pool: &pool,
        rpc: &rpc,
        chain,
        share: &share,
        sender: &sender,
        window_secs: 3_600,
        cancel: &cancel,
    };
    // two blocks above fc and no undo record of either
    let cursor = Cursor {
        block: 11,
        hash: B256::repeat_byte(11),
        time: 1_011,
        finalized_block: 9,
        finalized_hash: B256::repeat_byte(9),
    };
    let state = DeploymentState::new(
        DeploymentConfig {
            chain_id: 31_337,
            book: BOOK,
        },
        olobook_core::state::Sources::default(),
        Address::ZERO,
        cursor,
    );

    let kept = Kept::default();
    let writer = kept.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        running.verify_if_due(&state, (BOOK, &Mutex::new(None)));
    });
    let text = String::from_utf8(kept.0.lock().unwrap().clone()).unwrap();
    let fields: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].take())
        .collect();
    assert_eq!(
        fields,
        [serde_json::json!({
            "message": "verification: the journal cannot take the state back to fc",
            "chain": 31_337,
            "block": 11,
        })]
    );
}

/// The state after the devnet's first market is listed (tests/fixtures/devnet-head, block 10), its tokens not read yet.
fn listed() -> DeploymentState {
    let text = include_str!("../tests/fixtures/devnet-head/blocks.jsonl");
    let blocks = text.lines().map(|line| {
        let block: Value = serde_json::from_str(line).unwrap();
        let field = |value: &Value| u32::try_from(value.as_u64().unwrap()).unwrap();
        let logs = (block["logs"].as_array().unwrap().iter()).map(|log| RawLog {
            address: serde_json::from_value(log["address"].clone()).unwrap(),
            topics: serde_json::from_value(log["topics"].clone()).unwrap(),
            data: alloy_primitives::hex::decode(log["data"].as_str().unwrap()).unwrap(),
            log_index: field(&log["logIndex"]),
            tx_hash: serde_json::from_value(log["txHash"].clone()).unwrap(),
            tx_index: field(&log["txIndex"]),
        });
        FetchedBlock {
            number: block["number"].as_u64().unwrap(),
            hash: serde_json::from_value(block["hash"].clone()).unwrap(),
            parent_hash: None,
            time: block["time"].as_u64().unwrap(),
            logs: logs.collect(),
            senders: serde_json::from_value(block["senders"].clone()).unwrap(),
        }
    });
    let blocks: Vec<FetchedBlock> = blocks.take_while(|block| block.number <= 10).collect();
    let mut state = DeploymentState::new(
        DeploymentConfig {
            chain_id: 31_337,
            book: BOOK,
        },
        olobook_core::state::Sources::default(),
        Address::ZERO,
        Cursor {
            block: 1,
            hash: B256::repeat_byte(1),
            time: 1,
            finalized_block: 1,
            finalized_hash: B256::repeat_byte(1),
        },
    );
    crate::apply::apply_blocks(
        &mut state,
        &blocks,
        &olobook_core::state::Sources::default(),
    )
    .unwrap();
    state
}

/// The URL of a provider whose head is `state`'s cursor and which has no `eth_call`; and how many of those it took.
async fn provider_at(state: &DeploymentState) -> (String, Arc<AtomicUsize>) {
    let cursor = *state.book().cursor();
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let answer = move |axum::Json(request): axum::Json<Value>| {
        let counted = Arc::clone(&counted);
        async move {
            let number = format!("{:#x}", cursor.block);
            let now = format!("{:#x}", SystemClock.unix_now());
            let result = match request["method"].as_str().unwrap() {
                "eth_blockNumber" => json!(number),
                "eth_getBlockByNumber" => json!({ "number": number, "hash": cursor.hash,
                    "parentHash": B256::ZERO, "timestamp": now }),
                _ => {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let error = json!({ "code": -32_601, "message": "no such method" });
                    return axum::Json(
                        json!({ "jsonrpc": "2.0", "id": request["id"], "error": error }),
                    );
                }
            };
            axum::Json(json!({ "jsonrpc": "2.0", "id": request["id"], "result": result }))
        }
    };
    let app = axum::Router::new().route("/", axum::routing::post(answer));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, calls)
}

/// Spec: SYNC 5.3 (the pending tokens are read beside a run of the pipeline, and by nothing once it has ended: a stop
/// for a resync ends it, and the deployment's next run reads its own), 7.4 (`resync-chain` step 2)
#[tokio::test]
async fn the_tries_of_a_run_end_with_it() {
    drop(rustls::crypto::ring::default_provider().install_default());
    let state = listed();
    let (url, calls) = provider_at(&state).await;
    let config = config(&url);
    let chain = config.chains.first().unwrap();
    // at the head from the first round on, so that nothing is committed
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy(NONE)
        .unwrap();
    let rpc = Arc::new(crate::writer::providers(chain, &reqwest::Client::new()).unwrap());
    let share = share();
    let (sender, mut controls) = mpsc::channel(CONTROL_QUEUE);
    let cancel = CancellationToken::new();
    let running = Running {
        handover: None,
        prepared: Mutex::new(None),
        verifying: Arc::default(),
        pool: &pool,
        rpc: &rpc,
        chain,
        share: &share,
        sender: &sender,
        window_secs: 3_600,
        cancel: &cancel,
    };
    let deployment = Deployment {
        dep: 1,
        generation: 1,
        epoch: 1,
        config: DeploymentConfig {
            chain_id: 31_337,
            book: BOOK,
        },
        book_start: 1,
    };
    let publisher = running.serve(&deployment, &state, (CursorStatus::Backfill, false));
    let started = (state, CursorStatus::Backfill, false);
    let run = running.rounds(
        (&deployment, &publisher),
        started,
        (&mut controls, None),
        None,
    );
    let (reply, _stopped) = oneshot::channel();
    let stop = async {
        while calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sender.send(Control::Stop(reply)).await.unwrap();
    };
    let both = async { tokio::join!(run, stop) };
    let (end, ()) = (tokio::time::timeout(Duration::from_secs(30), both).await).unwrap();
    assert!(matches!(end, RoundsEnd::Stopped(_)));
    // those on their way as it ended arrive; the next try was due 2 s after the first
    tokio::time::sleep(Duration::from_millis(500)).await;
    let taken = calls.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(calls.load(Ordering::SeqCst), taken);
}
