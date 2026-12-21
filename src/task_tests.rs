//! Tests of a deployment's task: the log line of a verification that cannot start (STATE.md 9.2; SYNC.md 9).

use super::*;
use alloy_primitives::{Address, B256};
use olobook_core::state::DeploymentConfig;
use olobook_core::state::types::Cursor;
use std::collections::BTreeMap;
use std::sync::Mutex;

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

/// Spec: STATE 9.2 (step 1: the pass compares the state's clone taken back to `fc`, so there is none when the journal
/// cannot take it back); SYNC 9 (its log line has its `chain` and its `block`)
#[tokio::test]
async fn a_pass_the_journal_cannot_take_back_to_fc_is_logged_with_its_chain() {
    drop(rustls::crypto::ring::default_provider().install_default());
    // a database and a provider never reached: the pass ends before its first read
    let none = "postgres://localhost:1/none";
    let book = Address::repeat_byte(0xb0);
    let text = format!(
        "[database]\nurl = \"{none}\"\n[[chains]]\nchain_id = 31337\nname = \"anvil\"\n\
         rpc_http = [\"http://127.0.0.1:1\"]\n  [chains.book]\n  address = \"{book:#x}\"\n  start_block = 1\n"
    );
    let config = crate::config::parse(&text, &BTreeMap::<String, String>::new()).unwrap();
    let chain = config.chains.first().unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy(none)
        .unwrap();
    let rpc = Arc::new(crate::writer::providers(chain, &reqwest::Client::new()).unwrap());
    let share = TaskShare {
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
    };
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
        DeploymentConfig::book_only(31_337, book),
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
        running.verify_if_due(&state, (book, &Mutex::new(None)));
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
