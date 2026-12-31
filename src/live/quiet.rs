//! The providers nothing else asks (SYNC.md 3.2): most blocks are taken from the providers' notifications, so in the live
//! mode a provider's HTTP side may be asked for nothing for days, and be down unseen until a read needs it. Once a minute
//! those no answer came from since the last look are asked for their latest block.

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::pipeline::instructions::Journal;
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;

/// SYNC.md 3.2: how long a provider's HTTP side goes unasked.
const EVERY: Duration = Duration::from_secs(60);

/// Starts the look at `rpc`'s providers, `EVERY`, until `cancel` fires; their latest blocks are held against the cursor
/// of `journal`.
pub fn spawn<T: RpcTransport>(
    rpc: Arc<Pool<T>>,
    journal: watch::Receiver<Journal>,
    cancel: CancellationToken,
) {
    let looks = async move {
        let mut ticker = tokio::time::interval(EVERY);
        // the first tick is at once
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let (cursor, _) = journal.borrow().cursor();
            rpc.ask_the_quiet(cursor).await;
        }
    };
    tokio::spawn(async move { cancel.run_until_cancelled(looks).await });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Finality, FinalityTag};
    use crate::rpc::agree::Settings;
    use crate::rpc::{Provider, TransportError};
    use crate::test_support::ManualClock;
    use alloy_primitives::B256;
    use std::sync::Mutex;
    use tokio::time::Instant;

    /// A provider whose HTTP side is down; when it was asked.
    struct Down(Arc<Mutex<Vec<Instant>>>);

    impl RpcTransport for Down {
        async fn post(&self, _: Vec<u8>) -> Result<Vec<u8>, TransportError> {
            self.0.lock().unwrap().push(Instant::now());
            Err(TransportError::Status {
                status: 404,
                body: String::new(),
            })
        }
    }

    /// A provider whose latest block is this one.
    struct At(u64);

    impl RpcTransport for At {
        async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
            let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let header = serde_json::json!({ "number": format!("{:#x}", self.0), "hash": B256::ZERO,
                                             "parentHash": B256::ZERO, "timestamp": "0x1" });
            let answer =
                serde_json::json!({ "jsonrpc": "2.0", "id": request["id"], "result": header });
            Ok(serde_json::to_vec(&answer).unwrap())
        }
    }

    fn pool<T: RpcTransport>(provider: T, clock: &Arc<ManualClock>) -> Arc<Pool<T>> {
        let settings = Settings {
            threshold: 1,
            quarantine: Duration::from_secs(600),
            max_head_age: 60,
            max_head_lag: 20,
            finality: Finality::Tag(FinalityTag::Finalized),
        };
        let provider = Provider::new(0, provider);
        Arc::new(Pool::new(vec![provider], settings, Arc::clone(clock) as _))
    }

    /// A deployment whose cursor is `block`.
    fn at(block: u64) -> watch::Receiver<Journal> {
        let journal = Journal {
            confirmed: (block, B256::ZERO),
            tail: std::collections::BTreeMap::new(),
        };
        watch::channel(journal).1
    }

    /// Spec: SYNC 3.2 ("A provider nothing else asks": its latest block is held against the deployment's cursor as it
    /// is at each look, `max_head_lag_blocks` below it at most; its age, a thousand seconds here, says nothing)
    #[tokio::test(start_paused = true)]
    async fn a_quiet_provider_far_behind_the_cursor_is_left_out() {
        let clock = Arc::new(ManualClock::new_for_test(1_000));
        for (cursor, healthy) in [(100, vec![0]), (101, vec![])] {
            let rpc = pool(At(80), &clock);
            let cancel = CancellationToken::new();
            spawn(Arc::clone(&rpc), at(cursor), cancel.clone());
            tokio::time::sleep(Duration::from_secs(61)).await;
            assert_eq!(rpc.healthy(), healthy, "the cursor at {cursor}");
            cancel.cancel();
        }
    }

    /// Spec: SYNC 3.2 ("A provider nothing else asks": asked once a minute, and by its failed answers left out)
    #[tokio::test(start_paused = true)]
    async fn a_provider_whose_http_side_is_down_is_found_though_nothing_asks_it() {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let clock = Arc::new(ManualClock::new_for_test(1_000));
        let rpc = pool(Down(Arc::clone(&asked)), &clock);
        let cancel = CancellationToken::new();
        let start = Instant::now();
        spawn(Arc::clone(&rpc), at(1), cancel.clone());
        let first_of_each_minute = async |minute: u64| {
            tokio::time::sleep_until(start + Duration::from_secs(minute * 60 + 59)).await;
            clock.set_for_test(1_000 + minute * 60);
            let first = asked.lock().unwrap().first().copied();
            asked.lock().unwrap().clear();
            first.map(|at| (at - start).as_secs() / 60)
        };
        assert_eq!(first_of_each_minute(0).await, None);
        for minute in 1..=3 {
            assert_eq!(rpc.healthy(), vec![0], "minute {minute}");
            assert_eq!(first_of_each_minute(minute).await, Some(minute));
        }
        assert!(rpc.healthy().is_empty(), "its third failed answer");
        assert_eq!(first_of_each_minute(4).await, None, "left out");
        cancel.cancel();
    }
}
