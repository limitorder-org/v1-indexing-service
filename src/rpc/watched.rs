//! How a task that waits for its providers shows that it moves (API.md 2.2, `/v1/live`): each request of its own that
//! ends, answered, failed or timed out (SYNC.md 2.5), calls what it is watched with. A request ends within
//! `REQUEST_TIMEOUT` and is sent again within the backoff's 15 s, so a task that only waits is never silent for as long
//! as a stuck one, however long its providers do not answer.

use std::future::Future;
use std::sync::Arc;

tokio::task_local! {
    static ENDED: Arc<dyn Fn() + Send + Sync>;
}

/// Runs `work`, calling `ended` as each request it sends a provider ends. A task that `work` spawns is not watched: its
/// requests say nothing of `work`, which may be stuck meanwhile.
pub async fn watched<F: Future>(ended: Arc<dyn Fn() + Send + Sync>, work: F) -> F::Output {
    ENDED.scope(ended, work).await
}

/// A request this task sent a provider ended; nothing to do when it is not watched.
pub(super) fn request_ended() {
    ENDED.try_with(|ended| ended()).ok();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::transport::TransportError;
    use crate::rpc::{Provider, RpcTransport};
    use serde_json::{Value, json};
    use std::sync::atomic::{AtomicU32, Ordering};

    /// A provider that answers `eth_chainId`, refuses any other method, and cannot be reached for a batch.
    struct Scripted;

    impl RpcTransport for Scripted {
        async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let (id, method) = (&request["id"], &request["method"]);
            let answer = match (method.as_str(), request.is_array()) {
                (_, true) => return Err(TransportError::Timeout),
                (Some("eth_chainId"), _) => json!({ "jsonrpc": "2.0", "id": id, "result": "0x1" }),
                (_, _) => {
                    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32_601, "message": "" } })
                }
            };
            Ok(serde_json::to_vec(&answer).unwrap())
        }
    }

    /// Spec: API 2.2 (a pipeline's task reports as each request of its own to a provider ends, answered, failed or
    /// timed out; another task's request is not its own)
    #[tokio::test]
    async fn each_request_of_the_task_calls_as_it_ends() {
        let provider = Arc::new(Provider::new(0, Scripted));
        let ends = Arc::new(AtomicU32::new(0));
        let counted = Arc::clone(&ends);
        let ended = move || {
            counted.fetch_add(1, Ordering::Relaxed);
        };
        let so_far = || ends.load(Ordering::Relaxed);
        watched(Arc::new(ended), async {
            assert_eq!(provider.chain_id().await.ok(), Some(1));
            assert_eq!(so_far(), 1, "answered");
            assert!(provider.block_number().await.is_err());
            assert_eq!(so_far(), 2, "failed");
            assert!(provider.batch(&[("eth_chainId", json!([]))]).await.is_err());
            assert_eq!(so_far(), 3, "a batch that timed out");
            let other = Arc::clone(&provider);
            let spawned = tokio::spawn(async move { other.chain_id().await });
            assert_eq!(spawned.await.unwrap().ok(), Some(1));
            assert_eq!(so_far(), 3, "another task's");
        })
        .await;
        assert_eq!(provider.chain_id().await.ok(), Some(1));
        assert_eq!(so_far(), 3, "no longer watched");
    }
}
