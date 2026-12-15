//! The request rate over HTTP (API.md 7, 1.5): a source over `service.rate_per_sec` is refused with `429
//! rate_limited`; `/v1/health` and `/v1/live` are not limited.

use crate::api::{get, server_rated, tls};
use crate::support::pg::TestDb;

/// Spec: API 7 (`rate_per_sec` per source IP without a key; `/v1/health` and `/v1/live` not limited), 1.5 (`429
/// rate_limited`); CONFIG 3.1
#[tokio::test]
async fn a_source_over_its_rate_is_refused() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server_rated(&db, None, 1).await;
    api.liveness.loaded();
    let (status, _) = get(&format!("{base}/v1/info")).await;
    assert_eq!(status, 200);
    let (status, error) = get(&format!("{base}/v1/info")).await;
    assert_eq!(
        (status, error["error"]["code"].as_str()),
        (429, Some("rate_limited"))
    );
    for _ in 0..3 {
        let (status, _) = get(&format!("{base}/v1/live")).await;
        assert_eq!(status, 200, "the health check is never limited");
    }
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    let (status, _) = get(&format!("{base}/v1/info")).await;
    assert_eq!(status, 200, "a second later the bucket has refilled");
    cancel.cancel();
}
