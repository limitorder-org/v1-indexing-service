//! An API serving the devnet deployment (tests/fixtures/devnet-head) from a test's publisher on a loopback port, and
//! the reads a test makes of it (API.md 1.3, 2.1).

use olobook_indexer::api::limit::RateLimiter;
use olobook_indexer::api::meta::Target;
use olobook_indexer::api::server::{router, serve};
use olobook_indexer::api::state::{ApiState, Liveness, Registry, Role, Served};
use olobook_indexer::clock::SystemClock;
use olobook_indexer::config::{self, ChainConfig};
use olobook_indexer::pipeline::batch::Deployment;
use olobook_indexer::view::Publisher;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use tokio_util::sync::CancellationToken;

use super::fake_chain::StreamBlock;
use super::pg::TestDb;
use crate::api::{get, tls};
use crate::sample_batch::devnet;

/// The devnet deployment as the config names it (tests/fixtures/devnet-head/meta.json).
pub(crate) fn devnet_chain(stream: &[StreamBlock]) -> ChainConfig {
    let d = devnet();
    let first = stream[0].number;
    let source = |name: &str, address: alloy_primitives::Address| {
        format!("  [chains.{name}]\n  address = \"{address:#x}\"\n  start_block = {first}\n")
    };
    let text = format!(
        "[service]\n[database]\nurl = \"postgres://localhost/unused\"\n[[chains]]\nchain_id = 31337\nname = \"devnet\"\n\
         rpc_http = [\"http://127.0.0.1:1\"]\n{}{}{}{}",
        source("book", d.book),
        source("router", d.router.unwrap()),
        source("broker_factory", d.broker_factory.unwrap()),
        source("flip_strategy_factory", d.flip_factory.unwrap()),
    );
    config::parse(&text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

/// An API serving the deployment from `publisher` on a loopback port; its base URL.
pub(crate) async fn api(
    db: &TestDb,
    deployment: &Deployment,
    publisher: &Arc<Publisher>,
    stream: &[StreamBlock],
) -> String {
    tls();
    let registry = Arc::new(Registry::default());
    registry.insert(Served {
        target: Target {
            dep: deployment.dep,
            chain_id: 31_337,
            book: deployment.config.book,
        },
        path: "31337".to_owned(),
        chain: devnet_chain(stream),
        publisher: Arc::clone(publisher),
        providers: None,
        snapshot: std::sync::Mutex::new(None),
    });
    let cancel = CancellationToken::new();
    let state = Arc::new(ApiState {
        pool: db.pool.clone(),
        registry,
        api_key: None,
        role: Arc::new(RwLock::new(Role::Writer)),
        liveness: Arc::new(Liveness::default()),
        clock: Arc::new(SystemClock),
        chains: vec![devnet_chain(stream)],
        cancel: cancel.clone(),
        streams: Arc::default(),
        max_streams: 10,
        limiter: RateLimiter::new(0),
        version: crate::api::VERSION.to_owned(),
        instance: "acceptance".to_owned(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(serve(listener, router(state), cancel));
    base
}

/// The takes page's meta: the reads answer, with the deployment's status.
pub(crate) async fn read_meta(base: &str) -> Value {
    let (status, page) = get(&format!("{base}/v1/31337/takes?limit=1")).await;
    assert_eq!(status, 200, "{page}");
    page["meta"].clone()
}

/// `/v1/info`'s status of the deployment (API.md 2.1).
pub(crate) async fn info_status(base: &str) -> Option<String> {
    let (_, info) = get(&format!("{base}/v1/info")).await;
    info["chains"][0]["status"].as_str().map(str::to_owned)
}
