//! The API over HTTP (API.md 1, 2, 4, 5) on scenario A's committed state: a real server on a loopback port, read by an
//! HTTP and a WebSocket client.

use futures_util::StreamExt;
use olobook_core::state::DeploymentState;
use olobook_indexer::api::limit::RateLimiter;
use olobook_indexer::api::meta::Target;
use olobook_indexer::api::server::{router, serve};
use olobook_indexer::api::state::{ApiState, Liveness, Registry, Role, Served};
use olobook_indexer::clock::SystemClock;
use olobook_indexer::config::{self, ChainConfig};
use olobook_indexer::pipeline::batch::Deployment;
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::view::{PublishedView, Publisher};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::round_trip::scenario_a;
use crate::support::pg::TestDb;

pub(crate) const ACCEPTANCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/acceptance");

/// The acceptance deployment as the config names it (tests/acceptance/fixtures/deployment.json).
pub(crate) fn acceptance_chain() -> ChainConfig {
    let d: Value = serde_json::from_str(
        &std::fs::read_to_string(format!("{ACCEPTANCE}/fixtures/deployment.json")).unwrap(),
    )
    .unwrap();
    let source = |name: &str, key: &str| {
        format!(
            "  [chains.{name}]\n  address = \"{}\"\n  start_block = {}\n",
            d[key].as_str().unwrap(),
            d["startBlocks"][key]
        )
    };
    let text = format!(
        "[service]\n[database]\nurl = \"postgres://localhost/unused\"\n[[chains]]\nchain_id = 31337\nname = \"anvil\"\n\
         rpc_http = [\"http://127.0.0.1:1\"]\n{}{}{}{}",
        source("book", "book"),
        source("router", "router"),
        source("broker_factory", "brokerFactory"),
        source("flip_strategy_factory", "flipFactory"),
    );
    config::parse(&text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

/// A server serving scenario A's deployment, live, on a loopback port; its base URL.
pub(crate) async fn server(
    db: &TestDb,
    api_key: Option<&str>,
) -> (String, Arc<ApiState>, CancellationToken) {
    server_rated(db, api_key, 0).await
}

/// The version the test servers report: a release's, so that no default stands in for it (API.md 2.1).
pub(crate) const VERSION: &str = "9.8.7-test";

/// A server as `server` with `service.rate_per_sec` = `rate`.
pub(crate) async fn server_rated(
    db: &TestDb,
    api_key: Option<&str>,
    rate: u32,
) -> (String, Arc<ApiState>, CancellationToken) {
    let (deployment, state, _) = scenario_a(db).await;
    serving(db, (&deployment, state), api_key, rate).await
}

/// A server serving `deployment` at `state`, live, on a loopback port, with `service.rate_per_sec` = `rate`; its base
/// URL.
pub(crate) async fn serving(
    db: &TestDb,
    (deployment, state): (&Deployment, DeploymentState),
    api_key: Option<&str>,
    rate: u32,
) -> (String, Arc<ApiState>, CancellationToken) {
    sqlx::query("UPDATE chain_cursor SET status = 1, live_since_block = block_number")
        .execute(&db.pool)
        .await
        .unwrap();
    let cursor = *state.book().cursor();
    let view = PublishedView {
        generation: deployment.generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status: CursorStatus::Live,
        chain_head: cursor.block,
    };
    let registry = Arc::new(Registry::default());
    registry.insert(Served {
        target: Target {
            dep: deployment.dep,
            chain_id: 31_337,
            book: deployment.config.book,
        },
        path: "31337".to_owned(),
        chain: acceptance_chain(),
        publisher: Arc::new(Publisher::new(view, state, 3_600)),
        providers: None,
        snapshot: std::sync::Mutex::new(None),
    });
    let cancel = CancellationToken::new();
    let api = Arc::new(ApiState {
        pool: db.pool.clone(),
        registry,
        api_key: api_key.map(str::to_owned),
        role: Arc::new(RwLock::new(Role::Writer)),
        liveness: Arc::new(Liveness::default()),
        clock: Arc::new(SystemClock),
        chains: vec![acceptance_chain()],
        cancel: cancel.clone(),
        streams: Arc::default(),
        max_streams: 10,
        limiter: RateLimiter::new(rate),
        version: VERSION.to_owned(),
        instance: "acceptance".to_owned(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(serve(listener, router(Arc::clone(&api)), cancel.clone()));
    (base, api, cancel)
}

/// The process-wide TLS provider the HTTP client needs (installed once; a second install is refused and ignored).
pub(crate) fn tls() {
    drop(rustls::crypto::ring::default_provider().install_default());
}

/// An object's fields, in their names' order.
fn names_of(object: &Value) -> Vec<&str> {
    let mut names: Vec<&str> = object
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    names.sort_unstable();
    names
}

pub(crate) async fn get(url: &str) -> (u16, Value) {
    let response = reqwest::get(url).await.unwrap();
    let status = response.status().as_u16();
    (
        status,
        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap(),
    )
}

/// Spec: API 2.1 (`/v1/info`: the process's version, the chains with their path and view), 2.2 (`/v1/live`: 503 while loading, then 200 with
/// the role), 5.1 (takes, newest first, `fills` per take), 1.6 (`next` until no older row), 3.3 (a fill's rebate),
/// 1.1 (an unknown parameter is a 400), 1.5
#[tokio::test]
async fn takes_page_over_http_and_the_service_reports_itself() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let (status, live) = get(&format!("{base}/v1/live")).await;
    assert_eq!((status, live["reason"].as_str()), (503, Some("loading")));
    api.liveness.loaded();
    assert_eq!(
        get(&format!("{base}/v1/live")).await,
        (200, serde_json::json!({ "ok": true, "role": "writer" }))
    );
    let (_, info) = get(&format!("{base}/v1/info")).await;
    assert_eq!(info["service"]["version"], VERSION);
    assert_eq!(
        (
            info["chains"][0]["path"].as_str(),
            info["chains"][0]["status"].as_str()
        ),
        (Some("31337"), Some("live"))
    );

    let takes: i64 = sqlx::query_scalar("SELECT count(*) FROM takes")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let (mut url, mut seen) = (format!("{base}/v1/31337/takes?limit=3&fills=2"), Vec::new());
    loop {
        let (status, page) = get(&url).await;
        assert_eq!(status, 200, "{page}");
        for take in page["takes"].as_array().unwrap() {
            assert!(take["fills"].as_array().unwrap().len() <= 2);
            for fill in take["fills"].as_array().unwrap() {
                assert!(fill["rebate"].as_str().unwrap().parse::<u128>().is_ok());
                assert_eq!(fill["tx"], take["tx"]);
            }
            seen.push((
                take["block"].as_u64().unwrap(),
                take["logIndex"].as_u64().unwrap(),
            ));
        }
        match page["next"].as_str() {
            Some(next) => url = format!("{base}/v1/31337/takes?limit=3&fills=2&before={next}"),
            None => break,
        }
    }
    assert_eq!(seen.len(), usize::try_from(takes).unwrap());
    assert!(seen.windows(2).all(|w| w[0] > w[1]));
    let (status, error) = get(&format!("{base}/v1/31337/takes?lmit=3")).await;
    assert_eq!(
        (status, error["error"]["details"]["param"].as_str()),
        (400, Some("lmit"))
    );
    cancel.cancel();
}

/// Spec: API 1.6 (a cursor of another list is `400 bad_cursor`), 3.4 (`fills`: the first fills of a take; an embedded
/// fill's cursor pages on through `/fills?take=`), 5.2, 4.2 (a page's fields; a resume from the window's base
/// continues; a hash never published is `410 reload_snapshot`), 4.3 (without a resume, the stream begins with `hello`),
/// 1.9 (`x-api-key`)
#[tokio::test]
async fn cursors_events_the_stream_and_the_key_answer_as_specified() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let (_, page) = get(&format!("{base}/v1/31337/takes?limit=50&fills=1")).await;
    let take = page["takes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["fillCount"].as_u64() > Some(1))
        .expect("a take of 2 fills")
        .clone();
    let take_cursor = take["cursor"].as_str().unwrap();
    let (status, error) = get(&format!("{base}/v1/31337/fills?before={take_cursor}")).await;
    assert_eq!(
        (status, error["error"]["code"].as_str()),
        (400, Some("bad_cursor"))
    );
    let id = format!("{}.{}", take["block"], take["logIndex"]);
    let embedded = take["fills"][0]["cursor"].as_str().unwrap();
    let (_, rest) = get(&format!("{base}/v1/31337/fills?take={id}&after={embedded}")).await;
    let subs: Vec<u64> = rest["fills"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["subIndex"].as_u64().unwrap())
        .collect();
    assert_eq!(
        subs,
        (1..take["fillCount"].as_u64().unwrap()).collect::<Vec<_>>(),
        "the take's other fills, in order"
    );

    let view = api.registry.get("31337").unwrap().publisher.view();
    let events = format!(
        "{base}/v1/31337/events?after={}&generation={}",
        view.block, view.generation
    );
    let (status, page) = get(&format!("{events}&hash={:#x}", view.hash)).await;
    let read = (status, page["blocks"].as_array().map(Vec::len));
    assert_eq!((read, &page["next"]), ((200, Some(0)), &Value::Null));
    assert_eq!(names_of(&page), ["blocks", "meta", "next"]);
    let (status, error) = get(&format!("{events}&hash=0x{}", "11".repeat(32))).await;
    assert_eq!(
        (status, error["error"]["code"].as_str()),
        (410, Some("reload_snapshot"))
    );

    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("{}/v1/31337/stream", base.replace("http", "ws")))
            .await
            .unwrap();
    let hello: Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(
        hello,
        serde_json::json!({ "type": "hello", "generation": view.generation })
    );
    cancel.cancel();

    let db = TestDb::new().await.unwrap();
    let (base, _, cancel) = server(&db, Some("secret")).await;
    assert_eq!(get(&format!("{base}/v1/info")).await.0, 401);
    assert_ne!(
        get(&format!("{base}/v1/live")).await.0,
        401,
        "live needs no key"
    );
    let client = reqwest::Client::new();
    let keyed = client
        .get(format!("{base}/v1/info"))
        .header("x-api-key", "secret")
        .send()
        .await
        .unwrap();
    assert_eq!(keyed.status().as_u16(), 200);
    cancel.cancel();
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The code and reason of a stream's next frame when it is a close within 5 s; none otherwise.
async fn next_close(socket: &mut Socket) -> Option<(u16, String)> {
    match tokio::time::timeout(Duration::from_secs(5), socket.next()).await {
        Ok(Some(Ok(Message::Close(Some(frame))))) => {
            Some((u16::from(frame.code), frame.reason.to_string()))
        }
        _ => None,
    }
}

/// Spec: API 4.3 (the server accepts the WebSocket upgrade for a `generation` other than `meta.generation`, then
/// closes with 4410 `reload_snapshot`; a reload, SYNC 7.3 and 7.5, closes every open stream with 4410 too), API 4.2 (an
/// `/events` resume under another generation than the view's is told to reload with `410 reload_snapshot`; one under
/// the view's continues)
#[tokio::test]
async fn a_reload_closes_every_stream_and_another_generation_reloads() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let publisher = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let view = publisher.view();
    let ws = base.replace("http", "ws");
    let reload = Some((4410, "reload_snapshot".to_owned()));
    let other = format!(
        "{ws}/v1/31337/stream?after={}&hash={:#x}&generation={}",
        view.block,
        view.hash,
        view.generation + 1
    );
    let (mut other, response) = tokio_tungstenite::connect_async(other).await.unwrap();
    assert_eq!(
        (response.status().as_u16(), next_close(&mut other).await),
        (101, reload.clone()),
        "another generation: the upgrade, then the close"
    );
    let (mut fresh, _) = tokio_tungstenite::connect_async(format!("{ws}/v1/31337/stream"))
        .await
        .unwrap();
    // its hello: it is subscribed
    fresh.next().await.unwrap().unwrap();
    publisher.reload_streams();
    assert_eq!(
        next_close(&mut fresh).await,
        reload,
        "an open stream: the reload's close"
    );
    let events = |generation: i64| {
        format!(
            "{base}/v1/31337/events?after={}&hash={:#x}&generation={generation}",
            view.block, view.hash
        )
    };
    let (other_status, _) = get(&events(view.generation + 1)).await;
    let (own_status, page) = get(&events(view.generation)).await;
    assert_eq!(
        (
            other_status,
            own_status,
            page["blocks"].as_array().map(Vec::len)
        ),
        (410, 200, Some(0)),
        "/events: another generation reloads, the view's continues from the cursor"
    );
    cancel.cancel();
}

/// Spec: API 4.1 (the snapshot file of STATE 8.4 at the view's block, zstd, its headers and etag, cached until the
/// next block); STATE 8.3 (an import checks the file and rebuilds the state: its hashes are the headers'), 8.6 (the
/// carries at the block)
#[tokio::test]
async fn the_snapshot_imports_to_the_served_state() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let header = |name: &str| response.headers()[name].to_str().unwrap().to_owned();
    assert_eq!(header("content-type"), "application/octet-stream");
    let (etag, block, full) = (
        header("etag"),
        header("x-olobook-block"),
        header("x-olobook-full-hash"),
    );
    // the snapshot format of STATE 8.4, and olobook-core's REDUCER_VERSION (API 4.1)
    assert_eq!(
        (header("x-olobook-format"), header("x-olobook-reducer")),
        ("1".to_owned(), olobook_core::REDUCER_VERSION.to_string())
    );
    let bytes = response.bytes().await.unwrap();
    let raw = zstd::stream::decode_all(&bytes[..]).unwrap();
    let served = api.registry.get("31337").unwrap();
    let config = served.publisher.with_served(|s| *s.state().config());
    let (imported, _carries) =
        olobook_core::state::DeploymentState::import_snapshot(config, &raw).unwrap();
    let full_hash = alloy_primitives::B256::from(imported.hashes().full.to_be_bytes::<32>());
    assert_eq!(format!("{full_hash:#x}"), full);
    assert_eq!(imported.hashes(), served.publisher.served_hashes());
    assert_eq!(imported.book().cursor().block.to_string(), block);
    let again = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    assert_eq!(again.headers()["etag"].to_str().unwrap(), etag);
    assert_eq!(again.bytes().await.unwrap(), bytes, "the cached file");
    cancel.cancel();
}

/// Spec: API 6.1 (`{ meta, balances }`; `book` the sum over the owner and its clones, null unless every row is current;
/// `internal` = `book + claimable`; each account row's `current` = `readBlock ≥ touchedBlock`, its balance null when
/// not current; each account's `claimable` A.json's `api.claimable`, adding up to the token's), 6.5 (the owner's clones
/// with their strategy and their delegates' fields); SCHEMA 3.7; ALGORITHMS 7, 7.1
#[tokio::test]
async fn an_owners_balances_and_brokers_answer_from_the_view() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let d: Value = serde_json::from_str(
        &std::fs::read_to_string(format!("{ACCEPTANCE}/fixtures/deployment.json")).unwrap(),
    )
    .unwrap();
    let operator = d["actors"]["O"].as_str().unwrap().to_lowercase();
    let (status, brokers) = get(&format!("{base}/v1/31337/accounts/{operator}/brokers")).await;
    assert_eq!(status, 200, "{brokers}");
    let clone = &brokers["brokers"][0];
    assert_eq!(
        clone["clone"].as_str(),
        d["clone"].as_str().map(str::to_lowercase).as_deref()
    );
    assert_eq!(
        clone["strategy"]["address"].as_str(),
        d["strategy"].as_str().map(str::to_lowercase).as_deref()
    );

    let of_a_delegate = [
        "actions",
        "allMarkets",
        "expiry",
        "generation",
        "marketPermissions",
        "retired",
        "who",
    ];
    assert_eq!(names_of(&clone["delegates"][0]), of_a_delegate);

    let (_, answer) = get(&format!("{base}/v1/31337/accounts/{operator}/balances")).await;
    assert_eq!(names_of(&answer), ["balances", "meta"]);
    let balances = answer["balances"].as_array().unwrap();
    assert!(!balances.is_empty());
    for balance in balances {
        // backfill reads no balance (SYNC 5.1): no row is current
        assert!(
            balance["book"].is_null() && balance["internal"].is_null(),
            "{balance}"
        );
        assert!(
            balance["accounts"]
                .as_array()
                .unwrap()
                .iter()
                .all(|a| a["current"] == false && a["balance"].is_null())
        );
    }
    sqlx::query("UPDATE book_accounts SET balance = 7, read_block = touched_block")
        .execute(&db.pool)
        .await
        .unwrap();
    let (_, answer) = get(&format!("{base}/v1/31337/accounts/{operator}/balances")).await;
    for balance in answer["balances"].as_array().unwrap() {
        let rows = balance["accounts"].as_array().unwrap();
        let book: u128 = rows
            .iter()
            .map(|a| a["balance"].as_str().unwrap().parse::<u128>().unwrap())
            .sum();
        assert_eq!(
            balance["book"].as_str(),
            Some(book.to_string().as_str()),
            "{balance}"
        );
        let claimable: u128 = balance["claimable"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            balance["internal"].as_str(),
            Some((book + claimable).to_string().as_str())
        );
    }
    for owner in ["O", "W1", "W2"] {
        account_claimables(&base, &d, owner).await;
    }
    cancel.cancel();
}

/// API 6.1 `accounts[].claimable` of `owner` at scenario A's end against A.json's `api.claimable` (ALGORITHMS 7.1 per
/// account): each account's, 0 where none is listed; every listed account is among its token's accounts; the accounts'
/// claimables add up to the token's `claimable`. The names are deployment.json's (actors, `C` the clone).
async fn account_claimables(base: &str, d: &Value, owner: &str) {
    let expected: Value = serde_json::from_str(
        &std::fs::read_to_string(format!("{ACCEPTANCE}/expected/A.json")).unwrap(),
    )
    .unwrap();
    let expected = &expected["api"]["claimable"][owner];
    let address = |name: &str| {
        let at = if name == "C" {
            &d["clone"]
        } else {
            &d["actors"][name]
        };
        at.as_str().unwrap().to_lowercase()
    };
    let at = address(owner);
    let (_, answer) = get(&format!("{base}/v1/31337/accounts/{at}/balances")).await;
    let balances = answer["balances"].as_array().unwrap();
    for (token, accounts) in expected.as_object().unwrap() {
        let id: u64 = token.parse().unwrap();
        assert!(
            balances.iter().any(|b| b["tokenId"] == id),
            "{owner}: token {token}"
        );
        for name in accounts.as_object().unwrap().keys() {
            let listed = balances
                .iter()
                .filter(|b| b["tokenId"] == id)
                .flat_map(|b| b["accounts"].as_array().unwrap())
                .any(|a| a["address"] == address(name));
            assert!(listed, "{owner}: {name} among token {token}'s accounts");
        }
    }
    for balance in balances {
        let token = balance["tokenId"].to_string();
        let mut sum = 0_u128;
        for account in balance["accounts"].as_array().unwrap() {
            let name = ["C", "O", "W1", "W2"]
                .into_iter()
                .find(|n| account["address"] == address(n))
                .unwrap();
            let want = expected[&token][name].as_str().unwrap_or("0");
            assert_eq!(account["claimable"], want, "{owner}: {name}'s in {token}");
            sum += want.parse::<u128>().unwrap();
        }
        assert_eq!(
            balance["claimable"],
            sum.to_string(),
            "{owner}: token {token}"
        );
    }
}
