//! The API's requests counted and timed (SYNC.md 9) over HTTP and a stream's handshake, by the template of the route
//! each matched, its method, its status and the process's role: a refusal of the API key and the health check
//! included, an owner's address never in a label.

use futures_util::StreamExt;
use olobook_indexer::api::state::Role;
use std::collections::BTreeMap;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::api::{server, tls};
use crate::support::metrics::recorder;
use crate::support::pg::TestDb;

/// The server's API key.
const KEY: &str = "key";

/// The labels of one series.
type Labels = BTreeMap<String, String>;

/// Every series of `name` in `rendered`, by its labels, with its value.
fn series(rendered: &str, name: &str) -> BTreeMap<Labels, f64> {
    let prefix = format!("{name}{{");
    rendered
        .lines()
        .filter_map(|line| line.strip_prefix(&prefix))
        .map(|rest| {
            let (labels, value) = rest.rsplit_once("} ").unwrap();
            let labels = labels
                .split("\",")
                .map(|pair| {
                    let (key, value) = pair.split_once("=\"").unwrap();
                    (key.to_owned(), value.trim_end_matches('"').to_owned())
                })
                .collect();
            (labels, value.parse().unwrap())
        })
        .collect()
}

/// A label set of `route`, `method`, the status when given, and `role`.
fn labels(route: &str, method: &str, status: Option<u16>, role: &str) -> Labels {
    let mut labels = Labels::new();
    labels.insert("route".to_owned(), route.to_owned());
    labels.insert("method".to_owned(), method.to_owned());
    if let Some(status) = status {
        labels.insert("status".to_owned(), status.to_string());
    }
    labels.insert("role".to_owned(), role.to_owned());
    labels
}

/// An owner, whose address the balances' path names.
const OWNER: &str = "0x00000000000000000000000000000000000a11ce";

/// The answer's status to `method` `path` at `base`, with the API key or without.
async fn ask(base: &str, method: &str, path: &str, key: bool) -> u16 {
    let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
    let request = reqwest::Client::new().request(method, format!("{base}{path}"));
    let request = if key {
        request.header("x-api-key", KEY)
    } else {
        request
    };
    request.send().await.unwrap().status().as_u16()
}

/// The requests the test makes, in order, as `(route, method, status, role)`: what each counts in.
const COUNTED: [(&str, &str, u16, &str); 10] = [
    ("/v1/info", "GET", 200, "writer"),
    ("/v1/info", "GET", 401, "writer"),
    ("/v1/info", "POST", 405, "writer"),
    ("/v1/info", "other", 405, "writer"),
    ("/v1/live", "GET", 200, "writer"),
    ("/v1/{chain}/snapshot", "GET", 404, "writer"),
    ("unmatched", "GET", 404, "writer"),
    (
        "/v1/{chain}/accounts/{owner}/balances",
        "GET",
        404,
        "writer",
    ),
    ("/v1/{chain}/stream", "GET", 101, "writer"),
    ("/v1/info", "GET", 200, "follower"),
];

/// Spec: SYNC 9 (`olobook_http_requests_total{route,method,status,role}` and `olobook_http_request_seconds{route,method,
/// role}`: `route` the template of the route matched, never the path, `unmatched` when none; `method` one of HTTP's
/// own, else `other`; a refusal of the API key counted; `/v1/live` under its own route; a stream counted as its
/// handshake's `101`; `role` the process's when it answers), API 1.9 (`401` without the key, `/v1/live` open), 1.5
/// and 1.7 (`404` for an unknown chain or path), 2.1 (the role); RFC 9110 15.5.6 (`405` for a method the route lacks)
#[tokio::test]
async fn each_request_is_counted_by_its_route_method_status_and_role() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let metrics = recorder();
    let (base, api, cancel) = server(&db, Some(KEY)).await;
    api.liveness.loaded();
    let mut statuses = Vec::new();
    for (method, path, key) in [
        ("GET", "/v1/info".to_owned(), true),
        ("GET", "/v1/info".to_owned(), false),
        ("POST", "/v1/info".to_owned(), true),
        ("BREW", "/v1/info".to_owned(), true),
        ("GET", "/v1/live".to_owned(), false),
        ("GET", "/v1/nope/snapshot".to_owned(), true),
        ("GET", "/v1/no/such/path".to_owned(), true),
        ("GET", format!("/v1/nope/accounts/{OWNER}/balances"), true),
    ] {
        statuses.push(ask(&base, method, &path, key).await);
    }
    let mut stream = format!("{}/v1/31337/stream", base.replace("http", "ws"))
        .into_client_request()
        .unwrap();
    stream
        .headers_mut()
        .insert("x-api-key", KEY.parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(stream).await.unwrap();
    assert!(
        matches!(socket.next().await, Some(Ok(_))),
        "the stream's hello"
    );
    // the upgrade answered 101: the client's handshake needs it
    statuses.push(101);
    *api.role.write().unwrap() = Role::Follower;
    statuses.push(ask(&base, "GET", "/v1/info", true).await);
    assert_eq!(statuses, COUNTED.map(|(_, _, status, _)| status));

    let rendered = metrics.render();
    assert!(!rendered.contains(&OWNER[2..]), "no owner in a label");
    let mut counted = BTreeMap::new();
    let mut timed = BTreeMap::new();
    for (route, method, status, role) in COUNTED {
        *counted
            .entry(labels(route, method, Some(status), role))
            .or_insert(0.0) += 1.0;
        *timed
            .entry(labels(route, method, None, role))
            .or_insert(0.0) += 1.0;
    }
    assert_eq!(series(&rendered, "olobook_http_requests_total"), counted);
    assert_eq!(
        series(&rendered, "olobook_http_request_seconds_count"),
        timed
    );
    cancel.cancel();
}
