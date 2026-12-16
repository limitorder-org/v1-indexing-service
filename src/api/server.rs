//! The HTTP server (API.md 1.1, 1.9, 7): axum routes under `/v1`, `br` and `gzip` compression, the API key on every
//! request but `/v1/health` and `/v1/live`, the request rate (`limit`), an error body for every refusal (1.5), 404 for
//! an unknown path, a 30 s timeout per request; each request counted and timed (SYNC.md 9).

use axum::Router;
use axum::extract::{ConnectInfo, MatchedPath, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::Value;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tower_http::compression::CompressionLayer;
use tower_http::compression::predicate::{DefaultPredicate, NotForContentType, Predicate};

use super::error::ApiError;
use super::state::ApiState;
use super::{
    account_history, accounts, calls, history, hostings, openapi, orders, pairs, rebates, service,
    snapshot, stream,
};

/// API.md 7: 30 s per request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        json_response(status, &self.body())
    }
}

/// A JSON answer (API.md 1.1: `application/json; charset=utf-8`).
pub fn json_response(status: StatusCode, body: &Value) -> Response {
    let mut response = (status, body.to_string()).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}

/// `x-api-key` on every request but `/v1/health` and `/v1/live` when a key is configured (API.md 1.9).
async fn access(State(state): State<Arc<ApiState>>, request: Request, next: Next) -> Response {
    let open = matches!(request.uri().path(), "/v1/health" | "/v1/live");
    if let Some(key) = state.api_key.as_deref().filter(|_| !open) {
        let given = request
            .headers()
            .get("x-api-key")
            .and_then(|value| value.to_str().ok());
        if given != Some(key) {
            return ApiError::unauthorized().into_response();
        }
    }
    next.run(request).await
}

/// API.md 7: `service.rate_per_sec` per API key, or per source IP without one; `/v1/health` and `/v1/live` are not
/// limited.
async fn rate(
    State(state): State<Arc<ApiState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    request: Request,
    next: Next,
) -> Response {
    let open = matches!(request.uri().path(), "/v1/health" | "/v1/live");
    let caller = match request
        .headers()
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
    {
        Some(key) if state.api_key.is_some() => format!("key {key}"),
        _ => format!("ip {}", peer.ip()),
    };
    if !open && !state.limiter.admit(&caller, std::time::Instant::now()) {
        return ApiError::rate_limited().into_response();
    }
    next.run(request).await
}

/// API.md 7: no request takes more than 30 s.
async fn timeout(request: Request, next: Next) -> Response {
    match tokio::time::timeout(REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => ApiError::busy().into_response(),
    }
}

/// SYNC.md 9: the `route` of a request no route matched.
const UNMATCHED: &str = "unmatched";

/// A request's method as a label (SYNC.md 9): one of HTTP's own, else `other`, so that no label holds a token a client
/// made up.
fn method_label(method: &axum::http::Method) -> &'static str {
    match method.as_str() {
        "GET" => "GET",
        "HEAD" => "HEAD",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "CONNECT" => "CONNECT",
        "OPTIONS" => "OPTIONS",
        "TRACE" => "TRACE",
        "PATCH" => "PATCH",
        _ => "other",
    }
}

/// SYNC.md 9: each request counted and timed until its answer's head is ready, by its route's template (never its
/// path, which names owners and hashes), its method, its status and the process's role. It runs after the routing,
/// outside the API key, the rate and the timeout, so that their refusals count too.
async fn measured(State(state): State<Arc<ApiState>>, request: Request, next: Next) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| UNMATCHED.to_owned(), |path| path.as_str().to_owned());
    let method = method_label(request.method());
    let start = std::time::Instant::now();
    let response = next.run(request).await;
    crate::metrics::http_request(
        (&route, method, response.status().as_u16()),
        state.role().name(),
        start.elapsed().as_secs_f64(),
    );
    response
}

async fn not_found() -> ApiError {
    ApiError::not_found("no such path")
}

/// The API's routes.
pub fn router(state: Arc<ApiState>) -> Router {
    Router::new()
        .route("/v1/info", get(service::info))
        .route("/v1/health", get(service::health))
        .route("/v1/live", get(service::live))
        .route("/v1/openapi.json", get(openapi::openapi))
        .route("/v1/{chain}/snapshot", get(snapshot::snapshot))
        .route("/v1/{chain}/events", get(stream::events))
        .route("/v1/{chain}/stream", get(stream::stream))
        .route("/v1/{chain}/takes", get(history::takes))
        .route("/v1/{chain}/fills", get(history::fills))
        .route("/v1/{chain}/batch-updates", get(calls::batch_updates))
        .route("/v1/{chain}/anomalies", get(calls::anomalies))
        .route("/v1/{chain}/accounts/{owner}/balances", get(accounts::balances))
        .route("/v1/{chain}/accounts/{owner}/brokers", get(accounts::brokers))
        .route("/v1/{chain}/accounts/{owner}/orders", get(orders::orders))
        .route("/v1/{chain}/accounts/{owner}/history", get(account_history::history))
        .route("/v1/{chain}/accounts/{owner}/rebates", get(rebates::rebates))
        .route("/v1/{chain}/accounts/{owner}/pairs", get(pairs::pairs))
        .route("/v1/{chain}/hostings/{clone}", get(hostings::hosting))
        .fallback(not_found)
        .layer(middleware::from_fn(timeout))
        .layer(middleware::from_fn_with_state(Arc::clone(&state), rate))
        .layer(middleware::from_fn_with_state(Arc::clone(&state), access))
        // SYNC.md 9: the last layer runs first, so a request is counted and timed with its refusals
        .layer(middleware::from_fn_with_state(Arc::clone(&state), measured))
        // a snapshot is zstd already (API.md 4.1)
        .layer(
            CompressionLayer::new()
                .br(true)
                .gzip(true)
                .compress_when(DefaultPredicate::new().and(NotForContentType::const_new("application/octet-stream"))),
        )
        .with_state(state)
}

/// Serves `router` on `listener` until `cancel` fires (SYNC.md 7.6).
pub async fn serve(
    listener: tokio::net::TcpListener,
    router: Router,
    cancel: CancellationToken,
) -> std::io::Result<()> {
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async move { cancel.cancelled().await })
    .await
}
