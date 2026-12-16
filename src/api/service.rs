//! The service endpoints (API.md 2.1, 2.2): `/v1/info`, every configured chain with its view and providers;
//! `/v1/health`, the chains for monitoring (each live within its lag, or making progress, else lagging; paused ones
//! with their reason); `/v1/live`, the process for the container health check (loaded, and every task reporting).

use alloy_primitives::Address;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};
use std::sync::Arc;

use super::server::json_response;
use super::state::{ApiState, Live, paths};
use crate::config::{ChainConfig, SourceConfig};
use crate::store::cursor::CursorStatus;

/// How recently a backfilling or resyncing chain's cursor must have moved to count as making progress (API.md 2.2).
const PROGRESS_WITHIN_SECS: i64 = 60;

fn address(source: Option<&SourceConfig>) -> Value {
    source.map_or(Value::Null, |s| json!(format!("{:#x}", s.address.0)))
}

fn status_name(status: CursorStatus) -> &'static str {
    match status {
        CursorStatus::Backfill => "backfill",
        CursorStatus::Live => "live",
        CursorStatus::Paused => "paused",
        CursorStatus::Resyncing => "resyncing",
    }
}

/// A chain's cursor row as the service endpoints read it.
struct Standing {
    status: CursorStatus,
    paused_reason: Option<String>,
    block: u64,
    idle_secs: i64,
}

async fn standing(state: &ApiState, chain: &ChainConfig) -> Option<Standing> {
    let book: Address = chain.book.address.0;
    let row = sqlx::query!(
        r#"SELECT c.status, c.paused_reason, c.block_number,
                  extract(epoch FROM now() - c.updated_at)::bigint AS "idle_secs!"
             FROM chain_cursor c JOIN deployments d ON d.dep = c.dep
            WHERE d.chain_id = $1 AND d.book = $2"#,
        i64::try_from(chain.chain_id).ok()?,
        book.as_slice(),
    )
    .fetch_optional(&state.pool)
    .await
    .ok()??;
    Some(Standing {
        status: CursorStatus::from_code(row.status).ok()?,
        paused_reason: row.paused_reason,
        block: u64::try_from(row.block_number).ok()?,
        idle_secs: row.idle_secs,
    })
}

async fn chain_info(state: &ApiState, chain: &ChainConfig, path: &str) -> Value {
    let served = state.registry.get(path);
    let view = served.as_ref().map(|s| s.publisher.view());
    let standing = standing(state, chain).await;
    let providers = served.as_ref().and_then(|s| s.providers.clone());
    let statuses: Vec<Value> = providers
        .as_ref()
        .map(|p| p.statuses())
        .unwrap_or_default()
        .iter()
        .map(|p| json!({ "index": p.index, "healthy": p.healthy, "quarantinedUntil": p.quarantined_until }))
        .collect();
    let progress = match (&view, standing.as_ref().map(|s| s.status)) {
        (_, Some(CursorStatus::Resyncing)) | (None, _) => json!({ "phase": "starting" }),
        (Some(_), _) => Value::Null,
    };
    json!({
        "chainId": chain.chain_id,
        "book": format!("{:#x}", chain.book.address.0),
        "path": path,
        "sources": {
            "router": address(chain.router.as_ref()),
            "brokerFactory": address(chain.broker_factory.as_ref()),
            "flipFactory": address(chain.flip_strategy_factory.as_ref()),
        },
        "startBlock": chain.book.start_block,
        "status": standing.as_ref().map(|s| status_name(s.status)),
        "syncedBlock": view.as_ref().map(|v| v.block),
        "finalizedBlock": view.as_ref().map(|v| v.finalized_block),
        "chainHead": view.as_ref().map(|v| v.chain_head),
        "pausedReason": standing.as_ref().and_then(|s| s.paused_reason.clone()),
        "progress": progress,
        "command": Value::Null,
        "providers": statuses,
        "rpcThreshold": providers.as_ref().map_or(usize::try_from(chain.rpc_threshold).unwrap_or(usize::MAX), |p| p.threshold()),
    })
}

/// `GET /v1/info` (API.md 2.1).
pub async fn info(State(state): State<Arc<ApiState>>) -> Response {
    let mut chains = Vec::with_capacity(state.chains.len());
    for (chain, path) in state.chains.iter().zip(paths(&state.chains)) {
        chains.push(chain_info(&state, chain, &path).await);
    }
    let body = json!({
        "meta": Value::Null,
        "service": {
            "version": state.version,
            "protocolVersion": super::meta::PROTOCOL_VERSION,
            "reducerVersion": olobook_core::REDUCER_VERSION,
            "rebuildEpoch": crate::store::migrate::rebuild_epoch().ok(),
            "snapshotFormat": olobook_core::state::snapshot::FORMAT,
            "role": state.role().name(),
        },
        "chains": chains,
    });
    json_response(StatusCode::OK, &body)
}

/// `GET /v1/health` (API.md 2.2).
pub async fn health(State(state): State<Arc<ApiState>>) -> Response {
    let (mut lagging, mut paused) = (Vec::new(), Vec::new());
    for (chain, path) in state.chains.iter().zip(paths(&state.chains)) {
        let Some(standing) = standing(&state, chain).await else {
            lagging.push(json!(chain.chain_id));
            continue;
        };
        let head = state
            .registry
            .get(&path)
            .map(|s| s.publisher.view().chain_head);
        let behind = head.map_or(0, |head| head.saturating_sub(standing.block)); // a head below the cursor is no lag
        let ok = match standing.status {
            CursorStatus::Live => behind <= u64::from(chain.health_max_lag_blocks),
            CursorStatus::Backfill | CursorStatus::Resyncing => {
                standing.idle_secs < PROGRESS_WITHIN_SECS
            }
            CursorStatus::Paused => {
                paused.push(json!({ "chainId": chain.chain_id, "reason": standing.paused_reason }));
                continue;
            }
        };
        if !ok {
            lagging.push(json!(chain.chain_id));
        }
    }
    if lagging.is_empty() && paused.is_empty() {
        json_response(StatusCode::OK, &json!({ "ok": true }))
    } else {
        let body = json!({ "ok": false, "lagging": lagging, "paused": paused });
        json_response(StatusCode::SERVICE_UNAVAILABLE, &body)
    }
}

/// `GET /v1/live` (API.md 2.2).
pub async fn live(State(state): State<Arc<ApiState>>) -> Response {
    match state.liveness.status(state.clock.unix_now()) {
        Live::Ok(None) => json_response(
            StatusCode::OK,
            &json!({ "ok": true, "role": state.role().name() }),
        ),
        Live::Ok(Some((done, total))) => json_response(
            StatusCode::OK,
            &json!({ "ok": true, "role": state.role().name(), "loading": { "done": done, "total": total } }),
        ),
        Live::Failing(reason) => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "ok": false, "reason": reason }),
        ),
    }
}
