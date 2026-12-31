//! The service endpoints (API.md 2.1, 2.2): `/v1/info`, every configured chain with its view and providers, its
//! progress and running command as the database holds them (SYNC.md 7.4);
//! `/v1/health`, the chains for monitoring (each live within its lag, or making progress, else lagging; paused ones
//! with their reason); `/v1/live`, the process for the container health check (loaded, and every task reporting).

use alloy_primitives::Address;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::state::Sources;
use serde::Serialize;
use serde_json::{Value, json};
use std::sync::Arc;

use super::meta::status_name;
use super::server::json_response;
use super::state::{ApiState, Live, paths};
use crate::commands::names;
use crate::config::ChainConfig;
use crate::store::cursor::CursorStatus;
use crate::view::{MessageSources, PublishedView};

/// How recently a backfilling or resyncing chain's cursor must have moved to count as making progress (API.md 2.2).
const PROGRESS_WITHIN_SECS: i64 = 60;

/// `sources` (API.md 2.1): the current router, BrokerFactory and FlipStrategyFactory (CONFIG.md 5), and the lists.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InfoSources {
    router: Option<Address>,
    broker_factory: Option<Address>,
    flip_factory: Option<Address>,
    #[serde(flatten)]
    lists: MessageSources,
}

impl From<&Sources> for InfoSources {
    fn from(sources: &Sources) -> Self {
        Self {
            router: sources.current_router(),
            broker_factory: sources.current_broker_factory(),
            flip_factory: sources.current_flip_factory(),
            lists: sources.into(),
        }
    }
}

/// A chain's cursor row as the service endpoints read it.
struct Standing {
    status: CursorStatus,
    paused_reason: Option<String>,
    block: u64,
    /// `live_since_block` is set: live once in its current life (SYNC.md 5.1).
    live: bool,
    idle_secs: i64,
    /// The book's deployment block the deployment was started from (SCHEMA.md 2.1).
    book_start: u64,
}

async fn standing(state: &ApiState, chain: &ChainConfig) -> Option<Standing> {
    let book: Address = chain.book.address.0;
    let row = sqlx::query!(
        r#"SELECT c.status, c.paused_reason, c.block_number, c.live_since_block, d.book_start_block,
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
        live: row.live_since_block.is_some(),
        idle_secs: row.idle_secs,
        book_start: u64::try_from(row.book_start_block).ok()?,
    })
}

/// A command the deployment runs (SYNC.md 7.4): its row's id, name, claim time and `progress`.
struct Running {
    id: i64,
    command: String,
    started_at: Option<i64>,
    progress: Option<Value>,
}

/// The instance's running command of the deployment, else its running `drop-history-month`, which acts on every
/// deployment (API.md 2.1); none when it runs none or the row does not read.
async fn running(state: &ApiState, chain: &ChainConfig) -> Option<Running> {
    let book: Address = chain.book.address.0;
    let row = sqlx::query!(
        r#"SELECT id, command, extract(epoch FROM started_at)::bigint AS started_at, progress FROM commands
            WHERE instance = $1 AND status = 1 AND ((chain_id = $2 AND book = $3) OR command = $4)
            ORDER BY chain_id IS NULL, id LIMIT 1"#,
        state.instance,
        i64::try_from(chain.chain_id).ok()?,
        book.as_slice(),
        names::DROP_MONTH,
    )
    .fetch_optional(&state.pool)
    .await
    .ok()??;
    Some(Running {
        id: row.id,
        command: row.command,
        started_at: row.started_at,
        progress: row.progress,
    })
}

/// `progress` (API.md 2.1) from the cursor and the running command, as the database holds them (SYNC.md 7.4): null
/// while the deployment answers reads; `starting` before its first start commits, while a resync stops it or starts it
/// again, and while this process does not hold it; `deleting` while a resync deletes its rows; `replaying` until it has
/// been live in its current life, toward the head this process last saw (`view`).
fn progress(
    standing: Option<&Standing>,
    command: Option<&Running>,
    view: Option<&PublishedView>,
) -> Value {
    let starting = json!({ "phase": "starting" });
    let resync = command
        .filter(|command| command.command == names::RESYNC)
        .and_then(|command| command.progress.as_ref());
    let step = resync
        .and_then(|progress| progress.get("step"))
        .and_then(Value::as_str);
    match standing {
        None => starting,
        Some(standing) if standing.status == CursorStatus::Resyncing => match step {
            Some("deleting") => json!({
                "phase": "deleting",
                "rowsLeft": resync.and_then(|progress| progress.get("rowsLeft")),
            }),
            _ => starting,
        },
        Some(_) if matches!(step, Some("stopping" | "starting")) => starting,
        Some(standing) if !standing.live => json!({
            "phase": "replaying",
            "syncedBlock": standing.block,
            "targetBlock": view.map(|view| view.chain_head),
        }),
        Some(_) if view.is_none() => starting,
        Some(_) => Value::Null,
    }
}

async fn chain_info(state: &ApiState, chain: &ChainConfig, path: &str) -> Value {
    let served = state.registry.get(path);
    let view = served.as_ref().map(|s| s.publisher.view());
    let standing = standing(state, chain).await;
    let command = running(state, chain).await;
    let providers = served.as_ref().and_then(|s| s.providers.clone());
    let statuses: Vec<Value> = providers
        .as_ref()
        .map(|p| p.statuses())
        .unwrap_or_default()
        .iter()
        .map(|p| json!({ "index": p.index, "healthy": p.healthy, "quarantinedUntil": p.quarantined_until }))
        .collect();
    let progress = progress(standing.as_ref(), command.as_ref(), view.as_deref());
    // the state's blocks and its lists (SYNC.md 7.9), read together; null while the process holds none
    let held = served.as_ref().map(|s| {
        s.publisher.with_served(|served| {
            let book = served.state().book();
            (*book.cursor(), InfoSources::from(book.sources()))
        })
    });
    let (cursor, sources) = held.unzip();
    let command = command.map(|command| {
        json!({ "id": command.id, "command": command.command, "status": "running", "startedAt": command.started_at })
    });
    json!({
        "chainId": chain.chain_id,
        "book": format!("{:#x}", chain.book.address.0),
        "path": path,
        "sources": sources,
        "startBlock": standing.as_ref().map_or(chain.book.start_block, |s| s.book_start),
        "status": standing.as_ref().map(|s| status_name(s.status)),
        "syncedBlock": cursor.map(|c| c.block),
        "finalizedBlock": cursor.map(|c| c.finalized_block),
        "chainHead": view.as_ref().map(|v| v.chain_head),
        "pausedReason": standing.as_ref().and_then(|s| s.paused_reason.clone()),
        "progress": progress,
        "command": command,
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

#[cfg(test)]
mod tests {
    use super::*;
    use olobook_core::state::FlipFactory;

    /// Spec: API 2.1 (`sources`: the lists in their order, and the current ones, each null when there is none); CONFIG 5
    /// (the current ones: the last router, the last BrokerFactory, the last FlipStrategyFactory that serves it)
    #[test]
    fn info_shows_the_lists_and_the_current_ones() {
        let at = Address::repeat_byte;
        let serving = |address, broker_factory| FlipFactory {
            address: at(address),
            broker_factory: at(broker_factory),
        };
        let sources = Sources {
            routers: vec![at(0x22), at(0x55)],
            broker_factories: vec![at(0x33), at(0x66)],
            flip_factories: vec![serving(0x77, 0x66), serving(0x44, 0x33)],
        };
        let shown = serde_json::to_value(InfoSources::from(&sources)).unwrap();
        let hex = |byte: &str| format!("0x{}", byte.repeat(20));
        let expected = json!({
            "router": hex("55"), "brokerFactory": hex("66"), "flipFactory": hex("77"),
            "routers": [hex("22"), hex("55")],
            "brokerFactories": [hex("33"), hex("66")],
            "flipFactories": [
                { "address": hex("77"), "brokerFactory": hex("66") },
                { "address": hex("44"), "brokerFactory": hex("33") },
            ],
        });
        assert_eq!(shown, expected);
        let none = serde_json::to_value(InfoSources::from(&Sources::default())).unwrap();
        let empty = json!({
            "router": null, "brokerFactory": null, "flipFactory": null,
            "routers": [], "brokerFactories": [], "flipFactories": [],
        });
        assert_eq!(none, empty);
    }
}
