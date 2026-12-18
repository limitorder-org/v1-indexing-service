//! `GET /v1/{chain}/snapshot` (API.md 4.1): the snapshot file of STATE.md 8.4 at the published view's block, its
//! carries read at that block (8.6) in the transaction that found the database at the view (1.3), zstd level 3, with
//! the headers that name it. Encoded on the first request for a block, from a copy of the served state taken at exactly
//! the view, and cached with that copy's hashes until the next block is published; a block published before the copy
//! starts the read again (API.md 1.3). The transaction ends before the encoding and the compression.

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use olobook_core::state::StateHashes;
use sqlx::{Postgres, Transaction};
use std::sync::{Arc, PoisonError};

use super::error::ApiError;
use super::meta::{Attempts, Meta, Needs, at_one_view, consistent};
use super::params::Params;
use super::state::{ApiState, CachedSnapshot, Served};
use super::stream::served;
use crate::store::{carries, undo};

/// API.md 4.1: the snapshot takes none (but `minBlock`).
pub const PARAMS: &[&str] = &[];

/// The cached file of the view `meta` names, or a new one, its carries read in `tx`, the transaction that found the
/// database at that view, with the hashes of the state it holds; [`ApiError::moved`] when a block was published since
/// the view.
async fn file(
    served: &Served,
    (meta, mut tx): (&Meta, Transaction<'static, Postgres>),
) -> Result<(Arc<Vec<u8>>, StateHashes), ApiError> {
    let key = (meta.generation, meta.synced_block, meta.synced_hash);
    let cached = (served
        .snapshot
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref())
    .filter(|cached| cached.key == key)
    .map(|cached| (Arc::clone(&cached.bytes), cached.hashes));
    if let Some(file) = cached {
        return Ok(file);
    }
    let router = served.chain.router.as_ref().map(|s| s.address.0);
    let carries = carries::at(&mut tx, (served.target.dep, meta.synced_block), router)
        .await
        .map_err(internal)?;
    drop(tx);
    // the served state at exactly the view: a block published since makes the request read again
    let copy = served.publisher.with_served(|s| {
        s.is_at((meta.synced_block, meta.synced_hash))
            .then(|| s.state().clone())
    });
    let copy = copy.ok_or_else(ApiError::moved)?;
    // API.md 4.1: the headers' hashes are the file's state's, not the served state's, which moves on
    let hashes = copy.hashes();
    let bytes = tokio::task::spawn_blocking(move || {
        let raw = copy.export_snapshot(&carries).map_err(|e| e.to_string())?;
        zstd::bulk::compress(&raw, undo::LEVEL).map_err(|e| e.to_string())
    })
    .await
    .map_err(internal)?
    .map_err(ApiError::internal)?;
    let bytes = Arc::new(bytes);
    *served
        .snapshot
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(CachedSnapshot {
        key,
        bytes: Arc::clone(&bytes),
        hashes,
    });
    Ok((bytes, hashes))
}

/// One attempt at the snapshot (API.md 4.1): the view's meta, and its file with the hashes of the state it holds (1.3).
async fn snapshot_at(
    (state, served): (&ApiState, &Served),
    min_block: Option<u64>,
    attempts: Attempts,
) -> Result<(Meta, (Arc<Vec<u8>>, StateHashes)), ApiError> {
    let view = || served.publisher.view();
    let (meta, tx) = consistent(
        &state.pool,
        served.target,
        view,
        Needs::Live,
        min_block,
        &attempts,
    )
    .await?;
    let file = file(served, (&meta, tx)).await?;
    Ok((meta, file))
}

fn internal(error: impl std::fmt::Display) -> ApiError {
    ApiError::internal(error.to_string())
}

fn header_value(text: String) -> Result<HeaderValue, ApiError> {
    HeaderValue::from_str(&text).map_err(internal)
}

/// `GET /v1/{chain}/snapshot` (API.md 4.1).
pub async fn snapshot(
    State(state): State<Arc<ApiState>>,
    Path(chain): Path<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let params = Params::new(pairs, PARAMS)?;
    let min_block = params.min_block()?;
    let (meta, (bytes, hashes)) =
        at_one_view(|attempts| snapshot_at((&state, &served), min_block, attempts)).await?;
    let word = |value: alloy_primitives::U256| {
        format!(
            "{:#x}",
            alloy_primitives::B256::from(value.to_be_bytes::<32>())
        )
    };
    let headers = [
        ("x-olobook-generation", meta.generation.to_string()),
        ("x-olobook-block", meta.synced_block.to_string()),
        ("x-olobook-block-hash", format!("{:#x}", meta.synced_hash)),
        ("x-olobook-book-hash", word(hashes.book)),
        ("x-olobook-full-hash", word(hashes.full)),
        (
            "x-olobook-format",
            olobook_core::state::snapshot::FORMAT.to_string(),
        ),
        (
            "x-olobook-reducer",
            olobook_core::REDUCER_VERSION.to_string(),
        ),
    ];
    let mut response = Response::new(Body::from(bytes.as_ref().clone()));
    *response.status_mut() = StatusCode::OK;
    let map = response.headers_mut();
    map.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    let etag = format!(
        r#""{}-{}-{:#x}""#,
        meta.generation, meta.synced_block, meta.synced_hash
    );
    map.insert(header::ETAG, header_value(etag)?);
    for (name, value) in headers {
        map.insert(HeaderName::from_static(name), header_value(value)?);
    }
    Ok(response)
}
