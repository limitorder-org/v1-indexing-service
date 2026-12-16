//! A first start from a snapshot (STATE.md 8.3) on scenario A: the state a writer committed, exported, signed with a
//! local key, served over loopback HTTP as a bucket would be, and imported into an empty database.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use olobook_core::state::DeploymentState;
use olobook_indexer::snapshot::import::{self, ImportError, sources_of};
use olobook_indexer::snapshot::manifest::{FORMAT, HistoryFrom, Manifest};
use olobook_indexer::store::{carries, load};
use p256::ecdsa::signature::hazmat::PrehashSigner;
use p256::ecdsa::{DerSignature, SigningKey};
use p256::pkcs8::{EncodePublicKey, LineEnding};
use sha2::{Digest, Sha256};
use std::sync::Arc;

use crate::api::{ACCEPTANCE, tls};
use crate::round_trip::scenario_a;
use crate::sample_batch::pool_of;
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

/// Serves the files under a root, as a bucket's distribution does.
pub(crate) async fn serve_files(root: std::path::PathBuf) -> String {
    async fn file(
        State(root): State<Arc<std::path::PathBuf>>,
        Path(key): Path<String>,
    ) -> impl IntoResponse {
        match tokio::fs::read(root.join(key)).await {
            Ok(bytes) => (StatusCode::OK, bytes).into_response(),
            Err(_) => StatusCode::NOT_FOUND.into_response(),
        }
    }
    let app = axum::Router::new()
        .route("/{*key}", axum::routing::get(file))
        .with_state(Arc::new(root));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

/// The exported object and its signed manifest under `root`, as STATE.md 8.2 and 8.5 lay them out; the manifest's
/// key.
async fn export(
    root: &std::path::Path,
    state: &DeploymentState,
    snapshot: &[u8],
    key: &SigningKey,
) -> (String, Manifest) {
    let chain = crate::api::acceptance_chain();
    let cursor = state.book().cursor();
    let compressed = zstd::encode_all(snapshot, 19).unwrap();
    let sha: String = Sha256::digest(&compressed)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let book = format!("{:#x}", chain.book.address.0);
    let prefix = format!("31337/{book}/stacks/s1");
    let object = format!(
        "{prefix}/snapshots/{}-{:#x}-0x{sha}.snap.zst",
        cursor.block, cursor.hash
    );
    let mut manifest = Manifest {
        format: FORMAT,
        reducer_version: olobook_core::REDUCER_VERSION,
        chain_id: 31_337,
        book,
        block: cursor.block,
        block_hash: format!("{:#x}", cursor.hash),
        block_time: cursor.time,
        state_hash: format!("{:#066x}", state.hashes().full),
        sources: sources_of(&chain),
        history_from: HistoryFrom {
            block: chain.book.start_block,
            time: 0,
        },
        stack: "s1".to_owned(),
        object: object.clone(),
        size: u64::try_from(compressed.len()).unwrap(),
        sha256: format!("0x{sha}"),
        created_at: "2026-11-26T00:00:00Z".to_owned(),
        signature: None,
    };
    let der: DerSignature = key.sign_prehash(&manifest.digest().unwrap()).unwrap();
    manifest.sign_with(der.as_bytes());
    tokio::fs::create_dir_all(root.join(&prefix).join("snapshots"))
        .await
        .unwrap();
    tokio::fs::write(root.join(&object), &compressed)
        .await
        .unwrap();
    let manifest_key = format!("{prefix}/latest.json");
    tokio::fs::write(root.join(&manifest_key), manifest.to_bytes().unwrap())
        .await
        .unwrap();
    (manifest_key, manifest)
}

/// Spec: STATE 8.3 (steps 1 to 4: the signature, the sources, the object's size and SHA-256, the block's header, the
/// full hash, each refusing; step 5: the state's rows, `take_window_seeds` from every window's takes and `before`,
/// the carries, coverage from `block + 1`, the cursor at the snapshot's block), 8.5, 8.6; SYNC 7.1; SCHEMA 3.10
#[tokio::test]
async fn a_snapshot_imports_into_an_empty_database() {
    let Some(source) = TestDb::new().await else {
        return;
    };
    let Some(target) = TestDb::new().await else {
        return;
    };
    tls();
    let (deployment, state, _) = scenario_a(&source).await;
    let mut conn = source.pool.acquire().await.unwrap();
    let router = crate::api::acceptance_chain().router.map(|r| r.address.0);
    let held = carries::at(
        &mut conn,
        (deployment.dep, state.book().cursor().block),
        router,
    )
    .await
    .unwrap();
    drop(conn);
    let snapshot = state.export_snapshot(&held).unwrap();
    let root = std::env::temp_dir().join(format!("olobook-import-{}", std::process::id()));
    drop(tokio::fs::remove_dir_all(&root).await);
    let key = SigningKey::from_slice(&[5_u8; 32]).unwrap();
    let (manifest_key, manifest) = export(&root, &state, &snapshot, &key).await;
    let base = serve_files(root.clone()).await;
    let mut chain = crate::api::acceptance_chain();
    chain.snapshot_import = format!("{base}/{manifest_key}");
    chain.snapshot_pubkey = Some(
        key.verifying_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    );
    let stream = read_stream(&format!("{ACCEPTANCE}/expected/oracle/a/blocks.jsonl"));
    let rpc = pool_of(&stream);
    let http = reqwest::Client::new();

    refusals(&target, &rpc, &chain, &http).await;
    let started = import::import(&target.pool, &rpc, &chain, &http)
        .await
        .unwrap();
    assert_eq!(started.state.hashes().full, state.hashes().full);
    let mut conn = target.pool.acquire().await.unwrap();
    let loaded = load::state(&mut conn, started.row.dep, chain.core_config())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        loaded.hashes(),
        state.hashes(),
        "the imported rows load back to the snapshot's state"
    );
    check_rows(&target, &manifest, &state).await;
    let mut conn = target.pool.acquire().await.unwrap();
    let carried = carries::at(&mut conn, (started.row.dep, manifest.block), router)
        .await
        .unwrap();
    assert_eq!(carried, held, "the carries come with the snapshot");
    drop(tokio::fs::remove_dir_all(&root).await);
}

/// STATE 8.3 steps 1 to 4 refuse, changing nothing: another key's manifest, a config with other sources.
async fn refusals(
    target: &TestDb,
    rpc: &olobook_indexer::rpc::agree::Pool<crate::support::fake_chain::FakeChain>,
    chain: &olobook_indexer::config::ChainConfig,
    http: &reqwest::Client,
) {
    // refusals change nothing
    let mut wrong_key = chain.clone();
    let other = SigningKey::from_slice(&[6_u8; 32]).unwrap();
    wrong_key.snapshot_pubkey = Some(
        other
            .verifying_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    );
    let refused = import::import(&target.pool, rpc, &wrong_key, http)
        .await
        .unwrap_err();
    assert!(
        matches!(
            refused,
            ImportError::Refused {
                check: "signature",
                ..
            }
        ),
        "{refused}"
    );
    let mut fewer = chain.clone();
    fewer.router = None;
    let refused = import::check(rpc, &fewer, http).await.unwrap_err();
    assert!(
        matches!(
            refused,
            ImportError::Refused {
                check: "sources",
                ..
            }
        ),
        "{refused}"
    );
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM deployments")
        .fetch_one(&target.pool)
        .await
        .unwrap();
    assert_eq!(rows, 0, "a refusal writes nothing");
}

/// STATE 8.3 step 5's rows: coverage from `block + 1`, the cursor at the snapshot's block, finalized there, and a seed
/// for every window take and `before` (SCHEMA 3.10).
async fn check_rows(target: &TestDb, manifest: &Manifest, state: &DeploymentState) {
    let (from_block, from_time): (i64, i64) = sqlx::query_as(
        "SELECT history_from_block, extract(epoch FROM history_from_time)::bigint FROM deployments",
    )
    .fetch_one(&target.pool)
    .await
    .unwrap();
    assert_eq!(
        (
            u64::try_from(from_block).unwrap(),
            u64::try_from(from_time).unwrap()
        ),
        (manifest.block + 1, manifest.block_time)
    );
    let cursor: (i64, i64) =
        sqlx::query_as("SELECT block_number, finalized_number FROM chain_cursor")
            .fetch_one(&target.pool)
            .await
            .unwrap();
    assert_eq!(
        (
            u64::try_from(cursor.0).unwrap(),
            u64::try_from(cursor.1).unwrap()
        ),
        (manifest.block, manifest.block)
    );
    let seeds: i64 = sqlx::query_scalar("SELECT count(*) FROM take_window_seeds")
        .fetch_one(&target.pool)
        .await
        .unwrap();
    let window_takes: usize = state
        .book()
        .windows()
        .map(|(_, w)| w.takes.len() + usize::from(w.before.is_some()))
        .sum();
    assert_eq!(usize::try_from(seeds).unwrap(), window_takes);
}
