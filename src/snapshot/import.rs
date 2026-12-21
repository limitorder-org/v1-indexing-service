//! A first start from a snapshot (STATE.md 8.3; SYNC.md 7.1 with `snapshot_import` a manifest's URL). The checks of
//! steps 1 to 4 change nothing: the manifest's signature, format, reducer version, chain, book and sources; the
//! object's size and SHA-256; the block's agreed header; the decoded state's full hash. Step 5 is the first start's
//! one transaction under the partitions lock: the `deployments` row with coverage from the block after the snapshot's,
//! the cursor at the snapshot's own block, the state's rows, the take window seeds and the carries. The object is the
//! manifest's `object` key under the manifest URL's prefix before `<chainId>/<book>/` (the bucket's root, or the
//! distribution in front of it).

use alloy_primitives::{B256, U256};
use olobook_core::state::DeploymentState;
use olobook_core::state::snapshot::Carries;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::time::Duration;

use super::manifest::{FORMAT, Manifest, Source};
use crate::config::{ChainConfig, SourceConfig};
use crate::fetch::{RangeError, reads};
use crate::pipeline::first_start::{FIRST_EPOCH, Started, start_blocks};
use crate::rpc::RpcTransport;
use crate::rpc::agree::{AgreeError, Pool};
use crate::store::StoreError;
use crate::store::deployments::{self, Start};
use crate::store::rows::{seeds, state};
use crate::store::{carries, partitions};

/// A download answers within this (CONTRIBUTING.md: a timeout on every network call).
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(300);

/// Why an import did not happen. Nothing was written unless the error is the commit's own.
#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    /// A check of STATE.md 8.3 steps 1 to 4 failed (SYNC.md 7.4 `snapshot_refused`, `check`).
    #[error("snapshot refused ({check}): {message}")]
    Refused {
        /// Which check.
        check: &'static str,
        /// Why.
        message: String,
    },
    /// The manifest or the object could not be downloaded.
    #[error("download: {0}")]
    Download(String),
    /// The providers did not agree, or a read failed.
    #[error(transparent)]
    Agree(#[from] AgreeError),
    /// A one-time read failed.
    #[error(transparent)]
    Range(#[from] RangeError),
    /// The import's transaction failed.
    #[error(transparent)]
    Store(#[from] StoreError),
}

fn refused(check: &'static str, message: impl Into<String>) -> ImportError {
    ImportError::Refused {
        check,
        message: message.into(),
    }
}

/// A checked snapshot (STATE.md 8.3 steps 1 to 4): its manifest, its state and carries.
#[derive(Debug)]
pub struct Checked {
    /// The manifest.
    pub manifest: Manifest,
    /// The decoded state at the manifest's block.
    pub state: DeploymentState,
    /// Its carries.
    pub carries: Carries,
}

/// The sources the config names, as a manifest writes them (STATE.md 8.5 `sources`).
pub fn sources_of(chain: &ChainConfig) -> BTreeMap<String, Source> {
    let source = |s: &SourceConfig| Source {
        address: format!("{:#x}", s.address.0),
        start_block: s.start_block,
    };
    let mut sources = BTreeMap::from([("book".to_owned(), source(&chain.book))]);
    for (name, configured) in [
        ("router", &chain.router),
        ("brokerFactory", &chain.broker_factory),
        ("flipFactory", &chain.flip_strategy_factory),
    ] {
        if let Some(s) = configured {
            sources.insert(name.to_owned(), source(s));
        }
    }
    sources
}

async fn download(http: &reqwest::Client, url: &str) -> Result<Vec<u8>, ImportError> {
    let response = http
        .get(url)
        .timeout(DOWNLOAD_TIMEOUT)
        .send()
        .await
        .map_err(|e| ImportError::Download(e.to_string()))?;
    if !response.status().is_success() {
        return Err(ImportError::Download(format!(
            "{url}: HTTP {}",
            response.status()
        )));
    }
    Ok(response
        .bytes()
        .await
        .map_err(|e| ImportError::Download(e.to_string()))?
        .to_vec())
}

/// The object's URL: its key under the manifest URL's prefix before `<chainId>/<book>/`.
fn object_url(manifest_url: &str, manifest: &Manifest) -> Option<String> {
    let marker = format!("/{}/{}/", manifest.chain_id, manifest.book);
    let base = manifest_url
        .find(&marker)
        .map(|at| manifest_url.get(..at))??;
    Some(format!("{base}/{}", manifest.object))
}

/// STATE.md 8.3 step 1: the manifest's signature, versions, chain, book and sources.
fn check_manifest(chain: &ChainConfig, manifest: &Manifest) -> Result<(), ImportError> {
    let pem = chain.snapshot_pubkey.as_deref().unwrap_or_default();
    manifest
        .verify(pem)
        .map_err(|e| refused("signature", e.to_string()))?;
    if manifest.format != FORMAT {
        return Err(refused("format", format!("format {}", manifest.format)));
    }
    if manifest.reducer_version != olobook_core::REDUCER_VERSION {
        return Err(refused(
            "reducer_version",
            format!("reducer version {}", manifest.reducer_version),
        ));
    }
    if manifest.chain_id != chain.chain_id {
        return Err(refused("chain", format!("chain {}", manifest.chain_id)));
    }
    if manifest.book != format!("{:#x}", chain.book.address.0) {
        return Err(refused("book", format!("book {}", manifest.book)));
    }
    if manifest.sources != sources_of(chain) {
        return Err(refused(
            "sources",
            "the snapshot's sources are not the config's",
        ));
    }
    Ok(())
}

/// STATE.md 8.3 steps 1 to 4, changing nothing.
pub async fn check<T: RpcTransport>(
    rpc: &Pool<T>,
    chain: &ChainConfig,
    http: &reqwest::Client,
) -> Result<Checked, ImportError> {
    let url = chain.snapshot_import.as_str();
    let manifest = Manifest::parse(&download(http, url).await?)
        .map_err(|e| refused("manifest", e.to_string()))?;
    check_manifest(chain, &manifest)?;
    // step 2: the object, its size and SHA-256
    let object = object_url(url, &manifest).ok_or_else(|| {
        refused(
            "object",
            "the manifest URL holds no <chainId>/<book>/ prefix",
        )
    })?;
    let bytes = download(http, &object).await?;
    if u64::try_from(bytes.len()).ok() != Some(manifest.size) {
        return Err(refused("size", format!("{} bytes", bytes.len())));
    }
    let sha: String = Sha256::digest(&bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if format!("0x{sha}") != manifest.sha256 {
        return Err(refused("sha256", format!("0x{sha}")));
    }
    // step 3: the block's agreed header
    let header = reads::header(rpc, manifest.block)
        .await?
        .ok_or_else(|| refused("block_hash", format!("no block {}", manifest.block)))?;
    let hash: B256 = manifest
        .block_hash
        .parse()
        .map_err(|_| refused("block_hash", "no hash"))?;
    if header.hash != hash {
        return Err(refused(
            "block_hash",
            format!("the chain's is {:#x}", header.hash),
        ));
    }
    // step 4: decoded, then its full hash
    let raw = zstd::decode_all(bytes.as_slice()).map_err(|e| refused("decode", e.to_string()))?;
    let (state, carries) = DeploymentState::import_snapshot(chain.core_config(), &raw)
        .map_err(|e| refused("decode", e.to_string()))?;
    let cursor = state.book().cursor();
    if (cursor.block, cursor.hash, cursor.time) != (manifest.block, hash, manifest.block_time) {
        return Err(refused(
            "block",
            "the snapshot's cursor is not the manifest's block",
        ));
    }
    let full: U256 = manifest
        .state_hash
        .parse()
        .map_err(|_| refused("state_hash", "no hash"))?;
    if state.hashes().full != full {
        return Err(refused(
            "state_hash",
            format!("{:#066x}", state.hashes().full),
        ));
    }
    Ok(Checked {
        manifest,
        state,
        carries,
    })
}

/// STATE.md 8.3 step 5: the import's rows in the first start's transaction (`tx`), under the partitions lock.
pub async fn write(
    tx: &mut sqlx::PgConnection,
    (chain, epoch): (&ChainConfig, i64),
    checked: &Checked,
) -> Result<deployments::DeploymentRow, ImportError> {
    let cursor = *checked.state.book().cursor();
    let start = Start {
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        // a block number stays far below u64::MAX
        history_from_block: cursor.block.saturating_add(1),
        history_from_time: cursor.time,
    };
    partitions::lock(&mut *tx).await?;
    let row = deployments::insert(
        &mut *tx,
        &chain.core_config(),
        &start_blocks(chain),
        &start,
        epoch,
    )
    .await?;
    deployments::mark_imported(&mut *tx, row.dep, cursor.block).await?;
    state::write(&mut *tx, row.dep, &checked.state.row_images()).await?;
    let mut takes = Vec::new();
    for (market, window) in checked.state.book().windows() {
        takes.extend(
            window
                .takes
                .iter()
                .chain(window.before.iter())
                .map(|t| (*market, *t)),
        );
    }
    seeds::write(&mut *tx, row.dep, &takes).await?;
    carries::write(&mut *tx, row.dep, &checked.carries).await?;
    Ok(row)
}

/// A first start from the config's `snapshot_import` (SYNC.md 7.1; STATE.md 8.3).
pub async fn import<T: RpcTransport>(
    db: &PgPool,
    rpc: &Pool<T>,
    chain: &ChainConfig,
    http: &reqwest::Client,
) -> Result<Started, ImportError> {
    rpc.check_chain_id(chain.chain_id).await?;
    let checked = check(rpc, chain, http).await?;
    let mut tx = db.begin().await.map_err(StoreError::from)?;
    let row = write(&mut tx, (chain, FIRST_EPOCH), &checked).await?;
    tx.commit().await.map_err(StoreError::from)?;
    let hashes = checked.state.hashes();
    tracing::info!(
        chain = chain.chain_id,
        dep = row.dep,
        generation = row.generation,
        block = checked.manifest.block,
        full_hash = format!("{:#066x}", hashes.full),
        "deployment imported"
    );
    crate::fault!("after_import");
    Ok(Started {
        row,
        state: checked.state,
    })
}
