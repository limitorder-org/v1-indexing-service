//! The snapshot export (STATE.md 8.2): building and publishing a clone of the state taken back to a finalized block
//! `X`, in the background. Step 1 reads the carries at `X` in one `REPEATABLE READ` transaction that also checks the
//! deployment's generation and that it is not `resyncing`; step 2 encodes and compresses the snapshot (zstd 19); step 3
//! uploads the immutable object (`If-None-Match: *`, a precondition failure being success) and reads it back; step 4
//! writes the stack's manifest monotonically by compare-and-write, after checking the generation again and clearing
//! the object's tag; then the published pointer, which a stack writes only while it names that stack's manifest, or,
//! with `publish` set, while there is none: another stack's pointer moves only by `publish-stack` (SYNC.md 7.7 step 4).
//! A write that stops naming an object tags it for expiry when neither the manifest nor the pointer names it; after a
//! success the sweep tags the stack's unnamed objects older than 24 hours, and nothing when the pointer does not read.
//! Which day an export is for, and whether it is done, is `Daily`'s (by block times only).

use olobook_core::state::DeploymentState;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::sync::{Mutex, PoisonError};

use super::import::sources_of;
use super::manifest::{FORMAT, HistoryFrom, Manifest, ManifestError};
use super::objects::{ObjectError, Objects, unix_now};
use super::signer::{SignError, Signer};
use crate::config::{ChainConfig, ExportConfig};
use crate::store::{StoreError, carries};

/// STATE.md 8.2 step 2: zstd level 19.
const ZSTD_LEVEL: i32 = 19;
/// STATE.md 8.2, "Sweep": an unnamed object is tagged once older than this.
const SWEEP_AGE_SECS: u64 = 86_400;
/// A day, seconds.
const DAY_SECS: u64 = 86_400;

/// Why an export failed; the previous manifest stays, naming a complete object.
#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    /// The object store failed.
    #[error(transparent)]
    Objects(#[from] ObjectError),
    /// The signer failed.
    #[error(transparent)]
    Sign(#[from] SignError),
    /// A manifest could not be made or read.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// The database failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The deployment's generation changed, or it became `resyncing` (SYNC.md 7.4 `generation_changed`).
    #[error("generation_changed: the deployment was resynced, or is resyncing")]
    GenerationChanged,
    /// The snapshot could not be encoded or compressed, or the object read back differs.
    #[error("export: {0}")]
    Build(String),
}

/// A clone at its target (STATE.md 8.2, "The target"): the state at `X`, and the generation it belongs to.
#[derive(Debug)]
pub struct Clone {
    /// The state at `X`, its cursor `X`'s, finalized at `X`.
    pub state: DeploymentState,
    /// The deployment's generation when it was taken.
    pub generation: i64,
}

/// What an export named (SYNC.md 7.4, `export-snapshot`'s result).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exported {
    /// `X`.
    pub block: u64,
    /// Its hash.
    pub block_hash: String,
    /// The object.
    pub object: String,
    /// Its SHA-256.
    pub sha256: String,
}

/// What the export of a deployment holds: where it writes, how it signs, and its deployment.
#[derive(Debug)]
pub struct Exporter {
    /// The store.
    pub objects: Objects,
    /// The signer.
    pub signer: Signer,
    /// `[snapshots.export]`.
    pub config: ExportConfig,
    /// The deployment's config.
    pub chain: ChainConfig,
    /// Its `dep`.
    pub dep: i16,
    /// The database.
    pub pool: PgPool,
    /// The day's progress (STATE.md 8.2, "done").
    pub daily: Mutex<Daily>,
}

/// Day `D`'s progress: the stack manifest's block time, whether the pointer owes that manifest anything, the attempts
/// per day.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Daily {
    /// The time of the block the stack's manifest names; none before any.
    pub manifest_time: Option<u64>,
    /// The block the stack's manifest names.
    pub manifest_block: Option<u64>,
    /// Whether the published pointer owes the stack's manifest nothing (STATE.md 8.2, "Publishing"): it names that
    /// manifest or a later one of the stack, or it is another stack's, or there is none and `publish` is not set.
    pub pointer_settled: bool,
    /// Attempts per day number.
    pub attempts: std::collections::BTreeMap<u64, u32>,
}

/// What a commit owes the day (STATE.md 8.2): nothing, a new export, or the pointer alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Due {
    /// Day D's export is done, or its attempts ran out.
    Nothing,
    /// A new target: the finalized block.
    Export {
        /// The day number.
        day: u64,
    },
    /// The manifest is written; the pointer is not yet it.
    Pointer {
        /// The day number.
        day: u64,
    },
}

impl Daily {
    /// What a commit whose finalized block has time `finalized_time` owes, with the export time `at` (seconds after
    /// midnight UTC).
    pub fn due(&self, finalized_time: u64, at: u64, max_attempts: u32) -> Due {
        let Some(day) = finalized_time.checked_sub(at).map(|t| t / DAY_SECS) else {
            return Due::Nothing;
        };
        // day × 86,400 + at is at most finalized_time
        let export_time = day.saturating_mul(DAY_SECS).saturating_add(at);
        if self.attempts.get(&day).is_some_and(|n| *n >= max_attempts) {
            return Due::Nothing;
        }
        match self.manifest_time {
            Some(time) if time >= export_time => {
                if self.pointer_settled {
                    Due::Nothing
                } else {
                    Due::Pointer { day }
                }
            }
            _ => Due::Export { day },
        }
    }

    /// Counts an attempt for `day`; whether it was the last allowed.
    pub fn attempted(&mut self, day: u64, max_attempts: u32) -> bool {
        let n = self.attempts.entry(day).or_insert(0);
        // at most max_attempts a day
        *n = n.saturating_add(1);
        *n >= max_attempts
    }
}

fn sha_hex(bytes: &[u8]) -> String {
    let digest: String = Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("0x{digest}")
}

/// RFC 3339 in UTC of the wall clock (`createdAt`; never part of the state).
fn created_at() -> String {
    let now = time::OffsetDateTime::from_unix_timestamp(i64::try_from(unix_now()).unwrap_or(0))
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    )
}

/// The deployment's prefix in the bucket: `<chainId>/<book>` (STATE.md 8.2).
fn prefix(chain: &ChainConfig) -> String {
    format!("{}/{:#x}", chain.chain_id, chain.book.address.0)
}

/// The stack's own prefix of the deployment.
fn stack_prefix(chain: &ChainConfig, stack: &str) -> String {
    format!("{}/stacks/{stack}", prefix(chain))
}

/// The stack's manifest of the deployment.
fn manifest_key(chain: &ChainConfig, stack: &str) -> String {
    format!("{}/latest.json", stack_prefix(chain, stack))
}

/// The deployment's published pointer.
fn pointer_key(chain: &ChainConfig) -> String {
    format!("{}/latest.json", prefix(chain))
}

/// The manifest at `key` and its ETag; none when there is none.
async fn read_manifest(
    objects: &Objects,
    key: &str,
) -> Result<Option<(Manifest, String)>, ExportError> {
    match objects.get(key).await? {
        Some((bytes, etag)) => Ok(Some((Manifest::parse(&bytes)?, etag))),
        None => Ok(None),
    }
}

/// Whether `manifest` replaces the published pointer `current` (STATE.md 8.2, "Publishing"): the stack whose manifest
/// the pointer names moves it to a later block of its own; with none there, a stack with `publish` set creates it;
/// another stack's pointer is replaced only by a handover (`take_over`, SYNC.md 7.7 step 4), whatever its block.
fn replaces(
    current: Option<&Manifest>,
    manifest: &Manifest,
    (publish, take_over): (bool, bool),
) -> bool {
    match current {
        None => publish || take_over,
        Some(pointer) if pointer.stack == manifest.stack => pointer.block < manifest.block,
        Some(_) => take_over,
    }
}

/// What a write of the published pointer did.
enum Pointed {
    /// It replaced this pointer (none: there was none).
    Replaced(Option<Manifest>),
    /// It wrote nothing: the pointer is this one (none: there is none).
    Kept(Option<Manifest>),
}

/// Writes `manifest` to the published pointer of `chain` by compare-and-write (`If-Match` the ETag just read, or
/// `If-None-Match: *` when there is none) while [`replaces`] lets it, the expiry tag of the object it names cleared
/// first; a precondition failure reads the pointer again.
async fn point(
    objects: &Objects,
    chain: &ChainConfig,
    manifest: &Manifest,
    rule: (bool, bool),
) -> Result<Pointed, ExportError> {
    let (key, bytes) = (pointer_key(chain), manifest.to_bytes()?);
    loop {
        let current = read_manifest(objects, &key).await?;
        if !replaces(current.as_ref().map(|(pointer, _)| pointer), manifest, rule) {
            return Ok(Pointed::Kept(current.map(|(pointer, _)| pointer)));
        }
        objects.clear_tag(&manifest.object).await?;
        let etag = current.as_ref().map(|(_, etag)| etag.as_str());
        if objects.put_if(&key, bytes.clone(), etag).await? {
            return Ok(Pointed::Replaced(current.map(|(pointer, _)| pointer)));
        }
    }
}

/// What `publish-stack` did for one deployment (SYNC.md 7.7 step 4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Handed {
    /// The pointer now names the stack's manifest of block `block`, in place of the pointer of stack `from` (none:
    /// there was none).
    Published {
        /// The manifest's block.
        block: u64,
        /// The object it names.
        object: String,
        /// The stack whose pointer it replaced.
        from: Option<String>,
    },
    /// The pointer named the stack's manifest of block `block`, or of a later one, already: nothing written.
    Already {
        /// The pointer's block.
        block: u64,
    },
    /// The stack has no manifest of the deployment: the pointer is left as it is.
    NoManifest,
}

/// `publish-stack` for one deployment (SYNC.md 7.7 step 4): the stack's signed manifest written to the published
/// pointer by compare-and-write, whichever stack's it names. Done again while the stack's manifest moved meanwhile: an
/// export of the stack that wrote its manifest while the pointer was still another stack's left the pointer to it.
pub async fn publish_stack(
    objects: &Objects,
    config: &ExportConfig,
    chain: &ChainConfig,
) -> Result<Handed, ExportError> {
    let key = manifest_key(chain, &config.stack);
    loop {
        let Some((manifest, _)) = read_manifest(objects, &key).await? else {
            return Ok(Handed::NoManifest);
        };
        let pointed = point(objects, chain, &manifest, (config.publish, true)).await?;
        let latest = read_manifest(objects, &key).await?;
        if latest.is_some_and(|(latest, _)| latest.block > manifest.block) {
            continue;
        }
        return Ok(match pointed {
            Pointed::Replaced(from) => Handed::Published {
                block: manifest.block,
                object: manifest.object,
                from: from.map(|pointer| pointer.stack),
            },
            Pointed::Kept(pointer) => Handed::Already {
                block: pointer.map_or(manifest.block, |pointer| pointer.block),
            },
        });
    }
}

impl Exporter {
    fn stack_prefix(&self) -> String {
        stack_prefix(&self.chain, &self.config.stack)
    }

    fn manifest_key(&self) -> String {
        manifest_key(&self.chain, &self.config.stack)
    }

    fn pointer_key(&self) -> String {
        pointer_key(&self.chain)
    }

    async fn read_manifest(&self, key: &str) -> Result<Option<(Manifest, String)>, ExportError> {
        read_manifest(&self.objects, key).await
    }

    /// Reads the stack's manifest and the pointer (STATE.md 8.2: at the writer's start).
    pub async fn refresh(&self) -> Result<(), ExportError> {
        let manifest = self.read_manifest(&self.manifest_key()).await?;
        let pointer = self.read_manifest(&self.pointer_key()).await?;
        let mut daily = self.daily.lock().unwrap_or_else(PoisonError::into_inner);
        daily.manifest_time = manifest.as_ref().map(|(m, _)| m.block_time);
        daily.manifest_block = manifest.as_ref().map(|(m, _)| m.block);
        let pointer = pointer.as_ref().map(|(p, _)| p);
        daily.pointer_settled =
            manifest.is_some_and(|(m, _)| !replaces(pointer, &m, (self.config.publish, false)));
        Ok(())
    }

    /// Step 1: the carries at `X`, the deployment's row, and the checks of the generation and of `resyncing`.
    async fn carries(
        &self,
        clone: &Clone,
    ) -> Result<(olobook_core::state::snapshot::Carries, Current), ExportError> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(StoreError::from)?;
        let current = current(&mut tx, self.dep).await?;
        if current.generation != clone.generation {
            return Err(ExportError::GenerationChanged);
        }
        let x = clone.state.book().cursor().block;
        let held = carries::at(&mut tx, (self.dep, x)).await?;
        Ok((held, current))
    }

    /// Steps 2 and 3: the object, uploaded once and read back; its key, size and SHA-256.
    async fn upload(
        &self,
        clone: &Clone,
        held: &olobook_core::state::snapshot::Carries,
    ) -> Result<(String, u64, String), ExportError> {
        let raw = clone
            .state
            .export_snapshot(held)
            .map_err(|e| ExportError::Build(e.to_string()))?;
        let compressed =
            tokio::task::spawn_blocking(move || zstd::encode_all(raw.as_slice(), ZSTD_LEVEL))
                .await
                .map_err(|e| ExportError::Build(e.to_string()))?
                .map_err(|e| ExportError::Build(e.to_string()))?;
        let sha = sha_hex(&compressed);
        let cursor = clone.state.book().cursor();
        let key = format!(
            "{}/snapshots/{}-{:#x}-{sha}.snap.zst",
            self.stack_prefix(),
            cursor.block,
            cursor.hash
        );
        let size =
            u64::try_from(compressed.len()).map_err(|e| ExportError::Build(e.to_string()))?;
        // an object of that name has the same content: its name holds the hash
        self.objects.put_new(&key, compressed).await?;
        let (back, _) = self.objects.get(&key).await?.ok_or_else(|| {
            ExportError::Build("the object is not there after its upload".to_owned())
        })?;
        if u64::try_from(back.len()).ok() != Some(size) || sha_hex(&back) != sha {
            return Err(ExportError::Build(
                "the object read back differs".to_owned(),
            ));
        }
        Ok((key, size, sha))
    }

    /// Builds and publishes `clone` (STATE.md 8.2 steps 1 to 4, then the pointer and the sweep).
    pub async fn run(&self, clone: Clone) -> Result<Exported, ExportError> {
        let built = self.build(&clone).await?;
        self.name(built, clone.generation).await
    }

    /// Steps 1 to 3 and the signed manifest that names the object.
    pub async fn build(&self, clone: &Clone) -> Result<Manifest, ExportError> {
        let (held, current) = self.carries(clone).await?;
        let (object, size, sha256) = self.upload(clone, &held).await?;
        crate::fault!("export_after_upload");
        let cursor = *clone.state.book().cursor();
        let mut manifest = Manifest {
            format: FORMAT,
            reducer_version: olobook_core::REDUCER_VERSION,
            chain_id: self.chain.chain_id,
            book: format!("{:#x}", self.chain.book.address.0),
            block: cursor.block,
            block_hash: format!("{:#x}", cursor.hash),
            block_time: cursor.time,
            state_hash: format!("{:#066x}", clone.state.hashes().full),
            sources: sources_of(self.chain.book.address.0, current.book_start),
            history_from: current.history_from,
            stack: self.config.stack.clone(),
            object,
            size,
            sha256,
            created_at: created_at(),
            signature: None,
        };
        let der = self.signer.sign(&manifest.digest()?).await?;
        manifest.sign_with(&der);
        Ok(manifest)
    }

    /// Step 4, then the pointer and the sweep: what the manifest names after.
    pub async fn name(&self, manifest: Manifest, generation: i64) -> Result<Exported, ExportError> {
        let named = self.write_manifest(&manifest, generation).await?;
        self.write_pointer(&named).await?;
        self.sweep(&named).await;
        Ok(Exported {
            block: named.block,
            block_hash: named.block_hash.clone(),
            object: named.object.clone(),
            sha256: named.sha256.clone(),
        })
    }

    /// Step 4: the stack's manifest, written only to a higher block; the manifest it names after (this one, or a
    /// higher one already there).
    async fn write_manifest(
        &self,
        manifest: &Manifest,
        generation: i64,
    ) -> Result<Manifest, ExportError> {
        let key = self.manifest_key();
        let bytes = manifest.to_bytes()?;
        loop {
            let current = self.read_manifest(&key).await?;
            if let Some((named, _)) = current.as_ref().filter(|(m, _)| m.block >= manifest.block) {
                self.known(named, None);
                return Ok(named.clone());
            }
            let mut conn = self.pool.acquire().await.map_err(StoreError::from)?;
            if current_generation(&mut conn, self.dep).await? != Some(generation) {
                return Err(ExportError::GenerationChanged);
            }
            drop(conn);
            self.objects.clear_tag(&manifest.object).await?;
            let etag = current.as_ref().map(|(_, etag)| etag.as_str());
            if self.objects.put_if(&key, bytes.clone(), etag).await? {
                self.known(manifest, None);
                if let Some((replaced, _)) = current {
                    self.retire(&replaced.object, &self.pointer_key()).await;
                }
                return Ok(manifest.clone());
            }
        }
    }

    /// The published pointer (STATE.md 8.2, "Publishing"): the stack's manifest, written while the pointer names one of
    /// the stack's own at a lower block, or, with `publish`, while there is none; another stack's is left as it is.
    pub async fn write_pointer(&self, manifest: &Manifest) -> Result<(), ExportError> {
        let pointed = point(
            &self.objects,
            &self.chain,
            manifest,
            (self.config.publish, false),
        )
        .await?;
        self.known(manifest, Some(true));
        if let Pointed::Replaced(Some(replaced)) = pointed
            && replaced.stack == self.config.stack
        {
            self.retire(&replaced.object, &self.manifest_key()).await;
        }
        Ok(())
    }

    /// The pointer alone, for a day whose manifest is written (STATE.md 8.2, "Publishing").
    pub async fn pointer_only(&self) -> Result<(), ExportError> {
        let (manifest, _) = self
            .read_manifest(&self.manifest_key())
            .await?
            .ok_or_else(|| ExportError::Build("no stack manifest to publish".to_owned()))?;
        self.write_pointer(&manifest).await
    }

    fn known(&self, manifest: &Manifest, pointer: Option<bool>) {
        let mut daily = self.daily.lock().unwrap_or_else(PoisonError::into_inner);
        if daily.manifest_block.is_none_or(|b| manifest.block >= b) {
            daily.manifest_block = Some(manifest.block);
            daily.manifest_time = Some(manifest.block_time);
            daily.pointer_settled = pointer.unwrap_or(false);
        }
        if let Some(settled) = pointer {
            daily.pointer_settled = settled;
        }
    }

    /// Tags `object` for expiry when the other of the manifest and the pointer (`other`) does not name it either; a
    /// failure leaves it untagged, for the sweep.
    async fn retire(&self, object: &str, other: &str) {
        if !object.starts_with(&format!("{}/", self.stack_prefix())) {
            return;
        }
        let named = match self.read_manifest(other).await {
            Ok(m) => m.is_some_and(|(m, _)| m.object == object),
            Err(error) => {
                tracing::warn!(%error, object, "retention: the other manifest did not read");
                return;
            }
        };
        if !named && let Err(error) = self.objects.tag_superseded(object).await {
            tracing::warn!(%error, object, "retention: tagging failed");
        }
    }

    /// Tags every untagged object of the stack that neither the manifest nor the pointer names and that is older
    /// than 24 hours (STATE.md 8.2, "Sweep"); none when the pointer does not read, as `retire` tags nothing then.
    async fn sweep(&self, manifest: &Manifest) {
        let pointer = match self.read_manifest(&self.pointer_key()).await {
            Ok(pointer) => pointer,
            Err(error) => {
                tracing::warn!(%error, "retention: the pointer did not read: the sweep tags nothing");
                return;
            }
        };
        let listed = match self
            .objects
            .list(&format!("{}/snapshots/", self.stack_prefix()))
            .await
        {
            Ok(listed) => listed,
            Err(error) => {
                tracing::warn!(%error, "retention: the sweep's listing failed");
                return;
            }
        };
        // an object uploaded in the future reads as just uploaded
        let old = unix_now().saturating_sub(SWEEP_AGE_SECS);
        for object in listed {
            let named = object.key == manifest.object
                || pointer
                    .as_ref()
                    .is_some_and(|(p, _)| p.object == object.key);
            if !named
                && !object.tagged
                && object.uploaded <= old
                && let Err(error) = self.objects.tag_superseded(&object.key).await
            {
                tracing::warn!(%error, key = object.key, "retention: the sweep's tagging failed");
            }
        }
    }
}

/// A deployment's exporter and its one-at-a-time lock (STATE.md 8.2: a deployment runs one export at a time, the
/// daily one or a command's).
#[derive(Debug)]
pub struct Exporting {
    /// The exporter.
    pub exporter: Exporter,
    /// Held while an export runs.
    pub busy: std::sync::Arc<tokio::sync::Mutex<()>>,
    /// `snapshots.export.at`, seconds after midnight UTC.
    pub at: u64,
}

impl Exporting {
    /// The daily export after a commit (STATE.md 8.2, "The target"): when the finalized block's time (`finalized_time`)
    /// makes day D due and no export runs, the clone (`take`) at the finalized block is built and published in the
    /// background, or the pointer alone; a failure counts as the day's attempt, and the last raises the alert.
    pub fn after_commit(
        self: &std::sync::Arc<Self>,
        finalized_time: u64,
        take: impl FnOnce() -> Option<DeploymentState>,
        (generation, cancel): (i64, &tokio_util::sync::CancellationToken),
    ) {
        let config = &self.exporter.config;
        let due = self
            .exporter
            .daily
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .due(finalized_time, self.at, config.max_attempts);
        let day = match due {
            Due::Nothing => return,
            Due::Export { day } | Due::Pointer { day } => day,
        };
        let Ok(guard) = std::sync::Arc::clone(&self.busy).try_lock_owned() else {
            return;
        };
        let clone = match due {
            Due::Export { .. } => match take() {
                Some(state) => Some(Clone { state, generation }),
                None => return,
            },
            Due::Pointer { .. } | Due::Nothing => None,
        };
        let (this, cancel) = (std::sync::Arc::clone(self), cancel.clone());
        tokio::spawn(async move {
            let _held = guard;
            let work = async {
                match clone {
                    Some(clone) => this.exporter.run(clone).await.map(Some),
                    None => this.exporter.pointer_only().await.map(|()| None),
                }
            };
            let result = tokio::select! {
                () = cancel.cancelled() => return,
                result = work => result,
            };
            match result {
                Ok(exported) => tracing::info!(day, ?exported, "daily export done"),
                Err(error) => {
                    let max = this.exporter.config.max_attempts;
                    let last = this
                        .exporter
                        .daily
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .attempted(day, max);
                    if last {
                        tracing::error!(%error, day, alert = "export_failed", "daily export: the day's attempts ran out");
                    } else {
                        tracing::warn!(%error, day, "daily export failed; the next commit tries again");
                    }
                }
            }
        });
    }
}

/// What an export takes of the deployment's row (SCHEMA.md 2.1).
struct Current {
    generation: i64,
    book_start: u64,
    history_from: HistoryFrom,
}

/// The deployment's row; `resyncing` is a changed generation.
async fn current(conn: &mut sqlx::PgConnection, dep: i16) -> Result<Current, ExportError> {
    let row = sqlx::query!(
        r#"SELECT d.generation, d.book_start_block, d.history_from_block,
                  extract(epoch FROM d.history_from_time)::bigint AS "history_from_time!", c.status
             FROM deployments d JOIN chain_cursor c ON c.dep = d.dep WHERE d.dep = $1"#,
        dep
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(StoreError::from)?;
    if row.status == 3 {
        return Err(ExportError::GenerationChanged);
    }
    let unsigned =
        |v: i64, c| u64::try_from(v).map_err(|_| StoreError::Column(c, "negative".to_owned()));
    Ok(Current {
        generation: row.generation,
        book_start: unsigned(row.book_start_block, "book_start_block")?,
        history_from: HistoryFrom {
            block: unsigned(row.history_from_block, "history_from_block")?,
            time: unsigned(row.history_from_time, "history_from_time")?,
        },
    })
}

/// The deployment's generation, none while it is `resyncing` or gone.
pub async fn current_generation(
    conn: &mut sqlx::PgConnection,
    dep: i16,
) -> Result<Option<i64>, ExportError> {
    Ok(sqlx::query_scalar!(
        "SELECT d.generation FROM deployments d JOIN chain_cursor c ON c.dep = d.dep WHERE d.dep = $1 AND c.status <> 3",
        dep
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(StoreError::from)?)
}

#[cfg(test)]
#[path = "export_tests.rs"]
mod tests;
