//! `resync-chain --chain <chain> (--snapshot <url> | --from-start)` (SYNC.md 7.4): rebuilds one deployment while every
//! other one runs on.
//!
//! 1. Check (`checking`), changing nothing: the reads of 7.1 phase 1, and with `--snapshot` STATE.md 8.3 steps 1 to 4.
//! 2. Stop (`stopping`): the pipeline stops after its current batch, a daily export is waited for, its streams close
//!    with 4410 and its state leaves memory; then one fenced transaction sets the cursor `resyncing`. A failure before
//!    its `COMMIT` starts the pipeline again; a `COMMIT` of unknown outcome or a fencing failure ends the writer role.
//! 3. Delete (`deleting`): every row of the deployment, history first, in chunks of at most 50,000 rows, each chunk a
//!    transaction fenced by the deployment's epoch that also sets `rowsLeft`.
//! 4. Start again (`starting`): one fenced transaction under the partitions lock deletes its cursor and row and writes
//!    the new ones as a first start does, a new generation, from the checked snapshot or from its start.
//! 5. Replay (`replaying`): its pipeline runs again; the executor checks it every second, live ending the command
//!    succeeded, paused failed (`paused`).
//!
//! A run after a stop reads where it is from its `progress.step` and the deployment's status, each written in the
//! transaction of the effect it names: `replaying`, step 5; a `resyncing` deployment, step 1 then step 3; otherwise
//! step 1 again, recording the deployment's current generation.

use olobook_core::state::DeploymentState;
use olobook_core::state::types::Cursor;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::oneshot;

use super::executor::Run;
use super::{Done, Failure, Outcome, Stop};
use crate::config::ChainConfig;
use crate::fetch::once;
use crate::pipeline::control::Control;
use crate::pipeline::first_start::start_blocks;
use crate::snapshot::import::{self, Checked, ImportError};
use crate::store::deployments::{self, Start};
use crate::store::rows::state;
use crate::store::{StoreError, commands, partitions};

/// SYNC.md 7.4 step 3: at most 50,000 rows a chunk.
const CHUNK: i64 = 50_000;
/// The deployment's tables, history first, each child before what it references (SCHEMA.md 3, 4).
const TABLES: [&str; 30] = [
    "takes",
    "fills",
    "order_events",
    "batch_updates",
    "broker_transfers",
    "flips",
    "flip_pair_events",
    "anomalies",
    "account_mismatches",
    "wallet_hourly",
    "batch_orders",
    "pool_orders",
    "batch_slots",
    "warm_ranges",
    "market_versions",
    "markets",
    "broker_delegates",
    "hosting_totals",
    "flip_leg_bindings",
    "flip_pairs",
    "flip_strategies",
    "brokers",
    "book_accounts",
    "fee_pots",
    "tokens",
    "pair_defaults",
    "book_settings",
    "tail_blocks",
    "take_window_seeds",
    "mismatch_carry",
];

/// What a resync starts from.
enum From {
    /// A manifest's URL.
    Snapshot(String),
    /// The book's start block.
    Start,
}

/// The checked start (step 1): a snapshot, or the state before the book's first log with its cursor.
enum Checks {
    Snapshot(Box<Checked>),
    Start(Box<DeploymentState>, Start),
}

fn import_failure(error: ImportError) -> Failure {
    match error {
        ImportError::Refused { check, message } => Failure {
            code: "snapshot_refused",
            message,
            details: json!({ "check": check }),
        },
        ImportError::Download(message) => Failure::new("s3_error", message),
        ImportError::Agree(e) => Failure::new("rpc_error", e.to_string()),
        ImportError::Range(e) => Failure::new("rpc_error", e.to_string()),
        ImportError::Store(e) => Failure::new("database_error", e.to_string()),
    }
}

/// Step 1, changing nothing.
async fn check(chain: &ChainConfig, from: &From) -> Result<Checks, Failure> {
    let client = reqwest::Client::new();
    let rpc = crate::writer::providers(chain, &client).map_err(|e| Failure::new("rpc_error", e))?;
    rpc.check_chain_id(chain.chain_id)
        .await
        .map_err(|e| Failure::new("rpc_error", e.to_string()))?;
    match from {
        From::Snapshot(url) => {
            let mut with_url = chain.clone();
            with_url.snapshot_import = url.clone();
            let checked = import::check(&rpc, &with_url, &client)
                .await
                .map_err(import_failure)?;
            Ok(Checks::Snapshot(Box::new(checked)))
        }
        From::Start => {
            let starts = start_blocks(chain);
            let rpc_error = |e: &dyn std::fmt::Display| Failure::new("rpc_error", e.to_string());
            let (block, hash, time) = once::start_parent(&rpc, starts.book)
                .await
                .map_err(|e| rpc_error(&e))?;
            let deployer = once::deployer(&rpc, chain.book.address.0, starts.book)
                .await
                .map_err(|e| rpc_error(&e))?;
            let cursor = Cursor {
                block,
                hash,
                time,
                finalized_block: block,
                finalized_hash: hash,
            };
            let state = DeploymentState::new(chain.core_config(), deployer, cursor);
            let start = Start {
                block,
                hash,
                time,
                history_from_block: starts.book,
                history_from_time: time,
            };
            Ok(Checks::Start(Box::new(state), start))
        }
    }
}

/// Where a run starts (SYNC.md 7.4, a run after a stop).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Resume {
    /// Step 1, with the deployment's current generation: a new run, or one whose step 2 never committed.
    Check,
    /// Step 1, then step 3: the deployment is `resyncing` (step 2 committed, step 4 did not).
    Delete,
    /// Step 5: step 4 committed.
    Replay,
}

/// The run's start from its progress as claimed and whether the deployment is `resyncing`.
fn resume(progress: Option<&Value>, resyncing: bool) -> Resume {
    let step = progress.and_then(|p| p.get("step")).and_then(Value::as_str);
    if step == Some("replaying") {
        Resume::Replay
    } else if resyncing {
        Resume::Delete
    } else {
        Resume::Check
    }
}

fn progress(generation: i64, step: &str) -> Value {
    json!({ "generation": generation, "step": step })
}

/// Step 2: the pipeline stopped and out of memory, then the cursor `resyncing`, fenced. Once the pipeline has stopped,
/// a failure of that transaction restarts it, the deployment loaded again as a start does, before the command ends
/// failed; a fencing failure or a `COMMIT` of unknown outcome ends the writer role instead, the pipeline left stopped,
/// and the writer that takes over continues the command from what the database holds.
async fn stop(run: &Run<'_>, (path, dep, generation): (&str, i16, i64)) -> Result<i64, Stop> {
    run.progress(&progress(generation, "stopping")).await?;
    let handle = run.handle(path).await?;
    let (reply, stopped) = oneshot::channel();
    if handle.sender.send(Control::Stop(reply)).await.is_err() || stopped.await.is_err() {
        return Err(Failure::new("database_error", "the deployment's task did not stop").into());
    }
    // its verification pass is waited for, and its daily export: nothing publishes afterwards
    drop(handle.verifying.lock().await);
    if let Some(exporting) = &handle.exporting {
        // its daily export is waited for: nothing publishes afterwards
        drop(exporting.busy.lock().await);
    }
    match set_resyncing(run, (dep, handle.epoch, generation)).await {
        Err(Stop::Failure(failure)) => {
            // nothing committed: as a refusal in step 1, the deployment is left as it was
            drop(handle.sender.send(Control::Start).await);
            Err(Stop::Failure(failure))
        }
        // a deposed writer never starts the deployment again: its start would raise the epoch the new writer holds
        set => set.map(|()| handle.epoch),
    }
}

/// Step 2's transaction: the cursor `resyncing` and `progress` = `deleting`, fenced by the deployment's `epoch`.
async fn set_resyncing(
    run: &Run<'_>,
    (dep, epoch, generation): (i16, i64, i64),
) -> Result<(), Stop> {
    let mut tx = run.executor.pool.begin().await.map_err(StoreError::from)?;
    let set = sqlx::query!(
        "UPDATE chain_cursor SET status = 3, updated_at = now() WHERE dep = $1 AND epoch = $2",
        dep,
        epoch
    )
    .execute(&mut *tx)
    .await
    .map_err(StoreError::from)?;
    if set.rows_affected() != 1 {
        return Err(Stop::Fenced(StoreError::Fenced { dep, epoch }));
    }
    commands::progress(&mut tx, run.fence(), &progress(generation, "deleting")).await?;
    tx.commit()
        .await
        .map_err(|error| Stop::Unknown(error.into()))
}

/// Step 3: every row of the deployment, in chunks, each fenced by the deployment's epoch with `rowsLeft`.
async fn delete(run: &Run<'_>, (dep, epoch, generation): (i16, i64, i64)) -> Result<(), Stop> {
    let label = run
        .row
        .chain_id
        .and_then(|c| u64::try_from(c).ok())
        .map(crate::metrics::chain)
        .unwrap_or_default();
    delete_rows(
        run,
        (dep, epoch),
        |left| {
            crate::metrics::resync_remaining(&label, Some(u64::try_from(left).unwrap_or(0)), None);
            json!({ "generation": generation, "step": "deleting", "rowsLeft": left })
        },
        || Stop::Fenced(StoreError::Fenced { dep, epoch }),
    )
    .await
}

/// Every row of deployment `dep` in [`TABLES`], history first, in chunks of at most [`CHUNK`] rows, each chunk one
/// transaction that holds the deployment at `epoch` and records `step(rows left)` as the command's progress: step 3 of
/// `resync-chain`, and of `retire-chain` (SYNC.md 7.4). A chunk that finds the deployment at another epoch stops with
/// `taken()`.
pub(super) async fn delete_rows(
    run: &Run<'_>,
    (dep, epoch): (i16, i64),
    step: impl Fn(i64) -> Value,
    taken: impl Fn() -> Stop,
) -> Result<(), Stop> {
    let mut conn = run
        .executor
        .pool
        .acquire()
        .await
        .map_err(StoreError::from)?;
    let mut left: i64 = 0;
    for table in TABLES {
        let count = format!("SELECT count(*) FROM {table} WHERE dep = $1");
        // the table names are constants of this module
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count))
            .bind(dep)
            .fetch_one(&mut *conn)
            .await
            .map_err(StoreError::from)?;
        // row counts stay far below i64::MAX
        left = left.saturating_add(n);
    }
    drop(conn);
    for table in TABLES {
        let statement = format!(
            "DELETE FROM {table} WHERE (tableoid, ctid) IN (SELECT tableoid, ctid FROM {table} WHERE dep = $1 LIMIT {CHUNK})"
        );
        loop {
            let mut tx = run.executor.pool.begin().await.map_err(StoreError::from)?;
            let held = sqlx::query_scalar!(
                "SELECT dep FROM chain_cursor WHERE dep = $1 AND epoch = $2 FOR UPDATE",
                dep,
                epoch
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(StoreError::from)?;
            if held.is_none() {
                return Err(taken());
            }
            // the table names are constants of this module
            let deleted = sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
                .bind(dep)
                .execute(&mut *tx)
                .await
                .map_err(StoreError::from)?
                .rows_affected();
            // at most the counted rows
            left = left.saturating_sub(i64::try_from(deleted).unwrap_or(i64::MAX));
            commands::progress(&mut tx, run.fence(), &step(left)).await?;
            tx.commit().await.map_err(StoreError::from)?;
            if deleted < u64::try_from(CHUNK).unwrap_or(u64::MAX) {
                break;
            }
        }
    }
    Ok(())
}

/// Step 4: the deployment written anew, a new generation, fenced, `progress` = `replaying`; then its task starts it. A
/// `COMMIT` of unknown outcome ends the writer role: whether the task is to start depends on it.
async fn start_again(
    run: &Run<'_>,
    (chain, path): (&ChainConfig, &str),
    (dep, epoch, generation): (i16, i64, i64),
    checks: Checks,
) -> Result<(), Stop> {
    run.progress(&progress(generation, "starting")).await?;
    let mut tx = run.executor.pool.begin().await.map_err(StoreError::from)?;
    partitions::lock(&mut tx).await?;
    let gone = sqlx::query!(
        "DELETE FROM chain_cursor WHERE dep = $1 AND epoch = $2",
        dep,
        epoch
    )
    .execute(&mut *tx)
    .await
    .map_err(StoreError::from)?;
    if gone.rows_affected() != 1 {
        return Err(Stop::Fenced(StoreError::Fenced { dep, epoch }));
    }
    sqlx::query!("DELETE FROM deployments WHERE dep = $1", dep)
        .execute(&mut *tx)
        .await
        .map_err(StoreError::from)?;
    match checks {
        Checks::Snapshot(checked) => {
            import::write(&mut tx, (chain, epoch), &checked)
                .await
                .map_err(import_failure)?;
        }
        Checks::Start(state, start) => {
            let row = deployments::insert(
                &mut tx,
                &chain.core_config(),
                &start_blocks(chain),
                &start,
                epoch,
            )
            .await?;
            state::write(&mut tx, row.dep, &state.row_images()).await?;
        }
    }
    commands::progress(&mut tx, run.fence(), &progress(generation, "replaying")).await?;
    tx.commit()
        .await
        .map_err(|error| Stop::Unknown(error.into()))?;
    if let Some(handle) = run.executor.controls.get(path) {
        drop(handle.sender.send(Control::Start).await);
    }
    Ok(())
}

/// Step 5: the replay, checked every second: live ends it succeeded, paused failed.
async fn replay(run: &Run<'_>, chain: &ChainConfig, generation: i64) -> Outcome {
    let config = chain.core_config();
    loop {
        let mut conn = run
            .executor
            .pool
            .acquire()
            .await
            .map_err(StoreError::from)?;
        // step 4 wrote the deployment's rows anew: the cursor is the new life's
        if let Some(stored) = deployments::find(&mut conn, config.chain_id, config.book).await? {
            let cursor = sqlx::query!(
                "SELECT status, paused_reason, live_since_block, block_number FROM chain_cursor WHERE dep = $1",
                stored.row.dep
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(StoreError::from)?;
            if let Some(live_since) = cursor.live_since_block {
                return Ok(Done::Succeeded(
                    json!({ "generation": stored.row.generation, "liveSinceBlock": live_since }),
                ));
            }
            if cursor.status == 2 {
                return Err(Stop::Failure(Failure {
                    code: "paused",
                    message: "the deployment paused during its replay".to_owned(),
                    details: json!({ "reason": cursor.paused_reason }),
                }));
            }
            let step = json!({ "generation": generation, "step": "replaying", "syncedBlock": cursor.block_number, "targetBlock": null });
            drop(conn);
            run.progress(&step).await?;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// `resync-chain`'s run.
pub async fn run(run: &Run<'_>) -> Outcome {
    let from = match (
        run.row.params.get("snapshot").and_then(Value::as_str),
        run.row.params.get("fromStart"),
    ) {
        (Some(url), None) => From::Snapshot(url.to_owned()),
        (None, Some(_)) => From::Start,
        _ => return Err(Failure::new("usage", "one of snapshot and fromStart").into()),
    };
    let (chain, path) = run.chain()?;
    let config = chain.core_config();
    let mut conn = run
        .executor
        .pool
        .acquire()
        .await
        .map_err(StoreError::from)?;
    let stored = deployments::find(&mut conn, config.chain_id, config.book)
        .await?
        .ok_or_else(|| Failure::new("not_started", "the deployment has no row yet"))?;
    let status: i16 = sqlx::query_scalar!(
        "SELECT status FROM chain_cursor WHERE dep = $1",
        stored.row.dep
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(StoreError::from)?;
    drop(conn);
    let from_step = resume(run.progress.as_ref(), status == 3);
    if from_step == Resume::Replay {
        // step 4 made the deployment anew: the run's generation is the one its progress recorded
        let recorded = run
            .progress
            .as_ref()
            .and_then(|p| p.get("generation"))
            .and_then(Value::as_i64)
            .unwrap_or(stored.row.generation);
        return replay(run, &chain, recorded).await;
    }
    // only step 4 makes a new generation: before it commits, the deployment's is the run's
    let generation = stored.row.generation;
    run.progress(&progress(generation, "checking")).await?;
    let checks = check(&chain, &from).await?;
    let epoch = if from_step == Resume::Delete {
        let handle = run.handle(&path).await?;
        run.progress(&progress(generation, "deleting")).await?;
        handle.epoch
    } else {
        stop(run, (&path, stored.row.dep, generation)).await?
    };
    delete(run, (stored.row.dep, epoch, generation)).await?;
    start_again(
        run,
        (&chain, &path),
        (stored.row.dep, epoch, generation),
        checks,
    )
    .await?;
    replay(run, &chain, generation).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SYNC 7.4 (a run after a stop goes by `progress.step` and the deployment's status, never by its generation:
    /// `replaying` is step 5; a `resyncing` deployment, a new claim's included, step 1 then step 3; `checking` or
    /// `stopping` with a deployment that is not `resyncing`, and a new claim, step 1 again)
    #[test]
    fn a_run_after_a_stop_starts_from_its_step_and_the_deployment_status() {
        let at = |step: &str| json!({ "generation": 7, "step": step });
        let starts = [
            (Some(at("replaying")), false),
            (Some(at("checking")), true),
            (Some(at("deleting")), true),
            (Some(at("starting")), true),
            (None, true),
            (Some(at("checking")), false),
            (Some(at("stopping")), false),
            (None, false),
        ]
        .map(|(progress, resyncing)| resume(progress.as_ref(), resyncing));
        assert_eq!(
            starts,
            [
                Resume::Replay,
                Resume::Delete,
                Resume::Delete,
                Resume::Delete,
                Resume::Delete,
                Resume::Check,
                Resume::Check,
                Resume::Check,
            ]
        );
    }
}
