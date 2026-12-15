//! `retire-chain --chain <chainId>:<book>` (SYNC.md 7.4): removes a deployment the config no longer names, every row of
//! it, its cursor and its `deployments` row, so that `drop-history-month` neither refuses it (`foreign_deployments`) nor
//! waits on its cursor (`cut_too_recent`).
//!
//! 1. Check (`taking`), changing nothing: refused when the config names it (`named_deployment`), when no `deployments`
//!    row is it (`unknown_deployment`), and when its cursor was written within the last hour (`in_use`).
//! 2. Take: one transaction fenced by the executor's epoch raises the deployment's epoch as a new writer does (7.2 step
//!    1) and records `deleting`.
//! 3. Delete (`deleting`): `resync-chain`'s deletion, each chunk held at the taken epoch; another epoch: `in_use`.
//! 4. Remove: one transaction under the partitions lock (SCHEMA.md 5) deletes its cursor at that epoch and its
//!    `deployments` row, and ends the command succeeded.
//!
//! A run after a stop starts again from step 1.

use alloy_primitives::Address;
use serde_json::json;

use super::executor::Run;
use super::resync::delete_rows;
use super::{Done, Failure, Outcome, Stop};
use crate::store::commands::{self, status};
use crate::store::{StoreError, cursor, deployments, partitions};

/// The refusal when a writer still commits the deployment, or took it back while its rows were deleted.
fn in_use(message: &str) -> Stop {
    Failure::new("in_use", message).into()
}

/// The message of `in_use` when another writer raised the deployment's epoch after step 2.
const TAKEN_BACK: &str = "another writer raised its epoch while its rows were deleted";

/// `retire-chain`'s run.
pub async fn run(run: &Run<'_>) -> Outcome {
    let (Some(chain_id), Some(book)) = (
        run.row.chain_id.and_then(|c| u64::try_from(c).ok()),
        run.row
            .book
            .as_deref()
            .and_then(|b| Address::try_from(b).ok()),
    ) else {
        return Err(Failure::new("usage", "a deployment's chain id and book").into());
    };
    run.progress(&json!({ "step": "taking" })).await?;
    let dep = check(run, (chain_id, book)).await?;
    let epoch = take(run, dep).await?;
    delete_rows(
        run,
        (dep, epoch),
        |left| json!({ "step": "deleting", "rowsLeft": left }),
        || in_use(TAKEN_BACK),
    )
    .await?;
    remove(run, (dep, epoch), (chain_id, book)).await?;
    tracing::info!(
        chain = chain_id,
        dep,
        "retire-chain: the deployment is removed"
    );
    Ok(Done::Ended)
}

/// Step 1, changing nothing: the deployment's `dep`, or a refusal.
async fn check(run: &Run<'_>, (chain_id, book): (u64, Address)) -> Result<i16, Stop> {
    if run.chain().is_ok() {
        return Err(Failure::new(
            "named_deployment",
            "the config names the deployment: resync-chain rebuilds it",
        )
        .into());
    }
    let mut conn = run
        .executor
        .pool
        .acquire()
        .await
        .map_err(StoreError::from)?;
    let dep = deployments::find(&mut conn, chain_id, book)
        .await?
        .ok_or_else(|| Failure::new("unknown_deployment", "no deployments row is the deployment"))?
        .row
        .dep;
    // by the database's clock, as the cursor's updated_at is written
    let recent = sqlx::query_scalar!(
        r#"SELECT updated_at > now() - interval '1 hour' AS "recent!" FROM chain_cursor WHERE dep = $1"#,
        dep
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(StoreError::from)?;
    if recent {
        return Err(in_use("its cursor was written within the last hour"));
    }
    Ok(dep)
}

/// Step 2: the deployment's epoch raised, as a new writer raises it, with `deleting`, fenced by the executor's epoch.
async fn take(run: &Run<'_>, dep: i16) -> Result<i64, Stop> {
    let mut tx = run.executor.pool.begin().await.map_err(StoreError::from)?;
    let epoch = cursor::raise_epoch(&mut tx, dep)
        .await?
        .ok_or_else(|| Failure::new("unknown_deployment", "the deployment has no cursor"))?
        .epoch;
    commands::progress(
        &mut tx,
        run.fence(),
        &json!({ "step": "deleting", "rowsLeft": null }),
    )
    .await?;
    tx.commit().await.map_err(StoreError::from)?;
    Ok(epoch)
}

/// Step 4: its cursor at `epoch` and its `deployments` row deleted, under the partitions lock, and the command ended
/// succeeded in the same transaction.
async fn remove(
    run: &Run<'_>,
    (dep, epoch): (i16, i64),
    (chain_id, book): (u64, Address),
) -> Result<(), Stop> {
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
        return Err(in_use(TAKEN_BACK));
    }
    sqlx::query!("DELETE FROM deployments WHERE dep = $1", dep)
        .execute(&mut *tx)
        .await
        .map_err(StoreError::from)?;
    let result = json!({ "chainId": chain_id, "book": format!("{book:#x}"), "dep": dep });
    commands::end(&mut tx, run.fence(), (status::SUCCEEDED, &result)).await?;
    tx.commit().await.map_err(StoreError::from)?;
    Ok(())
}
