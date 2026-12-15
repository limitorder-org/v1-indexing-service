//! `export-snapshot --chain <chain>` (SYNC.md 7.4; STATE.md 8.2): refused without `[snapshots.export]`
//! (`export_not_configured`) and unless the deployment is `live` (`not_live`). A daily export in progress is waited for
//! first; then the target is taken between two of the deployment's batches, at once: a full copy of its state taken
//! back to its finalized block (`paused` when it paused meanwhile). Then the build, the upload, the manifest and the
//! pointer, the generation checked as 8.2 says (`generation_changed`). A run after a stop takes a new target and does
//! it all again.

use serde_json::json;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::executor::Run;
use super::{Done, Failure, Outcome, Stop};
use crate::pipeline::control::{Control, Refusal};
use crate::snapshot::export::{Clone, ExportError};
use crate::store::StoreError;
use crate::store::deployments;

fn failure(error: ExportError) -> Failure {
    let code = match &error {
        ExportError::GenerationChanged => "generation_changed",
        ExportError::Objects(_) | ExportError::Manifest(_) | ExportError::Build(_) => "s3_error",
        ExportError::Sign(_) => "kms_error",
        ExportError::Store(_) => "database_error",
    };
    Failure::new(code, error.to_string())
}

/// The refusals before the target (SYNC.md 7.4): `export_not_configured`, `not_started`, `not_live`; the deployment's
/// path.
async fn live_deployment(run: &Run<'_>) -> Result<String, Stop> {
    if run.executor.config.snapshots.export.is_none() {
        return Err(Failure::new(
            "export_not_configured",
            "the config has no [snapshots.export]",
        )
        .into());
    }
    let (chain, path) = run.chain()?;
    let mut conn = run
        .executor
        .pool
        .acquire()
        .await
        .map_err(StoreError::from)?;
    let config = chain.core_config();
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
    if status != 1 {
        return Err(Failure::new("not_live", "the deployment is not live").into());
    }
    Ok(path)
}

/// `export-snapshot`'s run.
pub async fn run(run: &Run<'_>, _cancel: &CancellationToken) -> Outcome {
    let path = live_deployment(run).await?;
    let handle = run.handle(&path).await?;
    let exporting = handle
        .exporting
        .clone()
        .ok_or_else(|| Failure::new("export_not_configured", "the deployment has no exporter"))?;
    // one export at a time: a daily export in progress is waited for first
    let _busy = exporting.busy.lock().await;
    run.progress(&json!({ "step": "target" })).await?;
    // the generation read before the target is taken (SYNC.md 7.4): when another generation follows it, the export ends
    // `generation_changed` instead of naming that generation's state under the one before it
    let mut conn = run
        .executor
        .pool
        .acquire()
        .await
        .map_err(|error| failure(ExportError::Store(error.into())))?;
    let generation = crate::snapshot::export::current_generation(&mut conn, handle.dep)
        .await
        .map_err(failure)?
        .ok_or_else(|| Failure::new("not_live", "the deployment is not live"))?;
    drop(conn);
    let (reply, answer) = oneshot::channel();
    if handle
        .sender
        .send(Control::ExportTarget(reply))
        .await
        .is_err()
    {
        return Err(Failure::new("not_live", "the deployment's task is gone").into());
    }
    let state = match answer.await {
        Ok(Ok(state)) => state,
        Ok(Err(Refusal::Paused)) => {
            return Err(Failure::new(
                "paused",
                "the deployment paused before the target was taken",
            )
            .into());
        }
        Ok(Err(Refusal::NotLive)) | Err(_) => {
            return Err(Failure::new("not_live", "the deployment is not live").into());
        }
        Ok(Err(Refusal::Journal)) => {
            return Err(Failure::new(
                "database_error",
                "the journal could not take the clone back",
            )
            .into());
        }
    };
    let block = state.book().cursor().block;
    run.progress(&json!({ "step": "building", "block": block }))
        .await?;
    let clone = Clone { state, generation };
    let manifest = exporting.exporter.build(&clone).await.map_err(failure)?;
    run.progress(&json!({ "step": "naming", "block": block }))
        .await?;
    let exported = exporting
        .exporter
        .name(manifest, clone.generation)
        .await
        .map_err(failure)?;
    Ok(Done::Succeeded(json!({
        "block": exported.block,
        "blockHash": exported.block_hash,
        "object": exported.object,
        "sha256": exported.sha256,
    })))
}
