//! `unpause --chain <chain>` (SYNC.md 7.4): the claim records the pause it is to lift in `progress`; a deployment
//! that is not paused ends the command succeeded (`noop`). One transaction, fenced by both epochs, checks that the
//! pause is still that one, sets the status back (`live` when `live_since_block` is set, else `backfill`), clears
//! `paused_*` and ends the command; then the deployment's task starts again from the database. Refused: `resyncing`,
//! and a deployment whose sources in the config differ from its row (`config_changed`), whatever its pause.

use serde_json::{Value, json};

use super::executor::Run;
use super::{Done, Failure, Outcome, Stop};
use crate::pipeline::control::Control;
use crate::pipeline::first_start::start_blocks;
use crate::store::StoreError;
use crate::store::commands::{self, status};
use crate::store::deployments;

/// The pause the command lifts: its reason, block and log.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Pause {
    reason: String,
    block: Option<i64>,
    log: Option<i32>,
}

impl Pause {
    fn json(&self) -> Value {
        json!({ "pause": { "reason": self.reason, "block": self.block, "log": self.log } })
    }

    fn of(progress: &Value) -> Option<Pause> {
        let pause = progress.get("pause")?;
        Some(Pause {
            reason: pause.get("reason")?.as_str()?.to_owned(),
            block: pause.get("block").and_then(Value::as_i64),
            log: pause
                .get("log")
                .and_then(Value::as_i64)
                .and_then(|l| i32::try_from(l).ok()),
        })
    }
}

/// The refusals and the pause to lift (recorded at the claim, or read now and recorded): its `dep`, its path, and the
/// pause; none when the deployment is not paused (`noop`).
async fn recorded(run: &Run<'_>) -> Result<Option<(i16, String, Pause)>, Stop> {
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
    let cursor = sqlx::query!(
        "SELECT status, paused_reason, paused_at_block, paused_at_log, live_since_block FROM chain_cursor WHERE dep = $1",
        stored.row.dep
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(StoreError::from)?;
    if cursor.status == 3 {
        return Err(Failure::new(
            "resyncing",
            "only resync-chain moves a resyncing deployment on",
        )
        .into());
    }
    if stored.config != config || stored.starts != start_blocks(&chain) {
        return Err(Failure::new(
            "config_changed",
            "the config's sources differ from the deployment's row",
        )
        .into());
    }
    let pause = match run.progress.as_ref().and_then(Pause::of) {
        Some(pause) => pause,
        None if cursor.status != 2 => return Ok(None),
        None => {
            let pause = Pause {
                reason: cursor.paused_reason.unwrap_or_default(),
                block: cursor.paused_at_block,
                log: cursor.paused_at_log,
            };
            run.progress(&pause.json()).await?;
            pause
        }
    };
    Ok(Some((stored.row.dep, path, pause)))
}

/// `unpause`'s run.
pub async fn run(run: &Run<'_>) -> Outcome {
    let Some((dep, path, pause)) = recorded(run).await? else {
        return Ok(Done::Succeeded(json!({ "noop": true })));
    };
    let handle = run.handle(&path).await?;
    let mut tx = run.executor.pool.begin().await.map_err(StoreError::from)?;
    let lifted = sqlx::query_scalar!(
        "UPDATE chain_cursor SET status = CASE WHEN live_since_block IS NULL THEN 0 ELSE 1 END, paused_reason = NULL,
                paused_at_block = NULL, paused_at_log = NULL, updated_at = now()
          WHERE dep = $1 AND epoch = $2 AND status = 2 AND paused_reason = $3
            AND paused_at_block IS NOT DISTINCT FROM $4 AND paused_at_log IS NOT DISTINCT FROM $5
         RETURNING status",
        dep,
        handle.epoch,
        pause.reason,
        pause.block,
        pause.log,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(StoreError::from)?;
    let Some(now) = lifted else {
        drop(tx);
        let mut conn = run
            .executor
            .pool
            .acquire()
            .await
            .map_err(StoreError::from)?;
        let epoch: i64 = sqlx::query_scalar!("SELECT epoch FROM chain_cursor WHERE dep = $1", dep)
            .fetch_one(&mut *conn)
            .await
            .map_err(StoreError::from)?;
        if epoch != handle.epoch {
            return Err(Stop::Fenced(StoreError::Fenced {
                dep,
                epoch: handle.epoch,
            }));
        }
        return Err(Failure::new(
            "pause_changed",
            "the deployment's pause is no longer the one recorded at the claim",
        )
        .into());
    };
    let name = if now == 1 { "live" } else { "backfill" };
    commands::end(
        &mut tx,
        run.fence(),
        (status::SUCCEEDED, &json!({ "status": name })),
    )
    .await?;
    tx.commit().await.map_err(StoreError::from)?;
    // its pipeline goes on
    if handle.sender.send(Control::Start).await.is_err() {
        tracing::warn!(
            dep = dep,
            "unpause: the deployment's task is gone; its next start runs it"
        );
    }
    Ok(Done::Ended)
}
