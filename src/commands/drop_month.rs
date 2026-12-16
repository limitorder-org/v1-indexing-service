//! `drop-history-month --month M` (SYNC.md 7.4; SCHEMA.md 5): drops the oldest month of history, and only it, with its
//! coverage moved first. It holds the partitions lock on a connection of its own from its first step to its last drop:
//!
//! 1. Clean up: a partition left detach pending is finalized, one detached but not dropped is dropped.
//! 2. Refusals, skipped by a run after a stop past them: `foreign_deployments`, `not_oldest_month`, `cut_too_recent`
//!    (the cut, M's end, at least 31 days before every deployment's cursor time).
//! 3. Anchors, one transaction fenced by the executor's epoch and each anchored deployment's: per market its latest
//!    take before the cut kept as a seed, the coverage moved past the cut, `progress` = `anchored`.
//! 4. Detach and drop each table's partition of M, each statement on its own, the executor's epoch checked before
//!    each and the table recorded after.
//! 5. The new coverage of each deployment.

use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};

use super::executor::Run;
use super::{Done, Failure, Outcome, Stop};
use crate::store::StoreError;
use crate::store::commands;
use crate::store::partitions::{Month, PARTITIONED};

/// SYNC.md 7.4: the cut is at least 31 days before every deployment's cursor time.
const CUT_MARGIN_SECS: i64 = 31 * 86_400;

/// SCHEMA.md 5: the partitions lock, held for the session.
const LOCK: &str = "SELECT pg_advisory_lock(hashtextextended('olobook-indexer:partitions', 0))";

/// A partition's place: attached, detach pending, detached (not dropped), gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    Attached,
    Pending,
    Detached,
    Gone,
}

async fn place(conn: &mut PgConnection, table: &str, partition: &str) -> Result<Place, StoreError> {
    let attached: Option<bool> = sqlx::query_scalar!(
        "SELECT i.inhdetachpending FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
           JOIN pg_class p ON p.oid = i.inhparent WHERE p.relname = $1 AND c.relname = $2",
        table,
        partition
    )
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(pending) = attached {
        return Ok(if pending {
            Place::Pending
        } else {
            Place::Attached
        });
    }
    let exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                          WHERE n.nspname = current_schema() AND c.relkind = 'r' AND c.relname = $1) AS "exists!""#,
        partition
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(if exists { Place::Detached } else { Place::Gone })
}

/// The partitions of `table`: attached or pending ones with their place, and detached ones not dropped.
async fn partitions_of(
    conn: &mut PgConnection,
    table: &str,
) -> Result<Vec<(String, Place)>, StoreError> {
    let attached = sqlx::query!(
        r#"SELECT c.relname AS "name!", i.inhdetachpending AS "pending!" FROM pg_inherits i
             JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent WHERE p.relname = $1"#,
        table
    )
    .fetch_all(&mut *conn)
    .await?;
    let detached = sqlx::query_scalar!(
        r#"SELECT c.relname AS "name!" FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = current_schema() AND c.relkind = 'r' AND c.relname LIKE $1 || '\_y____m__'
              AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid)"#,
        table
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut all: Vec<(String, Place)> = attached
        .into_iter()
        .map(|r| {
            (
                r.name,
                if r.pending {
                    Place::Pending
                } else {
                    Place::Attached
                },
            )
        })
        .collect();
    all.extend(detached.into_iter().map(|name| (name, Place::Detached)));
    Ok(all)
}

/// Runs one DDL statement on a partition; the names come from a table constant and a month's numbers alone.
async fn ddl(conn: &mut PgConnection, statement: String) -> Result<(), StoreError> {
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Moves a partition on from `place`: a detach concurrently, a pending detach finalized, a detached one dropped.
async fn advance(
    conn: &mut PgConnection,
    table: &str,
    partition: &str,
    place: Place,
) -> Result<(), StoreError> {
    match place {
        Place::Attached => {
            ddl(
                conn,
                format!("ALTER TABLE {table} DETACH PARTITION {partition} CONCURRENTLY"),
            )
            .await?;
            ddl(conn, format!("DROP TABLE {partition}")).await
        }
        Place::Pending => {
            ddl(
                conn,
                format!("ALTER TABLE {table} DETACH PARTITION {partition} FINALIZE"),
            )
            .await?;
            ddl(conn, format!("DROP TABLE {partition}")).await
        }
        Place::Detached => ddl(conn, format!("DROP TABLE {partition}")).await,
        Place::Gone => Ok(()),
    }
}

/// Step 1: every pending detach finalized and every detached partition dropped, in the four tables.
async fn clean_up(conn: &mut PgConnection) -> Result<(), StoreError> {
    for table in PARTITIONED {
        for (partition, place) in partitions_of(conn, table).await? {
            if matches!(place, Place::Pending | Place::Detached) {
                advance(conn, table, &partition, place).await?;
            }
        }
    }
    Ok(())
}

/// The oldest month with an attached partition in any of the four tables.
async fn oldest(conn: &mut PgConnection) -> Result<Option<Month>, StoreError> {
    let mut oldest: Option<Month> = None;
    for table in PARTITIONED {
        for (name, place) in partitions_of(conn, table).await? {
            let month = name
                .rsplit('_')
                .next()
                .and_then(|s| s.strip_prefix('y'))
                .map(|s| s.replace('m', "-"))
                .and_then(|s| Month::parse(&s));
            if let Some(month) = month.filter(|_| place == Place::Attached) {
                oldest = Some(oldest.map_or(month, |o| o.min(month)));
            }
        }
    }
    Ok(oldest)
}

/// Step 2's refusals.
async fn refusals(
    run: &Run<'_>,
    conn: &mut PgConnection,
    month: Month,
    cut: i64,
) -> Result<(), Stop> {
    let config = &run.executor.config;
    let rows = sqlx::query!("SELECT chain_id, book FROM deployments ORDER BY dep")
        .fetch_all(&mut *conn)
        .await
        .map_err(StoreError::from)?;
    let foreign: Vec<Value> = rows
        .iter()
        .filter(|r| {
            !config.chains.iter().any(|c| {
                i64::try_from(c.chain_id).ok() == Some(r.chain_id) && c.book.address.0.as_slice() == r.book.as_slice()
            })
        })
        .map(|r| json!({ "chainId": r.chain_id, "book": format!("0x{}", r.book.iter().map(|b| format!("{b:02x}")).collect::<String>()) }))
        .collect();
    if !foreign.is_empty() {
        return Err(failure(
            "foreign_deployments",
            "the database holds deployments the config does not name",
            json!({ "deployments": foreign }),
        ));
    }
    match oldest(conn).await? {
        Some(oldest) if oldest == month => {}
        other => {
            let oldest = other.map(|m| format!("{:04}-{:02}", m.year, m.month));
            return Err(failure(
                "not_oldest_month",
                "the month is not the oldest with attached partitions",
                json!({ "oldest": oldest }),
            ));
        }
    }
    let recent = sqlx::query!(
        r#"SELECT d.chain_id, d.book FROM deployments d JOIN chain_cursor c ON c.dep = d.dep
            WHERE extract(epoch FROM c.block_time)::bigint - $1 < $2"#,
        cut,
        CUT_MARGIN_SECS
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(StoreError::from)?;
    if !recent.is_empty() {
        let names: Vec<Value> = recent
            .iter()
            .map(|r| json!({ "chainId": r.chain_id }))
            .collect();
        return Err(failure(
            "cut_too_recent",
            "the cut is less than 31 days before a deployment's cursor time",
            json!({ "deployments": names }),
        ));
    }
    Ok(())
}

fn failure(code: &'static str, message: &str, details: Value) -> Stop {
    Stop::Failure(Failure {
        code,
        message: message.to_owned(),
        details,
    })
}

/// Step 3: the anchors of every deployment with a row in the month, with `progress` = `anchored`, in one transaction
/// fenced by the executor's epoch and each anchored deployment's.
async fn anchor(run: &Run<'_>, from: i64, cut: i64) -> Result<(), Stop> {
    let mut tx = run.executor.pool.begin().await.map_err(StoreError::from)?;
    let deps: Vec<i16> = sqlx::query_scalar!(
        r#"SELECT dep AS "dep!" FROM takes WHERE block_time >= to_timestamp($1) AND block_time < to_timestamp($2)
           UNION SELECT dep FROM fills WHERE block_time >= to_timestamp($1) AND block_time < to_timestamp($2)
           UNION SELECT dep FROM order_events WHERE block_time >= to_timestamp($1) AND block_time < to_timestamp($2)
           UNION SELECT dep FROM batch_updates WHERE block_time >= to_timestamp($1) AND block_time < to_timestamp($2)"#,
        from as f64,
        cut as f64
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(StoreError::from)?;
    let handles = run.executor.controls.all();
    for dep in deps {
        let epoch = handles
            .iter()
            .find(|h| h.dep == dep)
            .map(|h| h.epoch)
            .ok_or_else(|| {
                Stop::Failure(Failure::new(
                    "not_started",
                    format!("deployment {dep} is not started here"),
                ))
            })?;
        let held = sqlx::query_scalar!(
            "SELECT dep FROM chain_cursor WHERE dep = $1 AND epoch = $2 FOR UPDATE",
            dep,
            epoch
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(StoreError::from)?;
        if held.is_none() {
            return Err(Stop::Fenced(StoreError::Fenced { dep, epoch }));
        }
        anchor_one(&mut tx, dep, cut).await?;
    }
    commands::progress(
        &mut tx,
        run.fence(),
        &json!({ "step": "anchored", "tablesDone": [] }),
    )
    .await?;
    tx.commit().await.map_err(StoreError::from)?;
    Ok(())
}

/// One deployment's anchors: per market its latest take before the cut as a seed; its coverage moved past the cut.
async fn anchor_one(tx: &mut PgConnection, dep: i16, cut: i64) -> Result<(), StoreError> {
    sqlx::query!(
        "INSERT INTO take_window_seeds (dep, market_id, block_number, log_index, block_time, version, is_buy, base,
                                        quote, fee, first_tick, last_tick)
         SELECT DISTINCT ON (market_id) dep, market_id, block_number, log_index, block_time, version, is_buy, base,
                quote, fee, first_tick, last_tick
           FROM (SELECT dep, market_id, block_number, log_index, block_time, version, is_buy, base, quote, fee,
                        first_tick, last_tick FROM takes WHERE dep = $1 AND block_time < to_timestamp($2)
                 UNION ALL
                 SELECT dep, market_id, block_number, log_index, block_time, version, is_buy, base, quote, fee,
                        first_tick, last_tick FROM take_window_seeds WHERE dep = $1 AND block_time < to_timestamp($2))
                AS t
          ORDER BY market_id, block_number DESC, log_index DESC
         ON CONFLICT DO NOTHING",
        dep,
        cut as f64
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE deployments SET history_from_time = greatest(history_from_time, to_timestamp($2)),
                history_from_block = greatest(history_from_block, coalesce(
                    (SELECT min(b) FROM (SELECT min(block_number) AS b FROM takes WHERE dep = $1 AND block_time >= to_timestamp($2)
                                         UNION ALL SELECT min(block_number) FROM fills WHERE dep = $1 AND block_time >= to_timestamp($2)
                                         UNION ALL SELECT min(block_number) FROM order_events WHERE dep = $1 AND block_time >= to_timestamp($2)
                                         UNION ALL SELECT min(block_number) FROM batch_updates WHERE dep = $1 AND block_time >= to_timestamp($2)) AS left_rows),
                    (SELECT block_number + 1 FROM chain_cursor WHERE dep = $1)))
          WHERE dep = $1",
        dep,
        cut as f64
    )
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Step 4: each table's partition of the month detached and dropped, the executor's epoch checked before each
/// statement and the table recorded after.
async fn detach(
    run: &Run<'_>,
    conn: &mut PgConnection,
    month: Month,
    done: &mut Vec<String>,
) -> Result<(), Stop> {
    // SCHEMA.md 5: the writer forgets the month in this step, so that a replay into it creates its partitions again
    run.executor.months.forget(month);
    for table in PARTITIONED {
        if done.iter().any(|t| t == table) {
            continue;
        }
        let partition = format!("{table}_{}", month.suffix());
        let held = sqlx::query_scalar!(
            "SELECT epoch FROM instance_writer WHERE instance = $1",
            run.executor.instance
        )
        .fetch_optional(&mut *conn)
        .await
        .map_err(StoreError::from)?;
        if held != Some(run.executor.epoch) {
            return Err(Stop::Fenced(StoreError::CommandFenced {
                id: run.row.id,
                epoch: run.executor.epoch,
            }));
        }
        let place = place(conn, table, &partition).await?;
        advance(conn, table, &partition, place).await?;
        done.push(table.to_owned());
        let mut pooled = run
            .executor
            .pool
            .acquire()
            .await
            .map_err(StoreError::from)?;
        commands::progress(
            &mut pooled,
            run.fence(),
            &json!({ "step": "detaching", "tablesDone": done }),
        )
        .await?;
    }
    Ok(())
}

/// Step 5: every deployment's coverage.
async fn coverage(conn: &mut PgConnection) -> Result<Value, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT chain_id, book, history_from_block, extract(epoch FROM history_from_time)::bigint AS "time!"
             FROM deployments ORDER BY dep"#
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(Value::Array(
        rows.iter()
            .map(|r| {
                json!({
                    "chainId": r.chain_id,
                    "book": format!("0x{}", r.book.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                    "historyFromBlock": r.history_from_block,
                    "historyFromTime": r.time,
                })
            })
            .collect(),
    ))
}

/// `drop-history-month`'s run.
pub async fn run(run: &Run<'_>) -> Outcome {
    let text = run
        .row
        .params
        .get("month")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let month =
        Month::parse(&text).ok_or_else(|| Failure::new("usage", "--month must be YYYY-MM"))?;
    let (Some(from), Some(cut)) = (month.start_unix(), month.next().start_unix()) else {
        return Err(Failure::new("usage", "--month is out of range").into());
    };
    let options = run.executor.pool.connect_options();
    let mut conn = PgConnection::connect_with(&options)
        .await
        .map_err(StoreError::from)?;
    sqlx::query(LOCK)
        .execute(&mut conn)
        .await
        .map_err(StoreError::from)?;
    clean_up(&mut conn).await?;
    let step = run
        .progress
        .as_ref()
        .and_then(|p| p.get("step"))
        .and_then(Value::as_str);
    let mut done: Vec<String> = run
        .progress
        .as_ref()
        .and_then(|p| p.get("tablesDone"))
        .and_then(Value::as_array)
        .map(|t| {
            t.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if !matches!(step, Some("anchored" | "detaching")) {
        refusals(run, &mut conn, month, cut).await?;
        anchor(run, from, cut).await?;
    }
    detach(run, &mut conn, month, &mut done).await?;
    let result = json!({ "month": text, "coverage": coverage(&mut conn).await? });
    conn.close().await.map_err(StoreError::from)?;
    Ok(Done::Succeeded(result))
}
