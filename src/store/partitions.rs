//! Monthly partitions (SCHEMA.md 5): `takes`, `fills`, `order_events` and `batch_updates` by `block_time`, one partition
//! per calendar month in UTC, `<table>_yYYYYmMM`. Before a batch is written, the writer makes sure a partition exists
//! for the month of every block time in it, in a transaction of its own (DDL in the batch's would hold its locks for the
//! whole batch), under the database-wide partitions lock, so no partition is created while a `drop-history-month` runs.
//! The writer remembers the months it has ensured, once their transaction committed, and runs it only for a month it
//! does not remember; `drop-history-month` makes it forget the month it drops (SCHEMA.md 5, "The month cache"). One of
//! the dynamic SQL modules of CONTRIBUTING.md R32.

use sqlx::{PgConnection, PgPool};
use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};
use time::OffsetDateTime;

use super::{Held, StoreError};

/// The partitioned history tables (SCHEMA.md 5).
pub const PARTITIONED: [&str; 4] = ["takes", "fills", "order_events", "batch_updates"];

/// A calendar month in UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Month {
    /// The year.
    pub year: i32,
    /// The month, 1 to 12.
    pub month: u8,
}

impl Month {
    /// The month a unix time falls in.
    pub fn of(unix_secs: u64) -> Result<Month, StoreError> {
        let secs = i64::try_from(unix_secs)
            .map_err(|_| StoreError::Column("block_time", "out of range".to_owned()))?;
        let time = OffsetDateTime::from_unix_timestamp(secs)
            .map_err(|_| StoreError::Column("block_time", format!("{unix_secs} out of range")))?;
        Ok(Month {
            year: time.year(),
            month: u8::from(time.month()),
        })
    }

    /// The month after this one.
    pub fn next(self) -> Month {
        if self.month >= 12 {
            Month {
                year: self.year.saturating_add(1),
                month: 1,
            } // years stay far below i32::MAX
        } else {
            // Below 12 here, so one more is at most 12.
            Month {
                year: self.year,
                month: self.month.saturating_add(1),
            }
        }
    }

    /// The month `YYYY-MM` names (SYNC.md 7.4 `drop-history-month --month`).
    pub fn parse(text: &str) -> Option<Month> {
        let (year, month) = text.split_once('-')?;
        if year.len() != 4 || month.len() != 2 {
            return None;
        }
        let (year, month): (i32, u8) = (year.parse().ok()?, month.parse().ok()?);
        (1..=12).contains(&month).then_some(Month { year, month })
    }

    /// Its first second, unix seconds.
    pub fn start_unix(self) -> Option<i64> {
        let month = time::Month::try_from(self.month).ok()?;
        let date = time::Date::from_calendar_date(self.year, month, 1).ok()?;
        Some(date.midnight().assume_utc().unix_timestamp())
    }

    /// The partition's name suffix, `yYYYYmMM`.
    pub fn suffix(self) -> String {
        format!("y{:04}m{:02}", self.year, self.month)
    }

    fn start(self) -> String {
        format!("{:04}-{:02}-01 00:00:00+00", self.year, self.month)
    }
}

/// The key of the partitions lock: `hashtextextended('olobook-indexer:partitions', 0)` (SCHEMA.md 5).
const LOCK: &str =
    "SELECT pg_advisory_xact_lock(hashtextextended('olobook-indexer:partitions', 0))";

/// Takes the partitions lock for the rest of the caller's transaction (SCHEMA.md 5): a partition's creation, a
/// deployment's first start (SYNC.md 7.1 phase 2) and a `drop-history-month` exclude each other.
pub async fn lock(conn: &mut PgConnection) -> Result<(), StoreError> {
    sqlx::query(LOCK).execute(&mut *conn).await?;
    Ok(())
}

/// The months whose partitions this process has ensured (SCHEMA.md 5, "The month cache"), shared by its deployments'
/// tasks and its command executor. A new writer starts with none.
#[derive(Debug, Default)]
pub struct Months(Mutex<BTreeSet<Month>>);

impl Months {
    fn months(&self) -> std::sync::MutexGuard<'_, BTreeSet<Month>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The months of `wanted` not remembered.
    pub fn missing(&self, wanted: &BTreeSet<Month>) -> BTreeSet<Month> {
        let known = self.months();
        wanted.difference(&known).copied().collect()
    }

    /// `months` are ensured: their transaction committed.
    pub fn remember(&self, months: &BTreeSet<Month>) {
        self.months().extend(months.iter().copied());
    }

    /// `month` is being dropped (SYNC.md 7.4, `drop-history-month`): a batch into it creates its partitions again.
    pub fn forget(&self, month: Month) {
        self.months().remove(&month);
    }
}

/// The partitions of `wanted` that `months` does not remember, created on the task's connection (SCHEMA.md 5), then
/// remembered.
pub async fn ensure_cached(
    held: &Held,
    months: &Months,
    wanted: &BTreeSet<Month>,
) -> Result<(), StoreError> {
    let missing = months.missing(wanted);
    if missing.is_empty() {
        return Ok(());
    }
    let mut conn = held.take().await?;
    ensure_on(&mut conn, &missing).await?;
    held.give_back(conn);
    months.remember(&missing);
    Ok(())
}

/// Whether the four partitions of `month` exist (SCHEMA.md 5, "The month cache": a planned handover's successor reads
/// it while it prepares, SYNC.md 7.8). It only reads the catalog.
pub async fn complete(conn: &mut PgConnection, month: Month) -> Result<bool, StoreError> {
    for table in PARTITIONED {
        let name = format!("{table}_{}", month.suffix());
        let exists =
            sqlx::query_scalar!(r#"SELECT to_regclass($1) IS NOT NULL AS "exists!""#, name)
                .fetch_one(&mut *conn)
                .await?;
        if !exists {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Creates the partitions of `months` that do not exist yet, in one transaction holding the partitions lock.
pub async fn ensure(pool: &PgPool, months: &BTreeSet<Month>) -> Result<(), StoreError> {
    ensure_on(&mut *pool.acquire().await?, months).await
}

/// [`ensure`] on `conn`.
async fn ensure_on(conn: &mut PgConnection, months: &BTreeSet<Month>) -> Result<(), StoreError> {
    if months.is_empty() {
        return Ok(());
    }
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    lock(&mut tx).await?;
    for month in months {
        for table in PARTITIONED {
            let statement = format!(
                "CREATE TABLE IF NOT EXISTS {table}_{suffix} PARTITION OF {table} FOR VALUES FROM ('{from}') TO ('{to}')",
                suffix = month.suffix(),
                from = month.start(),
                to = month.next().start(),
            );
            // The names and bounds are built from a table constant and a month's numbers alone.
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&mut *tx)
                .await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SCHEMA 5 (one partition per calendar month in UTC, named `<table>_yYYYYmMM`)
    #[test]
    fn months_of_block_times() {
        // 2026-11-25 12:50:23 UTC, the devnet's first block time.
        let month = Month::of(1_795_611_023).unwrap();
        assert_eq!(
            month,
            Month {
                year: 2026,
                month: 11
            }
        );
        assert_eq!(month.suffix(), "y2026m11");
        assert_eq!(
            month.next().next(),
            Month {
                year: 2027,
                month: 1
            }
        );
        assert_eq!(month.next().start(), "2026-12-01 00:00:00+00");
        assert_eq!(
            Month::of(1_798_761_599).unwrap(),
            Month {
                year: 2026,
                month: 12
            }
        );
    }
}
