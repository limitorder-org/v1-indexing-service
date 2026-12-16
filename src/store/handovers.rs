//! The `handovers` table (SCHEMA.md 2.6; SYNC.md 7.8): a planned handover's row, keyed by the instance and the epoch of
//! the writer that hands over. The writer inserts it while its epoch is still the instance's; the follower that claims
//! it sets its successor while no one has and the epoch is still the instance's, then its readiness, while the epoch is
//! still the instance's, and its takeover, each only as that successor (the takeover comes under the successor's own
//! epoch). Every time is the database's `now()`; a follower reads the row with the writer's.

use sqlx::PgConnection;

use super::StoreError;

/// A planned handover as it stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handover {
    /// The follower that claimed it: its `service.advertise`.
    pub successor: Option<String>,
    /// The successor declared itself ready.
    pub ready: bool,
}

/// The writer's row and the planned handover of its epoch, if there is one (SYNC.md 7.5 step 1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterRow {
    /// The writer's API base URL.
    pub endpoint: String,
    /// Its `instance_writer.epoch`.
    pub epoch: i64,
    /// The handover it announced.
    pub handover: Option<Handover>,
}

/// The writer's row of `instance`, with the handover of its epoch; none before a writer registered.
pub async fn writer_row(
    conn: &mut PgConnection,
    instance: &str,
) -> Result<Option<WriterRow>, StoreError> {
    let row = sqlx::query!(
        r#"SELECT w.endpoint, w.epoch, h.announced_at IS NOT NULL AS "announced!", h.successor AS "successor?",
                  h.ready_at IS NOT NULL AS "ready!"
             FROM instance_writer w
             LEFT JOIN handovers h ON h.instance = w.instance AND h.epoch = w.epoch
            WHERE w.instance = $1"#,
        instance
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|row| WriterRow {
        endpoint: row.endpoint,
        epoch: row.epoch,
        handover: row.announced.then_some(Handover {
            successor: row.successor,
            ready: row.ready,
        }),
    }))
}

/// SYNC.md 7.8, the writer's step 1: the row of `epoch`, inserted only while `epoch` is still the instance's; whether
/// it was (none: the writer is no longer the writer).
pub async fn announce(
    conn: &mut PgConnection,
    instance: &str,
    epoch: i64,
) -> Result<bool, StoreError> {
    let result = sqlx::query!(
        "INSERT INTO handovers (instance, epoch, announced_at)
         SELECT $1, $2, now() WHERE EXISTS (SELECT 1 FROM instance_writer WHERE instance = $1 AND epoch = $2)
         ON CONFLICT (instance, epoch) DO NOTHING",
        instance,
        epoch
    )
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// The handover of `epoch` as the writer reads it (SYNC.md 7.8, the writer's steps 2 and 3).
pub async fn read(
    conn: &mut PgConnection,
    instance: &str,
    epoch: i64,
) -> Result<Option<Handover>, StoreError> {
    let row = sqlx::query!(
        r#"SELECT successor, ready_at IS NOT NULL AS "ready!" FROM handovers WHERE instance = $1 AND epoch = $2"#,
        instance,
        epoch
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|row| Handover {
        successor: row.successor,
        ready: row.ready,
    }))
}

/// SYNC.md 7.8, the successor's claim: `me` becomes the successor of the handover of `epoch` while no follower has
/// claimed it and `epoch` is still the instance's; whether it did.
pub async fn claim(
    conn: &mut PgConnection,
    (instance, epoch): (&str, i64),
    me: &str,
) -> Result<bool, StoreError> {
    let result = sqlx::query!(
        "UPDATE handovers SET successor = $3, claimed_at = now()
          WHERE instance = $1 AND epoch = $2 AND successor IS NULL
            AND $2 = (SELECT epoch FROM instance_writer WHERE instance = $1)",
        instance,
        epoch,
        me
    )
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// SYNC.md 7.8, the successor's step 3: its readiness, set once, only as the successor and while `epoch` is still the
/// instance's; whether it is set (false: the row is another follower's, or of an old epoch).
pub async fn ready(
    conn: &mut PgConnection,
    (instance, epoch): (&str, i64),
    me: &str,
) -> Result<bool, StoreError> {
    let result = sqlx::query!(
        "UPDATE handovers SET ready_at = COALESCE(ready_at, now())
          WHERE instance = $1 AND epoch = $2 AND successor = $3
            AND epoch = (SELECT w.epoch FROM instance_writer w WHERE w.instance = $1)",
        instance,
        epoch,
        me
    )
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// The planned handovers of an instance's earlier epochs, by what their rows show (SYNC.md 9,
/// `olobook_planned_handovers_total`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Outcomes {
    /// Its successor was ready.
    pub ready: u64,
    /// A follower claimed it and was never ready.
    pub not_ready: u64,
    /// No follower claimed it.
    pub unclaimed: u64,
}

/// The planned handovers of `instance` before `epoch`, by outcome (SYNC.md 9): read by the writer of `epoch` once
/// registered, when no claim or readiness of an earlier epoch can be written any more.
pub async fn outcomes(
    conn: &mut PgConnection,
    instance: &str,
    epoch: i64,
) -> Result<Outcomes, StoreError> {
    let row = sqlx::query!(
        r#"SELECT count(*) FILTER (WHERE ready_at IS NOT NULL) AS "ready!",
                  count(*) FILTER (WHERE successor IS NOT NULL AND ready_at IS NULL) AS "not_ready!",
                  count(*) FILTER (WHERE successor IS NULL) AS "unclaimed!"
             FROM handovers WHERE instance = $1 AND epoch < $2"#,
        instance,
        epoch
    )
    .fetch_one(&mut *conn)
    .await?;
    // a count is never negative
    let count = |n: i64| u64::try_from(n).unwrap_or(0);
    Ok(Outcomes {
        ready: count(row.ready),
        not_ready: count(row.not_ready),
        unclaimed: count(row.unclaimed),
    })
}

/// SYNC.md 7.2 step 2: the successor registered as the writer; whether its row was marked.
pub async fn taken(
    conn: &mut PgConnection,
    (instance, epoch): (&str, i64),
    me: &str,
) -> Result<bool, StoreError> {
    let result = sqlx::query!(
        "UPDATE handovers SET taken_at = now() WHERE instance = $1 AND epoch = $2 AND successor = $3",
        instance,
        epoch,
        me
    )
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() == 1)
}
