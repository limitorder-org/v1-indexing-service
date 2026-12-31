//! The carries a snapshot holds at its block (STATE.md 8.4, 8.6; SCHEMA.md 3.10): the clones whose money ever failed to
//! add up, the import's `mismatch_carry` and every clone with an `account_mismatches` row (a router's rows are no
//! clone's). A strategy's flips and round trips are state, not carries (ALGORITHMS.md 11.4).

use olobook_core::state::snapshot::Carries;
use sqlx::PgConnection;

use super::StoreError;
use super::columns::{address, parse_address};

/// The carries of `dep` at block `upto` (rows at or below it; STATE.md 8.2 step 1), read at the transaction's view.
pub async fn at(conn: &mut PgConnection, (dep, upto): (i16, u64)) -> Result<Carries, StoreError> {
    let upto = i64::try_from(upto)
        .map_err(|_| StoreError::Column("block_number", "above 2^63".to_owned()))?;
    let mismatches = sqlx::query_scalar!(
        r#"SELECT clone AS "clone!" FROM mismatch_carry WHERE dep = $1
           UNION
           SELECT m.account FROM account_mismatches m JOIN brokers b ON b.dep = m.dep AND b.clone = m.account
            WHERE m.dep = $1 AND m.block_number <= $2
           ORDER BY 1"#,
        dep,
        upto,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut carries = Carries::default();
    for clone in mismatches {
        carries.mismatches.insert(parse_address(&clone, "clone")?);
    }
    Ok(carries)
}

/// Writes an import's carries (STATE.md 8.3 step 5; SCHEMA.md 3.10): `mismatch_carry` per clone.
pub async fn write(conn: &mut PgConnection, dep: i16, carries: &Carries) -> Result<(), StoreError> {
    let clones: Vec<Vec<u8>> = carries.mismatches.iter().map(|c| address(*c)).collect();
    sqlx::query!(
        "INSERT INTO mismatch_carry (dep, clone) SELECT $1, * FROM UNNEST($2::bytea[])",
        dep,
        &clones,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
