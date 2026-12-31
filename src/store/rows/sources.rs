//! `sources` (SCHEMA.md 3.11): the contracts beside the book whose logs a deployment reads and applies, one row for each
//! entry of the three lists of `BookState.sources` (STATE.md 2).

use olobook_core::state::SourceKind;
use olobook_core::state::tables::rows::SourceRow;
use sqlx::PgConnection;

use super::read::option_address;
use crate::store::StoreError;
use crate::store::columns::{address, code, int, narrow, parse_address, parse_code};

/// Upserts `sources` rows.
pub async fn upsert(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[SourceRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let (role, place) = columns(rows.iter().map(|r| (r.role, r.place)))?;
    let source: Vec<Vec<u8>> = rows.iter().map(|r| address(r.address)).collect();
    let factory: Vec<Option<Vec<u8>>> =
        rows.iter().map(|r| r.broker_factory.map(address)).collect();
    sqlx::query!(
        "INSERT INTO sources (dep, role, place, address, broker_factory)
         SELECT $1, u.r, u.p, u.a, u.f
           FROM UNNEST($2::smallint[], $3::integer[], $4::bytea[], $5::bytea[]) AS u(r, p, a, f)
         ON CONFLICT (dep, role, place) DO UPDATE SET (address, broker_factory) =
           (EXCLUDED.address, EXCLUDED.broker_factory)",
        dep,
        &role,
        &place,
        &source,
        &factory as &[Option<Vec<u8>>],
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `sources` rows (a rollback of the block that made a list longer: STATE.md 6.3).
pub async fn delete(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(SourceKind, u32)],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let (role, place) = columns(keys.iter().copied())?;
    sqlx::query!(
        "DELETE FROM sources s USING UNNEST($2::smallint[], $3::integer[]) AS u(r, p)
          WHERE s.dep = $1 AND s.role = u.r AND s.place = u.p",
        dep,
        &role,
        &place,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Every row of deployment `dep`, each role's in the order of its list (STATE.md 7 step 1).
pub(super) async fn read(conn: &mut PgConnection, dep: i16) -> Result<Vec<SourceRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT role, place, address, broker_factory FROM sources WHERE dep = $1 ORDER BY role, place",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(SourceRow {
                role: parse_code(r.role, "role")?,
                place: narrow(r.place, "place")?,
                address: parse_address(&r.address, "address")?,
                broker_factory: option_address(r.broker_factory, "broker_factory")?,
            })
        })
        .collect()
}

/// The key columns of `keys`.
fn columns(
    keys: impl Iterator<Item = (SourceKind, u32)>,
) -> Result<(Vec<i16>, Vec<i32>), StoreError> {
    keys.map(|(role, place)| Ok((code(&role)?, int(place, "place")?)))
        .collect()
}
