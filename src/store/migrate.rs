//! Migrations (SCHEMA.md, opening section; SYNC.md 7.7): plain SQL files run by sqlx at start. Each file's first line
//! names its kind, `-- kind: additive`, `-- kind: contract` or `-- kind: rebuild`; the image's rebuild epoch is the
//! number of rebuild migrations. Before migrating, a process refuses (`rebuild_required`) to apply a rebuild migration
//! to a database that holds any `chain_cursor` row, so a rebuild migration only ever runs on a new, empty database;
//! additive and contract migrations run on a database in use. Migrations run with `ignore_missing`, so an older image
//! of the same rebuild epoch still starts on a database a newer one migrated (after a contract migration, only an image
//! of the release before it or a later one works on it).

use sqlx::PgPool;
use sqlx::migrate::Migrator;
use std::collections::BTreeSet;

use super::StoreError;

/// The migrations of `migrations/`, embedded at build time, run with `ignore_missing` (SYNC.md 7.7).
pub fn migrator() -> Migrator {
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_ignore_missing(true);
    migrator
}

/// A migration's kind, from its first line (SCHEMA.md, opening section).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationKind {
    /// Adds only tables, nullable or defaulted columns and concurrent indexes.
    Additive,
    /// Drops only tables and columns the previous release no longer names; not counted in the rebuild epoch.
    Contract,
    /// Anything else: runs only on a new, empty database.
    Rebuild,
}

/// The kind a migration's SQL names on its first line; none when the line is missing.
pub fn kind_of(sql: &str) -> Option<MigrationKind> {
    match sql.lines().next()?.trim_end() {
        "-- kind: additive" => Some(MigrationKind::Additive),
        "-- kind: contract" => Some(MigrationKind::Contract),
        "-- kind: rebuild" => Some(MigrationKind::Rebuild),
        _ => None,
    }
}

/// This image's rebuild epoch: its number of rebuild migrations (SYNC.md 7.7; the image label
/// `olobook.rebuild_epoch`).
pub fn rebuild_epoch() -> Result<u32, StoreError> {
    let mut epoch = 0_u32;
    for migration in migrator().iter() {
        match kind_of(migration.sql.as_str()) {
            Some(MigrationKind::Rebuild) => {
                epoch = epoch
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Migrate("too many migrations".to_owned()))?;
            }
            Some(MigrationKind::Additive | MigrationKind::Contract) => {}
            None => {
                return Err(StoreError::Migrate(format!(
                    "migration {} names no kind on its first line",
                    migration.version
                )));
            }
        }
    }
    Ok(epoch)
}

/// Runs the pending migrations, refusing a rebuild migration on a database that holds a deployment's cursor.
pub async fn run(pool: &PgPool) -> Result<(), StoreError> {
    rebuild_epoch()?;
    let applied = applied_versions(pool).await?;
    let migrator = migrator();
    let pending_rebuild = migrator.iter().any(|migration| {
        !applied.contains(&migration.version)
            && kind_of(migration.sql.as_str()) == Some(MigrationKind::Rebuild)
    });
    if pending_rebuild && holds_a_cursor(pool).await? {
        return Err(StoreError::Migrate(
            "rebuild_required: a rebuild migration cannot run on a database that holds a chain_cursor row".to_owned(),
        ));
    }
    migrator
        .run(pool)
        .await
        .map_err(|error| StoreError::Migrate(error.to_string()))
}

/// The versions sqlx has recorded as applied; none before the first migration.
async fn applied_versions(pool: &PgPool) -> Result<BTreeSet<i64>, StoreError> {
    let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations')::text")
        .fetch_one(pool)
        .await?;
    if exists.is_none() {
        return Ok(BTreeSet::new());
    }
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations WHERE success")
            .fetch_all(pool)
            .await?;
    Ok(versions.into_iter().collect())
}

/// Whether any deployment has a cursor (the table may not exist yet).
async fn holds_a_cursor(pool: &PgPool) -> Result<bool, StoreError> {
    let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass('chain_cursor')::text")
        .fetch_one(pool)
        .await?;
    if exists.is_none() {
        return Ok(false);
    }
    Ok(
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM chain_cursor)")
            .fetch_one(pool)
            .await?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SCHEMA (opening section: every migration names its kind; the rebuild epoch counts rebuild migrations, not
    /// contract ones)
    #[test]
    fn every_migration_names_its_kind() {
        assert_eq!(
            kind_of("-- kind: additive\nCREATE INDEX"),
            Some(MigrationKind::Additive)
        );
        assert_eq!(
            kind_of("-- kind: contract\nALTER TABLE"),
            Some(MigrationKind::Contract)
        );
        assert_eq!(kind_of("CREATE TABLE t ();"), None);
        // 0001 and 0009 are the rebuild migrations; 0004, a contract one, is not counted
        assert_eq!(rebuild_epoch().unwrap(), 2);
    }
}
