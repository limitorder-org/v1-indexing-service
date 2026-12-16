//! The dynamic statements against the schema (CONTRIBUTING.md R32): each history table's `COPY` names its columns in
//! the order of migration 0001, every column of the table.

use olobook_indexer::store::rows::{history, periphery};

use crate::support::pg::TestDb;

/// The table and the column list of a `COPY <table> (<columns>) FROM STDIN ...` statement.
fn copy_columns(statement: &str) -> (String, Vec<String>) {
    let rest = statement.strip_prefix("COPY ").unwrap();
    let (table, rest) = rest.split_once(" (").unwrap();
    let (columns, _) = rest.split_once(')').unwrap();
    (
        table.to_owned(),
        columns.split(',').map(|c| c.trim().to_owned()).collect(),
    )
}

/// Spec: SCHEMA 4.1 to 4.4, 4.6 to 4.9 (the history tables' columns), 6 step 2 (history rows by COPY)
#[tokio::test]
async fn every_copy_names_its_tables_columns_in_order() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let statements = [
        history::TAKES,
        history::FILLS,
        history::ORDER_EVENTS,
        periphery::BATCH_UPDATES,
        periphery::BROKER_TRANSFERS,
        periphery::FLIPS,
        periphery::FLIP_PAIR_EVENTS,
        periphery::ANOMALIES,
        history::ACCOUNT_MISMATCHES,
    ];
    for statement in statements {
        let (table, columns) = copy_columns(statement);
        let schema: Vec<String> = sqlx::query_scalar(
            "SELECT column_name::text FROM information_schema.columns WHERE table_name = $1 ORDER BY ordinal_position",
        )
        .bind(&table)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(columns, schema, "{table}");
    }
}
