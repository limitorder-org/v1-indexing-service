//! The schema the migrations build: the document's own, its DDL run beside them (SCHEMA.md 2 to 4). And the dynamic
//! statements against it (CONTRIBUTING.md R32): each history table's `COPY` names its columns in the order of migration
//! 0001, every column of the table.

use olobook_indexer::store::rows::{history, periphery};

use crate::migrations::migrated_with;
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

/// Spec: SCHEMA 4.1 to 4.4, 4.6 to 4.10 (the history tables' columns), 6 step 2 (history rows by COPY)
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
        periphery::SWAPS,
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

/// Every SQL block of sections 2 to 4 of `docs/SCHEMA.md`, one after the other.
fn documented_ddl() -> String {
    let document =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/docs/SCHEMA.md")).unwrap();
    let from = document.find("\n## 2. ").unwrap();
    let to = document.find("\n## 5. ").unwrap();
    document[from..to]
        .split("```sql\n")
        .skip(1)
        .map(|block| block.split_once("```").unwrap().0)
        .collect()
}

/// Every column with its type, nullability and default, every constraint and every index, sorted. The names of
/// constraints and the order of columns are left out: a later migration's stand where it adds them.
async fn catalog(db: &TestDb) -> Vec<(String, String, String)> {
    sqlx::query_as(
        "SELECT 'column', c.oid::regclass || '.' || a.attname,
                concat_ws(' ', format_type(a.atttypid, a.atttypmod), a.attnotnull, a.attidentity,
                          pg_get_expr(d.adbin, d.adrelid))
           FROM pg_class c
           JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
           LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
          WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p')
         UNION ALL
         SELECT 'constraint', conrelid::regclass::text, pg_get_constraintdef(oid) FROM pg_constraint
          WHERE connamespace = 'public'::regnamespace
         UNION ALL
         SELECT 'index', tablename::text, indexdef FROM pg_indexes WHERE schemaname = 'public'
         ORDER BY 1, 2, 3",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

/// Spec: SCHEMA (opening section: the DDL below is migration `0001`'s, with what later migrations add and without what
/// they drop), 2 to 4 (every table, its columns, constraints and indexes)
#[tokio::test]
async fn the_migrations_build_the_documents_schema() {
    let (Some(migrated), Some(documented)) = (TestDb::new().await, migrated_with(|_| false).await)
    else {
        return;
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(documented_ddl()))
        .execute(&documented.pool)
        .await
        .unwrap();
    let (migrated, documented) = (catalog(&migrated).await, catalog(&documented).await);
    let beyond = |one: &[(String, String, String)], other: &[(String, String, String)]| {
        let extra: Vec<_> = (one.iter().filter(|row| !other.contains(row)))
            .cloned()
            .collect();
        extra
    };
    assert_eq!(beyond(&migrated, &documented), [], "not in the document");
    assert_eq!(beyond(&documented, &migrated), [], "not in the migrations");
    assert_eq!(migrated.len(), documented.len(), "one stands twice");
}
