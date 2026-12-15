//! A contract migration on a database in use (SCHEMA.md, opening section; SYNC.md 7.7, "Contract migrations"): the
//! writer of the release before it commits its tail on both sides of the migration that drops a column of the tail's
//! table (SCHEMA.md 2.3, 6 step 6), on the connection it holds. An additive one that widens a `CHECK`: `0005`, whose
//! `commands` keep the previous release's commands and take its inserts (SCHEMA.md 2.5).

use olobook_indexer::store::Held;

use crate::rollback::{apply_range, commit_applied, expected_at, final_up_to, roll_back};
use crate::sample_batch::{FIXTURE, assert_loads_back};
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

/// Spec: SCHEMA (opening section: a contract migration runs on a database in use, and an image of the previous release
/// keeps working on the migrated schema), 2.3 (the table's columns once `0004` dropped 0002's), 6 step 6; SYNC 7.7
/// ("Contract migrations": the writer commits on while a new task's start drops what it no longer names)
#[tokio::test]
async fn a_writer_commits_on_both_sides_of_a_contract_migration() {
    // the schema the previous release ran on: migrations 0001 to 0003
    let Some(db) = TestDb::migrated_through(Some(3)).await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let middle = stream[stream.len() / 2].number;
    let above: Vec<u64> = (stream.iter().map(|block| block.number))
        .filter(|number| *number > middle)
        .collect();
    let (half, last) = (above[above.len() / 2], *above.last().unwrap());
    let (mut tail, rpc, mut sizer) = final_up_to(db, &stream, middle).await;
    assert_eq!(
        tail_columns(&tail.db).await.len(),
        7,
        "0002's column is there"
    );

    // the first half of the tail, on the connection the writer holds
    let held = Held::new(&tail.db.pool);
    let first = apply_range(
        &rpc,
        &mut sizer,
        &tail.deployment,
        &mut tail.state,
        middle + 1,
        half,
    )
    .await;
    let at = first.last().unwrap();
    let expected = expected_at(&tail.deployment, middle, tail.middle.hash);
    commit_applied(
        &held,
        &tail.state,
        &first,
        expected,
        tail.cursor(at.number, at.hash, at.time),
    )
    .await;

    // a new task starts: its migrations drop the column, though a deployment has a cursor
    olobook_indexer::store::migrate::run(&tail.db.pool)
        .await
        .unwrap();
    assert_eq!(
        tail_columns(&tail.db).await,
        [
            "dep",
            "block_number",
            "block_hash",
            "parent_hash",
            "block_time",
            "undo"
        ]
    );

    // the second half on the same connection, its statements prepared before the drop
    let second = apply_range(
        &rpc,
        &mut sizer,
        &tail.deployment,
        &mut tail.state,
        half + 1,
        last,
    )
    .await;
    let head = second.last().unwrap();
    let expected = expected_at(&tail.deployment, at.number, at.hash);
    commit_applied(
        &held,
        &tail.state,
        &second,
        expected,
        tail.cursor(head.number, head.hash, head.time),
    )
    .await;

    // the tail loads back with its journal, and rolls back to the middle block
    tail.applied = [first, second].concat();
    assert_loads_back(&tail.db, &tail.deployment, &tail.state).await;
    roll_back(&tail).await;
    assert_loads_back(&tail.db, &tail.deployment, &tail.before).await;
}

/// The columns of `tail_blocks`, in order.
async fn tail_columns(db: &TestDb) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT column_name::text FROM information_schema.columns WHERE table_name = 'tail_blocks' ORDER BY \
         ordinal_position",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

/// The commands of every name, in `id` order: command, status and parameters.
async fn command_rows(db: &TestDb) -> Vec<(String, i16, serde_json::Value)> {
    sqlx::query_as("SELECT command, status, params FROM commands ORDER BY id")
        .fetch_all(&db.pool)
        .await
        .unwrap()
}

/// A command as the previous release's CLI inserts it (the insert is unchanged), its id; none when its key exists.
async fn insert(
    db: &TestDb,
    key: &str,
    command: &str,
) -> Result<Option<i64>, olobook_indexer::store::StoreError> {
    let target = (command != "drop-history-month").then(|| (56, vec![0x11; 20]));
    let params = match command {
        "drop-history-month" => serde_json::json!({ "month": "2026-12" }),
        "resync-chain" => serde_json::json!({ "fromStart": true }),
        _ => serde_json::json!({}),
    };
    let mut conn = db.pool.acquire().await.unwrap();
    olobook_indexer::store::commands::insert(
        &mut conn,
        &olobook_indexer::store::commands::NewCommand {
            instance: "i",
            key,
            command,
            target,
            params,
            by: "test",
        },
    )
    .await
}

/// Spec: SCHEMA (opening section: an additive migration replaces a `CHECK` constraint by one that admits every value
/// the old one did, and more, and an older image of the same rebuild epoch keeps working on the migrated schema), 2.5
/// (`commands.command`: `retire-chain` from `0005`); SYNC 7.4
#[tokio::test]
async fn the_commands_check_widens_while_the_previous_release_inserts_its_commands() {
    // the schema the previous release runs on: migrations 0001 to 0004
    let Some(db) = TestDb::migrated_through(Some(4)).await else {
        return;
    };
    const OLD: [&str; 4] = [
        "unpause",
        "resync-chain",
        "drop-history-month",
        "export-snapshot",
    ];
    for (n, command) in OLD.iter().enumerate() {
        assert!(
            insert(&db, &format!("before-{n}"), command)
                .await
                .unwrap()
                .is_some()
        );
    }
    // one running, one ended, as a database in use holds them
    sqlx::query("UPDATE commands SET status = 1, epoch = 1 WHERE command = 'resync-chain'")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE commands SET status = 2, result = '{}' WHERE command = 'unpause'")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        insert(&db, "early", "retire-chain").await.is_err(),
        "0001's CHECK refuses retire-chain"
    );
    let before = command_rows(&db).await;

    // a new task starts: its migrations replace the CHECK
    olobook_indexer::store::migrate::run(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        command_rows(&db).await,
        before,
        "the commands stay as they were"
    );

    // the previous release's CLI goes on inserting its commands; the new one inserts retire-chain
    for (n, command) in OLD.iter().enumerate() {
        assert!(
            insert(&db, &format!("after-{n}"), command)
                .await
                .unwrap()
                .is_some()
        );
    }
    assert!(
        insert(&db, "retire", "retire-chain")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        insert(&db, "other", "forget-chain").await.is_err(),
        "a name neither release knows is still refused"
    );
    assert_eq!(command_rows(&db).await.len(), 9);
}
