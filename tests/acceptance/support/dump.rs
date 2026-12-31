//! What ACCEPTANCE.md 1 compares ("What 'equal' means"): every table of SCHEMA.md 3 and 4 dumped row for row, and the
//! state as its full hash and its snapshot encoding (STATE.md 8.4, uncompressed, with the carries read at its block),
//! both read from a deployment's database.

use alloy_primitives::B256;
use olobook_core::state::{DeploymentConfig, DeploymentState};
use serde_json::Value;
use sqlx::PgPool;
use std::collections::BTreeMap;

/// The current-state tables of SCHEMA.md 3.
pub(crate) const STATE_TABLES: [&str; 20] = [
    "book_settings",
    "pair_defaults",
    "tokens",
    "markets",
    "market_versions",
    "warm_ranges",
    "pool_orders",
    "batch_slots",
    "batch_orders",
    "book_accounts",
    "fee_pots",
    "brokers",
    "broker_delegates",
    "hosting_totals",
    "flip_strategies",
    "flip_pairs",
    "flip_leg_bindings",
    "sources",
    "take_window_seeds",
    "mismatch_carry",
];

/// The history tables of SCHEMA.md 4.
pub(crate) const HISTORY_TABLES: [&str; 11] = [
    "takes",
    "fills",
    "order_events",
    "broker_transfers",
    "flips",
    "flip_pair_events",
    "swaps",
    "wallet_hourly",
    "anomalies",
    "batch_updates",
    "account_mismatches",
];

/// A table's rows: each a JSON object of its columns but `dep` (times as Unix seconds, numerics as decimal strings,
/// byte strings as `0x` hex), in one order (equal tables give equal lists).
pub(crate) type Rows = Vec<serde_json::Map<String, Value>>;

/// One table of the deployment `dep`.
pub(crate) async fn table(pool: &PgPool, dep: i16, table: &str) -> Rows {
    let columns: Vec<(String, String)> = sqlx::query_as(
        "SELECT column_name::text, data_type::text FROM information_schema.columns
          WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(!columns.is_empty(), "no table {table}");
    let select: Vec<String> = columns
        .iter()
        .filter(|(name, _)| name != "dep")
        .map(|(name, kind)| match kind.as_str() {
            "timestamp with time zone" => format!("extract(epoch FROM {name})::bigint AS {name}"),
            "numeric" => format!("{name}::text AS {name}"),
            "bytea" => format!("'0x' || encode({name}, 'hex') AS {name}"),
            _ => name.clone(),
        })
        .collect();
    let rows: Vec<Value> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT to_jsonb(r) FROM (SELECT {} FROM {table} WHERE dep = $1) r",
        select.join(", ")
    )))
    .bind(dep)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut rows: Rows = rows
        .into_iter()
        .map(|row| match row {
            Value::Object(map) => map,
            other => panic!("{table}: {other}"),
        })
        .collect();
    rows.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
    rows
}

/// Every table of `tables`, each with the columns of `except` that name it removed (`"table.column"`).
pub(crate) async fn tables(
    pool: &PgPool,
    dep: i16,
    tables: &[&str],
    except: &[&str],
) -> BTreeMap<String, Rows> {
    let mut out = BTreeMap::new();
    for name in tables {
        let mut rows = table(pool, dep, name).await;
        for row in &mut rows {
            for column in except
                .iter()
                .filter_map(|e| e.strip_prefix(&format!("{name}.")))
            {
                row.remove(column);
            }
        }
        rows.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
        out.insert((*name).to_owned(), rows);
    }
    out
}

/// Asserts two dumps equal table by table, naming the first row that differs.
pub(crate) fn assert_tables_equal(
    ours: &BTreeMap<String, Rows>,
    reference: &BTreeMap<String, Rows>,
    what: &str,
) {
    assert_eq!(
        ours.keys().collect::<Vec<_>>(),
        reference.keys().collect::<Vec<_>>()
    );
    for (name, rows) in reference {
        let theirs = &ours[name];
        if theirs == rows {
            continue;
        }
        let missing: Vec<_> = rows.iter().filter(|r| !theirs.contains(r)).collect();
        let extra: Vec<_> = theirs.iter().filter(|r| !rows.contains(r)).collect();
        panic!(
            "{what}: table {name} differs ({} rows against {}): missing {missing:?}, extra {extra:?}",
            theirs.len(),
            rows.len()
        );
    }
}

/// Each token's registered block and metadata block (SCHEMA.md 3.2), by token id.
pub(crate) async fn metadata_blocks(pool: &PgPool) -> Vec<(i64, i64, i64)> {
    sqlx::query_as(
        "SELECT token_id, registered_block, metadata_block FROM tokens ORDER BY token_id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// Asserts each token's metadata was read at a block at or after its registration and at or before `head`, the
/// chain's head then (SYNC.md 5.3: the head of the round that registered it).
pub(crate) async fn assert_metadata_blocks_within(pool: &PgPool, head: u64, what: &str) {
    let tokens = metadata_blocks(pool).await;
    assert!(!tokens.is_empty(), "{what}: tokens");
    for (token, registered, metadata) in tokens {
        assert!(
            registered <= metadata && u64::try_from(metadata).unwrap() <= head,
            "{what}: token {token} registered at {registered}, its metadata read at {metadata}, the head {head}"
        );
    }
}

/// The deployment's `dep` (the only one in the database).
pub(crate) async fn only_dep(pool: &PgPool) -> i16 {
    sqlx::query_scalar("SELECT dep FROM deployments")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// The state the database holds, loaded as at a start (STATE.md 7), in one snapshot of it: a writer that runs may move
/// the confirmed block and prune the journal between two statements.
pub(crate) async fn loaded(pool: &PgPool, config: DeploymentConfig) -> DeploymentState {
    let dep = only_dep(pool).await;
    let mut tx = (pool.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        .await
        .unwrap();
    olobook_indexer::store::load::state(&mut tx, dep, config)
        .await
        .unwrap()
        .unwrap()
}

/// The state's full hash, and its snapshot encoding with the carries the database holds at its block.
pub(crate) async fn state_of(pool: &PgPool, config: DeploymentConfig) -> (B256, Vec<u8>) {
    let state = loaded(pool, config).await;
    encoded(pool, &state).await
}

/// A state's full hash and snapshot encoding, its carries read from `pool` at its block.
pub(crate) async fn encoded(pool: &PgPool, state: &DeploymentState) -> (B256, Vec<u8>) {
    let dep = only_dep(pool).await;
    let mut conn = pool.acquire().await.unwrap();
    let block = state.book().cursor().block;
    let carries = olobook_indexer::store::carries::at(&mut conn, (dep, block))
        .await
        .unwrap();
    let full = B256::from(state.hashes().full.to_be_bytes::<32>());
    (full, state.export_snapshot(&carries).unwrap())
}

/// The encoding with each token's `metadata_block` set to 0: the block a run read its metadata at, the head of the
/// round that registered it (SYNC.md 5.3), which a later run reads at another head (ACCEPTANCE.md 1, "State"). A token
/// is found as STATE.md 8.1 encodes `BookState.tokens` (section 2): its id, then `Token`'s fields in order, the
/// metadata block last.
pub(crate) fn without_metadata_blocks(state: &DeploymentState, mut encoding: Vec<u8>) -> Vec<u8> {
    for (id, token) in state.book().tokens() {
        let mut entry = id.0.to_be_bytes().to_vec();
        entry.extend_from_slice(token.address.as_slice());
        for text in [&token.symbol, &token.name] {
            match text {
                Some(text) => {
                    entry.push(1);
                    entry.extend_from_slice(&u32::try_from(text.len()).unwrap().to_be_bytes());
                    entry.extend_from_slice(text.as_bytes());
                }
                None => entry.push(0),
            }
        }
        match token.decimals {
            Some(decimals) => entry.extend_from_slice(&[1, decimals]),
            None => entry.push(0),
        }
        entry.extend_from_slice(&token.registered_block.to_be_bytes());
        let at = encoding
            .windows(entry.len())
            .position(|w| w == entry.as_slice())
            .unwrap_or_else(|| panic!("token {} is not encoded as STATE.md 8.1 lays it out", id.0));
        encoding[at + entry.len()..at + entry.len() + 8].fill(0);
    }
    encoding
}
