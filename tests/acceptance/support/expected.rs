//! The database against an expected file's `state` and `history` (ACCEPTANCE.md 1, "Expected results"): the files
//! write each table's rows in the columns of SCHEMA.md 3 and 4, camel-cased, with nested objects for a column group
//! (`created: {block, logIndex}` for `created_block`, `created_log_index`; `queue: [b, l, s]`), names for addresses
//! (`tests/acceptance/fixtures/deployment.json`), and the take windows of STATE.md 4.1 (a table of no database: they
//! are compared with the loaded state). Every column a file gives is compared, and a column it leaves out must be one
//! [`NOT_IN_FILES`] names with its reason (a transaction hash, a process's own read), or the comparison fails.

use olobook_core::state::DeploymentState;
use olobook_core::state::types::WindowTake;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

use crate::support::dump::Rows;

/// Columns an expected file gives that SCHEMA.md does not store: the log index of a clone's and a strategy's creation
/// (SCHEMA.md 3.9 keeps their block and time).
const NOT_STORED: [&str; 2] = [
    "brokers.created_log_index",
    "flip_strategies.created_log_index",
];

/// Why a transaction hash is left out.
const TX: &str =
    "a transaction hash: the signed transaction's, which no formula of the specification gives";
/// Why a balance read is left out.
const READ: &str =
    "a process's own balance read, which ACCEPTANCE.md 1 leaves out of every comparison";
/// Why a token's metadata block is left out.
const METADATA: &str =
    "the head of the round that read the metadata (SYNC.md 5.3), which ACCEPTANCE.md 1 leaves out";

/// Columns of SCHEMA.md 3 and 4 the expected files leave out, each with why no formula of the specification gives it
/// (ACCEPTANCE.md 1). Any other column a file leaves out fails the comparison.
const NOT_IN_FILES: [(&str, &str); 17] = [
    ("batch_orders.created_tx", TX),
    ("batch_orders.last_fill_tx", TX),
    ("batch_updates.tx_hash", TX),
    ("broker_transfers.tx_hash", TX),
    ("flips.tx_hash", TX),
    ("flip_pair_events.tx_hash", TX),
    ("swaps.tx_hash", TX),
    ("market_versions.tx_hash", TX),
    ("markets.listed_tx", TX),
    ("order_events.tx_hash", TX),
    ("pool_orders.created_tx", TX),
    ("pool_orders.last_fill_tx", TX),
    ("takes.tx_hash", TX),
    ("anomalies.tx_hash", TX),
    ("book_accounts.balance", READ),
    ("book_accounts.read_block", READ),
    ("tokens.metadata_block", METADATA),
];

/// The column groups a file may give as one null (SCHEMA.md 3.5, 3.6: an order's close, last fill, queue position and
/// Saved vs taking reference), each with every column it stands for. A null of any other key covers no column, and a
/// column is covered by a group only when the group lists it, never by sharing its prefix.
const NULL_GROUPS: [(&str, &str, &[&str]); 7] = [
    (
        "pool_orders",
        "closed",
        &["closed_block", "closed_log_index", "closed_time"],
    ),
    (
        "batch_orders",
        "closed",
        &["closed_block", "closed_log_index", "closed_time"],
    ),
    (
        "pool_orders",
        "last_fill",
        &[
            "last_fill_block",
            "last_fill_log_index",
            "last_fill_sub_index",
            "last_fill_time",
            "last_fill_tx",
        ],
    ),
    (
        "batch_orders",
        "last_fill",
        &[
            "last_fill_block",
            "last_fill_log_index",
            "last_fill_sub_index",
            "last_fill_time",
            "last_fill_tx",
        ],
    ),
    (
        "pool_orders",
        "queue",
        &["queue_block", "queue_log_index", "queue_sub_index"],
    ),
    (
        "batch_orders",
        "queue",
        &["queue_block", "queue_log_index", "queue_sub_index"],
    ),
    (
        "pool_orders",
        "svt",
        &[
            "svt_best_tick",
            "svt_walk_base",
            "svt_walk_quote_exp",
            "svt_walk_quote_num",
        ],
    ),
];

/// The columns a null `key` of `table` stands for: its group's, none for a key that names no group.
fn null_group(table: &str, key: &str) -> &'static [&'static str] {
    NULL_GROUPS
        .iter()
        .find(|(t, k, _)| *t == table && *k == key)
        .map_or(&[], |(_, _, columns)| columns)
}

/// The `jsonb` columns (SCHEMA.md 3.9): compared as one value, never as a column group.
const JSON_COLUMNS: [&str; 2] = [
    "broker_delegates.market_permissions",
    "broker_delegates.inflow",
];

/// The expected files' names by lowercase address (deployment.json).
pub(crate) fn names(d: &Value) -> BTreeMap<String, String> {
    let lower = |key: &str| d[key].as_str().unwrap().to_lowercase();
    let mut names: BTreeMap<String, String> = d["actors"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, address)| (address.as_str().unwrap().to_lowercase(), name.clone()))
        .collect();
    for (name, key) in [
        ("book", "book"),
        ("router", "router"),
        ("brokerFactory", "brokerFactory"),
        ("flipFactory", "flipFactory"),
        ("C", "clone"),
        ("S", "strategy"),
        ("WETH", "weth"),
        ("QUOTE", "quote"),
        ("BASE", "base"),
    ] {
        names.insert(lower(key), name.to_owned());
    }
    names
}

fn snake(name: &str) -> String {
    let mut out = String::new();
    for c in name.chars() {
        if c.is_ascii_uppercase() {
            out.push('_');
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// A file's column name as the database's.
fn column(table: &str, name: String) -> String {
    let history = super::dump::HISTORY_TABLES.contains(&table);
    match (table, name.as_str()) {
        (_, "block") if history => "block_number".to_owned(),
        (_, "time") if history => "block_time".to_owned(),
        ("market_versions", "made_block") => "block_number".to_owned(),
        ("market_versions", "made_log_index") => "log_index".to_owned(),
        ("flip_strategies", policy) if policy.starts_with("policy_") => {
            policy.trim_start_matches("policy_").to_owned()
        }
        _ => name,
    }
}

fn flatten(table: &str, prefix: &str, row: &Map<String, Value>, out: &mut Map<String, Value>) {
    for (key, value) in row {
        let name = if prefix.is_empty() {
            snake(key)
        } else {
            format!("{prefix}_{}", snake(key))
        };
        match value {
            Value::Object(group) if !JSON_COLUMNS.contains(&format!("{table}.{name}").as_str()) => {
                flatten(table, &name, group, out);
            }
            Value::Array(parts) if name == "queue" => {
                for (part, field) in parts.iter().zip(["block", "log_index", "sub_index"]) {
                    out.insert(format!("queue_{field}"), part.clone());
                }
            }
            other => {
                out.insert(column(table, name), other.clone());
            }
        }
    }
}

/// One value in the form both sides compare in: numbers as decimal strings, hex lowercase.
fn canonical(value: &Value) -> Value {
    match value {
        Value::Number(n) => Value::String(n.to_string()),
        Value::String(s) if s.starts_with("0x") => Value::String(s.to_lowercase()),
        other => other.clone(),
    }
}

/// The columns of `expected` that `actual` does not match; `Err` when a column is neither stored nor known unstored.
fn differences(
    table: &str,
    expected: &Map<String, Value>,
    actual: &Map<String, Value>,
) -> Vec<String> {
    let mut out = Vec::new();
    for (key, value) in expected {
        match actual.get(key) {
            Some(found) if canonical(found) == canonical(value) => {}
            Some(found) => out.push(format!("{key}: {found} (expected {value})")),
            None if value.is_null() => {
                // a group the file gives as null: every column the group lists is null
                let group = null_group(table, key);
                assert!(!group.is_empty(), "{table}: no column {key}");
                for c in group {
                    match actual.get(*c) {
                        Some(Value::Null) => {}
                        Some(v) => out.push(format!("{c}: {v} (expected null)")),
                        None => panic!("{table}: no column {c} of the group {key}"),
                    }
                }
            }
            None => assert!(
                NOT_STORED.contains(&format!("{table}.{key}").as_str()),
                "{table}: no column {key}"
            ),
        }
    }
    out
}

/// Asserts every column of the table's database rows is one the file's row gives (a group given as null covers the
/// columns [`NULL_GROUPS`] lists for it), or one [`NOT_IN_FILES`] names.
fn assert_covered(table: &str, expected: &Map<String, Value>, actual: &Rows, what: &str) {
    let Some(columns) = actual.first() else {
        return;
    };
    let grouped: Vec<&str> = expected
        .iter()
        .filter(|(_, v)| v.is_null())
        .flat_map(|(k, _)| null_group(table, k).iter().copied())
        .collect();
    let left: Vec<String> = columns
        .keys()
        .filter(|c| !expected.contains_key(*c) && !grouped.contains(&c.as_str()))
        .map(|c| format!("{table}.{c}"))
        .filter(|c| !NOT_IN_FILES.iter().any(|(listed, _)| listed == c))
        .collect();
    assert!(
        left.is_empty(),
        "{what}: the file leaves out {left:?}, which no reason excuses"
    );
}

/// The database's rows with every address replaced by its name.
fn named(rows: &Rows, names: &BTreeMap<String, String>) -> Rows {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|(k, v)| {
                    let v = match v.as_str().and_then(|s| names.get(&s.to_lowercase())) {
                        Some(name) => Value::String(name.clone()),
                        None => v.clone(),
                    };
                    (k.clone(), v)
                })
                .collect()
        })
        .collect()
}

/// Asserts the table's database rows are the file's rows, one for one.
pub(crate) fn assert_table(
    table: &str,
    file: &Value,
    actual: &Rows,
    names: &BTreeMap<String, String>,
    what: &str,
) {
    let rows: Vec<&Map<String, Value>> = match file {
        Value::Object(row) => vec![row],
        Value::Array(rows) => rows.iter().map(|r| r.as_object().unwrap()).collect(),
        other => panic!("{what}: {table} is {other}"),
    };
    let mut left = named(actual, names);
    for row in rows {
        let mut expected = Map::new();
        flatten(table, "", row, &mut expected);
        assert_covered(table, &expected, actual, what);
        let found = left
            .iter()
            .position(|a| differences(table, &expected, a).is_empty());
        match found {
            Some(i) => {
                left.remove(i);
            }
            None => {
                let nearest = left
                    .iter()
                    .map(|a| differences(table, &expected, a))
                    .min_by_key(Vec::len);
                panic!("{what}: {table} has no row {expected:?}; nearest differs in {nearest:?}");
            }
        }
    }
    assert!(left.is_empty(), "{what}: {table} has extra rows {left:?}");
}

/// Asserts every table of the file's `state` and `history` (but `take_windows`) against `tables`.
pub(crate) fn assert_tables(
    file: &Value,
    tables: &BTreeMap<String, Rows>,
    names: &BTreeMap<String, String>,
    what: &str,
) {
    for part in ["state", "history"] {
        for (table, rows) in file[part].as_object().unwrap() {
            if table == "take_windows" {
                continue;
            }
            let actual = tables
                .get(table)
                .unwrap_or_else(|| panic!("{what}: no dump of {table}"));
            assert_table(table, rows, actual, names, what);
        }
    }
}

fn window_take(take: &WindowTake) -> Value {
    let ordinal = (u128::from(take.ordinal.block) << 40)
        | (u128::from(take.ordinal.log_index) << 16)
        | u128::from(take.ordinal.sub_index);
    json!({
        "ordinal": ordinal.to_string(),
        "time": take.time,
        "version": take.version.0,
        "isBuy": take.is_buy,
        "base": take.base.to_string(),
        "quote": take.quote.to_string(),
        "fee": take.fee.to_string(),
        "firstTick": take.first_tick.0,
        "lastTick": take.last_tick.0,
    })
}

/// Asserts the state's take windows are the file's `state.take_windows` (a market without one has an empty window).
pub(crate) fn assert_windows(file: &Value, state: &DeploymentState, what: &str) {
    let ours: BTreeMap<u64, Value> = state
        .book()
        .windows()
        .map(|(market, window)| {
            (
                u64::from(market.0),
                json!({
                    "takes": window.takes.iter().map(window_take).collect::<Vec<_>>(),
                    "before": window.before.as_ref().map(window_take),
                }),
            )
        })
        .collect();
    let empty = json!({ "takes": [], "before": null });
    let expected = file["state"]["take_windows"].as_array().unwrap();
    for window in expected {
        let market = window["marketId"].as_u64().unwrap();
        let theirs = json!({ "takes": window["takes"], "before": window["before"] });
        assert_eq!(
            ours.get(&market).unwrap_or(&empty),
            &theirs,
            "{what}: the take window of market {market}"
        );
    }
    for market in ours.keys() {
        assert!(
            expected
                .iter()
                .any(|w| w["marketId"].as_u64() == Some(*market)),
            "{what}: a window of market {market} the file does not have"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    /// Spec: ACCEPTANCE 1 (a column an expected file leaves out fails the comparison unless a listed reason excuses
    /// it): a null of a key that names no group covers no column, not even one that starts with the key
    #[test]
    #[should_panic(expected = "leaves out")]
    fn a_null_covers_no_column_by_its_prefix() {
        let expected = row(json!({ "rest": null }));
        let actual = vec![row(json!({ "rest_tick": 1 }))];
        assert_covered("flips", &expected, &actual, "the test");
    }

    /// Spec: ACCEPTANCE 1: a null group covers the columns it lists, and only those
    #[test]
    fn a_null_group_covers_its_listed_columns_only() {
        let expected = row(json!({ "last_fill": null }));
        let listed = row(json!({
            "last_fill_block": null, "last_fill_log_index": null, "last_fill_sub_index": null,
            "last_fill_time": null, "last_fill_tx": null,
        }));
        assert_covered("pool_orders", &expected, &vec![listed.clone()], "the test");
        let mut more = listed;
        more.insert("last_fill_extra".to_owned(), Value::Null);
        let covered = std::panic::catch_unwind(|| {
            assert_covered("pool_orders", &expected, &vec![more], "the test");
        });
        assert!(
            covered.is_err(),
            "a column the group does not list is left out"
        );
    }
}
