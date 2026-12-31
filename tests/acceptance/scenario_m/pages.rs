//! Every account's history page by page (ACCEPTANCE.md 8, Me; API.md 6.3, 1.6): by every filter and in pages of several
//! sizes, the rows are those of the whole list that API.md's own words keep, none twice and none left out.

use alloy_primitives::Address;
use serde_json::{Value, json};

use super::agree::{address, page, read};
use super::script::{Clones, Script};

/// What a filter asks of a history: a market, or a pair with its market's id when it has one.
#[derive(Clone, Copy, Debug)]
enum Filter {
    All,
    Market(u64),
    Pair([Address; 2], Option<u64>),
}

impl Filter {
    fn query(self) -> String {
        match self {
            Filter::All => String::new(),
            Filter::Market(id) => format!("&market={id}"),
            Filter::Pair([base, quote], _) => format!("&base={base:#x}&quote={quote:#x}"),
        }
    }

    /// API.md 6.3, "Filters": a row by its market, or by that of one of its takes; of a pair, also by its two tokens.
    fn keeps(self, row: &Value) -> bool {
        let takes = row["swap"]["takes"].as_array().into_iter().flatten();
        let mut markets = takes.chain([row]).filter_map(|of| of["marketId"].as_u64());
        match self {
            Filter::All => true,
            Filter::Market(id) => markets.any(|market| market == id),
            Filter::Pair(pair, id) => {
                let tokens = ["tokenIn", "tokenOut"].map(|side| &row["swap"][side]);
                let of_the_pair = tokens.iter().all(|token| token.is_string()) && {
                    let tokens = tokens.map(address);
                    tokens == pair || tokens == [pair[1], pair[0]]
                };
                of_the_pair || markets.any(|market| Some(market) == id)
            }
        }
    }
}

/// A row by its key and kind, without its cursor, which carries the filter.
fn named(row: &Value) -> Value {
    json!([
        row["kind"],
        row["block"],
        row["logIndex"],
        row["subIndex"],
        row["seq"]
    ])
}

/// The histories of the script's accounts from the process at `base`.
pub(super) async fn are_the_whole_lists(base: &str, script: &Script<'_>, clones: &Clones) {
    let (b, q, w) = (script.base, script.quote, script.weth);
    let filters = [
        Filter::All,
        Filter::Market(1),
        Filter::Market(2),
        Filter::Market(3),
        Filter::Pair([b, q], Some(3)),
        Filter::Pair([b, w], Some(2)),
        Filter::Pair([w, q], Some(1)),
        Filter::Pair([q, script.parts.unlisted], None),
    ];
    // how many swaps each filter kept
    let mut swaps = [0; 8];
    let wallets = [script.w1, script.w2, script.z, script.parts.z2, script.o];
    for account in wallets.into_iter().chain([clones.c1]) {
        let list = format!("accounts/{account:#x}/history");
        let whole = read(base, &format!("{list}?limit=1000")).await;
        for (filter, swaps) in filters.into_iter().zip(&mut swaps) {
            let kept = page(&whole, "rows").iter().filter(|row| filter.keeps(row));
            let kept: Vec<&Value> = kept.collect();
            *swaps += kept.iter().filter(|row| row["kind"] == "swap").count();
            let kept: Vec<Value> = kept.into_iter().map(named).collect();
            for limit in [1, 3, 7] {
                let first = format!("{list}?limit={limit}{}", filter.query());
                let (mut seen, mut before) = (Vec::new(), String::new());
                loop {
                    let answer = read(base, &format!("{first}{before}")).await;
                    seen.extend(answer["rows"].as_array().unwrap().iter().map(named));
                    let Some(next) = answer["next"].as_str() else {
                        break;
                    };
                    before = format!("&before={next}");
                }
                assert_eq!(seen, kept, "{account:#x}: {filter:?} by {limit}");
            }
        }
    }
    // each filter kept some and left others out, WETH/QUOTE by its tokens alone, since no trade took of its market
    assert_eq!(swaps[1], 0, "{swaps:?}");
    let [all, _, narrower @ ..] = swaps;
    assert!(
        narrower.iter().all(|kept| (1..all).contains(kept)),
        "{swaps:?}"
    );
}
