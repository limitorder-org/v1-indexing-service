//! Scenario M (ACCEPTANCE.md 8): several routers, BrokerFactories and FlipStrategyFactories, and several strategies of
//! one clone. Its script (`script.rs`, and its trades through the router that logs events in `trades.rs`) runs here on the
//! chain alone, where what each strategy says of its pairs is what the steps are built to leave; `runs.rs` runs it beside
//! the service (its processes in `processes.rs`), and `agree.rs`, and `traded.rs` for those trades, hold what the service
//! says to it.

mod agree;
mod hostile;
mod pages;
mod processes;
mod runs;
mod script;
mod traded;
mod trades;

use alloy_primitives::{Address, U256, keccak256};
use serde_json::{Value, json};

use crate::support::anvil::{Anvil, Fixture};
use crate::support::strategy::{Legs, leg_pair_of, pair_of};
use script::{Clones, LEG, PAIRS, Placed, Script, X2, Y, Y2};

/// The logs of `receipt` that are a `Flipped`, by their emitter, in order.
fn flipped(receipt: &Value) -> Vec<Address> {
    let topic = format!("{:#x}", keccak256("Flipped(address,uint32,uint256)"));
    receipt["logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|l| l["topics"][0] == topic.as_str())
        .map(|l| l["address"].as_str().unwrap().parse().unwrap())
        .collect()
}

/// How many of `receipt`'s logs the book emitted.
fn book_logs(receipt: &Value, book: Address) -> usize {
    let book = format!("{book:#x}");
    let logs = receipt["logs"].as_array().unwrap();
    logs.iter()
        .filter(|l| l["address"] == book.as_str())
        .count()
}

/// `strategy`'s pair `pair_id` is live at `placed`'s positions and ticks, and both positions are bound to it.
async fn holds(
    anvil: &Anvil,
    script: &Script<'_>,
    strategy: Address,
    pair_id: u32,
    placed: Placed,
) {
    let legs = Legs {
        bid_pos: placed.bid.0,
        ask_pos: placed.ask.0,
        bid_tick: placed.bid.1,
        ask_tick: placed.ask.1,
    };
    assert_eq!(
        pair_of(anvil, strategy, script.c, pair_id).await,
        Some(legs),
        "pair {pair_id} of {strategy:#x}"
    );
    for pos in [placed.bid.0, placed.ask.0] {
        assert_eq!(
            leg_pair_of(anvil, strategy, script.c, pos).await,
            Some(pair_id),
            "position {pos} of {strategy:#x}"
        );
    }
}

/// M5's order: `Y`'s, where `X`'s bid leg was, filled; and each strategy takes it for its own pair's leg.
async fn one_order_two_pairs(anvil: &Anvil, script: &Script<'_>, clones: &Clones) {
    let [s1, s2, _] = clones.strategies;
    holds(anvil, script, s1, 0, PAIRS[0]).await;
    holds(anvil, script, s2, 1, Y).await;
    let (owner, open, filled) = script.order(Y.bid.0).await;
    assert_eq!(owner, clones.c1);
    assert_eq!(open, U256::ZERO);
    assert!(!filled.is_zero());
}

/// M6a or M6b: the first of the two flips claims the order's fills into its pair's other leg, and the second finds
/// nothing to flip and logs nothing.
async fn one_flip_gets_the_fills(
    script: &Script<'_>,
    (first, first_pair, grows): (Address, u32, u32),
    (second, second_pair): (Address, u32),
) {
    let before = script.order(grows).await.1;
    let receipt = script.flip(first, first_pair).await;
    assert_eq!(flipped(&receipt), [first]);
    assert!(script.order(grows).await.1 > before);
    assert_eq!(script.order(Y.bid.0).await.2, U256::ZERO);
    let receipt = script.flip(second, second_pair).await;
    assert_eq!(receipt["logs"], json!([]));
}

/// Spec: ACCEPTANCE 8 (M1 to M7, "The chain agrees"); EVENTS 5.6 ("Pairs and legs"); ALGORITHMS 7.3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_script_leaves_each_strategy_the_pairs_it_is_built_to() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let mut script = Script::new(&anvil, &fixture).await;
    script.list_market().await;
    script.m1().await;
    let clones = script.m2().await;
    assert_ne!(clones.c1, clones.c2);
    let [s1, s2, s3] = clones.strategies;

    script.m3(&clones).await;
    for (strategy, pair) in clones.strategies.into_iter().zip(PAIRS) {
        holds(&anvil, &script, strategy, 0, pair).await;
    }
    // one take a router a transaction
    let takes = script
        .m4()
        .await
        .map(|receipt| book_logs(&receipt, script.book));
    assert_eq!(takes, [1, 1, 2, 2]);
    assert_eq!(script.m4b(&clones).await.len(), 15);
    script.m5(&clones).await;
    one_order_two_pairs(&anvil, &script, &clones).await;

    let after_m5: String = anvil.call("evm_snapshot", json!([])).await;
    // a: X, then Y
    one_flip_gets_the_fills(&script, (s1, 0, PAIRS[0].ask.0), (s2, 1)).await;
    // c, after a: both bid legs' fills go into one ask order, which the swap's take empties
    let receipt = script.m6c(&clones).await;
    assert_eq!(flipped(&receipt), [s1, s2]);
    holds(&anvil, &script, s1, 1, X2).await;
    holds(&anvil, &script, s2, 2, Y2).await;
    let (owner, open, filled) = script.order(X2.ask.0).await;
    assert_eq!((owner, open), (clones.c1, U256::ZERO));
    // what both flips added to it, on top of the leg `Y'` placed
    assert!(filled > U256::from(2 * LEG));

    let reverted: bool = anvil.call("evm_revert", json!([after_m5])).await;
    assert!(reverted);
    // b: from the same block, Y, then X
    one_flip_gets_the_fills(&script, (s2, 1, Y.ask.0), (s1, 0)).await;

    let (c3, s4) = script.m7().await;
    assert!(![clones.c1, clones.c2].contains(&c3));
    assert!(![s1, s2, s3].contains(&s4));
}
