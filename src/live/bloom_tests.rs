//! Tests of the logs bloom (SYNC.md 10.4, "The logs bloom") against two blocks of Robinhood Chain (4663), read from a
//! public node: block 137,851,795, with one log of Paxos's USDG token, and block 137,851,796, whose logs are other
//! contracts': none of USDG, the chain's WETH, Ethena's USDe or the NVDA stock token; and the test by address and event
//! against every event of the catalogue (EVENTS.md 3), read from the document.

use super::*;
use crate::fetch::plan::{self, Created};
use alloy_primitives::{Address, address};
use olobook_core::state::{Emitter, FlipFactory, Sources};
use serde_json::json;

const USDG: Address = address!("0x5fc5360d0400a0fd4f2af552add042d716f1d168");
const TOKENS: [Address; 4] = [
    USDG,
    address!("0x0bd7d308f8e1639fab988df18a8011f41eacad73"),
    address!("0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34"),
    address!("0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec"),
];
/// The topic 0 of block 137,851,795's log of USDG: `Transfer(address,address,uint256)`.
const TOPIC: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

/// WITH_LOG: block 137,851,795's logsBloom, in parts
const WITH_LOG: [&str; 6] = [
    "000000000000000000000000000800000000000090000000000000000000000000000000000000000000000000000000",
    "000800000400000000000000000000000000000002004000000000080000000000000000000000200000000000000000",
    "010000000000000000000000050000000000000000001000000000100000010001000000000000000000000000000000",
    "000800000000000000000000000000000000000000000000000080200000000000000000000000000000000000000000",
    "00000402000000000000000020000000000000000000000000000000000000000000e004000000000040000011000000",
    "00000000000000000000000002000000",
];

/// WITHOUT: block 137,851,796's logsBloom, in parts
const WITHOUT: [&str; 6] = [
    "000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000",
    "000000000400040000000000000000000000000000004000000002080000000000000000000000200000000000000000",
    "000000000000000000000000000000000000000000004000000000100000000000000000000080000000000000001000",
    "000800000100000000000000000000000000000000000000000000200000000000000000000000000000000000000000",
    "000004020000000000000000000000000000000000000001000000004000000800000000000000000040000001000000",
    "00000000000000040000040002000000",
];

fn bloom(parts: &[&str]) -> Bloom {
    format!("0x{}", parts.concat()).parse().unwrap()
}

fn token_log() -> RpcLog {
    serde_json::from_value(json!({ "address": USDG, "topics": [TOPIC], "data": "0x",
        "blockNumber": "0x8377393", "blockHash": B256::repeat_byte(1), "logIndex": "0x0",
        "transactionHash": B256::repeat_byte(2), "transactionIndex": "0x0", "removed": false }))
    .unwrap()
}

/// Spec: SYNC 10.4 ("The logs bloom": a block whose bloom holds no address of a kind of contract, or none of its events,
/// has none of their logs; a bloom never leaves out the emitter or the topic 0 of its block's logs); expected values
/// from Robinhood Chain's blocks 137,851,795 (a `Transfer` of USDG) and 137,851,796 (no log of the four tokens), read
/// from a public node
#[test]
fn a_real_bloom_holds_its_logs_emitter_and_event_and_rules_out_a_block_without() {
    let of = |kind: Emitter, addresses: &[Address]| [(kind, addresses.to_vec())];
    assert!(may_hold(&bloom(&WITH_LOG), &of(Emitter::Token, &[USDG])));
    assert!(!may_hold(&bloom(&WITH_LOG), &of(Emitter::Book, &[USDG])));
    assert!(!may_hold(&bloom(&WITHOUT), &of(Emitter::Token, &TOKENS)));
    assert!(!may_hold(&bloom(&WITH_LOG), &of(Emitter::Token, &[])));
    assert!(!may_hold(&bloom(&WITH_LOG), &[]));
}

const BOOK: Address = Address::repeat_byte(0xb0);
const ROUTERS: [Address; 2] = [Address::repeat_byte(0x01), Address::repeat_byte(0x02)];
const BROKER_FACTORIES: [Address; 2] = [Address::repeat_byte(0x03), Address::repeat_byte(0x04)];
const FLIP_FACTORIES: [Address; 2] = [Address::repeat_byte(0x05), Address::repeat_byte(0x06)];
const CLONES: [Address; 2] = [Address::repeat_byte(0x07), Address::repeat_byte(0x08)];
const STRATEGIES: [Address; 2] = [Address::repeat_byte(0x09), Address::repeat_byte(0x0a)];

/// The events of EVENTS.md 3.1, 3.2, 3.4 and 3.5: each row's topic 0, with the addresses above of its emitter, which the
/// row's first column or its section names.
fn catalogue() -> Vec<(&'static [Address], B256)> {
    let mut section = "";
    let mut events = Vec::new();
    for line in include_str!("../../docs/EVENTS.md").lines() {
        if line.starts_with('#') {
            section = line;
        }
        let cells: Vec<&str> = line.split('|').map(str::trim).collect();
        let topic = |cell: &&str| cell.trim_matches('`').parse::<B256>().ok();
        let (emitter, topic0) = match cells.as_slice() {
            ["", _, topic0, _, ""] if section.starts_with("### 3.") => (section, topic(topic0)),
            ["", emitter, _, topic0, _, ""] => (*emitter, topic(topic0)),
            _ => continue,
        };
        let addresses: &[Address] = match emitter {
            "### 3.1 Book (emitter `book`)" => &[BOOK],
            "### 3.2 Routers (emitter: a listed router)" => &ROUTERS,
            "a listed BrokerFactory" => &BROKER_FACTORIES,
            "clone" => &CLONES,
            "a listed FlipStrategyFactory" => &FLIP_FACTORIES,
            "strategy" => &STRATEGIES,
            _ => continue,
        };
        events.extend(topic0.map(|topic0| (addresses, topic0)));
    }
    events
}

/// Spec: SYNC 10.4 ("The logs bloom": a block is ruled out unless its bloom holds an address of a kind and an event of
/// that kind), EVENTS 3 (every event each kind logs)
#[test]
fn each_kind_of_contract_passes_with_every_event_of_its_own_alone() {
    let serving = |address, broker_factory| FlipFactory {
        address,
        broker_factory,
    };
    let [first, second] = FLIP_FACTORIES;
    let contracts = Contracts {
        book: BOOK,
        sources: Sources {
            routers: ROUTERS.into(),
            broker_factories: BROKER_FACTORIES.into(),
            flip_factories: vec![
                serving(first, BROKER_FACTORIES[0]),
                serving(second, BROKER_FACTORIES[1]),
            ],
        },
    };
    let created = Created {
        clones: CLONES.into(),
        strategies: STRATEGIES.into(),
    };
    let emitters = plan::emitters(&contracts, &created);
    let passes = |address: Address, event: B256| {
        let mut bloom = Bloom::ZERO;
        bloom.accrue_raw_log(address, &[event]);
        may_hold(&bloom, &emitters)
    };
    let events = catalogue();
    // 26 of the book, a router's two for a trade and its Swept, a creation of each factory, 11 of a clone, 5 of a strategy
    assert_eq!(events.len(), 26 + 3 + 2 + 11 + 5);
    let ours: BTreeSet<Address> = (events.iter()).flat_map(|(own, _)| *own).copied().collect();
    assert_eq!(ours.len(), 11);
    for (own, event) in &events {
        for address in &ours {
            let expected = own.contains(address);
            assert_eq!(passes(*address, *event), expected, "{event} of {address}");
        }
        assert!(!passes(USDG, *event), "{event} of a contract not read");
    }
    for address in ours {
        assert!(!passes(address, B256::repeat_byte(0x5a)), "another event");
    }
}

/// Spec: SYNC 10.4 ("The logs bloom": the self-check, each emitter and topic of the logs read held by the block's
/// bloom); expected values from Robinhood Chain's blocks 137,851,795 and 137,851,796, read from a public node
#[test]
fn the_self_check_names_what_a_bloom_leaves_out() {
    let log = token_log();
    assert_eq!(
        first_left_out(&bloom(&WITH_LOG), std::slice::from_ref(&log)),
        None
    );
    assert!(
        first_left_out(&bloom(&WITHOUT), std::slice::from_ref(&log))
            .is_some_and(|what| what.contains("emitter"))
    );
    let mut other = log;
    other.topics.push(B256::repeat_byte(0x5a));
    assert!(first_left_out(&bloom(&WITH_LOG), &[other]).is_some_and(|what| what.contains("topic")));
}

/// Spec: SYNC 10.4 ("The logs bloom": once a self-check fails, the gate is off for its chain for the rest of the
/// process), CONFIG 3.4 (`live.logs_bloom`, off by default)
#[test]
fn a_gate_turned_off_stays_off_for_its_chain_only() {
    assert_eq!(LogsBloom::of(4663, false), None);
    let gate = LogsBloom::of(4663, true).unwrap();
    let other = LogsBloom::of(8453, true).unwrap();
    assert!(gate.active() && other.active());
    gate.missed();
    assert!(!gate.active());
    assert!(!LogsBloom::of(4663, true).unwrap().active());
    assert!(other.active());
}
