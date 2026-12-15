//! The fixture is calibrated (ACCEPTANCE.md 1): replayed on a fresh chain, every scenario transaction lands where the
//! expected files place it and logs exactly what was frozen, which is what ACCEPTANCE.md's tables list.

use crate::support::actions::{Abi, Tx, abi_call};
use crate::support::anvil::{Anvil, Fixture, expected, quantity};
use alloy_primitives::{Address, U256, hex, keccak256};
use serde_json::{Value, json};

/// The logs of a receipt as `logs.json` keeps them: index, emitter's name, topics, data.
fn logs_of(fixture: &Fixture, receipt: &Value) -> Vec<(u64, String, Value, Value)> {
    receipt["logs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|log| {
            (
                quantity(log["logIndex"].as_str().unwrap()),
                fixture.name_of(log["address"].as_str().unwrap()),
                log["topics"].clone(),
                log["data"].clone(),
            )
        })
        .collect()
}

fn frozen(row: &Value) -> Vec<(u64, String, Value, Value)> {
    row["logs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|log| {
            (
                log["logIndex"].as_u64().unwrap(),
                log["emitter"].as_str().unwrap().to_owned(),
                log["topics"].clone(),
                log["data"].clone(),
            )
        })
        .collect()
}

fn read_expected(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(expected().join(name)).unwrap()).unwrap()
}

/// Spec: ACCEPTANCE 1 (the receipts of a run equal the calibrated fixture), 2 (one transaction a block, A15 two)
#[tokio::test]
async fn scenario_a_replays_as_frozen() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let a = read_expected("A.json");
    let rows = fixture.logs["a"].as_array().unwrap();
    for (row, block) in rows.iter().zip(fixture.prologue_last_block() + 1..) {
        let label = row["label"].as_str().unwrap();
        let receipt = anvil.send(fixture.step(label)).await;
        assert_eq!(
            quantity(receipt["blockNumber"].as_str().unwrap()),
            block,
            "{label}'s block"
        );
        assert_eq!(logs_of(&fixture, &receipt), frozen(row), "{label}'s logs");
        if let Some(at) = a["blocks"].get(label) {
            assert_eq!(
                at["block"].as_u64(),
                Some(block),
                "A.json's block of {label}"
            );
            let mined = anvil.block(block).await;
            assert_eq!(
                at["time"].as_u64(),
                Some(quantity(mined["timestamp"].as_str().unwrap())),
                "{label}'s time"
            );
        }
    }
}

/// Spec: ACCEPTANCE 1, 3 (X after A7 is final, its two transactions in one block; X' replaces it)
#[tokio::test]
async fn scenario_b_block_x_and_its_replacement_replay_as_frozen() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let b = read_expected("B.json");
    let lag = fixture.params["anvil"]["finalLag"].as_u64().unwrap();
    let rows = fixture.logs["b-x"].as_array().unwrap();
    let (prefix, x_rows) = rows.split_at(rows.len() - 2);
    for row in prefix {
        let receipt = anvil
            .send(fixture.step(row["label"].as_str().unwrap()))
            .await;
        assert_eq!(logs_of(&fixture, &receipt), frozen(row));
    }
    anvil.mine(lag).await;
    anvil.automine(false).await;
    let mut hashes = Vec::new();
    for row in x_rows {
        hashes.push(
            anvil
                .submit(fixture.step(row["label"].as_str().unwrap()))
                .await,
        );
    }
    anvil.mine(1).await;
    anvil.automine(true).await;
    let x = anvil.head().await;
    assert_eq!(b["blocks"]["X"]["block"].as_u64(), Some(x), "B.json's X");
    let mined_x = anvil.block(x).await;
    assert_eq!(
        b["blocks"]["X"]["time"].as_u64(),
        Some(quantity(mined_x["timestamp"].as_str().unwrap())),
        "B.json's time of X"
    );
    for (row, hash) in x_rows.iter().zip(&hashes) {
        let receipt = anvil.receipt(hash).await;
        assert_eq!(quantity(receipt["blockNumber"].as_str().unwrap()), x);
        assert_eq!(logs_of(&fixture, &receipt), frozen(row));
    }
    let orphan = anvil.block(x).await["hash"].clone();
    let replacement = &fixture.logs["b-reorg"][0];
    anvil
        .reorg(1, &[fixture.step(replacement["label"].as_str().unwrap())])
        .await;
    let mined = anvil.block(x).await;
    assert_ne!(mined["hash"], orphan, "X was replaced");
    let receipt = anvil
        .receipt(mined["transactions"][0].as_str().unwrap())
        .await;
    assert_eq!(logs_of(&fixture, &receipt), frozen(replacement));
}

/// Spec: ACCEPTANCE 1, 4 (after S: C1, W1's ask, then C2, W2's take of all of it through the router, one a block)
#[tokio::test]
async fn scenario_c_tail_replays_as_frozen() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    anvil.send(fixture.step("D1")).await;
    let rows = fixture.logs["c"].as_array().unwrap();
    let labels: Vec<&str> = rows.iter().map(|r| r["label"].as_str().unwrap()).collect();
    assert_eq!(labels, ["C1", "C2"]);
    for row in rows {
        let receipt = anvil
            .send(fixture.step(row["label"].as_str().unwrap()))
            .await;
        assert_eq!(
            quantity(receipt["blockNumber"].as_str().unwrap()),
            row["block"].as_u64().unwrap(),
            "{}'s block",
            row["label"]
        );
        assert_eq!(
            logs_of(&fixture, &receipt),
            frozen(row),
            "{}'s logs",
            row["label"]
        );
    }
}

/// Sends `tx` with `value` wei, waits for its block and returns its receipt, which must show success.
async fn sent(anvil: &Anvil, tx: &Tx, value: U256) -> Value {
    let mut json = tx.json();
    json["value"] = json!(format!("{value:#x}"));
    let hash: String = anvil.call("eth_sendTransaction", json!([json])).await;
    anvil.receipt(&hash).await
}

/// Spec: ACCEPTANCE 1 (the router's WETH logs every Transfer and Approval, as mainnet's WETH9 does); EVENTS 3.6
#[tokio::test]
async fn the_prologues_weth_logs_its_approvals_and_transfers() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let address = |value: &Value| value.as_str().unwrap().parse::<Address>().unwrap();
    let weth = address(&fixture.deployment["weth"]);
    let w1 = address(&fixture.deployment["actors"]["W1"]);
    let w2 = address(&fixture.deployment["actors"]["W2"]);
    let amount = U256::from(1_234_567_890_123_u64);
    let call = |from: Address, signature: &str, args: Vec<Abi>, what: &'static str| Tx {
        from,
        to: Some(weth),
        data: abi_call(signature, args),
        what,
    };
    let topic = |text: &[u8]| format!("0x{}", hex::encode(text));
    let word = |a: Address| format!("0x{:0>64}", hex::encode(a));
    let log = |event: &str| {
        let topics = json!([topic(keccak256(event).as_slice()), word(w1), word(w2)]);
        let data = json!(topic(&amount.to_be_bytes::<32>()));
        vec![(0, "weth".to_owned(), topics, data)]
    };

    // W1 wraps, allows W2 the amount, and W2 moves it from W1 to itself
    sent(&anvil, &call(w1, "deposit()", vec![], "wrap"), amount).await;
    let allowed = call(
        w1,
        "approve(address,uint256)",
        vec![Abi::address(w2), Abi::Word(amount)],
        "approve",
    );
    let receipt = sent(&anvil, &allowed, U256::ZERO).await;
    assert_eq!(
        logs_of(&fixture, &receipt),
        log("Approval(address,address,uint256)"),
        "WETH logs its Approval"
    );
    let moved = call(
        w2,
        "transferFrom(address,address,uint256)",
        vec![Abi::address(w1), Abi::address(w2), Abi::Word(amount)],
        "transferFrom",
    );
    let receipt = sent(&anvil, &moved, U256::ZERO).await;
    assert_eq!(
        logs_of(&fixture, &receipt),
        log("Transfer(address,address,uint256)"),
        "WETH logs its Transfer"
    );
}
