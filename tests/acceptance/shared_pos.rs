//! An order's pair where two pairs hosted in one transaction name its position (EVENTS.md 5.6, "An order's pair"),
//! on the acceptance chain's shipping contracts: the open order names the pair that lists it as its leg (API.md 3.1,
//! 6.7).

use alloy_primitives::U256;
use serde_json::{Value, json};

use crate::support::actions::{Abi, abi_call};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::service::{self, Options, Process};

/// One pair's 44 bytes, as `hostPairs` reads them: each leg `pos u32 | tick u32 | amount u112`, the bid's first.
fn pair(bid: (u32, u32, u128), ask: (u32, u32, u128)) -> Vec<u8> {
    let mut out = Vec::new();
    for (pos, tick, amount) in [bid, ask] {
        out.extend(pos.to_be_bytes());
        out.extend(tick.to_be_bytes());
        out.extend(&amount.to_be_bytes()[2..]);
    }
    out
}

/// Sends scenario A up to A15a, then in A15a's place three pairs in one `hostPairs`, two of them naming position 10.
/// The block it mined.
async fn hosted(anvil: &Anvil, fixture: &Fixture) -> u64 {
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        let label = label.as_str().unwrap();
        if label == "A15a" {
            break;
        }
        anvil.send(fixture.step(label)).await;
    }
    // the market's word, as A15a's `hostPairs(c, pairs, flags)` passes it
    let step = fixture.step("A15a");
    let data = alloy_primitives::hex::decode(step["data"].as_str().unwrap()).unwrap();
    let market = U256::from_be_slice(&data[4..36]);
    let (bid_tick, ask_tick) = (26_150_300_u32, 26_151_300_u32);
    let (bid, ask) = (50_000_000_000_000_000_u128, 4_000_000_000_000_000_u128);
    let mut pairs = pair((9, bid_tick, bid), (10, ask_tick, 0));
    pairs.extend(pair((11, bid_tick, bid), (10, ask_tick, ask)));
    pairs.extend(pair((12, bid_tick, bid), (13, ask_tick, ask)));
    let call = abi_call(
        "hostPairs(uint256,bytes,uint8)",
        vec![Abi::Word(market), Abi::Bytes(pairs), Abi::uint(0)],
    );
    let sent = json!({
        "from": step["from"], "to": step["to"],
        "data": format!("0x{}", alloy_primitives::hex::encode(call)),
    });
    let receipt = anvil.send(&sent).await;
    let block = receipt["blockNumber"].as_str().unwrap();
    u64::from_str_radix(block.trim_start_matches("0x"), 16).unwrap()
}

/// The legs at `pos` of the live pairs, each with its pair's id.
fn legs_at(pairs: &Value, pos: u64) -> Vec<(&Value, &Value)> {
    (pairs.as_array().unwrap().iter())
        .flat_map(|p| [(&p["pairId"], &p["bid"]), (&p["pairId"], &p["ask"])])
        .filter(|(_, leg)| leg["pos"] == pos)
        .collect()
}

/// Spec: EVENTS 5.6 (an order's pair is the pair whose log bound it), API 3.1 (`pair`), 6.7 (a live pair's legs), STATE
/// 8.6 (the pair an order was placed for is state: an import has it without the pair's logs)
#[tokio::test]
async fn an_order_at_a_position_two_pairs_name_is_of_the_pair_that_lists_it() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let block = hosted(&anvil, &fixture).await;
    let dir = service::scratch("shared-pos");
    let database = service::database_url(&db);
    let config = service::config(&fixture, (&anvil.url, &database), &Options::default());
    let process = Process::start(&config, &[], &dir.join("log")).await;
    service::wait_for_synced(&process.base, block).await;

    let owner = fixture.step("A15a")["from"].as_str().unwrap().to_owned();
    let accounts = format!("{}/v1/31337/accounts/{owner}", process.base);
    let (status, orders) = service::get(&format!("{accounts}/orders?limit=1000")).await;
    assert_eq!(status, 200, "{orders}");
    let (status, pairs) = service::get(&format!("{accounts}/pairs")).await;
    assert_eq!(status, 200, "{pairs}");

    let listed = legs_at(&pairs["pairs"], 10);
    let [(pair_id, leg)] = listed.as_slice() else {
        panic!("one pair lists the order at position 10: {pairs}");
    };
    let order = (orders["orders"].as_array().unwrap().iter())
        .find(|o| o["pos"] == 10)
        .unwrap();
    assert_eq!(order["incarnation"], leg["incarnation"]);
    assert_eq!(order["pair"]["pairId"], **pair_id, "{order}");
    assert_eq!(order["pair"], leg["pair"]);

    // as after an import at `block`: no pair log from before it is held, and the orders' own rows answer alike
    for sql in [
        format!("UPDATE deployments SET imported_block = {block}"),
        "DELETE FROM flip_pair_events".to_owned(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let (status, imported) = service::get(&format!("{accounts}/orders?limit=1000")).await;
    assert_eq!(status, 200, "{imported}");
    assert_eq!(imported["orders"], orders["orders"]);
}
