//! Flip-pending legs (ALGORITHMS.md 7.2, 7.3; ACCEPTANCE.md 2 "Flip-pending") at A.json's checkpoints: over HTTP, the
//! owner's Orders (their pairs too) and balances (each account's claimable too, 7.1) on a live writer (`assert_flip_pending`, which scenario A's run calls); and in process,
//! scenario A replayed a step at a time, the owner's flip-pending legs as the olobook-core derived layer gives them:
//! each leg, what a claim of it would pay, and the JIT order its flip shows, which the API does not serve (7.3
//! [product]).

use alloy_primitives::{Address, U256};
use olobook_core::derived::balances::{flip_pending_leg, flip_pending_records};
use olobook_core::protocol::ids::{MarketId, Pos, Tick, VersionNo};
use olobook_core::state::DeploymentState;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::Context;
use olobook_indexer::pipeline::first_start::from_start;
use olobook_indexer::pipeline::round::Pipeline;
use olobook_indexer::store::cursor::CursorStatus;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::pipeline::{start_blocks, until_idle, writer_of};
use crate::reads::{config, http, pool};
use crate::scenario_a::read_expected;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::service;

/// An amount of the expected file: a JSON number or a decimal string.
fn amount(value: &Value) -> U256 {
    match value {
        Value::Number(n) => U256::from(n.as_u64().unwrap()),
        Value::String(s) => s.parse().unwrap(),
        other => panic!("no amount: {other}"),
    }
}

fn number<T: TryFrom<u64>>(value: &Value) -> T {
    T::try_from(value.as_u64().unwrap()).ok().unwrap()
}

/// The checkpoint's legs against the derived layer's at the state of its block: the same positions, and for each its
/// record, what a claim pays (base, quote; 7.2) and its flip's JIT order (`O`'s side, tick and position, `o`, `n`,
/// `n − o`, the market's current version; 7.3).
fn assert_legs(state: &DeploymentState, fixture: &Fixture, a: &Value, checkpoint: &Value) {
    let what = format!("flip-pending after {}", checkpoint["after"]);
    let address = |name: &str| -> Address {
        let d = &fixture.deployment;
        let text = (d["actors"].get(name).or_else(|| d.get(name))).unwrap();
        text.as_str().unwrap().parse().unwrap()
    };
    let owner = address(checkpoint["owner"].as_str().unwrap());
    let (clone, strategy) = (address("clone"), address("strategy"));
    let token = |name: &str| a["tokenIds"][name].as_u64().unwrap().to_string();
    let (base, quote) = (token("BASE"), token("QUOTE"));
    let mut found: Vec<_> = flip_pending_records(state, owner)
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    found.sort();
    let legs = checkpoint["legs"].as_array().unwrap();
    let mut want: Vec<_> = (legs.iter())
        .map(|l| {
            (
                MarketId(number(&l["marketId"])),
                VersionNo(number(&l["version"])),
                Pos(number(&l["pos"])),
            )
        })
        .collect();
    want.sort();
    assert_eq!(found, want, "{what}: the flip-pending positions");
    for (key, l) in want.iter().zip(legs) {
        let leg = flip_pending_leg(state, *key).unwrap().unwrap();
        let paid = |token: &str| l["pays"].get(token).map_or(U256::ZERO, amount);
        assert_eq!(leg.incarnation, number::<u32>(&l["incarnation"]), "{what}");
        assert_eq!(leg.is_bid, l["side"] == "bid", "{what}");
        assert_eq!(leg.unclaimed, amount(&l["unclaimed"]), "{what}");
        assert_eq!(
            (leg.base, leg.quote),
            (paid(&base), paid(&quote)),
            "{what}: a claim pays"
        );
        let (jit, j) = (leg.jit, &l["jit"]);
        assert_eq!((jit.clone, jit.strategy), (clone, strategy), "{what}");
        assert_eq!(jit.pair_id, number::<u32>(&l["pairId"]), "{what}");
        assert_eq!(jit.pair_version, key.1, "{what}: the pair's version");
        assert_eq!(
            jit.is_bid,
            j["side"] == "bid",
            "{what}: the JIT order's side"
        );
        assert_eq!(jit.tick, Tick(number(&j["tick"])), "{what}: its tick");
        assert_eq!(
            jit.pos,
            Pos(number(&l["other"]["pos"])),
            "{what}: the other leg"
        );
        assert_eq!(
            (jit.open, jit.stored),
            (amount(&j["o"]), amount(&j["n"])),
            "{what}: o and n"
        );
        assert_eq!(jit.size(), amount(&j["size"]), "{what}: n − o");
        assert_eq!(
            leg.jit_version,
            VersionNo(number(&j["version"])),
            "{what}: its version"
        );
    }
}

/// A flip-pending checkpoint of A.json (ACCEPTANCE.md 2, "Flip-pending") on the process at `base`, which serves its
/// block: the owner's open orders whose `flipPending` is true are exactly the checkpoint's legs, and each of its
/// balances' `flipPending` is the checkpoint's for that token, 0 for a token it does not name.
pub(crate) async fn assert_flip_pending(base: &str, fixture: &Fixture, checkpoint: &Value) {
    let what = format!("flip-pending after {}", checkpoint["after"]);
    let name = checkpoint["owner"].as_str().unwrap();
    let owner = fixture.deployment["actors"][name].as_str().unwrap();
    let accounts = format!("{base}/v1/31337/accounts/{owner}");
    let (status, orders) = service::get(&format!("{accounts}/orders?limit=1000")).await;
    assert_eq!(status, 200, "{what}: {orders}");
    assert_eq!(orders["meta"]["syncedBlock"], checkpoint["block"], "{what}");
    assert!(orders["next"].is_null(), "{what}: one page");
    let key = |kind: &Value, o: &Value| {
        format!(
            "{kind} {} {} {} {}",
            o["marketId"], o["version"], o["pos"], o["incarnation"]
        )
    };
    let mut pending: Vec<String> = (orders["orders"].as_array().unwrap().iter())
        .filter(|o| o["flipPending"].as_bool().unwrap())
        .map(|o| key(&o["kind"], o))
        .collect();
    let mut legs: Vec<String> = (checkpoint["legs"].as_array().unwrap().iter())
        .map(|leg| key(&Value::from("pool"), leg))
        .collect();
    pending.sort();
    legs.sort();
    assert_eq!(pending, legs, "{what}: the orders flip-pending");
    assert_pairs(fixture, checkpoint, orders["orders"].as_array().unwrap());
    assert_pairs_read(&accounts, fixture, checkpoint).await;
    let (status, balances) = service::get(&format!("{accounts}/balances")).await;
    assert_eq!(status, 200, "{what}: {balances}");
    assert_eq!(
        balances["meta"]["syncedBlock"], checkpoint["block"],
        "{what}"
    );
    let mut listed = Vec::new();
    for balance in balances["balances"].as_array().unwrap() {
        let token = balance["tokenId"].to_string();
        let expected = (checkpoint["balances"].get(&token)).map_or("0", |a| a.as_str().unwrap());
        assert_eq!(balance["flipPending"], expected, "{what}: token {token}");
        listed.push(token);
    }
    for token in checkpoint["balances"].as_object().unwrap().keys() {
        assert!(
            listed.contains(token),
            "{what}: token {token} has no balance"
        );
    }
    // each account's claimable (API.md 6.1, ALGORITHMS.md 7.1), the flip-pending legs left out: every account listed
    // has the checkpoint's, 0 where it names none, and every account it names is listed
    let address = |name: &str| {
        let at = if name == "C" {
            &fixture.deployment["clone"]
        } else {
            &fixture.deployment["actors"][name]
        };
        at.as_str().unwrap().to_lowercase()
    };
    let mut named = 0;
    for balance in balances["balances"].as_array().unwrap() {
        let token = balance["tokenId"].to_string();
        let want = &checkpoint["claimable"][&token];
        for account in balance["accounts"].as_array().unwrap() {
            let name = want
                .as_object()
                .and_then(|w| w.keys().find(|n| account["address"] == address(n)));
            let expected = name.map_or("0", |n| want[n].as_str().unwrap());
            assert_eq!(
                account["claimable"], expected,
                "{what}: {} in token {token}",
                account["address"]
            );
            named += usize::from(name.is_some());
        }
    }
    let total: usize = (checkpoint["claimable"].as_object().unwrap().values())
        .map(|accounts| accounts.as_object().unwrap().len())
        .sum();
    assert_eq!(
        named, total,
        "{what}: every account with a claimable is listed"
    );
}

/// The checkpoint's live pairs against the owner's Orders (API.md 3.1 `pair`): each of their legs names its pair, by
/// its strategy, clone and id; every other Order's `pair` is null. The names are deployment.json's (`S`, `C`).
fn assert_pairs(fixture: &Fixture, checkpoint: &Value, orders: &[Value]) {
    let what = format!("pairs after {}", checkpoint["after"]);
    let address = |name: &Value| {
        let name = name.as_str().unwrap();
        let key = match name {
            "S" => "strategy",
            "C" => "clone",
            _ => panic!("{what}: no address for {name}"),
        };
        fixture.deployment[key].as_str().unwrap().to_lowercase()
    };
    let mut expected = std::collections::BTreeMap::new();
    for pair in checkpoint["pairs"].as_array().unwrap() {
        for side in ["bid", "ask"] {
            let Some(leg) = pair[side].as_object() else {
                continue;
            };
            let at = format!(
                "pool {} {} {} {}",
                pair["marketId"], pair["version"], leg["pos"], leg["incarnation"]
            );
            let named = serde_json::json!({
                "strategy": address(&pair["strategy"]),
                "clone": address(&pair["clone"]),
                "pairId": pair["pairId"],
            });
            expected.insert(at, named);
        }
    }
    let mut legs = 0;
    for order in orders {
        let at = format!(
            "{} {} {} {} {}",
            order["kind"].as_str().unwrap(),
            order["marketId"],
            order["version"],
            order["pos"],
            order["incarnation"]
        );
        match expected.get(&at) {
            Some(pair) => {
                assert_eq!(&order["pair"], pair, "{what}: {at}");
                legs += 1;
            }
            None => assert!(order["pair"].is_null(), "{what}: {at} is no leg"),
        }
    }
    assert_eq!(legs, expected.len(), "{what}: every leg is an open order");
}

/// The owner's live pairs over HTTP (API.md 6.7) against the checkpoint's: each pair's word, its legs (their
/// positions, incarnations and stored amounts, ALGORITHMS.md 11.5; none for an empty leg), its flip counts, round
/// trips and those of the last 24 hours (11.4), in the checkpoint's order (by clone, then pair id).
async fn assert_pairs_read(accounts: &str, fixture: &Fixture, checkpoint: &Value) {
    let what = format!("pairs read after {}", checkpoint["after"]);
    let (status, read) = service::get(&format!("{accounts}/pairs")).await;
    assert_eq!(status, 200, "{what}: {read}");
    assert_eq!(read["meta"]["syncedBlock"], checkpoint["block"], "{what}");
    let got = read["pairs"].as_array().unwrap();
    let want = checkpoint["pairs"].as_array().unwrap();
    assert_eq!(got.len(), want.len(), "{what}: {read}");
    let address = |key: &str| fixture.deployment[key].as_str().unwrap().to_lowercase();
    for (pair, expected) in got.iter().zip(want) {
        assert_eq!(pair["strategy"], address("strategy"), "{what}");
        assert_eq!(pair["clone"], address("clone"), "{what}");
        for field in [
            "pairId",
            "marketId",
            "version",
            "bidPos",
            "askPos",
            "bidTick",
            "askTick",
            "flips",
            "roundTrips",
            "roundTrips24h",
            "updatedTime",
        ] {
            assert_eq!(pair[field], expected[field], "{what}: {field}");
        }
        let (hosted, want) = (&pair["hosted"], &expected["hosted"]);
        if want.is_null() {
            assert!(hosted.is_null(), "{what}: no hosting");
        } else {
            for field in ["block", "time", "bidAmount", "askAmount"] {
                assert_eq!(hosted[field], want[field], "{what}: the hosting's {field}");
            }
            let tx = hosted["tx"].as_str().unwrap_or_default();
            assert!(
                tx.len() == 66 && tx.starts_with("0x"),
                "{what}: the hosting's tx {tx}"
            );
        }
        for side in ["bid", "ask"] {
            let (leg, want) = (&pair[side], &expected[side]);
            if want.is_null() {
                assert!(leg.is_null(), "{what}: the {side} leg is empty");
                continue;
            }
            for field in ["pos", "incarnation", "storedAmount"] {
                assert_eq!(leg[field], want[field], "{what}: the {side} leg's {field}");
            }
            assert_eq!(leg["side"], side, "{what}");
            assert_eq!(
                leg["pair"]["pairId"], expected["pairId"],
                "{what}: an Order (API.md 3.1)"
            );
        }
    }
}

/// Spec: ACCEPTANCE 2 (flip-pending: after A15b, A16, A22b and A23, the owner's flip-pending legs, what a claim of
/// each pays and the JIT order each shows, as A.json's `flipPending` computes them); ALGORITHMS 7.2, 7.3
#[tokio::test]
async fn the_flip_pending_legs_and_their_jit_orders_are_the_expected_files() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let a = read_expected("A.json");
    let checkpoints = a["flipPending"]["checkpoints"].as_array().unwrap();
    let rpc = pool(vec![http(&anvil.url)], 1);
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, &rpc, config(&fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
    let mut pipeline = Pipeline {
        context: Context {
            pool: &db.pool,
            rpc: &rpc,
            deployment: &deployment,
            publisher: &publisher,
            cancel: CancellationToken::new(),
            held: Box::leak(Box::new(olobook_indexer::store::Held::new(&db.pool))),
            months: Box::leak(Box::default()),
            pending: Box::leak(Box::default()),
        },
        sizer: RangeSizer::new(1_000, 1_000),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency: 1,
    };
    let mut state = until_idle(&mut pipeline, started.state).await.0;
    let mut checked = 0;
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        let label = label.as_str().unwrap();
        anvil.send(fixture.step(label)).await;
        let checkpoint = checkpoints.iter().find(|c| c["after"] == label);
        let Some(checkpoint) = checkpoint else {
            continue;
        };
        state = until_idle(&mut pipeline, state).await.0;
        assert_eq!(
            state.book().cursor().block,
            checkpoint["block"].as_u64().unwrap(),
            "{label}'s block"
        );
        assert_legs(&state, &fixture, &a, checkpoint);
        checked += 1;
    }
    assert_eq!(checked, checkpoints.len(), "every checkpoint");
}
