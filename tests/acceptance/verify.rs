//! The verification against the chain (STATE.md 9.2) on the acceptance chain: the state at a block agrees with the
//! book's own answers at that block, at every step of scenario A (the book's state is the chain's, ACCEPTANCE.md 1); a
//! state left behind differs from the chain that moved on; an older version's orders are read under their own C; the
//! global floor and share, and the fee pot of a token the state holds none for, are read and compared too.

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use olobook_core::protocol::ids::MarketId;
use olobook_core::state::DeploymentState;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::Context;
use olobook_indexer::pipeline::first_start::from_start;
use olobook_indexer::pipeline::round::Pipeline;
use olobook_indexer::rpc::RpcTransport;
use olobook_indexer::rpc::agree::Pool;
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::verify;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::pipeline::{start_blocks, until_idle, writer_of};
use crate::reads::{config, http, pool};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;

/// Spec: STATE 9.2 (every market's `configOf`, every live position's `orderWord`, every live slot's `batchOf`, every
/// fee pot's `balanceOf(tokenId, 0)` and the settings read at the pinned block by its hash and compared with the
/// state; a difference is listed)
#[tokio::test]
async fn the_state_agrees_with_the_chain_at_its_block() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..12] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let rpc = pool(vec![http(&anvil.url)], 1);
    let state = applied(&fixture, &db, &rpc).await;
    let book = config(&fixture).book;
    let at = state.book().cursor().hash;
    let differences = verify::compare(&rpc, book, &state, at).await.unwrap();
    assert!(differences.is_empty(), "{differences:?}");
    assert!(
        state.book().positions().any(|(_, r)| r.is_live()),
        "scenario A's first steps leave a live order to read"
    );

    // the chain moves on; the state left behind differs from it
    for label in &fixture.params["scenarioA"].as_array().unwrap()[12..16] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let head = olobook_indexer::fetch::reads::header(&rpc, anvil.head().await)
        .await
        .unwrap()
        .unwrap();
    let differences = verify::compare(&rpc, book, &state, head.hash)
        .await
        .unwrap();
    assert!(
        !differences.is_empty(),
        "the old state differs from the moved chain"
    );
}

/// Spec: STATE 9.2; ACCEPTANCE 1 (the book's state is compared with the chain at each step's block: every market's
/// `configOf`, every live position's `orderWord`, every live slot's `batchOf`), 2 (every step of scenario A)
#[tokio::test]
async fn the_book_is_the_chains_at_every_step_of_scenario_a() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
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
    let book = config(&fixture).book;
    let mut state = started.state;
    let steps = fixture.params["scenarioA"].as_array().unwrap();
    for label in std::iter::once("prologue").chain(steps.iter().map(|l| l.as_str().unwrap())) {
        if label != "prologue" {
            anvil.send(fixture.step(label)).await;
        }
        state = until_idle(&mut pipeline, state).await.0;
        let at = state.book().cursor();
        assert_eq!(at.block, anvil.head().await, "{label}");
        let differences = verify::compare(&rpc, book, &state, at.hash).await.unwrap();
        assert!(differences.is_empty(), "{label}: {differences:?}");
    }
    assert!(
        state.book().positions().any(|(_, r)| r.is_live()),
        "scenario A leaves live orders to read"
    );
}

/// The chain up to its head, applied from the book's start by an in-process writer: its state.
async fn applied<T: RpcTransport>(
    fixture: &Fixture,
    db: &TestDb,
    rpc: &Pool<T>,
) -> DeploymentState {
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, rpc, config(fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
    let mut pipeline = Pipeline {
        context: Context {
            pool: &db.pool,
            rpc,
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
    until_idle(&mut pipeline, started.state).await.0
}

/// The owner's `setMarketFee(market, feePpm, 0)` on the book: the market's next version (EVENTS.md 4.4).
fn set_market_fee(fixture: &Fixture, market: u64, fee_ppm: u64) -> Value {
    let mut data = keccak256(b"setMarketFee(uint256,uint24,uint64)")[..4].to_vec();
    for value in [market, fee_ppm, 0] {
        data.extend_from_slice(&U256::from(value).to_be_bytes::<32>());
    }
    json!({
        "from": fixture.deployment["actors"]["D"],
        "to": fixture.deployment["book"],
        "data": Bytes::from(data).to_string(),
    })
}

/// The owner's `setPairFeeFloor(tokenA, tokenB, feePpm, true)` or `setPairMakerShare(tokenA, tokenB, makerBps, true)`
/// on the book (OLO_INDEXING 1.7): the pair's own floor or share.
fn set_pair(fixture: &Fixture, signature: &str, (a, b): (&str, &str), value: u64) -> Value {
    let mut data = keccak256(signature.as_bytes())[..4].to_vec();
    for token in [a, b] {
        let address: Address = fixture.deployment[token].as_str().unwrap().parse().unwrap();
        data.extend_from_slice(&[0; 12]);
        data.extend_from_slice(address.as_slice());
    }
    for value in [value, 1] {
        data.extend_from_slice(&U256::from(value).to_be_bytes::<32>());
    }
    json!({
        "from": fixture.deployment["actors"]["D"],
        "to": fixture.deployment["book"],
        "data": Bytes::from(data).to_string(),
    })
}

/// The pair of `a` and `b` as the state keys it, the lower address first.
fn pair_key(fixture: &Fixture, a: &str, b: &str) -> (Address, Address) {
    let a: Address = fixture.deployment[a].as_str().unwrap().parse().unwrap();
    let b: Address = fixture.deployment[b].as_str().unwrap().parse().unwrap();
    (a.min(b), a.max(b))
}

/// Spec: STATE 9.2 (`pairDefaultsOf` of each known pair, compared with the chain's answer); OLO_INDEXING 1.7
/// (`pairDefaultsOf` gives the pair's floor and share as a listing meets them: the pair's own when set, 0 included,
/// else the global one)
#[tokio::test]
async fn a_pairs_defaults_read_as_the_book_answers_them() {
    const FLOOR: &str = "setPairFeeFloor(address,address,uint32,bool)";
    const SHARE: &str = "setPairMakerShare(address,address,uint40,bool)";
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    // a floor of its own and no share; a share of its own and no floor; both its own, each 0
    for (signature, pair, value) in [
        (FLOOR, ("base", "quote"), 10),
        (SHARE, ("weth", "quote"), 2_500),
        (FLOOR, ("base", "weth"), 0),
        (SHARE, ("base", "weth"), 0),
    ] {
        anvil
            .send(&set_pair(&fixture, signature, pair, value))
            .await;
    }
    let rpc = pool(vec![http(&anvil.url)], 1);
    let state = applied(&fixture, &db, &rpc).await;
    let settings = state.book().settings().unwrap();
    assert!(
        settings.global_fee_floor_ppm > 0 && settings.global_maker_bps > 0,
        "the global floor and share are not 0, so a pair without its own reads them"
    );
    let own = |a, b| {
        let own = state.book().pair_default(pair_key(&fixture, a, b)).unwrap();
        (own.floor_set, own.share_set)
    };
    assert_eq!(own("base", "quote"), (true, false));
    assert_eq!(own("weth", "quote"), (false, true));
    assert_eq!(own("base", "weth"), (true, true));
    let book = config(&fixture).book;
    let at = state.book().cursor().hash;
    let differences = verify::compare(&rpc, book, &state, at).await.unwrap();
    assert!(differences.is_empty(), "{differences:?}");
}

/// Spec: STATE 9.2 (every live position's `orderWord` under its version's C, an older version's too); EVENTS 4.4 (a
/// fee change makes the market's next version; the orders resting in the versions before keep their C and cancel
/// there)
#[tokio::test]
async fn an_older_versions_orders_are_read_under_their_own_c() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..12] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let market = fixture.deployment["marketId"].as_u64().unwrap();
    let fee = fixture.params["market"]["feePpm"].as_u64().unwrap() + 5;
    anvil.send(&set_market_fee(&fixture, market, fee)).await;
    let rpc = pool(vec![http(&anvil.url)], 1);
    let state = applied(&fixture, &db, &rpc).await;
    let id = MarketId(u32::try_from(market).unwrap());
    let current = state.book().market(id).unwrap().current_version;
    assert_eq!(current.0, 2, "the fee change made version 2");
    assert!(
        state
            .book()
            .positions()
            .any(|(key, record)| key.0 == id && key.1 != current && record.is_live()),
        "an order rests in version 1"
    );
    let book = config(&fixture).book;
    let at = state.book().cursor().hash;
    let differences = verify::compare(&rpc, book, &state, at).await.unwrap();
    assert!(differences.is_empty(), "{differences:?}");

    // W1 cancels its version 1 order (A7's call again): only that order's word moves
    anvil.send(fixture.step("A7")).await;
    let head = olobook_indexer::fetch::reads::header(&rpc, anvil.head().await)
        .await
        .unwrap()
        .unwrap();
    let differences = verify::compare(&rpc, book, &state, head.hash)
        .await
        .unwrap();
    let old = format!("orderWord({market}:1,");
    assert!(
        !differences.is_empty() && differences.iter().all(|d| d.what.starts_with(&old)),
        "{differences:?}"
    );
}

/// The owner's `setGlobalFeeFloor(feePpm)` on the book (OLO_INDEXING 1.7): the floor of every pair with none of its own.
fn set_global_fee_floor(fixture: &Fixture, fee_ppm: u64) -> Value {
    let mut data = keccak256(b"setGlobalFeeFloor(uint32)")[..4].to_vec();
    data.extend_from_slice(&U256::from(fee_ppm).to_be_bytes::<32>());
    json!({
        "from": fixture.deployment["actors"]["D"],
        "to": fixture.deployment["book"],
        "data": Bytes::from(data).to_string(),
    })
}

/// A view's calldata: its selector, then each argument as a 32-byte word.
fn view_call(signature: &str, args: &[[u8; 32]]) -> Bytes {
    let mut data = keccak256(signature.as_bytes())[..4].to_vec();
    for arg in args {
        data.extend_from_slice(arg);
    }
    Bytes::from(data)
}

/// What the book answers `data` at the block of hash `at` (EIP-1898), hex: the chain's own words (STATE.md 9.2).
async fn book_answers(anvil: &Anvil, fixture: &Fixture, data: &Bytes, at: B256) -> String {
    let answer: String = anvil
        .call(
            "eth_call",
            json!([
                { "to": fixture.deployment["book"], "data": data.to_string() },
                { "blockHash": at.to_string() },
            ]),
        )
        .await;
    answer.to_lowercase()
}

/// The hash of the chain's head block, where a state left behind is compared with it.
async fn head_hash<T: RpcTransport>(anvil: &Anvil, rpc: &Pool<T>) -> B256 {
    olobook_indexer::fetch::reads::header(rpc, anvil.head().await)
        .await
        .unwrap()
        .unwrap()
        .hash
}

/// Spec: STATE 9.2 (`pairDefaultsOf(address(0), address(1))`, a pair no listing can have, is read in every pass, so
/// the global floor and share are compared even when no pair has defaults); OLO_INDEXING 1.7 (`pairDefaultsOf` of a
/// pair with no floor of its own answers the global floor, which `setGlobalFeeFloor` moves)
#[tokio::test]
async fn the_global_floor_and_share_are_compared_where_no_pair_has_its_own() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let rpc = pool(vec![http(&anvil.url)], 1);
    let state = applied(&fixture, &db, &rpc).await;
    assert_eq!(
        state.book().pair_defaults().count(),
        0,
        "no pair has defaults of its own"
    );
    let book = config(&fixture).book;
    let at = state.book().cursor().hash;
    let differences = verify::compare(&rpc, book, &state, at).await.unwrap();
    assert!(differences.is_empty(), "{differences:?}");

    // the owner lowers the global floor; the state left behind still answers the old one for the global pair
    let floor = fixture.params["book"]["globalFeeFloorPpm"]
        .as_u64()
        .unwrap()
        - 10;
    anvil.send(&set_global_fee_floor(&fixture, floor)).await;
    let head = head_hash(&anvil, &rpc).await;
    let global = view_call(
        "pairDefaultsOf(address,address)",
        &[
            Address::ZERO.into_word().0,
            Address::with_last_byte(1).into_word().0,
        ],
    );
    let ours = book_answers(&anvil, &fixture, &global, at).await;
    let chain = book_answers(&anvil, &fixture, &global, head).await;
    assert_ne!(ours, chain, "the global floor moved");
    let differences = verify::compare(&rpc, book, &state, head).await.unwrap();
    assert_eq!(
        differences
            .iter()
            .map(verify::Difference::json)
            .collect::<Vec<_>>(),
        vec![json!({
            "what": "pairDefaultsOf(0x0000000000000000000000000000000000000000,0x0000000000000000000000000000000000000001)",
            "ours": ours,
            "chain": chain,
        })]
    );
}

/// Spec: STATE 9.2 (`balanceOf(id, address(0))` of every registered token, 0 included: a token with no pot entry,
/// 8.1, expects 0, so a fee the book takes in it is a difference for a state left behind); OLO_INDEXING 1.3 (the
/// registered tokens are ids 1 to the book's `tokenCount()`)
#[tokio::test]
async fn a_registered_tokens_fee_pot_is_compared_before_the_state_holds_one() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let rpc = pool(vec![http(&anvil.url)], 1);
    let state = applied(&fixture, &db, &rpc).await;
    let book = config(&fixture).book;
    let at = state.book().cursor().hash;
    let differences = verify::compare(&rpc, book, &state, at).await.unwrap();
    assert!(differences.is_empty(), "{differences:?}");
    // the tokens the book had registered at the state's block, by the book's own count: ids 1 to tokenCount()
    let count = book_answers(&anvil, &fixture, &view_call("tokenCount()", &[]), at).await;
    let count = u32::from_str_radix(count.trim_start_matches("0x"), 16).unwrap();
    assert!(count >= 2, "the prologue's listings registered tokens");
    let tokens: Vec<u32> = (1..=count).collect();
    let unheld: Vec<_> = tokens
        .iter()
        .copied()
        .filter(|id| state.book().fee_pots().all(|(pot, _)| pot.0 != *id))
        .collect();

    // scenario A's steps, until the book takes a fee: each pot that moved, as the chain answers it before and after
    let mut moved = Vec::new();
    let mut head = at;
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
        head = head_hash(&anvil, &rpc).await;
        for id in &tokens {
            let pot = view_call(
                "balanceOf(uint256,address)",
                &[U256::from(*id).to_be_bytes::<32>(), [0; 32]],
            );
            let ours = book_answers(&anvil, &fixture, &pot, at).await;
            let chain = book_answers(&anvil, &fixture, &pot, head).await;
            if ours != chain {
                let what = format!("balanceOf({id},0)");
                moved.push(json!({ "what": what, "ours": ours, "chain": chain }));
            }
        }
        if !moved.is_empty() {
            break;
        }
    }
    assert!(
        unheld.iter().any(|id| moved
            .iter()
            .any(|d| d["what"] == format!("balanceOf({id},0)"))),
        "the book took a fee in a token the state holds no pot for: {moved:?}, {unheld:?}"
    );
    let differences = verify::compare(&rpc, book, &state, head).await.unwrap();
    let pots: Vec<Value> = differences
        .iter()
        .filter(|d| d.what.starts_with("balanceOf("))
        .map(verify::Difference::json)
        .collect();
    assert_eq!(pots, moved);
}
