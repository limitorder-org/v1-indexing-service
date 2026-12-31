//! Scenario M's trades that a sender makes on purpose to be misread, or to have others' misread, and trades within a trade
//! (ACCEPTANCE.md 8, Mf and Mg): by rules and an executor of the sender's own (tools/chain/Meddler.sol), through `R3`.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::{BookCall, RouterCall};
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{PlaceParams, SettleParams, Tag, TakeParams, mode};
use olobook_core::protocol::router_trade::{Executor, RouterTake, RouterTrade, Rules};
use olobook_core::protocol::{Pos, Tick};
use serde_json::{Value, json};

use super::agree::{self, address, amount, page, read};
use super::processes::{Configuration, Member, after_m4b, answer_alike, config, lists};
use super::script::{PAIRS, SWAP_BASE, Script, WETH_MARKET, placed};
use super::traded::{self, Called};
use super::trades::{ASK, MOST, WETH_BID, entry, json_of, take, trade};
use crate::support::actions::{self, Abi, Tx, abi_call};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::metrics::series;
use crate::support::pg::TestDb;
use crate::support::service::{Options, scratch};

/// Where the meddler's bid in BASE/WETH rests, at the tick of `W1`'s.
const BID: (u32, u32) = (3, WETH_BID.1);
/// The settle flags' WALLET: what a place pays and a cancel gives back is the caller's own.
const WALLET: u8 = 0x02;
/// What the executor of Mg answers, bytes.
const SAYS: u64 = 300_000;

/// The arguments alone, as a contract's own bytes have them, without a selector.
fn encoded(arguments: Vec<Abi>) -> Vec<u8> {
    abi_call("", arguments).split_off(4)
}

/// A call that the meddler makes.
fn call(tx: Tx) -> Abi {
    Abi::Tuple(vec![Abi::address(tx.to.unwrap()), Abi::Bytes(tx.data)])
}

/// The meddler placed on the chain; its address.
async fn meddler(anvil: &Anvil) -> Address {
    let contract = json_of("meddler.json");
    let at = address(&contract["address"]);
    placed(anvil, at, &contract["runtimeCode"]).await;
    at
}

/// `take` by the meddler's rules at `at`, which make `calls` before it and have its output wait when `hold`.
fn meddled(at: Address, take: RouterTake, hold: bool, calls: Vec<Abi>) -> RouterTake {
    RouterTake {
        rules: Some(Rules {
            address: at,
            data: encoded(vec![Abi::uint(u64::from(hold)), Abi::Array(calls)]),
        }),
        ..take
    }
}

/// `take` within a route: whether the sender pays it, and whether the recipient gets what it gives.
fn within(take: RouterTake, from_sender: bool, to_recipient: bool) -> RouterTake {
    RouterTake {
        from_sender,
        to_recipient,
        ..take
    }
}

/// `trade` of `from`'s through `R3`.
fn through_r3(script: &Script<'_>, from: Address, trade: RouterTrade) -> Value {
    let call = RouterCall::Trade(trade);
    actions::router_call(from, script.parts.r3, call, "trade").json()
}

/// What the last take of `receipt` paid and gave, by its log: base, quote and fee, as a buy or as a sale.
fn last_take(receipt: &Value) -> (U256, U256) {
    let take = format!("{:#x}", olobook_core::protocol::topics::TAKE);
    let mut logs = receipt["logs"].as_array().unwrap().iter();
    let log = logs.rfind(|log| log["topics"][0] == take.as_str()).unwrap();
    let data = alloy_primitives::hex::decode(log["data"].as_str().unwrap()).unwrap();
    let word = |i: usize| U256::from_be_slice(&data[32 * i..32 * (i + 1)]);
    let (buy, base, quote, fee) = (word(0).bit(0), word(1), word(2), word(3));
    if buy {
        (quote + fee, base)
    } else {
        (base, quote - fee)
    }
}

/// Sends `W1`'s `attack` and `W2`'s `honest` trade in one block, the attack first; their receipts.
async fn beside(script: &Script<'_>, attack: &Value, honest: &Value) -> [Value; 2] {
    script.chain.caught_up().await;
    let anvil = script.chain.anvil;
    anvil.automine(false).await;
    let sent = [anvil.submit(attack).await, anvil.submit(honest).await];
    anvil.mine(1).await;
    anvil.automine(true).await;
    let receipts = [anvil.receipt(&sent[0]).await, anvil.receipt(&sent[1]).await];
    assert_eq!(receipts[0]["blockNumber"], receipts[1]["blockNumber"]);
    script.chain.caught_up().await;
    receipts
}

/// The one swap of `owner` in the transaction of `receipt`.
async fn swap_of(base: &str, owner: Address, receipt: &Value) -> Value {
    let path = format!("accounts/{owner:#x}/history?kinds=swap&limit=1000");
    let history = read(base, &path).await;
    let tx = &receipt["transactionHash"];
    let mut rows = page(&history, "rows").iter().filter(|row| row["tx"] == *tx);
    let (Some(row), None) = (rows.next(), rows.next()) else {
        panic!("not one swap of {owner:#x} in {tx}: {history}");
    };
    row["swap"].clone()
}

/// `W1`'s route that comes back to QUOTE and pays its last take out of it, while that take's rules send exactly what it costs
/// from `W1`'s wallet into the book: the sender's payment to look at, and the route's.
async fn a_route_that_pays_itself(script: &Script<'_>, meddler: Address) -> Value {
    let (attacker, c) = (script.w1, script.c);
    let attack = |pushed: U256| {
        let from = vec![
            Abi::address(attacker),
            Abi::address(script.book),
            Abi::Word(pushed),
        ];
        let from = abi_call("transferFrom(address,address,uint256)", from);
        let push = call(Script::tx(meddler, script.quote, from, "push"));
        let there = within(take(c, true, SWAP_BASE, ASK), true, false);
        let back = within(take(c, false, SWAP_BASE / 2, PAIRS[0].bid), false, false);
        let again = within(take(c, true, SWAP_BASE / 4, ASK), false, true);
        let again = meddled(meddler, again, false, vec![push]);
        through_r3(script, attacker, trade(MOST, vec![there, back, again]))
    };
    // what the last take costs, from the same trade with a push of 1
    let (paid, _) = last_take(&script.chain.send(&attack(U256::ONE)).await);
    attack(paid)
}

/// `W1`'s route to the meddler whose last take's output waits, while that take's rules cancel a bid of the meddler's for
/// exactly what it gives: a push out of the book to whom the trade pays, and the take's own output in `R3`'s account.
async fn a_push_that_looks_like_the_output(script: &Script<'_>, meddler: Address) -> Value {
    let weth_c = script.config(WETH_MARKET).await;
    let k = ConfigWord::decode(weth_c).key();
    let attack = |calls: Vec<Abi>| {
        let there = within(take(script.c, true, SWAP_BASE, ASK), true, false);
        let last = within(take(weth_c, false, SWAP_BASE, WETH_BID), false, true);
        let last = meddled(meddler, last, true, calls);
        let to_the_meddler = RouterTrade {
            recipient: meddler,
            ..trade(MOST, vec![there, last])
        };
        through_r3(script, script.w1, to_the_meddler)
    };
    let (_, given) = last_take(&script.chain.send(&attack(Vec::new())).await);
    // The bid gives back floor(amount x P), P = 190,000 / 10^14 WETH wei a BASE wei at its tick: `given` for the least such
    // amount, rounded up to the 10^7 that an amount of its size is stored in.
    let step = U256::from(10_000_000);
    let exact = given * U256::from(10_u64.pow(14)) / U256::from(190_000);
    let bid = PlaceParams {
        is_bid: true,
        tick: Tick(BID.1),
        amount: (exact / step + U256::ONE) * step,
        pos: Pos(BID.0),
        flags: WALLET,
    };
    let mut wrap = Script::tx(
        script.w1,
        script.weth,
        abi_call("deposit()", vec![]),
        "wrap",
    )
    .json();
    let funds = given + U256::from(1_000);
    wrap["value"] = json!(format!("{funds:#x}"));
    script.chain.send(&wrap).await;
    let fund = vec![Abi::address(meddler), Abi::Word(funds)];
    let fund = abi_call("transfer(address,uint256)", fund);
    script
        .send(&Script::tx(script.w1, script.weth, fund, "fund"))
        .await;
    let place = MarketOp::Place { k, p: bid };
    let calls = vec![
        call(actions::approve(meddler, script.weth, script.book)),
        call(actions::book_op(meddler, script.book, place, "place")),
    ];
    let place = abi_call("run((address,bytes)[])", vec![Abi::Array(calls)]);
    script
        .send(&Script::tx(script.w1, meddler, place, "place"))
        .await;
    let cancel = MarketOp::Cancel {
        k,
        p: SettleParams {
            pos: Pos(BID.0),
            flags: WALLET,
            tag: Tag::of_config(weth_c),
        },
    };
    let cancel = actions::book_op(meddler, script.book, cancel, "cancel");
    attack(vec![call(cancel)])
}

/// `R3`'s mismatches in the database: each its token's id and its last block.
async fn mismatches(db: &TestDb, router: Address) -> Vec<(i64, i64)> {
    sqlx::query_as(
        "SELECT token_id, block_number FROM account_mismatches WHERE account = $1 ORDER BY 2",
    )
    .bind(router.to_vec())
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

/// Mf: `W1` makes trades that the logs do not tell from others, each in one block with a plain trade of `W2`'s.
///
/// Spec: ACCEPTANCE 8 (Mf); EVENTS 7.3 ("Known, of a take with an event": a take that a route may have paid itself has
/// unknown flows; whose row a push read as an output makes wrong); ALGORITHMS 10.1 ("On a read": a mismatch hides nothing of a
/// swap with an event); SYNC 5.4
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mf_a_trade_made_to_be_misread_changes_nobody_elses() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let (Some(db), Some(replay_db)) = (TestDb::new().await, TestDb::new().await) else {
        return;
    };
    let (script, clones, writer) = after_m4b((&fixture, &anvil, &db), "scenario-mf").await;
    let (w1, r3, meddler) = (script.w1, script.parts.r3, meddler(&anvil).await);
    let fund = vec![Abi::address(w1), Abi::Word(U256::from(10 * MOST))];
    let fund = abi_call("transfer(address,uint256)", fund);
    for tx in [
        Script::tx(script.w2, script.quote, fund, "fund"),
        actions::approve(w1, script.quote, r3),
        actions::approve(w1, script.quote, meddler),
    ] {
        script.send(&tx).await;
    }
    let pays_itself = a_route_that_pays_itself(&script, meddler).await;
    let looks_like = a_push_that_looks_like_the_output(&script, meddler).await;
    let plain = trade(MOST, vec![take(script.c, true, SWAP_BASE, ASK)]);
    let plain = through_r3(&script, script.w2, plain);
    let alone = script.chain.send(&plain).await;
    script.chain.caught_up().await;
    let base = writer.base();
    let sides = |swap: &Value| {
        let sides = [
            "tokenIn",
            "amountIn",
            "payer",
            "tokenOut",
            "amountOut",
            "recipient",
            "kept",
        ];
        (
            swap["flowsKnown"].clone(),
            sides.map(|side| swap[side].clone()),
        )
    };
    let alone = sides(&swap_of(base, script.w2, &alone).await);
    assert_eq!(alone.0, true);

    // The route's own payment is not taken for the sender's, so nothing is missing from `R3`'s account.
    let [attack, honest] = beside(&script, &pays_itself, &plain).await;
    assert_eq!(sides(&swap_of(base, script.w2, &honest).await), alone);
    let own = swap_of(base, w1, &attack).await;
    assert_eq!(sides(&own), (json!(false), [(); 7].map(|()| Value::Null)));
    assert_eq!(mismatches(&db, r3).await, []);

    // The push is taken for the output, which `R3`'s account shows. The trade that made it is read wrong, and no other.
    let [attack, honest] = beside(&script, &looks_like, &plain).await;
    assert_eq!(sides(&swap_of(base, script.w2, &honest).await), alone);
    let block = attack["blockNumber"]
        .as_str()
        .unwrap()
        .trim_start_matches("0x");
    let block = i64::from_str_radix(block, 16).unwrap();
    // WETH's id is 1
    assert_eq!(mismatches(&db, r3).await, [(1, block)]);
    let own = swap_of(base, w1, &attack).await;
    assert_eq!(address(&own["takes"][1]["outTo"]), meddler, "{own}");
    // by the logs the meddler was paid more WETH than the trade gave
    let receive = ["tokenOut", "amountOut", "recipient", "nativeOut", "kept"];
    assert!(receive.iter().all(|field| own[field].is_null()), "{own}");
    assert_eq!(own["flowsKnown"], true, "{own}");
    let counts = series(
        &writer.metrics().await,
        "olobook_reconcile_total",
        &["account", "outcome"],
    );
    assert_eq!(counts.get("router/mismatch"), Some(&1), "{counts:?}");

    // a rebuild, which makes no such check, answers the same
    let two = lists(&fixture, &script, Configuration::Two);
    let config = config((&fixture, &anvil, &replay_db), two, Options::default());
    let log = scratch("scenario-mf-replay").join("replay.log");
    let replay = Member::start(&config, &log, anvil.head().await).await;
    answer_alike((&script, &clones), &writer, &replay, "Mf").await;
}

/// The trade of `Z`'s in Mg: its take waits, and before it the rules swap through `R1` to `R3`; its executor takes from the
/// book itself, which the trade's sender pays, swaps through `R1` too, has both pay `R3`, and answers `SAYS` bytes.
fn a_trade_with_trades_within(script: &Script<'_>, meddler: Address) -> RouterTrade {
    let (r1, r3) = (script.set1.router, script.parts.r3);
    let older = || {
        let swap = Script::swap(script.c, ASK, r3, MOST / 2);
        call(actions::router_call(meddler, r1, swap, "swap"))
    };
    let of_the_book = BookCall::TakeAndPay {
        k: ConfigWord::decode(script.c).key(),
        list: entry(ASK),
        p: TakeParams {
            buy_base: true,
            amount: U256::from(SWAP_BASE / 2),
            mode: mode::WALLET | mode::CALLBACK,
            max_left: U256::ZERO,
            router: 0,
            tag: Tag::of_config(script.c),
        },
        to: r3,
    };
    let of_the_book = call(actions::book_call(
        meddler,
        script.book,
        of_the_book,
        "take",
    ));
    let approve = call(actions::approve(meddler, script.quote, r1));
    let waits = take(script.c, true, SWAP_BASE, ASK);
    let plan = vec![Abi::Array(vec![of_the_book, older()]), Abi::uint(SAYS)];
    RouterTrade {
        executor: Some(Executor {
            address: meddler,
            token_in: script.quote,
            token_out: script.base,
            by_output: false,
            plan: encoded(plan),
        }),
        ..trade(
            MOST,
            vec![meddled(meddler, waits, true, vec![approve, older()])],
        )
    }
}

/// Mg: trades within a trade. A writer and a follower read them alike.
///
/// Spec: ACCEPTANCE 8 (Mg); EVENTS 3.2 (`fills` of any length), 7.2 (a take that an executor makes of the book is the
/// executor's own), 7.3 ("A swap": each router's logs are its own trades', whatever runs within them); ALGORITHMS 10.1
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mg_each_router_has_its_own_trades_where_one_runs_within_another() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (mut script, _, writer) = after_m4b((&fixture, &anvil, &db), "scenario-mg").await;
    let two = lists(&fixture, &script, Configuration::Two);
    let follows = config((&fixture, &anvil, &db), two, Options::default());
    let log = scratch("scenario-mg-follower").join("follower.log");
    let follower = Member::follower(&follows, &log, anvil.head().await).await;
    script.chain.follow(&[writer.base(), follower.base()]);
    let meddler = meddler(&anvil).await;
    let (r1, r3, z, w1) = (script.set1.router, script.parts.r3, script.z, script.w1);
    for to in [z, meddler] {
        let fund = vec![Abi::address(to), Abi::Word(U256::from(MOST))];
        let fund = abi_call("transfer(address,uint256)", fund);
        script
            .send(&Script::tx(script.w2, script.quote, fund, "fund"))
            .await;
    }
    let of_z = RouterCall::Trade(a_trade_with_trades_within(&script, meddler));
    let of_z = actions::router_call(z, r3, of_z, "trade").data;
    let mut step = Script::tx(w1, z, Script::run(vec![(r3, 0, of_z)]), "through Z").json();
    // the bytes that the executor answers are most of it
    step["gas"] = json!("0x1c00000");
    let receipt = script.chain.send(&step).await;
    script.chain.caught_up().await;
    let head = anvil.head().await;
    let (ours, theirs) = (writer.heard(head).await, follower.heard(head).await);
    assert_eq!(ours["fullHash"], theirs["fullHash"]);

    let called: Vec<Called> = traded::called(&anvil, &receipt, &[r1, r3]).await;
    let [first, second, trade] = called.as_slice() else {
        panic!("not three trades: {called:?}");
    };
    assert_eq!([first.router, second.router, trade.router], [r1, r1, r3]);
    let hex = |who: Address| json!(format!("{who:#x}"));
    for base in [writer.base(), follower.base()] {
        let row = swap_of(base, z, &receipt).await;
        assert_eq!(
            [&row["sender"], &row["payer"], &row["recipient"]],
            [&hex(z); 3]
        );
        assert_eq!(amount(&row["amountIn"]), trade.charged);
        assert_eq!(amount(&row["amountOut"]), trade.received);
        traded::reached_the_recipient(&script, &receipt, &row).await;
        assert_eq!(row["takes"].as_array().unwrap().len(), 1, "{row}");
        // the rules had the output wait and kept none of it
        assert_eq!(row["kept"], "0", "{row}");
        assert_eq!(row["executor"]["fillsLength"], SAYS);
        let kept = format!("0x{}", "00".repeat(2_048));
        assert_eq!(row["executor"]["fills"], kept);
        // the two through `R1` are the transaction's sender's, whom they never touched, paid by the contract that made them
        let row = swap_of(base, w1, &receipt).await;
        assert_eq!(
            [&row["sender"], &row["payer"], &row["recipient"]],
            [&hex(w1), &hex(meddler), &hex(r3)]
        );
        assert_eq!(amount(&row["amountIn"]), first.charged + second.charged);
        assert_eq!(amount(&row["amountOut"]), first.received + second.received);
        // the executor's own take of the book is a market order of its own
        let own = read(base, &format!("accounts/{meddler:#x}/history")).await;
        let kinds: Vec<&Value> = page(&own, "rows").iter().map(|row| &row["kind"]).collect();
        assert_eq!(kinds, [&json!("market")], "{own}");
        let anomalies = read(base, "anomalies").await;
        assert_eq!(anomalies["anomalies"], json!([]));
    }
    let (before, at) = agree::around(&receipt);
    assert_eq!(
        traded::account_of_r3(&script, &before).await,
        traded::account_of_r3(&script, &at).await
    );
    // what the rules had `R1` pay `R3`, before there was an executor, is still in its wallet and no part of the trade
    let wallet = script.balance(script.base, r3, &at).await;
    assert_eq!(wallet, first.received);
    // `R1` and `R3` have the touches of M1 to M4b, then two each here, all of which add up
    agree::reconciled(&writer.metrics().await, 40, 9);
}
