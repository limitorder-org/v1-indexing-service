//! M4b held to what owes nothing to a log (ACCEPTANCE.md 8, "R3's trades"): each swap row of the history to the call that
//! made the trade and what the router returned for it, by the node's call trace; and what the rows say moved through `R3`'s
//! book account (SYNC.md 5.4), and what of each trade stayed there, to what the chain holds there.

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use super::agree::{address, amount, around, gained, page, read};
use super::script::{SWAP_BASE, Script};
use super::trades::{Sent, Trade};
use crate::support::actions::{Abi, abi_call};
use crate::support::anvil::Anvil;
use crate::support::pg::TestDb;
use crate::support::strategy::words_at;

/// How much of an executor's answer a row keeps (SCHEMA.md 4.10), bytes.
const FILLS_KEPT: usize = 2_048;

/// A trade as its call and the router's answer say it, a call that did not revert (v1-periphery docs/OLO_ROUTER.md, "The
/// entry"); or a sweep of a token, whose answer is what it found of it in the router's book account and in its wallet.
#[derive(Clone, Debug)]
pub(super) struct Called {
    pub(super) router: Address,
    sender: Address,
    /// The whole input: the selector, then `amounts` and `dest`, of a call of `R3`'s.
    input: Bytes,
    paid_in_eth: bool,
    pub(super) charged: U256,
    pub(super) received: U256,
}

impl Called {
    /// `dest`, the second word.
    fn dest(&self) -> U256 {
        U256::from_be_slice(&self.input[36..68])
    }

    /// The token of a sweep; none of a trade.
    fn swept(&self) -> Option<Address> {
        let sweeps = self
            .input
            .starts_with(&keccak256("sweepToFees(address)")[..4]);
        sweeps.then(|| Address::from_slice(&self.input[16..36]))
    }

    /// Who is paid: `dest` 0-159, or the sender for none.
    fn recipient(&self) -> Address {
        let named = Address::from_word(B256::from(self.dest() << 96 >> 96));
        if named.is_zero() { self.sender } else { named }
    }

    /// `dest` 224-247.
    fn channel(&self) -> u64 {
        ((self.dest() >> 224_usize) & U256::from(0xff_ffff_u32)).to()
    }

    /// `dest` 255: the output is paid as native ETH.
    fn paid_out_in_eth(&self) -> bool {
        self.dest().bit(255)
    }
}

fn bytes(value: &Value) -> Bytes {
    value.as_str().unwrap().parse().unwrap()
}

/// The calls of `routers` within `frame` that trade or sweep, in the order they ended: a trade answers what it charged and
/// what the recipient received, a sweep two amounts too, and a router's callback nothing.
fn answered(frame: &Value, routers: &[Address], out: &mut Vec<Called>) {
    if !frame["error"].is_null() {
        return;
    }
    for call in frame["calls"].as_array().into_iter().flatten() {
        answered(call, routers, out);
    }
    if frame["type"] != "CALL" || !routers.contains(&address(&frame["to"])) {
        return;
    }
    let (input, output) = (bytes(&frame["input"]), frame["output"].as_str());
    let output: Bytes = output.map_or(Bytes::new(), |answer| answer.parse().unwrap());
    if output.len() == 64 {
        out.push(Called {
            router: address(&frame["to"]),
            sender: address(&frame["from"]),
            input,
            paid_in_eth: frame["value"].as_str().is_some_and(|value| value != "0x0"),
            charged: U256::from_be_slice(&output[..32]),
            received: U256::from_be_slice(&output[32..]),
        });
    }
}

/// The trades and the sweeps of `routers` in the transaction of `receipt`, by the node's call trace, in the order they ended.
pub(super) async fn called(anvil: &Anvil, receipt: &Value, routers: &[Address]) -> Vec<Called> {
    let of = json!([receipt["transactionHash"], { "tracer": "callTracer" }]);
    let trace: Value = anvil.call("debug_traceTransaction", of).await;
    let mut out = Vec::new();
    answered(&trace, routers, &mut out);
    out
}

/// The history's swap rows of `accounts`, by their transaction, each transaction's in log order.
async fn rows_by_transaction(base: &str, accounts: &[Address]) -> BTreeMap<String, Vec<Value>> {
    let mut rows = Vec::new();
    for account in accounts {
        let path = format!("accounts/{account:#x}/history?kinds=swap&limit=1000");
        let history = read(base, &path).await;
        for row in page(&history, "rows") {
            assert_eq!(address(&row["swap"]["sender"]), *account, "{row}");
            rows.push(row.clone());
        }
    }
    rows.sort_by_key(|row| row["logIndex"].as_u64());
    let mut out: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for row in rows {
        let tx = row["tx"].as_str().unwrap().to_owned();
        out.entry(tx).or_default().push(row);
    }
    out
}

/// One side of a row: its token, amount, party and whether it was native ETH.
fn side(swap: &Value, [token, amount, party, native]: [&str; 4]) -> [Value; 4] {
    [token, amount, party, native].map(|name| swap[name].clone())
}

/// `row` is the trade `called`, of which `trade` says the rest.
fn is_the_trade(name: &str, row: &Value, called: &Called, trade: &Trade) {
    let swap = &row["swap"];
    let what = format!("{name}: {swap} of {called:?}");
    let hex = |address: Address| json!(format!("{address:#x}"));
    assert_eq!(swap["sender"], hex(called.sender), "{what}");
    assert_eq!(swap["channel"], called.channel(), "{what}");
    assert_eq!(swap["flowsKnown"], true, "{what}");
    let pay = side(swap, ["tokenIn", "amountIn", "payer", "nativeIn"]);
    let paid = [
        hex(trade.pays),
        json!(called.charged.to_string()),
        hex(called.sender),
        json!(called.paid_in_eth),
    ];
    assert_eq!(pay, paid, "{what}");
    let receive = side(swap, ["tokenOut", "amountOut", "recipient", "nativeOut"]);
    let received = [
        hex(trade.gives),
        json!(called.received.to_string()),
        hex(called.recipient()),
        json!(called.paid_out_in_eth()),
    ];
    assert_eq!(receive, received, "{what}");
    let takes = swap["takes"].as_array().unwrap();
    assert_eq!(takes.len(), trade.takes, "{what}");
    for take in takes {
        assert_eq!(address(&take["taker"]), called.router, "{what}");
        assert_eq!(address(&take["owner"]), called.sender, "{what}");
        assert_eq!(take["flowsKnown"], true, "{what}");
    }
    let executor = trade.says.as_ref().map(|says| {
        let kept = &says[..says.len().min(FILLS_KEPT)];
        let fills = alloy_primitives::hex::encode_prefixed(kept);
        json!({ "fillsLength": says.len(), "fills": fills })
    });
    let mut answered = swap["executor"].clone();
    if let Some(fields) = answered.as_object_mut() {
        let named = fields.remove("address").unwrap();
        // the route begins with the executor's part, whose first 20 bytes are its address
        let route = 4 + 32 * 4;
        let called = Address::from_slice(&called.input[route..route + 20]);
        assert_eq!(named, hex(called), "{what}");
    }
    assert_eq!(answered, executor.unwrap_or_default(), "{what}");
}

/// The one swap of `W2`'s that the `calls` of the routers without an event in T10 are: the sums of both, whoever `Z` had them pay.
fn is_one_swap_of_both(row: &Value, calls: &[Called], script: &Script<'_>) {
    let swap = &row["swap"];
    let hex = |address: Address| json!(format!("{address:#x}"));
    let sum = |of: fn(&Called) -> U256| json!(calls.iter().map(of).sum::<U256>().to_string());
    assert_eq!(calls.len(), 2, "{calls:?}");
    let pay = side(swap, ["tokenIn", "amountIn", "payer", "nativeIn"]);
    let paid = [
        hex(script.quote),
        sum(|call| call.charged),
        hex(script.z),
        json!(false),
    ];
    assert_eq!(pay, paid, "{swap}");
    let receive = side(swap, ["tokenOut", "amountOut", "recipient", "nativeOut"]);
    let received = [
        hex(script.base),
        sum(|call| call.received),
        hex(script.w2),
        json!(false),
    ];
    assert_eq!(receive, received, "{swap}");
    assert_eq!(
        (&swap["channel"], &swap["executor"]),
        (&json!(0), &Value::Null)
    );
    let takers: Vec<Address> = (swap["takes"].as_array().unwrap().iter())
        .map(|take| address(&take["taker"]))
        .collect();
    assert_eq!(takers, [script.set1.router, script.set2.router]);
    for take in swap["takes"].as_array().unwrap() {
        assert_eq!(address(&take["owner"]), script.w2, "{take}");
    }
}

/// "R3's trades", of the transactions `sent`: each trade one row of its sender's, equal to what its call and the router's
/// answer say, and beside them in T10 one row of `W2`'s for both of the routers without an event; what an executor brought,
/// and native ETH, reached the recipient; `R3`'s account adds up; and each trade's `kept` is what stayed there of it.
pub(super) async fn as_the_router_returned(base: &str, script: &Script<'_>, sent: &[Sent]) {
    let r3 = script.parts.r3;
    let routers = [script.set1.router, script.set2.router, r3];
    let accounts = [script.w2, script.z, script.parts.z2];
    let mut rows = rows_by_transaction(base, &accounts).await;
    let mut left_more = BTreeSet::new();
    let mut account = BTreeMap::new();
    let mut two_alike = Vec::new();
    for Sent {
        name,
        receipt,
        trades: expected,
    } in sent
    {
        let tx = receipt["transactionHash"].as_str().unwrap();
        let called = called(script.chain.anvil, receipt, &routers).await;
        let (of_r3, older): (Vec<_>, Vec<_>) = called.into_iter().partition(|c| c.router == r3);
        let mut rows = rows.remove(tx).unwrap_or_default();
        let blocks: BTreeSet<Option<u64>> = rows.iter().map(|row| row["block"].as_u64()).collect();
        assert_eq!(blocks.len(), 1, "{name}: {rows:?}");
        if !older.is_empty() {
            let at = (rows.iter()).position(|row| address(&row["swap"]["sender"]) == script.w2);
            is_one_swap_of_both(&rows.remove(at.unwrap()), &older, script);
        }
        assert_eq!(rows.len(), expected.len(), "{name}: {rows:?}");
        let trades: Vec<&Called> = of_r3.iter().filter(|c| c.swept().is_none()).collect();
        assert_eq!(trades.len(), expected.len(), "{name}: {of_r3:?}");
        for ((row, called), trade) in rows.iter().zip(trades).zip(expected) {
            is_the_trade(name, row, called, trade);
            if trade.says.is_some() || called.paid_out_in_eth() {
                reached_the_recipient(script, receipt, &row["swap"]).await;
            }
        }
        left_more.extend(account_adds_up(script, (name, receipt), &rows).await);
        stays(&mut account, &of_r3, &rows);
        let (_, at) = around(receipt);
        assert_eq!(account, account_of_r3(script, &at).await, "{name}");
        if ["T13", "T14"].contains(name) {
            two_alike.extend(rows);
        }
    }
    // the rules of these kept something, T7's of what a chance brought; T11's is swept in the same transaction
    assert_eq!(left_more, BTreeSet::from(["T5", "T6", "T7", "T9", "T13"]));
    alike_but_for_kept(&two_alike);
}

/// The recipient of the trade `swap` gained its `amountOut` in `receipt`'s block, by the chain, of the token or of native ETH:
/// an executor pays the router, which sends on what came, and so does the book for native ETH.
pub(super) async fn reached_the_recipient(script: &Script<'_>, receipt: &Value, swap: &Value) {
    let native = swap["nativeOut"] == true;
    let token = if native {
        Address::ZERO
    } else {
        address(&swap["tokenOut"])
    };
    let got = gained(script, token, address(&swap["recipient"]), receipt).await;
    assert_eq!(got, Ok(amount(&swap["amountOut"])), "{swap}");
}

/// Adds to `account`, what `R3` holds in the book by its trades' rows, what stayed of each trade of `rows`, and empties it of
/// what a sweep took, which found there just what the trades before it had left: `calls` are both, in order.
fn stays(account: &mut BTreeMap<Address, U256>, calls: &[Called], rows: &[Value]) {
    let mut rows = rows.iter();
    for call in calls {
        if let Some(token) = call.swept() {
            assert_eq!(account.remove(&token), Some(call.charged), "{call:?}");
            continue;
        }
        let swap = &rows.next().unwrap()["swap"];
        let kept = amount(&swap["kept"]);
        if !kept.is_zero() {
            *account.entry(address(&swap["tokenOut"])).or_default() += kept;
        }
    }
}

/// T13's row and T14's: the output of a take of each never reached the recipient, and only `kept` says that T13's rules kept
/// it and that T14's route gave it back.
fn alike_but_for_kept(rows: &[Value]) {
    let [keeps, gives_back] = rows else {
        panic!("not T13 and T14: {rows:?}");
    };
    let mut both = [keeps, gives_back].map(|row| row["swap"].clone());
    let kept = both.each_mut().map(|swap| swap["kept"].take());
    assert_eq!(kept, [json!(SWAP_BASE.to_string()), json!("0")]);
    // of their takes, all but their places and what the orders held
    for take in (both.iter_mut()).flat_map(|swap| swap["takes"].as_array_mut().unwrap()) {
        let said = [
            "side",
            "base",
            "quote",
            "fee",
            "inFrom",
            "outTo",
            "flowsKnown",
        ];
        *take = said.map(|field| take[field].clone()).into_iter().collect();
    }
    assert_eq!(both[0], both[1]);
}

/// What moved through `R3`'s book account in `receipt`'s block: SYNC.md 5.4's `G + X` of it, by the takes of the rows and the
/// chain's own Withdraws, is what its balance changed by, token by token. The transaction's name when that left more there.
async fn account_adds_up<'n>(
    script: &Script<'_>,
    (name, receipt): (&'n str, &Value),
    rows: &[Value],
) -> Option<&'n str> {
    let r3 = script.parts.r3;
    // each token's sum in and out of the account
    let mut moved: BTreeMap<Address, (U256, U256)> = BTreeMap::new();
    for take in rows
        .iter()
        .flat_map(|row| row["swap"]["takes"].as_array().unwrap())
    {
        let (base, quote) = match take["marketId"].as_u64().unwrap() {
            2 => (script.base, script.weth),
            _ => (script.base, script.quote),
        };
        let [amount_of_base, amount_of_quote, fee] =
            ["base", "quote", "fee"].map(|f| amount(&take[f]));
        let (paid, got) = if take["side"] == "buy" {
            ((quote, amount_of_quote + fee), (base, amount_of_base))
        } else {
            ((base, amount_of_base), (quote, amount_of_quote - fee))
        };
        // a side that a wallet paid or received passes the account by: G and X cancel
        if take["inFrom"].is_null() {
            moved.entry(paid.0).or_default().1 += paid.1;
        }
        if take["outTo"].is_null() {
            moved.entry(got.0).or_default().0 += got.1;
        }
    }
    let withdraw = format!(
        "{:#x}",
        keccak256("Withdraw(address,address,address,uint256)")
    );
    for log in receipt["logs"].as_array().unwrap() {
        let topics = log["topics"].as_array().unwrap();
        if address(&log["address"]) == script.book && topics[0] == withdraw.as_str() {
            let [user, token] = [1, 2].map(|i| Address::from_slice(&bytes(&topics[i])[12..]));
            if user == r3 {
                let sum = &mut moved.entry(token).or_default().1;
                *sum += U256::from_be_slice(&bytes(&log["data"])[32..]);
            }
        }
    }
    let (before, at) = around(receipt);
    let [before, at] = [
        account_of_r3(script, &before).await,
        account_of_r3(script, &at).await,
    ];
    let mut left_more = false;
    for token in [script.weth, script.quote, script.base] {
        let of = |held: &BTreeMap<Address, U256>| held.get(&token).copied().unwrap_or_default();
        let (into, out) = moved.get(&token).copied().unwrap_or_default();
        assert_eq!(of(&before) + into, of(&at) + out, "{name}: {token:#x}");
        left_more |= of(&at) > of(&before);
    }
    left_more.then_some(name)
}

/// What `R3`'s book account holds at `block`, each token that it holds, read from the chain.
pub(super) async fn account_of_r3(script: &Script<'_>, block: &str) -> BTreeMap<Address, U256> {
    let mut held = BTreeMap::new();
    for (id, token) in [(1, script.weth), (2, script.quote), (3, script.base)] {
        let of = vec![Abi::uint(id), Abi::address(script.parts.r3)];
        let data = abi_call("balanceOf(uint256,address)", of);
        let amount = words_at(script.chain.anvil, script.book, &data, block).await[0];
        if !amount.is_zero() {
            held.insert(token, amount);
        }
    }
    held
}

/// "R3's trades" over a whole run: every `kept` in the database, less what `R3`'s sweeps found in its book account, is what
/// the account holds at the head.
pub(super) async fn all_that_stayed(db: &TestDb, script: &Script<'_>) {
    let kept: Vec<(Vec<u8>, String)> = sqlx::query_as(
        "SELECT token_out, sum(kept)::text FROM swaps WHERE kept > 0 GROUP BY token_out",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let mut account: BTreeMap<Address, U256> = (kept.iter())
        .map(|(token, sum)| (Address::from_slice(token), sum.parse().unwrap()))
        .collect();
    let topic = keccak256("Swept(address,address,uint256,uint256)");
    let of = json!([{ "address": script.parts.r3, "topics": [topic], "fromBlock": "0x0" }]);
    let sweeps: Vec<Value> = script.chain.anvil.call("eth_getLogs", of).await;
    assert_eq!(sweeps.len(), 1, "T11's alone: {sweeps:?}");
    for sweep in sweeps {
        let token = Address::from_slice(&bytes(&sweep["topics"][1])[12..]);
        *account.get_mut(&token).unwrap() -= U256::from_be_slice(&bytes(&sweep["data"])[..32]);
    }
    assert_eq!(account, account_of_r3(script, "latest").await);
}
