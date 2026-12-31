//! A run's transactions sent to a chain (VERIFICATION.md 2): each drawn by the generator or written in the corpus, sent
//! one a block, its actions' outcomes, its truth and the assumptions it breaks read from its call tree. A run sends them in two parts,
//! with the chain's time moved past the daily export's time between (P6); a chain generated again from the same seed
//! sends the same transactions with the same move at the same point (P5).

use alloy_primitives::{Address, U256};
use olobook_core::protocol::config_word::ConfigWord;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::book_logs::BookLog;
use crate::chain::{self, Deployment};
use crate::corpus::{Case, Written};
use crate::generator::{Drawn, Effect, Generator, Step};
use crate::pairs;
use crate::properties::FeeToken;
use crate::support::actions::{Abi, abi_call};
use crate::support::anvil::{Anvil, quantity};
use crate::support::service;
use crate::truth::{self, Broken, Flip, Mined, RouterCall, RouterTake, Transfer};

/// How long a sent transaction may take to be mined, anvil mining it at once on a machine whose load slows it down.
const MINED_WITHIN: Duration = Duration::from_secs(60);
/// Every transaction's gas limit: nothing is estimated (as the acceptance runs').
const GAS: u64 = 16_000_000;
/// The daily export's time of day, in seconds (the process's `snapshots.export.at`, run.rs).
pub(crate) const EXPORT_AT_SECS: u64 = 9 * 3_600;
const DAY: u64 = 86_400;
/// The book's `Take`'s topic 0 (EVENTS.md 3.1).
const TAKE: &str = "0x4c07ba3db217ac137e823b21232f1dc5d592a06e096514b0682c75aca3b1366f";

/// A transaction the run sent.
pub(crate) struct Sent {
    /// Its scenario (generator.rs `Drawn::tag`).
    pub(crate) tag: &'static str,
    pub(crate) what: String,
    pub(crate) hash: String,
    pub(crate) block: u64,
    /// Each action's outcome.
    pub(crate) ok: Vec<bool>,
}

/// What the run sent and what the chain says of it.
#[derive(Default)]
pub(crate) struct Chain {
    pub(crate) sent: Vec<Sent>,
    pub(crate) reverted: usize,
    pub(crate) truth: Vec<Transfer>,
    /// The book's logs, each with its caller (truth.rs).
    pub(crate) book_logs: Vec<BookLog>,
    pub(crate) takes: Vec<RouterTake>,
    /// The router's calls, each with its transaction's index.
    pub(crate) routers: Vec<(usize, RouterCall)>,
    /// What the router that logs events held in the book after each transaction with a trade through it, by the
    /// transaction's index; nothing changes it between them.
    pub(crate) accounts: BTreeMap<usize, BTreeMap<Address, U256>>,
    /// The strategies' flips, each a `Flipped` log.
    pub(crate) flips: Vec<Flip>,
    /// The strategies' pairs.
    pub(crate) pairs: pairs::Truth,
    pub(crate) broken: Vec<Broken>,
    /// The blocks the chain's time was moved at for the daily export, and that time.
    pub(crate) export: Option<(u64, u64)>,
    /// Each transaction as it was sent, for the corpus (corpus.rs).
    pub(crate) written: Vec<Written>,
}

/// What a run sends.
#[derive(Clone, Debug)]
pub(crate) enum Plan {
    /// `count` transactions drawn from `seed`; with `forced`, every biased sequence and scenario in turn (generator.rs).
    Drawn {
        seed: u64,
        count: usize,
        forced: bool,
    },
    /// A corpus run's transactions, as written.
    Written(Case),
}

impl Plan {
    /// The seed the run's other draws come from (P5's split): the plan's, or the one its corpus run was drawn from.
    pub(crate) fn seed(&self) -> u64 {
        match self {
            Plan::Drawn { seed, .. } => *seed,
            Plan::Written(case) => case.seed,
        }
    }

    pub(crate) fn count(&self) -> usize {
        match self {
            Plan::Drawn { count, .. } => *count,
            Plan::Written(case) => case.transactions.len(),
        }
    }

    /// Where the run's first part ends: a quarter to three quarters of it, drawn from the seed, or where the corpus
    /// run's did.
    /// The blocks the reference is to mine while it awaits the daily export: a corpus run's, when it names them.
    pub(crate) fn mined(&self) -> Option<u64> {
        match self {
            Plan::Drawn { .. } => None,
            Plan::Written(case) => case.mined,
        }
    }

    pub(crate) fn first_part(&self) -> usize {
        match self {
            Plan::Drawn { seed, count, .. } => {
                let mut rng = fastrand::Rng::with_seed(seed ^ 0x5eed);
                rng.usize(count / 4..=count * 3 / 4).max(1)
            }
            Plan::Written(case) => case.first_part,
        }
    }
}

/// Where a run's transactions come from.
enum Source {
    Drawn(Box<Generator>),
    Written(std::vec::IntoIter<Written>),
}

/// The market id and version of the config word `c`, with `c`.
fn version(c: U256) -> ((u32, u16), U256) {
    let word = ConfigWord::decode(c);
    ((word.market_id.0, word.version.0), c)
}

/// The receipt of the transaction `hash`, reverted or not.
async fn mined(anvil: &Anvil, hash: &str) -> Value {
    let start = Instant::now();
    while start.elapsed() <= MINED_WITHIN {
        let receipt: Value = anvil.call("eth_getTransactionReceipt", json!([hash])).await;
        if !receipt.is_null() {
            return receipt;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("transaction {hash} was not mined within {MINED_WITHIN:?}")
}

/// Each action's outcome: the transaction's status for one action; for the Sequencer's, the `bool[]` its `run` returned
/// (all false when the transaction reverted).
fn outcomes(drawn: &Drawn, receipt: &Value, trace: &Value) -> Vec<bool> {
    let ok = receipt["status"] == "0x1";
    if drawn.actions.len() == 1 || !ok {
        return vec![ok; drawn.actions.len()];
    }
    let output = alloy_primitives::hex::decode(trace["output"].as_str().unwrap()).unwrap();
    let words: Vec<U256> = output.chunks(32).map(U256::from_be_slice).collect();
    // the ABI of a bool[]: its offset, its length, its items
    words[2..].iter().map(|w| !w.is_zero()).collect()
}

/// A drawn transaction as `eth_sendTransaction` and `debug_traceCall` take it.
fn transaction(drawn: &Drawn) -> Value {
    json!({
        "from": format!("{:#x}", drawn.from),
        "to": format!("{:#x}", drawn.to),
        "data": format!("0x{}", alloy_primitives::hex::encode(&drawn.data)),
        "gas": format!("{GAS:#x}"),
        "value": format!("{:#x}", drawn.value),
    })
}

/// The `Take` logs of a call tree in the order its frames made them: each one's data words.
fn takes(frame: &Value, out: &mut Vec<Vec<U256>>) {
    for log in frame["logs"].as_array().into_iter().flatten() {
        if log["topics"][0].as_str() == Some(TAKE) {
            let data = alloy_primitives::hex::decode(log["data"].as_str().unwrap()).unwrap();
            out.push(data.chunks(32).map(U256::from_be_slice).collect());
        }
    }
    for call in frame["calls"].as_array().into_iter().flatten() {
        takes(call, out);
    }
}

/// S5's second take's `paid` (a buy's quote and fee: EVENTS.md 7.3), from a trace of the transaction at the head
/// before it is sent; none when the route takes nothing there.
async fn traced_paid(anvil: &Anvil, drawn: &Drawn) -> Option<u64> {
    let trace: Value = anvil
        .call(
            "debug_traceCall",
            json!([transaction(drawn), "latest", { "tracer": "callTracer", "tracerConfig": { "withLog": true } }]),
        )
        .await;
    let mut found = Vec::new();
    takes(&trace, &mut found);
    let words = found.get(1)?;
    u64::try_from(words.get(2)?.checked_add(*words.get(3)?)?).ok()
}

/// Sends a drawn transaction and returns its hash, receipt and call tree.
async fn send(anvil: &Anvil, drawn: &Drawn) -> (String, Value, Value) {
    let tx = transaction(drawn);
    let hash: String = anvil.call("eth_sendTransaction", json!([tx])).await;
    let receipt = mined(anvil, &hash).await;
    let trace: Value = anvil
        .call(
            "debug_traceTransaction",
            json!([hash, { "tracer": "callTracer", "tracerConfig": { "withLog": true } }]),
        )
        .await;
    (hash, receipt, trace)
}

/// The clones each owner's `createAt` makes with salts 1 and 2, read from the BrokerFactory (`cloneAddress`).
async fn future_clones(anvil: &Anvil, d: &Deployment) -> Vec<(Address, U256, Address)> {
    let mut out = Vec::new();
    for owner in ["O1", "O2", "O3"].map(|o| d.actor(o)) {
        for salt in 1..=2_u64 {
            let data = abi_call(
                "cloneAddress(address,address,bytes32)",
                vec![Abi::address(owner), Abi::address(owner), Abi::uint(salt)],
            );
            let answer = chain::read_call(anvil, d.broker_factory, &data).await;
            out.push((
                owner,
                U256::from(salt),
                Address::from_slice(&answer[12..32]),
            ));
        }
    }
    out
}

/// A run's sending: the chain, the deployment as the run has changed it, the generator and what was sent so far.
pub(crate) struct Sender<'a> {
    anvil: &'a Anvil,
    pub(crate) d: Deployment,
    source: Source,
    pub(crate) chain: Chain,
    pub(crate) fee: FeeToken,
    next: usize,
    /// Each market version's C, by the market's id and the version.
    versions: BTreeMap<(u32, u16), U256>,
}

impl<'a> Sender<'a> {
    /// The sending of `plan` to `anvil`, the fixture's deployment `d` on it.
    pub(crate) async fn new(anvil: &'a Anvil, d: Deployment, plan: &Plan) -> Sender<'a> {
        let source = match plan {
            Plan::Drawn {
                seed,
                count,
                forced,
            } => {
                let future = future_clones(anvil, &d).await;
                let generator = Generator::new(*seed, d.clone(), *count, future);
                Source::Drawn(Box::new(if *forced {
                    generator.forcing()
                } else {
                    generator
                }))
            }
            Plan::Written(case) => Source::Written(case.transactions.clone().into_iter()),
        };
        let fee = FeeToken {
            on: u64::MAX,
            withdrawal: (d.clones[0].clone, u64::MAX),
        };
        let versions = d.markets.iter().map(|m| version(m.c)).collect();
        Sender {
            versions,
            anvil,
            source,
            d,
            chain: Chain::default(),
            fee,
            next: 0,
        }
    }

    /// What a mined transaction's actions change in the run's deployment: the clones `createAt` made, and the C of a
    /// market's new version after a fee change, read back from the book.
    async fn registered(&mut self, (drawn, ok): (&Drawn, &[bool])) {
        for (action, ok) in drawn.actions.iter().zip(ok) {
            match &action.effect {
                Effect::Created(clone) if *ok => self.d.clones.push(*clone),
                Effect::Version(market) if *ok => {
                    let id = self.d.markets[*market].id;
                    let data = abi_call("configOf(uint32)", vec![Abi::uint(u64::from(id))]);
                    let answer = chain::read_call(self.anvil, self.d.book, &data).await;
                    let c = U256::from_be_slice(&answer);
                    self.d.markets[*market].c = c;
                    self.versions.extend([version(c)]);
                    if let Source::Drawn(generator) = &mut self.source {
                        generator.set_version(*market, c);
                    }
                }
                _ => {}
            }
        }
    }

    /// Sends the run's transactions up to `end` (an index). With `follower`, a process syncing the chain live, each is
    /// sent once that process has committed the block before it: anvil reads at its head block's hash while it mines
    /// the next block can see that block's state (anvil 1.8.5), so a balance read of SYNC.md 5.1 at the head could see
    /// a transaction after its batch and report a mismatch the book never had.
    pub(crate) async fn send_until(&mut self, end: usize, follower: Option<&str>) {
        while self.next < end {
            let index = self.next;
            let mut drawn = match &mut self.source {
                Source::Drawn(generator) => generator.next(index),
                Source::Written(written) => written.next().unwrap().drawn(),
            };
            if let Source::Drawn(generator) = &mut self.source
                && generator.s5_pending()
            {
                let paid = traced_paid(self.anvil, &drawn).await.unwrap_or(1);
                generator.s5_named(&mut drawn, paid);
            }
            let (hash, receipt, trace) = send(self.anvil, &drawn).await;
            let block = quantity(receipt["blockNumber"].as_str().unwrap());
            if let Some(base) = follower {
                service::wait_for_synced(base, block).await;
            }
            let ok = outcomes(&drawn, &receipt, &trace);
            self.chain.reverted += ok.iter().filter(|ok| !**ok).count();
            self.registered((&drawn, &ok)).await;
            match drawn.step {
                Some(Step::FeeOn) => {
                    assert!(ok[0], "the fee was not turned on");
                    self.fee.on = block;
                }
                Some(Step::FeeWithdrawal) => {
                    assert!(ok[0], "the clone's withdrawal of the fee token reverted");
                    self.fee.withdrawal.1 = block;
                }
                None => {}
            }
            let mined = Mined {
                tx: index,
                receipt: &receipt,
                trace: &trace,
                fee_on: block > self.fee.on,
            };
            let read = truth::read(&mined, &self.d);
            let called = read.called.clone();
            if read.routers.iter().any(|call| call.trade.is_some()) {
                let account = chain::event_routers_account(self.anvil, &self.d).await;
                self.chain.accounts.insert(index, account);
            }
            self.record(read, index);
            (self.chain.pairs)
                .read(self.anvil, index, &called, &self.versions)
                .await;
            self.chain.sent.push(Sent {
                tag: drawn.tag,
                what: drawn.what(),
                hash,
                block,
                ok: ok.clone(),
            });
            self.chain.written.push(Written::of(&drawn));
            let effects = drawn
                .actions
                .into_iter()
                .map(|a| a.effect)
                .zip(ok)
                .collect();
            if let Source::Drawn(generator) = &mut self.source {
                generator.mined(effects);
            }
            self.next += 1;
        }
    }

    fn record(&mut self, read: truth::Read, index: usize) {
        self.chain.truth.extend(read.transfers);
        self.chain.book_logs.extend(read.book_logs);
        self.chain.takes.extend(read.takes);
        (self.chain.routers).extend(read.routers.into_iter().map(|r| (index, r)));
        self.chain.flips.extend(read.flips);
        self.chain.pairs.logs.extend(read.pairs);
        self.chain.pairs.under.extend(read.under);
        self.chain.broken.extend(read.broken);
    }

    /// Moves the chain's time past the next daily export time (`EXPORT_AT_SECS`), and mines `finalized` blocks after
    /// it, so that a block after it is final: the block and the time (ACCEPTANCE.md 4, step 1, as scenario C does).
    pub(crate) async fn pass_export_time(&mut self, finalized: u64) -> (u64, u64) {
        let head = self.anvil.block(self.anvil.head().await).await;
        let now = quantity(head["timestamp"].as_str().unwrap());
        let mut at = now / DAY * DAY + EXPORT_AT_SECS;
        if at <= now {
            at += DAY;
        }
        let _: Value = self
            .anvil
            .call("evm_setNextBlockTimestamp", json!([at + 1]))
            .await;
        self.anvil.mine(finalized).await;
        let block = self.anvil.head().await;
        self.chain.export = Some((block, at));
        (block, at)
    }
}
