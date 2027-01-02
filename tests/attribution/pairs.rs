//! The strategies' pairs (VERIFICATION.md 2, "Truth" and P7; EVENTS.md 5.6). The truth is the chain's: each
//! strategy's `PairSet`s name its positions, its `legPairOf` is read at every one of them after each transaction that
//! called it, and the call tree says which book logs its calls made, so who placed each order. The service's side is
//! its tables: the bindings it held after each block it committed, recorded by a trigger of the harness, and the pair
//! on each order's row.
//!
//! The two shapes that the logs do not tell (EVENTS.md 5.6, "What the logs do not tell") are read from the chain too
//! and counted: a difference that involves a pair of one of them, from its transaction on, is counted, not failed.
//!
//! P6 reads from here what a leg held right before a move, as the strategy read it, and whether the clone had cancelled it.

use alloy_primitives::{Address, B256, U256, b256};
use serde_json::Value;
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet};

use crate::book_logs::BookLog;
use crate::properties::{Counted, Failure, Findings};
use crate::support::anvil::Anvil;
use crate::support::strategy::leg_pair_of;
use crate::truth::Flip;

/// A FlipStrategy's `PairSet`'s topic 0 (EVENTS.md 3.5).
pub(crate) const PAIR_SET: B256 =
    b256!("809a2afd0dd16c83fed1408d710e835175f9ce9df58e16776bce74b78bc171b2");

/// What the chain says of the leg that a move's `flip` grew, in the version that the pair left, right before the move.
pub(crate) struct Before {
    /// What it held as the strategy read it (`orderOf`): the open of the pair's leg, 0 when there was none.
    pub(crate) held: U256,
    /// What the clone's own cancel of it, earlier in the transaction, ended, when that was anything (EVENTS.md 5.6,
    /// "Whose cancel it was").
    pub(crate) own_cancel: Option<U256>,
    /// Whether the service has its position bound as `legPairOf` has it; where not, P7 judges it.
    pub(crate) bound_alike: bool,
}

impl Before {
    /// Of `flip`, by a strategy of `clone`.
    pub(crate) fn of(
        truth: &Truth,
        served: &Served,
        logs: &[BookLog],
        (flip, clone): (&Flip, Address),
    ) -> Before {
        let of_the_pair = |l: &&PairLog| {
            (l.strategy, l.pair_id) == (flip.strategy, flip.pair)
                && (l.block, l.log_index) < (flip.block, flip.log_index)
        };
        let pair = truth.logs.iter().rfind(of_the_pair).unwrap();
        let (pos, tick) = if flip.bid { pair.bid } else { pair.ask };
        let at = pair.at(pos);
        // no order rests anew in an older version, so its bindings stay as they are to the end of the run
        let bound = truth.now.get(&at).copied();
        let (_, ours) = served.bindings.last_key_value().unwrap();
        let read = (flip.reads.iter()).find(|r| (r.version, r.pos) == (at.version, pos));
        let read = read.unwrap_or_else(|| panic!("{flip:?} did not read its leg at {at:?}"));
        let of_the_leg = (read.maker, read.bid, read.tick) == (clone, flip.bid, tick);
        let gone = (logs.iter())
            .filter(|l| l.tx == flip.tx && l.log_index < flip.log_index)
            .filter(|l| l.caller == Some(clone))
            .filter(|l| !truth.under.contains_key(&(flip.block, l.log_index)))
            .filter_map(|l| l.ended)
            .rfind(|o| {
                (o.market, o.version, o.pos, o.bid, o.tick)
                    == (at.market, at.version, pos, flip.bid, tick)
            });
        let paired = bound == Some(flip.pair);
        Before {
            held: if paired && of_the_leg {
                read.open
            } else {
                U256::ZERO
            },
            own_cancel: (gone.map(|o| o.open)).filter(|open| paired && !open.is_zero()),
            bound_alike: ours.get(&at).copied() == bound,
        }
    }
}

/// The two shapes' names among the counted cases.
const OWN_ORDER: &str = "P7 own order";
const RUN: &str = "P7 run";

/// A position a pair of `strategy` names, in one version of one market.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct At {
    pub(crate) strategy: Address,
    pub(crate) market: u32,
    pub(crate) version: u16,
    pub(crate) pos: u32,
}

/// The pair each position is bound to.
pub(crate) type Bindings = BTreeMap<At, u32>;

/// A strategy's `PairSet`: where it stands, its pair and the pair word's fields; each leg its position and tick.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PairLog {
    tx: usize,
    block: u64,
    log_index: u64,
    strategy: Address,
    pair_id: u32,
    market: u32,
    version: u16,
    bid: (u32, u32),
    ask: (u32, u32),
}

impl PairLog {
    /// The `PairSet` of `pair_id` whose pair word is `word` (EVENTS.md 3.5: bidPos 0-31, askPos 32-63, bidTick
    /// 64-89, askTick 90-115, marketId 176-207, version 208-223).
    pub(crate) fn of(
        (tx, block, log_index): (usize, u64, u64),
        strategy: Address,
        pair_id: u32,
        word: U256,
    ) -> PairLog {
        let bits = |at: usize, bits: usize| {
            ((word >> at) & ((U256::from(1_u8) << bits) - U256::from(1_u8))).to::<u32>()
        };
        PairLog {
            tx,
            block,
            log_index,
            strategy,
            pair_id,
            market: bits(176, 32),
            version: u16::try_from(bits(208, 16)).unwrap(),
            bid: (bits(0, 32), bits(64, 26)),
            ask: (bits(32, 32), bits(90, 26)),
        }
    }

    fn at(&self, pos: u32) -> At {
        At {
            strategy: self.strategy,
            market: self.market,
            version: self.version,
            pos,
        }
    }
}

/// What the chain says of the strategies' pairs over a run.
#[derive(Default)]
pub(crate) struct Truth {
    pub(crate) logs: Vec<PairLog>,
    /// Each book log a strategy's call made, by its block and log index, with that strategy.
    pub(crate) under: BTreeMap<(u64, u64), Address>,
    /// `legPairOf` where a transaction changed it: the transaction, the position and the pair it has after it.
    changes: Vec<(usize, At, u32)>,
    now: Bindings,
}

impl Truth {
    /// After transaction `tx`, at the head: `legPairOf` of each strategy it `called`, at every position a pair of that
    /// strategy has named (only a call of a strategy changes its `legPairOf`); `versions` is each market version's C.
    pub(crate) async fn read(
        &mut self,
        anvil: &Anvil,
        tx: usize,
        called: &BTreeSet<Address>,
        versions: &BTreeMap<(u32, u16), U256>,
    ) {
        let named: BTreeSet<At> = (self.logs.iter())
            .filter(|l| called.contains(&l.strategy))
            .flat_map(|l| [l.at(l.bid.0), l.at(l.ask.0)])
            .collect();
        for at in named {
            let c = versions[&(at.market, at.version)];
            // a strategy never clears the record, so a position once bound stays bound
            if let Some(pair) = leg_pair_of(anvil, at.strategy, c, at.pos).await
                && self.now.insert(at, pair) != Some(pair)
            {
                self.changes.push((tx, at, pair));
            }
        }
    }
}

/// An order's row: where it was created, whose it is, its position, side and placed tick, and its pair.
#[derive(Debug)]
pub(crate) struct Record {
    created: (u64, u64),
    maker: Address,
    market: u32,
    version: u16,
    pos: u32,
    bid: bool,
    tick: u32,
    pair: Option<(Address, u32)>,
}

/// The service's side: the bindings after each block it committed, and its orders' rows in creation order.
pub(crate) struct Served {
    bindings: BTreeMap<u64, Bindings>,
    records: Vec<Record>,
}

/// Has the database keep the bindings the service holds at each commit: a trigger on its cursor, deferred to the
/// commit, so after every write of the batch. Set before the service starts, on its migrated database.
pub(crate) async fn record_bindings(pool: &PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE harness_bindings (block_number bigint PRIMARY KEY, bindings text NOT NULL);
         CREATE FUNCTION harness_record_bindings() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           INSERT INTO harness_bindings
           SELECT NEW.block_number, coalesce(json_agg(json_build_array(
                    encode(strategy, 'hex'), market_id, version, pos, pair_id)), '[]')::text
             FROM flip_leg_bindings
           ON CONFLICT (block_number) DO UPDATE SET bindings = EXCLUDED.bindings;
           RETURN NULL;
         END $$;
         CREATE CONSTRAINT TRIGGER harness_record_bindings AFTER INSERT OR UPDATE ON chain_cursor
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION harness_record_bindings();",
    )
    .execute(pool)
    .await
    .unwrap();
}

fn small(value: &Value) -> u32 {
    u32::try_from(value.as_u64().unwrap()).unwrap()
}

/// What the database `pool` holds (above), of its one deployment.
pub(crate) async fn served(pool: &PgPool) -> Served {
    let rows: Vec<(i64, String)> =
        sqlx::query_as("SELECT block_number, bindings FROM harness_bindings")
            .fetch_all(pool)
            .await
            .unwrap();
    let bindings = (rows.into_iter())
        .map(|(block, text)| {
            let rows: Vec<Vec<Value>> = serde_json::from_str(&text).unwrap();
            let bindings = (rows.iter())
                .map(|r| {
                    let at = At {
                        strategy: r[0].as_str().unwrap().parse().unwrap(),
                        market: small(&r[1]),
                        version: u16::try_from(small(&r[2])).unwrap(),
                        pos: small(&r[3]),
                    };
                    (at, small(&r[4]))
                })
                .collect();
            (u64::try_from(block).unwrap(), bindings)
        })
        .collect();
    type Row = (
        i64,
        i32,
        Vec<u8>,
        i64,
        i32,
        i64,
        bool,
        i32,
        Option<Vec<u8>>,
        Option<i64>,
    );
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT created_block, created_log_index, maker, market_id, version, pos, is_bid, placed_tick, pair_strategy,
                pair_id
           FROM pool_orders ORDER BY created_block, created_log_index, created_sub_index",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let records = (rows.into_iter())
        .map(
            |(block, log, maker, market, version, pos, bid, tick, strategy, pair)| Record {
                created: (u64::try_from(block).unwrap(), u64::try_from(log).unwrap()),
                maker: Address::from_slice(&maker),
                market: u32::try_from(market).unwrap(),
                version: u16::try_from(version).unwrap(),
                pos: u32::try_from(pos).unwrap(),
                bid,
                tick: u32::try_from(tick).unwrap(),
                pair: (strategy.zip(pair))
                    .map(|(s, id)| (Address::from_slice(&s), u32::try_from(id).unwrap())),
            },
        )
        .collect();
    Served { bindings, records }
}

/// The pairs of the two shapes, each from the transaction that made it.
#[derive(Default)]
struct Shapes {
    pairs: BTreeMap<(Address, u32), usize>,
}

impl Shapes {
    fn add(&mut self, strategy: Address, pair: u32, tx: usize) {
        let first = self.pairs.entry((strategy, pair)).or_insert(tx);
        *first = (*first).min(tx);
    }

    fn holds(&self, strategy: Address, pair: Option<u32>, tx: usize) -> bool {
        pair.is_some_and(|p| (self.pairs.get(&(strategy, p))).is_some_and(|first| *first <= tx))
    }
}

fn counted(case: &'static str, strategy: Address, block: u64) -> Counted {
    Counted {
        case,
        account: strategy,
        token: Address::ZERO,
        block,
        payer: None,
    }
}

/// "Two positions, each named by two pairs of one run" (EVENTS.md 5.6): a run is a strategy's `PairSet`s at log
/// indices that follow one another.
fn runs(logs: &[PairLog], shapes: &mut Shapes, out: &mut Findings) {
    let follows = |a: &PairLog, b: &PairLog| {
        a.tx == b.tx && a.strategy == b.strategy && a.log_index + 1 == b.log_index
    };
    for run in logs.chunk_by(follows) {
        let mut named: BTreeMap<At, usize> = BTreeMap::new();
        for l in run {
            for at in [l.at(l.bid.0), l.at(l.ask.0)] {
                *named.entry(at).or_default() += 1;
            }
        }
        if named.values().filter(|pairs| **pairs > 1).count() > 1 {
            for l in run {
                shapes.add(l.strategy, l.pair_id, l.tx);
            }
            out.counted
                .push(counted(RUN, run[0].strategy, run[0].block));
        }
    }
}

/// "An order the clone placed itself, directly before the strategy hosts, amends or relocates a pair that names its
/// position, on its side and at its tick" (EVENTS.md 5.6), which the service took for the leg: no book log of the
/// clone's stands between the two but the strategy's own.
fn own_orders(
    truth: &Truth,
    served: &Served,
    logs: &[BookLog],
    shapes: &mut Shapes,
    out: &mut Findings,
) {
    for r in &served.records {
        let Some((strategy, pair)) = r.pair else {
            continue;
        };
        if truth.under.contains_key(&r.created) {
            continue;
        }
        let names = |l: &&PairLog| {
            let leg = if r.bid { l.bid } else { l.ask };
            (l.block, l.strategy, l.pair_id, l.market, l.version)
                == (r.created.0, strategy, pair, r.market, r.version)
                && leg == (r.pos, r.tick)
                && l.log_index > r.created.1
        };
        let Some(set) = truth.logs.iter().find(names) else {
            continue;
        };
        let between = (logs.iter()).any(|l| {
            l.tx == set.tx
                && l.caller == Some(r.maker)
                && r.created.1 < l.log_index
                && l.log_index < set.log_index
                && truth.under.get(&(r.created.0, l.log_index)) != Some(&strategy)
        });
        if !between {
            shapes.add(strategy, pair, set.tx);
            out.counted.push(counted(OWN_ORDER, strategy, set.block));
        }
    }
}

/// What P7 compared: the orders strategies placed, the clones' and wallets' own orders at a position a pair names, and
/// the bindings, over every transaction.
#[derive(Debug, Default)]
pub(crate) struct Checked {
    pub(crate) placed: usize,
    pub(crate) own_at_named: usize,
    pub(crate) bindings: usize,
}

/// P7. Pairs: after every transaction, each strategy's bindings equal its `legPairOf` at every position a pair of it
/// has named; each record created in the transaction is of the pair for which the strategy that placed it placed it,
/// and of none when no strategy did (VERIFICATION.md 2). `blocks` is each transaction's block.
pub(crate) fn p7(
    truth: &Truth,
    served: &Served,
    (blocks, logs): (&[u64], &[BookLog]),
    out: &mut Findings,
) -> Checked {
    let mut shapes = Shapes::default();
    runs(&truth.logs, &mut shapes, out);
    own_orders(truth, served, logs, &mut shapes, out);
    let mut check = Check {
        truth,
        shapes,
        named: (truth.logs.iter())
            .flat_map(|l| [l.at(l.bid.0), l.at(l.ask.0)])
            .map(|at| (at.market, at.version, at.pos))
            .collect(),
        chain: Bindings::new(),
        checked: Checked::default(),
        failed: BTreeMap::new(),
    };
    let mut changes = truth.changes.iter().peekable();
    for (tx, block) in blocks.iter().enumerate() {
        while let Some((_, at, pair)) = changes.next_if(|c| c.0 == tx) {
            check.chain.insert(*at, *pair);
        }
        let Some(held) = served.bindings.get(block) else {
            check.fail(tx, format!("no bindings recorded at block {block}"));
            continue;
        };
        check.bindings(tx, held);
        let created: Vec<&Record> = (served.records.iter())
            .filter(|r| r.created.0 == *block)
            .collect();
        check.records(tx, &created);
    }
    (out.failures).extend(check.failed.into_iter().map(|(why, tx)| Failure {
        property: "P7",
        tx: Some(tx),
        why,
    }));
    check.checked
}

/// P7 while it goes through the run: the chain's bindings after the transaction it is at, and each difference once, by
/// its text, with the transaction that first showed it.
struct Check<'a> {
    truth: &'a Truth,
    shapes: Shapes,
    /// The positions a pair of any strategy names, by market, version and position.
    named: BTreeSet<(u32, u16, u32)>,
    chain: Bindings,
    checked: Checked,
    failed: BTreeMap<String, usize>,
}

impl Check<'_> {
    fn fail(&mut self, tx: usize, why: String) {
        self.failed.entry(why).or_insert(tx);
    }

    /// The bindings the service held after transaction `tx` against the chain's.
    fn bindings(&mut self, tx: usize, held: &Bindings) {
        self.checked.bindings += self.chain.len();
        let keys: BTreeSet<At> = self.chain.keys().chain(held.keys()).copied().collect();
        for at in keys {
            let (theirs, ours) = (self.chain.get(&at).copied(), held.get(&at).copied());
            if theirs != ours
                && !self.shapes.holds(at.strategy, theirs, tx)
                && !self.shapes.holds(at.strategy, ours, tx)
            {
                self.fail(
                    tx,
                    format!("{at:?} is bound to {ours:?}, and legPairOf says {theirs:?}"),
                );
            }
        }
    }

    /// The pair of each order `created` in transaction `tx`.
    fn records(&mut self, tx: usize, created: &[&Record]) {
        for (i, r) in created.iter().enumerate() {
            let placer = self.truth.under.get(&r.created).copied();
            let expected = if let Some(strategy) = placer {
                // `legPairOf` tells the pair of the strategy's last order at a position alone
                let again = created[i + 1..].iter().any(|next| {
                    (next.market, next.version, next.pos) == (r.market, r.version, r.pos)
                        && self.truth.under.get(&next.created) == Some(&strategy)
                });
                if again {
                    continue;
                }
                self.checked.placed += 1;
                let at = At {
                    strategy,
                    market: r.market,
                    version: r.version,
                    pos: r.pos,
                };
                self.chain.get(&at).map(|pair| (strategy, *pair))
            } else {
                let named = self.named.contains(&(r.market, r.version, r.pos));
                self.checked.own_at_named += usize::from(named);
                None
            };
            let shaped = |pair: Option<(Address, u32)>| {
                pair.is_some_and(|(s, p)| self.shapes.holds(s, Some(p), tx))
            };
            if r.pair != expected && !shaped(r.pair) && !shaped(expected) {
                self.fail(
                    tx,
                    format!("{r:?}, placed by {placer:?}, is of another pair than {expected:?}"),
                );
            }
        }
    }
}
