//! S5's case (VERIFICATION.md 2): a plain transfer into the book of exactly a router take's `paid`, in that take's
//! window, while the take's input comes from the router's account. A wallet's route of two hops: the first sells TKA
//! for TKB from the payer's wallet into the router's account; the second is a FLIPS hop whose flip names the strategy
//! that is no FlipStrategy, which sends the TKB the flip's pair id and rest position name to the book's address, then
//! buys WETH with all the TKB the route holds and delivers it to the payer. The run traces the transaction first
//! (`debug_traceCall`) to learn the second take's `paid`, then sends it with the flip naming that amount (`S5`), one
//! more (`S5a`), or that amount of TKA, its `probes` 1 (`S5b`): the two whose transfer is not of the take's input token
//! and `paid`, which EVENTS.md 7.3 tells from the take's input (its flows unknown).

use alloy_primitives::{Address, U256};
use olobook_core::protocol::Pos;
use olobook_core::protocol::calls::RouterCall;
use olobook_core::protocol::params::{Tag, TakeParams, hop, mode};
use olobook_core::protocol::router_words::{Amounts, Dest, Flip, Hop};

use super::{Action, Drawn, Effect, Generator};
use crate::support::actions;

/// The markets of the route: TKA/TKB, then WETH/TKB (deployment.json's first and second).
const SELL_MARKET: usize = 0;
const BUY_MARKET: usize = 1;
/// The byte offset of a pool list's first entry, where a flip would write its rest (this one names none).
const FIRST_ENTRY: u16 = 3;
/// A swap's deadline, far past any run.
const FAR: u64 = 4_000_000_000;

/// What the hostile flip of S5's route sends: the take's `paid` of its input (TKB), one more, or `paid` of TKA.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum S5Kind {
    Paid,
    More,
    OtherToken,
}

impl Generator {
    /// The route's call, the hostile flip naming `named` (its position the low 32 bits, its rest position the high
    /// ones: tools/attribution/HostileStrategy.sol) and `probes` (1: TKA).
    fn s5_call(&self, (payer, hops): (Address, &[Hop]), (named, probes): (u64, u8)) -> RouterCall {
        let mut hops = hops.to_vec();
        let flip = &mut hops[1].flips[0];
        flip.pair_id = u32::try_from(named & u64::from(u32::MAX)).unwrap();
        flip.rest_pos = Pos(u32::try_from(named >> 32).unwrap());
        flip.probes = probes;
        RouterCall::SwapRoute {
            amounts: Amounts {
                amount_in: U256::from(1_u128 << 100),
                amount_out: U256::ZERO,
            },
            dest: Dest {
                recipient: payer,
                deadline: FAR,
                unwrap: false,
            },
            hops,
        }
    }

    /// S5's transaction (or `kind`'s), its flip naming 1 until the run names the second take's `paid` (`s5_named`).
    pub(super) fn s5(&mut self, kind: S5Kind) -> Option<(&'static str, Vec<Action>)> {
        let payer = self.wallet();
        let (sell, base) = self.side(SELL_MARKET, false)?;
        let (buy, _) = self.side(BUY_MARKET, true)?;
        let part =
            (base * U256::from(self.rng.u64(1..=20)) / U256::from(100_u8)).max(U256::from(1_u8));
        let take = |buy_base, amount, mode, router| TakeParams {
            buy_base,
            amount,
            mode,
            max_left: U256::ZERO,
            router,
            tag: Tag::default(),
        };
        let hops = vec![
            Hop {
                c: self.d.markets[SELL_MARKET].c,
                take: take(false, part, 0, hop::FROM_PAYER),
                keep: U256::ZERO,
                list: sell,
                flips: Vec::new(),
            },
            Hop {
                c: self.d.markets[BUY_MARKET].c,
                take: take(
                    true,
                    U256::ZERO,
                    mode::QUOTE,
                    hop::TO_RECIPIENT | hop::FLIPS,
                ),
                keep: U256::ZERO,
                list: buy,
                flips: vec![Flip {
                    strategy: self.d.hostile_strategy,
                    pair_id: 1,
                    rest_pos: Pos(0),
                    probes: 0,
                    entry: FIRST_ENTRY,
                    version_tag: 0,
                }],
            },
        ];
        let call = self.s5_call((payer, &hops), (1, 0));
        let router = self.router();
        self.s5_route = Some((payer, router, hops, kind));
        let tx = actions::router_call(payer, router, call, "swap");
        let what = format!(
            "{payer:#x} swaps TKA for WETH through the router's account, a transfer of the second take's paid between"
        );
        let tag = match kind {
            S5Kind::Paid => "S5",
            S5Kind::More => "S5a",
            S5Kind::OtherToken => "S5b",
        };
        Some((tag, vec![Action::of(tx, what, Effect::None)]))
    }

    /// Whether the transaction just drawn is S5's, which awaits the second take's `paid`.
    pub(crate) fn s5_pending(&self) -> bool {
        self.s5_route.is_some()
    }

    /// S5's transaction with its flip naming the second take's `paid`, as the run traced it (or its kind's amount).
    pub(crate) fn s5_named(&mut self, drawn: &mut Drawn, paid: u64) {
        let Some((payer, router, hops, kind)) = self.s5_route.take() else {
            return;
        };
        let named = match kind {
            S5Kind::Paid => (paid, 0),
            S5Kind::More => (paid + 1, 0),
            S5Kind::OtherToken => (paid, 1),
        };
        let call = self.s5_call((payer, &hops), named);
        let data = actions::router_call(payer, router, call, "swap").data;
        drawn.data.clone_from(&data);
        drawn.actions[0].data = data;
    }
}
