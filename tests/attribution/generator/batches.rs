//! The batch calls (VERIFICATION.md 2, "Generator"): a clone's batch slot posted with up to four sub-orders, paid from
//! the clone's account and its owner's wallet (AUTO), then cancelled or claimed, settled in the account or paid to the
//! owner, by the owner or the clone's delegate (`manageBatch`, OLO_INDEXING's `manageBatchSubs`).

use alloy_primitives::{Address, U256};
use olobook_core::protocol::batch_word::BatchKind;
use olobook_core::protocol::calls::{BrokerCall, Settlement};
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{BatchParams, Tag, mode};
use olobook_core::protocol::{Slot, Tick};

use super::{Action, Effect, Generator};
use crate::chain::Clone;
use crate::support::actions;

/// A batch slot a clone posted: its market and version, the slot, and its sub-orders' ticks, sides and amounts.
#[derive(Clone, Debug)]
pub(crate) struct Batch {
    pub(super) clone: Clone,
    pub(super) market: usize,
    pub(super) c: U256,
    pub(super) slot: u16,
    pub(super) ticks: [Tick; 4],
    pub(super) sides: [bool; 4],
    pub(super) live: bool,
}

impl Generator {
    /// A slot of `clone` in `market` posted with one to four sub-orders, each a bid or an ask around the mid, paid as a
    /// place is (AUTO). `market` may be one the random draws do not use (the corpus's hostile token's).
    pub(super) fn batch_post(&mut self, (clone, actor): (Clone, Address), market: usize) -> Action {
        let m = self.d.markets[market].clone();
        let slot = {
            let next = self.next_slots.entry(clone.clone).or_insert(0);
            *next += 1;
            *next
        };
        let mut ticks = [Tick(0); 4];
        let mut sides = [false; 4];
        let mut amounts = [U256::ZERO; 4];
        for i in 0..self.rng.usize(1..=4) {
            sides[i] = self.rng.bool();
            ticks[i] = self.tick(&m, sides[i]);
            amounts[i] = self.base_amount(&m);
        }
        let p = BatchParams {
            kind: BatchKind::Post,
            slot: Slot(slot),
            flags: mode::AUTO,
            mask: 0,
            ticks,
            sides,
            tag: Tag::of_config(m.c),
        };
        let call = BrokerCall::Op {
            op: MarketOp::Batch { k: m.k, p, amounts },
            settlement: Some(Settlement::Internal),
        };
        let batch = Batch {
            clone,
            market,
            c: m.c,
            slot,
            ticks,
            sides,
            live: true,
        };
        let what = format!(
            "{actor:#x} posts slot {slot} of clone {:#x} in market {}",
            clone.clone, m.id
        );
        let tx = actions::clone_call(actor, clone.clone, call, "batch");
        Action::of(tx, what, Effect::Batch(batch))
    }

    /// A posted slot cancelled (it closes) or claimed (it stays), settled in the clone's account or paid to the owner,
    /// by the owner or the clone's delegate.
    pub(super) fn batch_settle(&mut self) -> Option<Action> {
        let live: Vec<usize> = (0..self.batches.len())
            .filter(|i| self.batches[*i].live)
            .collect();
        let index = self.pick(&live)?;
        let b = self.batches[index].clone();
        let actor = match b.clone.delegate {
            Some(delegate) if self.rng.bool() => delegate,
            _ => b.clone.owner,
        };
        let m = self.d.markets[b.market].clone();
        let cancel = self.rng.bool();
        let p = BatchParams {
            kind: if cancel {
                BatchKind::Cancel
            } else {
                BatchKind::Claim
            },
            slot: Slot(b.slot),
            flags: 0,
            mask: 0b1111,
            ticks: b.ticks,
            sides: b.sides,
            tag: Tag::of_config(b.c),
        };
        let wallet = self.rng.bool();
        let call = BrokerCall::Op {
            op: MarketOp::Batch {
                k: m.k,
                p,
                amounts: [U256::ZERO; 4],
            },
            settlement: Some(if wallet {
                Settlement::OwnerWallet
            } else {
                Settlement::Internal
            }),
        };
        let what = format!(
            "{actor:#x} {} slot {} of clone {:#x} to its {}",
            if cancel { "cancels" } else { "claims" },
            b.slot,
            b.clone.clone,
            if wallet { "owner's wallet" } else { "account" }
        );
        let effect = if cancel {
            Effect::Unbatched(index)
        } else {
            Effect::None
        };
        Some(Action::of(
            actions::clone_call(actor, b.clone.clone, call, "batch"),
            what,
            effect,
        ))
    }
}
