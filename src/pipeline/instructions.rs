//! The writer's instructions (SYNC.md 10.2): what the live mode's other parts send the deployment's task, the only part
//! that changes the state, commits or publishes. Each instruction names the hashes it rests on and is dropped, unrun,
//! when they no longer hold, so the parts never wait for each other. The block input is what the per-block fetch
//! produces for a block (10.4); the queue they travel on is bounded (`live.queue_blocks`, 10.1). The journal is the
//! chain as the task holds it, which the parts beside it read.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::events::RawLog;
use std::collections::BTreeMap;
use tokio::sync::mpsc;

use crate::fetch::FetchedBlock;
use crate::fetch::plan::Created;

/// Why a block was taken as it was (SYNC.md 9, `olobook_live_blocks_total{reason}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// The live mode fetched it on its own (SYNC.md 10.4).
    Fetched,
    /// A planned handover's successor fetched it while it prepared (SYNC.md 7.8).
    Prepared,
    /// Taken with no request: its header pushed, its logs excluded by its bloom (SYNC.md 10.4).
    Pushed,
}

impl Reason {
    /// Its label.
    pub fn label(self) -> &'static str {
        match self {
            Reason::Fetched => "fetched",
            Reason::Prepared => "prepared",
            Reason::Pushed => "pushed",
        }
    }
}

/// A block's input, whichever path took it: what "apply block `N`" carries (SYNC.md 10.2). Every path yields the same
/// logs and senders for a block (SYNC.md 2.3), so the same state hashes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockInput {
    /// `N`.
    pub number: u64,
    /// Its hash.
    pub hash: B256,
    /// Its parent's hash: the instruction is dropped when it is not the cursor's hash once `N` is next.
    pub parent_hash: B256,
    /// Its time, unix seconds.
    pub time: u64,
    /// Every log fetched for it, deduplicated, in position order. The apply step leaves out the transactions whose
    /// only logs are `Transfer`s (SYNC.md 2.3; API.md 4.3).
    pub logs: Vec<RawLog>,
    /// The senders it needs (EVENTS.md 7.1).
    pub senders: BTreeMap<B256, Address>,
    /// Why it was taken as it was.
    pub reason: Reason,
    /// The `Fz` agreed before its header was taken (SYNC.md 4.1): its block and hash.
    pub finalized: (u64, B256),
    /// The clones and strategies its logs were read with (SYNC.md 10.4, "Discovery in flight").
    pub watched: Created,
    /// The clones and strategies its logs create (EVENTS.md 2.1).
    pub creations: Created,
}

impl BlockInput {
    /// The block as a batch applies it (SYNC.md 6.1): every block of the live mode is applied, with its parent hash.
    pub fn fetched(&self) -> FetchedBlock {
        FetchedBlock {
            number: self.number,
            hash: self.hash,
            parent_hash: Some(self.parent_hash),
            time: self.time,
            logs: self.logs.clone(),
            senders: self.senders.clone(),
        }
    }
}

/// The deployment's chain as its task holds it, which it publishes to the parts beside it after every commit and
/// rollback (SYNC.md 10.2, 10.5): the confirmed block `fc` and the hash of each tail block above it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Journal {
    /// `fc` and its hash (SYNC.md 4.1).
    pub confirmed: (u64, B256),
    /// The tail blocks `fc + 1 ..= cursor` and their hashes.
    pub tail: BTreeMap<u64, B256>,
}

impl Journal {
    /// The cursor block and its hash: the last tail block, else `fc`.
    pub fn cursor(&self) -> (u64, B256) {
        self.tail
            .last_key_value()
            .map_or(self.confirmed, |(number, hash)| (*number, *hash))
    }

    /// The deployment's hash at `number`: a tail block's, or `fc`'s; none below `fc` or above the cursor.
    pub fn hash_at(&self, number: u64) -> Option<B256> {
        if number == self.confirmed.0 {
            return Some(self.confirmed.1);
        }
        self.tail.get(&number).copied()
    }
}

/// "Roll back to `Y`" (SYNC.md 10.2, 10.5): `Y` and its hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RollBackTo {
    /// `Y`.
    pub to: u64,
    /// Its hash, the chain's and the deployment's.
    pub hash: B256,
}

/// An instruction to the deployment's task (SYNC.md 10.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Instruction {
    /// Apply block `N`.
    Apply(Box<BlockInput>),
    /// Roll back to `Y`.
    RollBack(RollBackTo),
    /// No tail block is on the chain any more and the chain's hash at `fc` is not `fc`'s: a reorg deeper than finality
    /// (SYNC.md 10.5, 4.4). `confirmed` is the `fc` the rollback handler compared.
    Deep {
        /// `fc` and its hash as the handler found them.
        confirmed: (u64, B256),
    },
    /// The block, its logs excluded by its bloom, has some (SYNC.md 10.4, "The logs bloom"): the state lacks them.
    Missed {
        /// The block and its hash.
        block: (u64, B256),
    },
}

/// SYNC.md 10.2: "apply block `N`" is dropped, unrun, when its parent hash is not `parent`, the hash of the block it
/// must rest on (the cursor's, or the block before it in the same batch).
pub fn apply_is_stale(input: &BlockInput, parent: B256) -> bool {
    input.parent_hash != parent
}

/// SYNC.md 10.2: "roll back to `Y`" is dropped, unrun, when the deployment's hash at `Y` (its journal, or `fc`'s) is not
/// that hash, or the cursor is not above `Y`.
pub fn rollback_is_stale(rollback: &RollBackTo, journal: &Journal) -> bool {
    journal.hash_at(rollback.to) != Some(rollback.hash) || journal.cursor().0 <= rollback.to
}

/// A missed block's finding is dropped when the deployment is not on that block any more (SYNC.md 10.2): its hash there is
/// another, or the cursor is below it. A block below `fc` stays what it was.
pub fn missed_is_stale((number, hash): (u64, B256), journal: &Journal) -> bool {
    number > journal.cursor().0 || journal.hash_at(number).is_some_and(|own| own != hash)
}

/// A deep reorg's finding is dropped when `fc` is no longer the block the handler compared.
pub fn deep_is_stale(confirmed: (u64, B256), journal: &Journal) -> bool {
    journal.confirmed != confirmed
}

/// The queue is closed: the task no longer runs the live mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the live mode's instruction queue is closed")]
pub struct Closed;

/// The sending side of the instruction queue (SYNC.md 10.2), which every part beside the task holds a clone of.
#[derive(Clone, Debug)]
pub struct Instructions(mpsc::Sender<Instruction>);

impl Instructions {
    /// Sends `instruction`, waiting while the queue is full.
    pub async fn send(&self, instruction: Instruction) -> Result<(), Closed> {
        self.0.send(instruction).await.map_err(|_| Closed)
    }

    /// Sends `instruction` when the queue has room, else gives it back.
    pub fn try_send(&self, instruction: Instruction) -> Result<(), Instruction> {
        self.0
            .try_send(instruction)
            .map_err(|error| error.into_inner())
    }
}

/// The task's side of the instruction queue.
#[derive(Debug)]
pub struct InstructionReceiver(mpsc::Receiver<Instruction>);

impl InstructionReceiver {
    /// The next instruction; none once every sender is gone.
    pub async fn recv(&mut self) -> Option<Instruction> {
        self.0.recv().await
    }

    /// An instruction already waiting, if any.
    pub fn try_recv(&mut self) -> Option<Instruction> {
        self.0.try_recv().ok()
    }
}

/// The bounded instruction queue (SYNC.md 10.2), at most `capacity` waiting (`live.queue_blocks`, SYNC.md 10.1).
pub fn queue(capacity: usize) -> (Instructions, InstructionReceiver) {
    let (sender, receiver) = mpsc::channel(capacity.max(1));
    (Instructions(sender), InstructionReceiver(receiver))
}

/// The block inputs the task has taken and not applied yet, by number (SYNC.md 10.2, "Order"): at most
/// `live.queue_blocks` of them; one more means the commits do not keep up (SYNC.md 10.1, `queue`).
#[derive(Debug)]
pub struct Taken {
    inputs: BTreeMap<u64, BlockInput>,
    limit: usize,
}

/// More block inputs wait than `live.queue_blocks` allows (SYNC.md 10.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("more than {0} block inputs wait")]
pub struct Full(pub usize);

impl Taken {
    /// No input, at most `limit` (`live.queue_blocks`).
    pub fn new(limit: usize) -> Self {
        Self {
            inputs: BTreeMap::new(),
            limit,
        }
    }

    /// Takes `input`, replacing an earlier one of its number; errs once more than the limit wait.
    pub fn put(&mut self, input: BlockInput) -> Result<(), Full> {
        self.inputs.insert(input.number, input);
        if self.inputs.len() > self.limit {
            return Err(Full(self.limit));
        }
        Ok(())
    }

    /// The input of block `number`, taken out.
    pub fn take(&mut self, number: u64) -> Option<BlockInput> {
        self.inputs.remove(&number)
    }

    /// The input of block `number`, if one waits.
    pub fn get(&self, number: u64) -> Option<&BlockInput> {
        self.inputs.get(&number)
    }

    /// Drops every input at or below `cursor` (applied, or below a rollback) or above `above` when given (SYNC.md 4.3
    /// step 5: the inputs above a rollback's target are discarded).
    pub fn keep_within(&mut self, cursor: u64, above: Option<u64>) {
        self.inputs
            .retain(|number, _| *number > cursor && above.is_none_or(|limit| *number <= limit));
    }

    /// Drops every input.
    pub fn clear(&mut self) {
        self.inputs.clear();
    }

    /// How many wait (`olobook_writer_queue_blocks`).
    pub fn len(&self) -> usize {
        self.inputs.len()
    }

    /// None waits.
    pub fn is_empty(&self) -> bool {
        self.inputs.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(number: u64, parent: u8) -> BlockInput {
        BlockInput {
            number,
            hash: B256::repeat_byte(u8::try_from(number).unwrap()),
            parent_hash: B256::repeat_byte(parent),
            time: 100 + number,
            logs: Vec::new(),
            senders: BTreeMap::new(),
            reason: Reason::Fetched,
            finalized: (1, B256::repeat_byte(1)),
            watched: Created::default(),
            creations: Created::default(),
        }
    }

    fn journal() -> Journal {
        Journal {
            confirmed: (10, B256::repeat_byte(10)),
            tail: [(11, B256::repeat_byte(11)), (12, B256::repeat_byte(12))]
                .into_iter()
                .collect(),
        }
    }

    /// Spec: SYNC 10.2 (apply block N is dropped, unrun, when its parent hash is not the cursor's hash when it is next)
    #[test]
    fn an_input_that_does_not_rest_on_the_cursor_is_stale() {
        let cursor = journal().cursor();
        assert_eq!(cursor, (12, B256::repeat_byte(12)));
        assert!(!apply_is_stale(&input(13, 12), cursor.1));
        assert!(apply_is_stale(&input(13, 0xf0), cursor.1));
    }

    /// Spec: SYNC 10.2 (roll back to Y is dropped, unrun, when the deployment's hash at Y, its journal's or fc's, is not
    /// that hash, or the cursor is not above Y)
    #[test]
    fn a_rollback_off_the_journal_or_not_below_the_cursor_is_stale() {
        let journal = journal();
        let to = |to: u64, hash: u8| RollBackTo {
            to,
            hash: B256::repeat_byte(hash),
        };
        assert!(!rollback_is_stale(&to(11, 11), &journal));
        assert!(!rollback_is_stale(&to(10, 10), &journal));
        assert!(rollback_is_stale(&to(11, 0xf0), &journal));
        assert!(rollback_is_stale(&to(12, 12), &journal));
        assert!(rollback_is_stale(&to(9, 9), &journal));
    }

    /// Spec: SYNC 10.2 (a reorg deeper than finality is dropped, unrun, when `fc` is no longer the one it names: `fc`
    /// moved, or its hash is another), 10.5
    #[test]
    fn a_deep_reorg_of_another_fc_is_stale() {
        let journal = journal();
        let fc = journal.confirmed;
        assert!(!deep_is_stale(fc, &journal));
        assert!(deep_is_stale((fc.0, B256::repeat_byte(0xf0)), &journal));
        assert!(deep_is_stale((fc.0.saturating_sub(1), fc.1), &journal));
    }

    /// Spec: SYNC 10.2 (a pause for a block with logs its bloom excluded is dropped, unrun, when the deployment's hash
    /// at the block is no longer that hash, or its cursor is below it), 10.4 ("The logs bloom")
    #[test]
    fn a_missed_block_the_deployment_is_not_on_is_stale() {
        let journal = journal();
        let at = |number: u64, hash: u8| (number, B256::repeat_byte(hash));
        for block in [at(12, 12), at(11, 11), at(10, 10), at(7, 7)] {
            assert!(!missed_is_stale(block, &journal), "{block:?}");
        }
        for block in [at(12, 0xf0), at(11, 0xf0), at(10, 0xf0), at(13, 13)] {
            assert!(missed_is_stale(block, &journal), "{block:?}");
        }
    }

    /// Spec: SYNC 10.1, 10.2 (at most `live.queue_blocks` block inputs wait; inputs above a rollback's target are
    /// discarded, 4.3 step 5)
    #[test]
    fn taken_inputs_are_bounded_and_discarded_above_a_rollback() {
        let mut taken = Taken::new(2);
        assert_eq!(taken.put(input(13, 12)), Ok(()));
        assert_eq!(taken.put(input(14, 13)), Ok(()));
        assert_eq!(taken.put(input(15, 14)), Err(Full(2)));
        taken.keep_within(12, Some(13));
        assert_eq!(taken.len(), 1);
        assert_eq!(taken.take(13).map(|input| input.number), Some(13));
    }
}
