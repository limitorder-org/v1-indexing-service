//! The live mode's instructions and its fetches' ends, acted on (SYNC.md 10.2, 10.4, 10.5, 4.3 step 5, 3.6, 10.6): an
//! input taken, a rollback run (again after the backoff when its commit fails), a deep reorg's pause, the inputs and
//! reads a rollback makes stale dropped, a failed fetch's backoff.

use super::*;
use crate::store::cursor::PauseRow;

impl<T: RpcTransport> Loop<'_, T> {
    /// `first`, then every instruction on the queue now (SYNC.md 10.2). After a rollback, the inputs already on the
    /// queue were fetched before it: they are dropped, the other instructions kept (4.3 step 5).
    pub(super) async fn instructions(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        state: &mut DeploymentState,
        (first, queued): (Option<Instruction>, &mut InstructionReceiver),
        (clock, waits): (&dyn Clock, Waits),
    ) -> Option<LiveEnd> {
        let mut pending: std::collections::VecDeque<Instruction> = first.into_iter().collect();
        loop {
            let instruction = pending.pop_front().or_else(|| queued.try_recv())?;
            let rollbacks = self.rollbacks;
            if let Some(end) = self
                .instruction(pipeline, state, instruction, (clock, waits))
                .await
            {
                return Some(end);
            }
            if self.rollbacks != rollbacks {
                discard(&mut self.fetches, (&mut pending, queued)).await;
            }
        }
    }

    /// An instruction (SYNC.md 10.2), run between two commits unless the hashes it names no longer hold.
    async fn instruction(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        state: &mut DeploymentState,
        instruction: Instruction,
        (clock, waits): (&dyn Clock, Waits),
    ) -> Option<LiveEnd> {
        match instruction {
            Instruction::Apply(input) => {
                let number = input.number;
                self.fetching.remove(&number);
                if number <= state.book().cursor().block {
                    return None;
                }
                self.accepted.insert(number, std::time::Instant::now());
                self.attempts.remove(&number);
                self.check(pipeline, &input);
                self.taken
                    .put(*input)
                    .err()
                    .map(|_| LiveEnd::Handover(Handover::Queue))
            }
            Instruction::RollBack(to) => {
                let journal = self.journal.borrow().clone();
                if instructions::rollback_is_stale(&to, &journal) {
                    return None;
                }
                // a block number stays far below u64::MAX
                let undone: Vec<u64> = journal
                    .tail
                    .range(to.to.saturating_add(1)..)
                    .map(|(number, _)| *number)
                    .collect();
                let rolled = reorg::roll_back(
                    &pipeline.context,
                    state,
                    (to.to, undone.as_slice()),
                    pipeline.status,
                )
                .await;
                match rolled {
                    Ok(()) => {
                        tracing::warn!(
                            chain = self.label,
                            to = to.to,
                            "rolled back by the rollback handler"
                        );
                        self.rolled_back(to.to);
                        None
                    }
                    // SYNC.md 10.6: a rollback whose commit fails runs again after the backoff, as a batch does
                    Err(error) => match self.failed(pipeline, error, (clock, waits)).await {
                        Ok(wait) => {
                            self.rollback_again(to, wait);
                            None
                        }
                        Err(end) => Some(end),
                    },
                }
            }
            Instruction::Deep { confirmed } => {
                if instructions::deep_is_stale(confirmed, &self.journal.borrow()) {
                    return None;
                }
                tracing::error!(
                    chain = self.label,
                    block = confirmed.0,
                    "reorg deeper than finality"
                );
                Some(paused(pipeline, PauseReason::DeepReorg.row()).await)
            }
            // SYNC.md 10.4, "The logs bloom": the state lacks the block's logs, and may lack others': an operator's, as a
            // verification's difference is (STATE.md 9.2)
            Instruction::Missed { block } => {
                if instructions::missed_is_stale(block, &self.journal.borrow()) {
                    return None;
                }
                tracing::error!(
                    chain = self.label,
                    block = block.0,
                    "a block its logsBloom excluded has logs the state lacks: paused"
                );
                let row = PauseRow {
                    at_block: Some(block.0),
                    ..PauseReason::VerifyMismatch.row()
                };
                Some(paused(pipeline, row).await)
            }
        }
    }

    /// Reads the logs of `input` beside the task when it is a block taken with no request that is checked (SYNC.md 10.4,
    /// "The logs bloom").
    fn check(&mut self, pipeline: &Pipeline<'_, T>, input: &BlockInput) {
        if input.reason != Reason::Pushed || !bloom::sampled(input.number) {
            return;
        }
        while let Some(ended) = self.checks.try_join_next() {
            // a check that panicked is a defect, as a fetch's is
            if let Err(join) = ended
                && join.is_panic()
            {
                std::panic::resume_unwind(join.into_panic());
            }
        }
        let deployment = pipeline.context.deployment;
        let chain_id = deployment.config.chain_id;
        if let Some(gate) = LogsBloom::of(chain_id, self.live.settings.logs_bloom) {
            let rpc = Arc::clone(&self.live.rpc);
            self.checks.spawn(bloom::check(
                (
                    rpc,
                    pipeline.context.contracts.clone(),
                    deployment.book_start,
                ),
                (gate, input.clone()),
                (self.live.heads.view(), self.queue.clone()),
            ));
        }
    }

    /// "Roll back to `to`" again after `wait` (SYNC.md 10.6), as the rollback handler sends it: it is run unless 10.2
    /// drops it by then. One waits at a time: a later failure's replaces it, so failures do not pile up retries, and a
    /// rollback run meanwhile drops it.
    fn rollback_again(&mut self, to: RollBackTo, wait: Duration) {
        self.rollback_at = Instant::now().checked_add(wait).map(|at| (to, at));
    }

    /// SYNC.md 4.3 step 5: every input taken and every read in flight above `to` is discarded, with the creations it
    /// found, and no header pushed above it stands (10.4); the next block taken is `to + 1`. A rollback waiting to run
    /// again is dropped (10.6): the chain the handler agreed on has the deployment's block at `to`, and so every block
    /// below it; were the waiting one still needed, the handler sends it again.
    fn rolled_back(&mut self, to: u64) {
        self.live.heads.rolled_back(to);
        self.taken.clear();
        self.fetching.clear();
        self.waiting.clear();
        self.attempts.clear();
        self.accepted.clear();
        self.commit_at = None;
        self.confirm_at = None;
        self.rollback_at = None;
        // the fetches in flight and the inputs already on the queue are of before it (4.3 step 5), and go once the
        // count moves; only its change is read, so its wrapping round is harmless
        self.rollbacks = self.rollbacks.wrapping_add(1);
        self.journal
            .send_modify(|journal| journal.tail.retain(|number, _| *number <= to));
    }

    /// A fetch ended: its input came on the queue, or why it has none (SYNC.md 10.4, 3.6). A header that does not chain
    /// goes to the rollback handler (10.5), and the block is fetched again after the backoff.
    pub(super) async fn joined(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        joined: Result<Result<u64, (u64, FetchError)>, tokio::task::JoinError>,
        (clock, waits): (&dyn Clock, Waits),
    ) -> Option<LiveEnd> {
        let (number, error) = match joined {
            Ok(Ok(_)) => return None,
            Ok(Err(failed)) => failed,
            // a fetch that panicked is a defect: the process stops and restarts from the database
            Err(join) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
            Err(_) => return None,
        };
        self.fetching.remove(&number);
        // SYNC.md 10.3: the chain left for a lower head meanwhile: there is no such block to take, until a head names
        // it
        if self.live.heads.view().borrow().known < Some(number) {
            return None;
        }
        let attempt = self.attempts.entry(number).or_insert(0);
        let backoff = crate::backoff::delay(*attempt);
        // the backoff caps at 15 s long before u32::MAX attempts
        *attempt = attempt.saturating_add(1);
        let error = match error {
            FetchError::NotChained { .. } => {
                self.trigger.check();
                self.waiting
                    .insert(number, Instant::now().checked_add(backoff)?);
                return None;
            }
            FetchError::Agree(error) => BatchError::Read(error),
        };
        match self.failed(pipeline, error, (clock, waits)).await {
            Ok(wait) => {
                self.waiting
                    .insert(number, Instant::now().checked_add(wait)?);
                None
            }
            Err(end) => Some(end),
        }
    }
}

/// The live mode's end by the pause `row` (SYNC.md 6.4).
async fn paused<T: RpcTransport>(pipeline: &mut Pipeline<'_, T>, row: PauseRow) -> LiveEnd {
    let written = pipeline.pause(row.clone()).await;
    LiveEnd::End(written.map(|_| Ended::Paused(row)))
}

/// SYNC.md 4.3 step 5: after a rollback, the fetches in flight and the inputs already waiting, in `pending` or on the
/// queue, are of before it: they go; the other instructions stay, in their order (10.2). A fetch may be sending its
/// input as it is stopped, so each has ended before the queue is emptied.
async fn discard<F: 'static>(
    fetches: &mut JoinSet<F>,
    (pending, queued): (
        &mut std::collections::VecDeque<Instruction>,
        &mut InstructionReceiver,
    ),
) {
    fetches.shutdown().await;
    pending.retain(|instruction| !matches!(instruction, Instruction::Apply(_)));
    while let Some(instruction) = queued.try_recv() {
        if !matches!(instruction, Instruction::Apply(_)) {
            pending.push_back(instruction);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::instructions::Reason;

    fn input(number: u64) -> Box<BlockInput> {
        Box::new(BlockInput {
            number,
            hash: B256::repeat_byte(u8::try_from(number).unwrap()),
            parent_hash: B256::repeat_byte(u8::try_from(number - 1).unwrap()),
            time: 100 + number,
            logs: Vec::new(),
            senders: BTreeMap::new(),
            reason: Reason::Fetched,
            finalized: (1, B256::repeat_byte(1)),
            watched: Created::default(),
            creations: Created::default(),
        })
    }

    fn kind(instruction: &Instruction) -> &'static str {
        match instruction {
            Instruction::Apply(_) => "apply",
            Instruction::RollBack(_) => "rollback",
            Instruction::Deep { .. } => "deep",
            Instruction::Missed { .. } => "missed",
        }
    }

    /// A stand-in for a deployment's fetches with none in flight.
    fn no_fetches() -> JoinSet<()> {
        JoinSet::new()
    }

    /// Spec: SYNC 4.3 step 5 (after a rollback every fetch in flight goes: one at work on another thread as it is
    /// stopped sends its input before the queue is emptied, never after)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fetch_at_work_as_a_rollback_comes_leaves_no_input() {
        for _ in 0..50 {
            let (queue, mut queued) = crate::pipeline::instructions::queue(8);
            let (begun, beginning) = tokio::sync::oneshot::channel();
            let mut fetches = JoinSet::new();
            fetches.spawn(async move {
                begun.send(()).unwrap();
                // its answer decoded and compared, without a pause at which it could be stopped
                std::thread::sleep(Duration::from_millis(2));
                queue.send(Instruction::Apply(input(13))).await.ok();
            });
            beginning.await.unwrap();
            let mut pending = std::collections::VecDeque::new();
            discard(&mut fetches, (&mut pending, &mut queued)).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert!(queued.try_recv().is_none(), "an input after the rollback");
        }
    }

    /// Spec: SYNC 4.3 step 5 (after a rollback, the inputs already taken or waiting were fetched before it: they are
    /// dropped), 10.2 (the other instructions are run, in their order)
    #[tokio::test]
    async fn a_rollback_drops_the_inputs_waiting_and_keeps_the_rest() {
        let (queue, mut queued) = crate::pipeline::instructions::queue(8);
        let deep = Instruction::Deep {
            confirmed: (10, B256::repeat_byte(10)),
        };
        for instruction in [
            Instruction::Apply(input(13)),
            deep,
            Instruction::Apply(input(14)),
            Instruction::Missed {
                block: (11, B256::repeat_byte(11)),
            },
        ] {
            queue.send(instruction).await.unwrap();
        }
        let back = RollBackTo {
            to: 11,
            hash: B256::repeat_byte(11),
        };
        let mut pending = std::collections::VecDeque::from([
            Instruction::Apply(input(12)),
            Instruction::RollBack(back),
        ]);
        discard(&mut no_fetches(), (&mut pending, &mut queued)).await;
        let kinds: Vec<&str> = pending.iter().map(kind).collect();
        assert_eq!(kinds, vec!["rollback", "deep", "missed"]);
        assert!(queued.try_recv().is_none(), "the queue emptied");
    }
}
