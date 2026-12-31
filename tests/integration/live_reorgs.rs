//! Reorgs in the live mode over three providers, two of which must agree (SYNC.md 10.4, "Pushed headers"; 10.5; 4.3
//! step 5), on the devnet chain laid on consecutive numbers and sealed, so that a push proves a block. After a reorg a
//! provider pushes its new head alone, as geth does: what it pushed for the numbers below it is of the branch the chain
//! left. The random runs are live_reorgs_random.rs's.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;
use olobook_indexer::api::meta::Target;
use olobook_indexer::api::state::{Registry, Served};
use olobook_indexer::config::ChainConfig;
use olobook_indexer::handover::prepare::{Inputs, Preparation, Stamped, in_step_with};
use olobook_indexer::pipeline::instructions::BlockInput;
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::view::{PublishedView, Publisher, RollbackMessage};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use crate::live::{Harness, Opened, devnet_chain, harness_of};
use crate::live_modes::{at, caught_up, hash_of, until_hash};
use crate::live_providers::{serve, sides};
use crate::support::devnet_api;
use crate::support::fake_chain::StreamBlock;
use crate::support::metrics::{recorder, until_value, value_of};
use crate::support::sealed::{bloom_of, sealed};

/// A sealed chain: its blocks, and the header each one's push gives.
pub(crate) type Sealed = (Vec<StreamBlock>, Vec<Value>);

pub(crate) fn seal(stream: &[StreamBlock]) -> Sealed {
    sealed(stream, bloom_of).into_iter().unzip()
}

/// The chain, the index of an empty block of it with three empty ones after it, and the branch that replaces those.
struct Branches {
    chain: Sealed,
    last: usize,
    fork: Sealed,
}

fn branches() -> Branches {
    let mut stream = devnet_chain();
    let chain = seal(&stream);
    let last = (at(&stream, 20) + 1..stream.len())
        .find(|index| (stream[*index..*index + 4].iter()).all(|block| block.logs.is_empty()))
        .unwrap();
    for block in &mut stream[last + 1..] {
        block.time += 1;
    }
    Branches {
        chain,
        last,
        fork: seal(&stream),
    }
}

/// Provider `index` pushes `head`.
fn push(h: &Harness, index: usize, head: &Value) {
    sides(h, index).1.send_head(head.clone());
}

/// The rollbacks published, and how often `block` was.
fn published(h: &Harness, block: &StreamBlock) -> (usize, usize) {
    let messages = h.received.messages.lock().unwrap();
    let count = |is: &dyn Fn(&Value) -> bool| messages.iter().filter(|m| is(m)).count();
    (
        count(&|message| message["type"] == "rollback"),
        count(&|message| message["type"] == "block" && message["hash"] == block.hash.as_str()),
    )
}

/// How the providers and the deployment are set up.
#[derive(Clone, Copy)]
struct Setup {
    /// Keys of `[chains.live]`.
    extra: &'static str,
    /// The providers go on answering for a block replaced, by its hash.
    kept: bool,
}

/// The two ways a block replaced can be taken again with nothing amiss: with no request, and by its logs read.
const TAKEN_AGAIN: [Setup; 2] = [
    Setup {
        extra: "logs_bloom = true",
        kept: false,
    },
    Setup {
        extra: "",
        kept: true,
    },
];

/// The providers know nothing of a block replaced.
const FORGOTTEN: Setup = Setup {
    extra: "",
    kept: false,
};

/// Runs the deployment from block 20 to `to`, each block pushed by every provider, then `driver` beside it.
async fn run<F>(setup: Setup, (branches, to): (&Branches, usize), driver: F)
where
    F: AsyncFnOnce(&Harness),
{
    let chain = &branches.chain.0;
    let caught = at(chain, 20);
    let Some(mut h) = harness_of(chain, caught, setup.extra, (3, 2)).await else {
        return;
    };
    for index in 0..3 {
        let http = sides(&h, index).0;
        http.set_finality_lag(5);
        if setup.kept {
            http.keep_replaced();
        }
    }
    let state = h.take_state();
    follow(&h, state, (branches, to), driver).await;
}

/// The deployment's task from `state`, block 20, to `to`, each block pushed by every provider, then `driver` beside it.
async fn follow<F>(
    h: &Harness,
    state: DeploymentState,
    (branches, to): (&Branches, usize),
    driver: F,
) where
    F: AsyncFnOnce(&Harness),
{
    let (chain, heads) = &branches.chain;
    let caught = at(chain, 20);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            for next in caught + 1..=to {
                serve(h, &chain[..=next]);
                for index in 0..3 {
                    push(h, index, &heads[next]);
                }
                until_hash(&h.db, h.deployment.dep, hash_of(&chain[next])).await;
            }
            driver(h).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// How long a block may take, with every wait of the fetch's in it but a provider's retries (SYNC.md 2.5).
const SOON: Duration = Duration::from_secs(5);

/// Waits until the cursor is at `block`, which must be [`SOON`].
async fn arrives(h: &Harness, block: &StreamBlock) {
    let start = Instant::now();
    until_hash(&h.db, h.deployment.dep, hash_of(block)).await;
    assert!(start.elapsed() < SOON, "{:?}", start.elapsed());
}

/// Waits until provider `index` was asked for block `number`'s header more than `before` times, [`SOON`].
async fn until_asked(h: &Harness, index: usize, (number, before): (u64, usize)) {
    let start = Instant::now();
    while sides(h, index).0.header_reads(number) <= before {
        assert!(start.elapsed() < SOON, "block {number}'s header not read");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Spec: SYNC 10.4 ("Pushed headers": a push that does not rest on its provider's before it ends them, so that a new
/// head alone ends the push of the block replaced below it), 10.5 (one rollback; the new branch's blocks are then taken
/// as any others)
#[tokio::test]
async fn a_block_replaced_below_the_new_head_is_not_taken_again() {
    let both = &branches();
    let (fork, heads) = &both.fork;
    let replaced = both.last + 1;
    for setup in TAKEN_AGAIN {
        run(setup, (both, replaced), async |h| {
            serve(h, &fork[..=replaced + 1]);
            for index in 0..3 {
                push(h, index, &heads[replaced + 1]);
            }
            arrives(h, &fork[replaced + 1]).await;
            let extra = setup.extra;
            assert_eq!(published(h, &both.chain.0[replaced]), (1, 1), "{extra:?}");
        })
        .await;
    }
}

/// Spec: SYNC 4.3 step 5, 10.4 ("Pushed headers": a rollback to `Y` ends every provider's pushes above `Y`: one may be
/// about to name the block that replaced its last), 10.3 (Hints)
#[tokio::test]
async fn a_block_replaced_is_not_taken_again_before_every_provider_pushed_the_new_one() {
    let both = &branches();
    let (fork, heads) = &both.fork;
    let replaced = both.last + 1;
    for setup in TAKEN_AGAIN {
        run(setup, (both, replaced), async |h| {
            serve(h, &fork[..=replaced]);
            push(h, 0, &heads[replaced]);
            arrives(h, &fork[replaced]).await;
            for index in [1, 2] {
                push(h, index, &heads[replaced]);
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
            until_hash(&h.db, h.deployment.dep, hash_of(&fork[replaced])).await;
            let extra = setup.extra;
            assert_eq!(published(h, &both.chain.0[replaced]), (1, 1), "{extra:?}");
        })
        .await;
    }
}

/// Spec: SYNC 10.3 (Hints: once for each provider that names the hash), 10.5 (No fork: the check the first one brings
/// finds the others on the block replaced; the second one's finds the fork, with no block after it)
#[tokio::test]
async fn a_block_replaced_as_the_providers_follow_one_another_is_rolled_back() {
    let both = &branches();
    let (fork, heads) = &both.fork;
    let replaced = both.last + 1;
    run(FORGOTTEN, (both, replaced), async |h| {
        let number = fork[replaced].number;
        let before = sides(h, 1).0.header_reads(number);
        sides(h, 0).0.serve(&fork[..=replaced]);
        push(h, 0, &heads[replaced]);
        until_asked(h, 1, (number, before)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(published(h, &both.chain.0[replaced]), (0, 1), "no fork yet");
        sides(h, 1).0.serve(&fork[..=replaced]);
        push(h, 1, &heads[replaced]);
        arrives(h, &fork[replaced]).await;
        assert_eq!(published(h, &both.chain.0[replaced]), (1, 1));
    })
    .await;
}

/// Spec: SYNC 10.4 (step 1, "Pushed headers": a pushed header that does not rest on the deployment's block is not
/// taken, and the block's is read over HTTP: here every push is of the branch left, a head above a gap, and no other
/// comes)
#[tokio::test]
async fn pushes_of_the_branch_left_hold_no_block() {
    let both = &branches();
    let fork = &both.fork.0;
    let next = both.last + 2;
    let [by_bloom, _] = TAKEN_AGAIN;
    run(by_bloom, (both, both.last), async |h| {
        serve(h, &fork[..=next]);
        for index in 0..3 {
            push(h, index, &both.chain.1[next]);
        }
        arrives(h, &fork[next]).await;
        assert_eq!(published(h, &both.chain.0[next]), (0, 0));
    })
    .await;
}

/// Spec: SYNC 3.3 ("Hedged asks": a read ends once the asks in flight can change nothing), 10.4 ("A block replaced
/// meanwhile"). The error is the one a provider was seen to answer for the logs of a hash it does not know; it is
/// retried after backoffs (2.5), for 20 s and more.
#[tokio::test]
async fn a_block_replaced_whose_logs_draw_a_request_limit_is_not_waited_for() {
    let both = &branches();
    let fork = &both.fork.0;
    let first = both.last + 1;
    run(FORGOTTEN, (both, both.last), async |h| {
        sides(h, 0)
            .0
            .answer_unknown_with(-32_011, "request limit reached");
        serve(h, &fork[..=first]);
        for index in 0..3 {
            push(h, index, &both.chain.1[first]);
        }
        arrives(h, &fork[first]).await;
    })
    .await;
}

/// The live mode's handovers to catch-up mode for a failure, a pause's among them (SYNC.md 10.1).
fn failures() -> Option<f64> {
    let series = "olobook_live_handovers_total{chain=\"31337\",reason=\"failure\"}";
    value_of(&recorder().render(), series)
}

/// Spec: SYNC 10.3 (The known head falls with the providers' heads), 10.5 (the replaced blocks rolled back): a branch
/// whose head is lower than the one it replaces is followed, and its next blocks as any others; no block above its head
/// is asked for, which would pause the deployment for too few answers (3.6)
#[tokio::test]
async fn a_branch_with_a_lower_head_is_followed_as_any_other() {
    let both = &branches();
    let (fork, heads) = &both.fork;
    let first = both.last + 1;
    run(FORGOTTEN, (both, first + 1), async |h| {
        for to in [first, first + 1, first + 2] {
            serve(h, &fork[..=to]);
            push(h, 0, &heads[to]);
            // the others follow while the block after the lower head is still asked for
            tokio::time::sleep(Duration::from_millis(250)).await;
            for index in [1, 2] {
                push(h, index, &heads[to]);
            }
            arrives(h, &fork[to]).await;
            // longer than a block nobody has is asked for (2.5, "Not found")
            tokio::time::sleep(Duration::from_millis(1_500)).await;
        }
        assert_eq!(failures(), None);
    })
    .await;
}

/// Spec: SYNC 10.3 (No WebSocket: the head poll goes on until a WebSocket has named a head: one that came after the
/// last poll and before the subscriptions were answered is nobody's push)
#[tokio::test]
async fn a_head_that_came_as_the_websockets_reconnected_is_not_missed() {
    let both = &branches();
    let (chain, heads) = &both.chain;
    let next = both.last + 1;
    run(FORGOTTEN, (both, both.last), async |h| {
        let connected =
            |index: usize| format!("olobook_ws_connected{{chain=\"31337\",provider=\"{index}\"}}");
        for (closed, value) in [(true, 0.0), (false, 1.0)] {
            for index in 0..3 {
                sides(h, index).1.close(closed);
            }
            for index in 0..3 {
                until_value(&connected(index), value).await;
            }
        }
        // past the trigger's look at the connections and a poll in flight
        tokio::time::sleep(Duration::from_millis(100)).await;
        serve(h, &chain[..=next]);
        arrives(h, &chain[next]).await;
        serve(h, &chain[..=next + 1]);
        for index in 0..3 {
            push(h, index, &heads[next + 1]);
        }
        arrives(h, &chain[next + 1]).await;
    })
    .await;
}

/// Spec: SYNC 3.6 (whether a read touches a finalized block goes by the latest `Fz` as it began): two providers part on
/// the head's header, one of them slow, and the block is final by the time the read ends: the deployment does not
/// pause, and takes the block they then agree on
#[tokio::test]
async fn a_read_of_the_head_that_ends_after_its_block_is_final_pauses_nothing() {
    let both = &branches();
    let (chain, heads) = &both.chain;
    let next = both.last + 1;
    // the finalized block is 5 below the head
    let top = next + 5;
    run(FORGOTTEN, (both, both.last), async |h| {
        let number = chain[next].number;
        sides(h, 0)
            .0
            .delay_header(number, Duration::from_millis(1_200));
        sides(h, 0).0.serve(&chain[..=next]);
        sides(h, 1).0.serve(&both.fork.0[..=next]);
        let asked = sides(h, 1).0.header_reads(number);
        push(h, 0, &heads[next]);
        push(h, 1, &both.fork.1[next]);
        until_asked(h, 1, (number, asked)).await;
        // the third provider trails; the timer's read of the finalized block comes within 500 ms
        for index in [0, 1] {
            sides(h, index).0.serve(&chain[..=top]);
            push(h, index, &heads[top]);
        }
        arrives(h, &chain[top]).await;
        let status = crate::live_modes::status(&h.db, h.deployment.dep).await;
        assert_eq!((status, failures()), ((1, None), None));
    })
    .await;
}

/// A planned handover's successor that prepares the deployment (SYNC.md 7.8) beside its writer, whose publisher it
/// follows itself, as a follower whose messages take no time.
pub(crate) struct Successor {
    opened: Opened,
    inputs: Inputs,
    stamp: Stamped,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Successor {
    /// One that prepares from now on, its connections open until `cancel`.
    pub(crate) fn start(
        h: &Harness,
        (stream, publisher): (&[StreamBlock], &Arc<Publisher>),
        cancel: &CancellationToken,
    ) -> Successor {
        // the devnet's sources, with the harness's providers and settings
        let chain = ChainConfig {
            rpc_ws: h.config.rpc_ws.clone(),
            live: h.config.live.clone(),
            ..devnet_api::devnet_chain(stream)
        };
        let registry = Arc::new(Registry::default());
        registry.insert(Served {
            target: Target {
                dep: h.deployment.dep,
                chain_id: chain.chain_id,
                book: h.deployment.config.book,
                book_start: h.deployment.book_start,
            },
            path: "31337".to_owned(),
            chain: chain.clone(),
            publisher: Arc::clone(publisher),
            providers: None,
            snapshot: std::sync::Mutex::new(None),
        });
        let opened = h.open(h.pool(), cancel);
        let (inputs, stamp) = (Inputs::default(), Stamped::default());
        let preparation = Preparation {
            path: "31337".to_owned(),
            chain,
            rpc: Arc::clone(&opened.rpc),
            heads: opened.heads.clone(),
            inputs: Arc::clone(&inputs),
            stamp: Arc::clone(&stamp),
            prepared: tokio::sync::watch::channel(false).0,
            diagnosis: Arc::default(),
            registry,
            following: Arc::default(),
            book_start: h.deployment.book_start,
        };
        let stop = cancel.child_token();
        Successor {
            opened,
            inputs,
            stamp,
            task: tokio::spawn(preparation.run(stop.clone())),
            stop,
        }
    }

    /// The hash of the first input it holds for block `number`, [`SOON`].
    async fn prepares(&self, number: u64) -> B256 {
        let start = Instant::now();
        loop {
            if let Some(input) = self.inputs.lock().unwrap().get(&number) {
                return input.hash;
            }
            assert!(start.elapsed() < SOON, "no input");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The writer has stopped: its preparation ends, and what it goes on with: its providers, and its inputs, none when
    /// the state it follows moved since it last kept them in step (SYNC.md 7.8, the successor's step 4).
    pub(crate) async fn take(self, publisher: &Arc<Publisher>) -> (Opened, Vec<BlockInput>) {
        self.stop.cancel();
        self.task.await.unwrap();
        let inputs = std::mem::take(&mut *self.inputs.lock().unwrap());
        let mut inputs = inputs.into_values().collect();
        let stamp = self.stamp.lock().unwrap().take();
        let kept = (&self.opened.heads, &mut inputs);
        in_step_with(publisher, stamp.as_ref(), kept);
        (self.opened, inputs)
    }
}

/// Spec: SYNC 7.8 (the successor's step 2: at the writer's rollback, no header pushed for a block above the new cursor
/// stands, and the blocks above it are fetched again), 10.4 ("Pushed headers"). One provider alone has pushed the block
/// that replaced the writer's last one.
#[tokio::test]
async fn a_successor_does_not_prepare_a_block_the_writer_rolled_back() {
    let both = &branches();
    let (chain, (fork, heads)) = (&both.chain.0, &both.fork);
    let replaced = both.last + 1;
    let Some(mut h) = harness_of(chain, at(chain, 20), "", (3, 2)).await else {
        return;
    };
    for index in 0..3 {
        let http = sides(&h, index).0;
        http.set_finality_lag(5);
        http.keep_replaced();
    }
    let state = h.take_state();
    let cancel = CancellationToken::new();
    let successor = Successor::start(&h, (chain, &h.publisher), &cancel);
    h.subscribed().await;
    // the writer stops at the block that is then replaced, and its last message is the rollback
    follow(&h, state, (both, replaced), async |_| {}).await;
    serve(&h, &fork[..=replaced]);
    push(&h, 0, &heads[replaced]);
    let (last, view) = (&chain[both.last], h.publisher.view());
    let to = PublishedView {
        block: last.number,
        hash: hash_of(last),
        time: last.time,
        ..(*view).clone()
    };
    let message = RollbackMessage {
        kind: "rollback",
        to_block: to.block,
        to_hash: to.hash,
    };
    h.publisher.rollback(&message, to).unwrap();
    let prepared = successor.prepares(fork[replaced].number).await;
    assert_eq!(prepared, hash_of(&fork[replaced]));
    let (_, inputs) = successor.take(&h.publisher).await;
    assert_eq!(inputs.len(), 1, "in step");
    cancel.cancel();
}

/// Spec: SYNC 7.8 (the successor's step 2: its reads go by the `fc` it holds as their `Fz`), 3.3 step 5 (a provider
/// outvoted near the head, still on the block just replaced, gave a failed answer: it is not quarantined, and is
/// carried over in use)
#[tokio::test]
async fn a_provider_that_trails_as_a_successor_prepares_stays_in_use() {
    let both = &branches();
    let (chain, (fork, heads)) = (&both.chain, &both.fork);
    let next = both.last + 1;
    let Some(mut h) = harness_of(&chain.0, at(&chain.0, 20), "", (3, 2)).await else {
        return;
    };
    for index in 0..3 {
        sides(&h, index).0.set_finality_lag(5);
    }
    let state = h.take_state();
    let cancel = CancellationToken::new();
    let successor = Successor::start(&h, (&chain.0, &h.publisher), &cancel);
    h.subscribed().await;
    follow(&h, state, (both, both.last), async |_| {}).await;
    // the first and the third have named the next block, each its own: they are asked for its header, then the second
    for (index, branch) in [(0, fork), (1, fork), (2, &chain.0)] {
        sides(&h, index).0.serve(&branch[..=next]);
    }
    push(&h, 0, &heads[next]);
    push(&h, 2, &chain.1[next]);
    let prepared = successor.prepares(fork[next].number).await;
    assert_eq!(prepared, hash_of(&fork[next]));
    assert_eq!(successor.opened.rpc.healthy(), [0, 1, 2]);
    cancel.cancel();
}
