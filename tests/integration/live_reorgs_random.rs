//! Random chains over three providers, two of which must agree (VERIFICATION.md 8, "Three providers"; SYNC.md 10): the
//! devnet chain laid on consecutive numbers and sealed, grown a block or two at a time, one step in three replacing up
//! to four of its last blocks. Each provider follows on its own, step after step, its HTTP side and its WebSocket at
//! times of their own, and the third trails further and further behind. After a reorg some push their new head alone,
//! as geth does, the others every block of the new branch; now and then one leaves a push out, sends one twice or two
//! in the wrong order, or loses its connection, and now and then all three do. The deployment follows them, through
//! planned handovers and kills in some runs. It must reach the heads, take no block again once it was replaced, never
//! pause, keep `fc` on the chain, and end with the tables of a reference that never saw a reorg.
//!
//! The gate runs four seeds of each kind from block `FIRST` on. `OLOBOOK_REORG_SEEDS` (`7`, `1,5,9` or `1-50`) and
//! `OLOBOOK_REORG_FIRST` run others, by hand; a failure names its seed. A seed draws the chain and the providers'
//! times; what falls between two of them is the machine's.

use futures_util::future::join_all;
use olobook_core::state::DeploymentState;
use olobook_indexer::config::Finality;
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::store::cursor::{self, CursorStatus, Durable};
use olobook_indexer::store::load;
use olobook_indexer::view::{PublishedView, Publisher};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::live::{
    BY_TAG, From, Harness, confirmed, cursor as durable_block, devnet_chain, harness_with,
    receive_too, reference, tables,
};
use crate::live_modes::{at, caught_up, hash_of, status};
use crate::live_providers::sides;
use crate::live_reorgs::{Sealed, Successor, seal};
use crate::support::fake_chain::{StreamBlock, empty_after};
use crate::support::metrics::until_live_mode;

/// The last block the providers give before the chain grows, in the gate.
const FIRST: u64 = 100;
/// The blocks without logs after the devnet's.
const EMPTY: u64 = 12;
/// How far below a provider's head its finalized block is: no reorg reaches it.
const FINAL: u32 = 6;

/// How long after a connection is lost a head may go unnamed: past the backoffs of a few connects (SYNC.md 2.5).
const LOST_FOR: Duration = Duration::from_secs(5);

/// What the deployment goes through beside the reorgs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Beside {
    Nothing,
    /// Planned handovers, each to a successor that has prepared for a while (SYNC.md 7.8).
    Handovers,
    /// Kills, each followed by a start from the database (SYNC.md 7.3).
    Kills,
}

/// The seeds: the environment's, else the gate's four.
fn seeds() -> Vec<u64> {
    let Ok(seeds) = std::env::var("OLOBOOK_REORG_SEEDS") else {
        return (0..4).collect();
    };
    (seeds.split(','))
        .flat_map(|part| match part.split_once('-') {
            Some((from, to)) => (from.parse().unwrap()..=to.parse().unwrap()).collect::<Vec<u64>>(),
            None => vec![part.parse().unwrap()],
        })
        .collect()
}

/// One step of the chain as a provider follows it: what its HTTP side serves from then on, and what it pushes, each so
/// many milliseconds after it begins the step.
struct Step {
    chain: Vec<StreamBlock>,
    http: u64,
    pushes: Vec<Value>,
    pushed: u64,
    /// Its connection closes before the pushes.
    closes: bool,
}

/// Provider `index`, its steps one after another.
async fn provider(h: &Harness, index: usize, mut steps: mpsc::UnboundedReceiver<Step>) {
    let (http, source) = sides(h, index);
    while let Some(step) = steps.recv().await {
        let start = tokio::time::Instant::now();
        let at = |ms: u64| tokio::time::sleep_until(start + Duration::from_millis(ms));
        let serves = async {
            at(step.http).await;
            http.serve(&step.chain);
        };
        let pushes = async {
            at(step.pushed).await;
            if step.closes {
                source.close(false);
            }
            for head in step.pushes {
                source.send_head(head);
            }
        };
        tokio::join!(serves, pushes);
    }
}

/// The chain and the providers that follow it.
struct World<'h> {
    h: &'h Harness,
    rng: fastrand::Rng,
    stream: Vec<StreamBlock>,
    sealed: Sealed,
    /// The index of the last block before the chain grew.
    first: usize,
    /// The index of the chain's head.
    top: usize,
    /// Whether each provider pushes its new head alone after a reorg.
    alone: [bool; 3],
    /// Each provider's steps to come.
    steps: Vec<mpsc::UnboundedSender<Step>>,
    /// When a connection was last lost.
    lost: Option<Instant>,
}

impl World<'_> {
    /// The chain's next head, after a reorg of up to four blocks at times, for each provider to follow; whether it is
    /// higher than the last.
    fn step(&mut self) -> bool {
        let (old, rng) = (self.top, &mut self.rng);
        let deep = if rng.u8(..3) == 0 {
            rng.usize(1..=4)
        } else {
            0
        };
        // never a block some provider has as final
        let from = (old + 1 - deep).max(self.first + 1);
        let grows = rng.usize(usize::from(from > old)..=2);
        self.top = (old + grows).min(self.stream.len() - 1);
        if from <= old {
            for block in &mut self.stream[from..] {
                block.time += 1;
            }
            self.sealed = seal(&self.stream);
        }
        let (chain, heads) = &self.sealed;
        // at most one provider a step does what it should not
        let (odd, what) = (rng.usize(..3), rng.u8(..8));
        for (index, steps) in self.steps.iter().enumerate() {
            let first = if from <= old && self.alone[index] {
                self.top
            } else {
                from
            };
            let mut pushes = heads[first..=self.top].to_vec();
            let mut closes = false;
            match what {
                0 if index == odd => drop(pushes.pop()),
                1 if index == odd => pushes.extend(pushes.last().cloned()),
                2 if index == odd => pushes.reverse(),
                3 if index == odd => {
                    closes = true;
                    self.lost = Some(Instant::now());
                }
                _ => {}
            }
            // an HTTP side within 60 ms, its push up to 30 ms before it or 80 ms after; the third provider later still
            let trails = if index == 2 { rng.u64(..200) } else { 0 };
            let http = 30 + rng.u64(..60) + trails;
            let step = Step {
                chain: chain[..=self.top].to_vec(),
                http,
                pushes,
                pushed: http - 30 + rng.u64(..110),
                closes,
            };
            steps.send(step).unwrap();
        }
        self.top > old
    }

    /// Whether the cursor reaches the chain's head within `patience`, never paused on the way; `fc` is then on the
    /// chain.
    async fn reached(&self, patience: Duration) -> bool {
        let (h, dep) = (self.h, self.h.deployment.dep);
        let chain = &self.sealed.0;
        let wanted = hash_of(&chain[self.top]);
        let start = Instant::now();
        loop {
            let (_, paused) = status(&h.db, dep).await;
            assert_eq!(paused, None);
            let hash: Vec<u8> =
                sqlx::query_scalar("SELECT block_hash FROM chain_cursor WHERE dep = $1")
                    .bind(dep)
                    .fetch_one(&h.db.pool)
                    .await
                    .unwrap();
            if hash == wanted.to_vec() {
                break;
            }
            if start.elapsed() > patience {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (fc, hash) = confirmed(&h.db, dep).await;
        assert_eq!(hash, hash_of(&chain[at(chain, fc)]), "fc {fc}");
        assert!(fc <= durable_block(&h.db, dep).await);
        true
    }

    /// The chain to its end, the cursor following it; how many of its heads were reached only with a later one: a block
    /// of the last one's number, whose hints all came before the providers' HTTP sides had it (SYNC.md 10.5), and one
    /// the providers named while their connections were lost, the first one back being the one that trails (10.3).
    async fn run(&mut self) -> usize {
        let (mut late, mut missed) = (0, 0);
        while missed > 0 || self.top + 1 < self.stream.len() {
            if self.top + 1 == self.stream.len() {
                let more = empty_after(self.stream.last().unwrap(), 1);
                self.stream.extend(more);
                self.sealed = seal(&self.stream);
            }
            // now and then every WebSocket is down for a while
            if self.rng.u8(..20) == 0 {
                for index in 0..3 {
                    sides(self.h, index).1.close(true);
                }
                let down = Duration::from_millis(self.rng.u64(200..1_500));
                self.step();
                tokio::time::sleep(down).await;
                for index in 0..3 {
                    sides(self.h, index).1.close(false);
                }
                self.lost = Some(Instant::now());
            }
            let higher = self.step();
            let last = self.top + 1 == self.stream.len();
            if !last && self.rng.u8(..3) > 0 {
                // the next head comes before this one is taken
                let wait = Duration::from_millis(self.rng.u64(..200));
                tokio::time::sleep(wait).await;
                continue;
            }
            let lost = self.lost.is_some_and(|at| at.elapsed() < LOST_FOR);
            let seen = higher && !lost;
            let patience = if seen { 20 } else { 3 };
            if self.reached(Duration::from_secs(patience)).await {
                missed = 0;
                continue;
            }
            (late, missed) = (late + 1, missed + 1);
            let head = &self.sealed.0[self.top];
            assert!(
                !seen && missed < 5,
                "block {} not reached, the cursor at {}",
                head.number,
                durable_block(&self.h.db, self.h.deployment.dep).await
            );
        }
        late
    }
}

/// A process's connections to the database, named `name` there.
async fn connections(h: &Harness, name: &str) -> sqlx::PgPool {
    let options = (*h.db.pool.connect_options()).clone();
    PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options.application_name(name))
        .await
        .unwrap()
}

/// The deployment's task, one process after another until `done`; how many took over.
async fn deployment(
    h: &Harness,
    (state, stream, mut rng): (DeploymentState, Vec<StreamBlock>, fastrand::Rng),
    beside: Beside,
    done: &CancellationToken,
) -> usize {
    let mut from = From {
        pool: connections(h, "process 0").await,
        state,
        seeded: None,
        status: CursorStatus::Backfill,
        deployment: h.deployment.clone(),
        publisher: Arc::clone(&h.publisher),
        opened: h.open(h.pool(), done),
    };
    let mut wait =
        |from: u64, to: u64| tokio::time::sleep(Duration::from_millis(rng.u64(from..to)));
    for process in 1.. {
        let publisher = Arc::clone(&from.publisher);
        let stop = done.child_token();
        let writer = h.task(from, None, &stop);
        let connected = connections(h, &format!("process {process}")).await;
        match beside {
            Beside::Nothing => {
                assert_eq!(writer.await.1.unwrap(), Ended::Cancelled);
                return process - 1;
            }
            Beside::Handovers => {
                let prepares = async {
                    // the chain may end before this process is in the live mode
                    done.run_until_cancelled(until_live_mode()).await;
                    wait(100, 1_500).await;
                    let followed = (stream.as_slice(), &publisher);
                    let successor = Successor::start(h, followed, done);
                    wait(50, 800).await;
                    stop.cancel();
                    successor
                };
                let ((state, ended), successor) = tokio::join!(writer, prepares);
                assert_eq!(ended.unwrap(), Ended::Cancelled);
                if done.is_cancelled() {
                    return process - 1;
                }
                // until the writer's lock is granted
                wait(0, 60).await;
                let (opened, inputs) = successor.take(&publisher).await;
                let raised = raised(h, &connected).await;
                let mut deployment = h.deployment.clone();
                deployment.epoch = raised.epoch;
                from = From {
                    pool: connected,
                    state,
                    seeded: Some(inputs),
                    status: raised.status,
                    deployment,
                    publisher,
                    opened,
                };
            }
            Beside::Kills => {
                tokio::select! {
                    (_, ended) = writer => {
                        assert_eq!(ended.unwrap(), Ended::Cancelled);
                        return process - 1;
                    }
                    () = wait(300, 2_500) => {}
                }
                killed(h, &format!("process {}", process - 1)).await;
                from = loaded(h, connected, done).await;
            }
        }
    }
    unreachable!("the processes end with `done`")
}

/// What the process of `pool` goes on from once its predecessor was killed: the state the database holds (SYNC.md 7.3).
async fn loaded(h: &Harness, pool: sqlx::PgPool, done: &CancellationToken) -> From {
    let raised = raised(h, &pool).await;
    let mut deployment = h.deployment.clone();
    deployment.epoch = raised.epoch;
    let mut conn = pool.acquire().await.unwrap();
    let state = load::state(&mut conn, deployment.dep, deployment.config).await;
    let state = state.unwrap().unwrap();
    drop(conn);
    let cursor = *state.book().cursor();
    let view = PublishedView {
        generation: deployment.generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status: raised.status,
        chain_head: cursor.block,
    };
    let publisher = Arc::new(Publisher::new(view, state.clone(), 3_600));
    receive_too(&publisher, &h.received);
    From {
        pool,
        state,
        seeded: None,
        status: raised.status,
        deployment,
        publisher,
        opened: h.open(h.pool(), done),
    }
}

/// The process whose connections are named `name` is no more: the server ends them, and what they had not committed.
async fn killed(h: &Harness, name: &str) {
    sqlx::query(
        "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity \
         WHERE datname = current_database() AND application_name = $1",
    )
    .bind(name)
    .execute(&h.db.pool)
    .await
    .unwrap();
}

/// The deployment taken over by the process of `pool` (SYNC.md 7.2 step 1): its epoch raised, and its cursor.
async fn raised(h: &Harness, pool: &sqlx::PgPool) -> Durable {
    let mut conn = pool.acquire().await.unwrap();
    let raised = cursor::raise_epoch(&mut conn, h.deployment.dep).await;
    let raised = raised.unwrap().unwrap();
    assert_ne!(raised.status, CursorStatus::Paused);
    raised
}

/// The run of `seed`.
async fn random(seed: u64, beside: Beside) {
    let mut rng = fastrand::Rng::with_seed(seed);
    // the four ways to take a block: by the bloom or its logs read, `Fz` by a tag or a depth
    let extra = ["logs_bloom = true", ""][usize::from(seed % 2 == 1)];
    let finality = [BY_TAG, Finality::Depth(FINAL)][usize::from(seed / 2 % 2 == 1)];
    let mut stream = devnet_chain();
    stream.extend(empty_after(stream.last().unwrap(), EMPTY));
    let sealed = seal(&stream);
    let first = std::env::var("OLOBOOK_REORG_FIRST").map_or(FIRST, |first| first.parse().unwrap());
    let caught = at(&stream, first);
    let providers = ((3, 2), finality);
    let Some(mut h) = harness_with(&sealed.0, caught, extra, providers).await else {
        return;
    };
    for index in 0..3 {
        sides(&h, index).0.set_finality_lag(u64::from(FINAL));
        sides(&h, index).0.keep_replaced();
    }
    let state = h.take_state();
    let (steps, providers): (Vec<_>, Vec<_>) = (0..3)
        .map(|index| {
            let (steps, to_come) = mpsc::unbounded_channel();
            (steps, provider(&h, index, to_come))
        })
        .unzip();
    let (h, done) = (&h, &CancellationToken::new());
    let mut world = World {
        steps,
        lost: None,
        h,
        alone: [0, 1, 2].map(|_| rng.bool()),
        stream: stream.clone(),
        sealed,
        first: caught,
        top: caught,
        rng: rng.fork(),
    };
    let task = deployment(h, (state, stream, rng), beside, done);
    let chain = async move {
        caught_up(h, &world.sealed.0, caught).await;
        let late = world.run().await;
        done.cancel();
        (world.sealed.0, late)
    };
    let (processes, (chain, late), _) = tokio::join!(task, chain, join_all(providers));
    assert!(beside == Beside::Nothing || processes > 0);
    // the stream's receiver runs beside the task, a moment behind its publishes
    tokio::time::sleep(Duration::from_millis(100)).await;
    let messages = h.received.messages.lock().unwrap().clone();
    let rollbacks = messages.iter().filter(|m| m["type"] == "rollback").count();
    let mut published: BTreeMap<String, usize> = BTreeMap::new();
    for block in messages.iter().filter(|m| m["type"] == "block") {
        *published.entry(block["hash"].to_string()).or_default() += 1;
    }
    let again: Vec<_> = published.iter().filter(|(_, times)| **times > 1).collect();
    assert!(again.is_empty(), "taken again: {again:?}");
    assert!(rollbacks > 0);
    let reference = reference(&chain).await.unwrap();
    let (live, wanted) = (tables(&h.db).await, tables(&reference.db).await);
    for (table, rows) in &wanted {
        assert_eq!(live[table], *rows, "{table}");
    }
    eprintln!(
        "seed {seed}: {rollbacks} rollbacks, {} blocks published, {processes} more processes, {late} heads late",
        published.len()
    );
}

/// Each seed's run, its failure naming it.
async fn runs(beside: Beside) {
    // what the service says, for a run that fails
    let log = tracing_subscriber::fmt().with_max_level(tracing::Level::WARN);
    log.with_ansi(false).with_test_writer().init();
    for seed in seeds() {
        eprintln!("seed {seed} beside {beside:?}");
        random(seed, beside).await;
    }
}

/// Spec: VERIFICATION 8 ("Three providers"); SYNC 10.3, 10.4 ("Pushed headers", "A block replaced meanwhile"), 10.5,
/// 4.3, 3.6 (a disagreement near the head pauses nothing)
#[tokio::test]
async fn random_reorgs() {
    runs(Beside::Nothing).await;
}

/// Spec: VERIFICATION 8 ("Three providers"); SYNC 7.8 ("A reorg or a rollback during the preparation"), 10.4
#[tokio::test]
async fn random_reorgs_and_planned_handovers() {
    runs(Beside::Handovers).await;
}

/// Spec: VERIFICATION 8 ("Three providers"); SYNC 7.3, 4.2 (a cursor block replaced while no process ran), 10.4
#[tokio::test]
async fn random_reorgs_and_kills() {
    runs(Beside::Kills).await;
}
