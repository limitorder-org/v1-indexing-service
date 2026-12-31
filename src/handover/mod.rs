//! The planned handover (SYNC.md 7.8): the writer's side (`writer.rs`: the announcement, the wait, the stop at a block
//! boundary), the successor's (`successor.rs`: the claim, the preparation, the readiness) and one deployment's
//! preparation (`prepare.rs`: the inputs fetched above the cursor it follows); what a successor carries over to the
//! writer role at the lock; a writer's start of a deployment, counted and logged; and the planned handovers before a
//! writer, counted once it registers (SYNC.md 9).

pub mod prepare;
pub mod successor;
pub mod writer;

use olobook_core::state::DeploymentState;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::DropGuard;

use crate::api::state::Registry;
use crate::config::ChainConfig;
use crate::follow::Following;
use crate::live::heads::Heads;
use crate::pipeline::instructions::BlockInput;
use crate::rpc::HttpTransport;
use crate::rpc::agree::Pool;
use crate::snapshot::export::Exporting;
use crate::store::partitions::Month;
use crate::task::ExportSetup;
use crate::view::Publisher;
use prepare::Stamp;

/// What a planned handover's successor prepared, carried over to the writer role at the lock (SYNC.md 7.8, the
/// successor's step 4).
pub struct Prepared {
    /// The epoch of the writer it took over from: its handover's row.
    pub epoch: i64,
    /// Each prepared deployment's parts, by path.
    pub chains: BTreeMap<String, PreparedChain>,
    /// The export's setup, when it was built (STATE.md 8.2).
    pub export: Option<Option<Arc<ExportSetup>>>,
    /// The months whose four partitions it found (SCHEMA.md 5, "The month cache").
    pub months: BTreeSet<Month>,
}

/// One prepared deployment's parts.
pub struct PreparedChain {
    /// Its providers, opened.
    pub rpc: Arc<Pool<HttpTransport>>,
    /// Its head trigger, connected.
    pub heads: Heads,
    /// Stops the head trigger when dropped: kept for the deployment's first run.
    pub heads_stop: DropGuard,
    /// The inputs it fetched above the cursor it followed, in block order.
    pub inputs: Vec<BlockInput>,
    /// The follower's state they are in step with, as the takeover took them.
    pub stamp: Option<Stamp>,
    /// Its exporter, when it was built (STATE.md 8.2).
    pub exporting: Option<Option<Arc<Exporting>>>,
}

impl PreparedChain {
    /// The prepared deployment for its first run (SYNC.md 7.8, the successor's step 4): none unless the start
    /// `carried` it over, its state kept at the cursor, `live` and not paused; its inputs then as
    /// [`Self::in_step_with`] leaves them, served by `publisher`.
    pub(crate) fn for_start(
        self,
        publisher: &Arc<Publisher>,
        (carried, chain): (bool, u64),
    ) -> Option<Self> {
        carried.then(|| self.in_step_with(publisher, chain))
    }

    /// The prepared deployment for its first run, served by `publisher` (SYNC.md 7.8, the successor's step 4): its
    /// inputs, and the pushes of its head trigger, as [`prepare::in_step_with`] leaves them; with none, the live mode
    /// fetches every block from the cursor + 1.
    pub(crate) fn in_step_with(mut self, publisher: &Arc<Publisher>, chain: u64) -> Self {
        let inputs = self.inputs.len();
        let kept = (&self.heads, &mut self.inputs);
        if !prepare::in_step_with(publisher, self.stamp.as_ref(), kept) && inputs > 0 {
            tracing::info!(
                chain,
                inputs,
                "handover: the prepared inputs dropped: the state moved since the preparation last kept them in step"
            );
        }
        self
    }
}

/// What a takeover brings one deployment's task (SYNC.md 7.8): the epoch of the planned handover it takes over, what
/// its successor prepared for the deployment, and the follower still following it, whose following its start stops
/// once the state it follows is at the cursor.
#[derive(Default)]
pub(crate) struct ChainTakeover {
    pub(crate) handover: Option<i64>,
    pub(crate) prepared: Option<PreparedChain>,
    pub(crate) following: Option<Arc<Following>>,
}

/// How long a successor's start waits for the state it follows to reach the cursor (SYNC.md 7.8, the successor's step
/// 4).
pub const CATCH_UP_WITHIN: Duration = Duration::from_secs(1);

/// SYNC.md 7.8, the successor's step 4: the deployment at `path` followed on until the state the follower holds is at
/// the raised cursor under its generation, `at`, at most [`CATCH_UP_WITHIN`], then no longer followed; at once no
/// longer followed when it has no row.
pub(crate) async fn caught_up(
    following: &Following,
    (registry, path): (&Registry, &str),
    (chain, handover): (u64, Option<i64>),
    at: crate::start::At,
) {
    let Some((cursor, generation)) = at else {
        return following.stop(path).await;
    };
    let at = following
        .caught_up(registry, path, (cursor, generation), CATCH_UP_WITHIN)
        .await;
    let stopping = tokio::time::Instant::now();
    following.stop(path).await;
    // how long the stop took, which waits on nothing the following awaits (SYNC.md 7.5)
    let stopped_ms = u64::try_from(stopping.elapsed().as_millis()).unwrap_or(u64::MAX);
    tracing::info!(
        chain,
        block = cursor.0,
        handover,
        caught_up = at,
        stopped_ms,
        step = "caught_up",
        "handover"
    );
}

/// A writer's start of the deployment's pipeline (SYNC.md 7.2 step 4): in the live mode at once with a planned
/// handover's prepared inputs (7.8), in catch-up mode otherwise; counted and logged (SYNC.md 9), with the `handover` it
/// takes over. Its path.
pub(crate) fn started(
    (chain, handover): (&ChainConfig, Option<i64>),
    state: &DeploymentState,
    seeded: Option<&[BlockInput]>,
) -> &'static str {
    let path = if seeded.is_some() {
        crate::metrics::labels::path::LIVE
    } else {
        crate::metrics::labels::path::CATCH_UP
    };
    crate::metrics::takeover(&crate::metrics::chain(chain.chain_id), path);
    tracing::info!(
        chain = chain.chain_id,
        block = state.book().cursor().block,
        handover,
        inputs = seeded.map(<[BlockInput]>::len),
        path,
        step = "started",
        "handover"
    );
    path
}

/// The first block a start publishes, logged with its way from the head when it has one (SYNC.md 9, "A handover's
/// logs").
pub(crate) fn first_published(
    (chain, handover): (&ChainConfig, Option<i64>),
    state: &DeploymentState,
    path: &str,
) {
    let block = state.book().cursor().block;
    let seconds = crate::metrics::first_seen(&crate::metrics::chain(chain.chain_id), block)
        .map(|at| at.elapsed().as_secs_f64());
    tracing::info!(
        chain = chain.chain_id,
        block,
        handover,
        head_to_api = seconds,
        path,
        step = "published",
        "handover"
    );
}

/// SYNC.md 9, `olobook_planned_handovers_total`: the planned handovers of `instance` before `epoch`, the epoch the
/// writer registered with, by what their rows show, set once the rows are read. No claim or readiness of an earlier
/// epoch can be written any more (SCHEMA.md 2.6), so the counts are final. The read is made again with the backoff of
/// SYNC.md 2.5 until it answers, or until `stop` ends the role.
pub(crate) async fn count_planned(
    pool: &sqlx::PgPool,
    (instance, epoch): (&str, i64),
    stop: &tokio_util::sync::CancellationToken,
) {
    let mut attempt: u32 = 0;
    loop {
        let read = async {
            let mut conn = pool.acquire().await?;
            crate::store::handovers::outcomes(&mut conn, instance, epoch).await
        };
        let read = tokio::select! {
            () = stop.cancelled() => return,
            read = read => read,
        };
        match read {
            Ok(outcomes) => {
                crate::metrics::planned_handovers(&outcomes);
                return;
            }
            Err(error) => {
                tracing::warn!(instance, epoch, %error, attempt, "planned handovers: the rows could not be read");
            }
        }
        // the backoff caps at 15 s long before u32::MAX attempts
        attempt = attempt.saturating_add(1);
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(crate::backoff::delay(attempt)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live::heads;
    use alloy_primitives::B256;
    use std::sync::atomic::Ordering;

    /// A prepared deployment whose inputs are `inputs`, in step with `publisher` as it is: its providers never reached,
    /// its head trigger without a WebSocket.
    fn prepared(publisher: &Arc<Publisher>, inputs: Vec<BlockInput>) -> PreparedChain {
        let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
                    rpc_http = [\"http://127.0.0.1:1\"]\n[chains.book]\naddress = \"0x1111111111111111111111111111111111111111\"\n\
                    start_block = 1\n";
        let chain = crate::config::parse(text, &BTreeMap::<String, String>::new())
            .unwrap()
            .chains
            .remove(0);
        let rpc = Arc::new(crate::writer::providers(&chain, &reqwest::Client::new()).unwrap());
        let stop = tokio_util::sync::CancellationToken::new();
        let heads = crate::live::heads::spawn(Arc::clone(&rpc), &chain, &stop);
        PreparedChain {
            rpc,
            heads,
            heads_stop: stop.drop_guard(),
            inputs,
            stamp: Some(Stamp {
                publisher: Arc::clone(publisher),
                rollbacks: publisher.rollbacks(),
            }),
            exporting: None,
        }
    }

    /// Spec: SYNC 7.8 (the successor's step 4: a deployment it was ready with whose state 7.3 keeps and that is `live`
    /// and not paused starts in the live mode with what it carried over; its inputs are the taken inputs unless the
    /// state it follows moved since the preparation last kept them in step, a rollback the follower applied before its
    /// stop, which ends the pushes above the cursor too; the live mode then fetches every block from the cursor + 1;
    /// any other deployment starts by 7.3)
    #[tokio::test]
    async fn a_rollback_the_follower_applies_after_the_take_drops_the_carried_inputs() {
        drop(rustls::crypto::ring::default_provider().install_default());
        let publisher = prepare::tests::publisher();
        let x = || vec![prepare::tests::input(10, 10, 9)];
        assert!(
            prepared(&publisher, x())
                .for_start(&publisher, (false, 31_337))
                .is_none(),
            "not kept, live and unpaused: by 7.3"
        );
        let kept = prepared(&publisher, x());
        heads::tests::push(&kept.heads, 9..=11).await;
        let kept = kept.for_start(&publisher, (true, 31_337)).unwrap();
        assert_eq!(kept.inputs.len(), 1, "in step");
        assert_eq!(heads::tests::stand(&kept.heads), [9, 10, 11]);
        // taken, then the writer's block 10 and its rollback to 9 applied by the follower, late
        let carried = prepared(&publisher, x());
        heads::tests::push(&carried.heads, 9..=11).await;
        let view = (*publisher.view()).clone();
        let rollback = crate::view::RollbackMessage {
            kind: "rollback",
            to_block: 9,
            to_hash: view.hash,
        };
        publisher.rollback(&rollback, view).unwrap();
        let started = carried.for_start(&publisher, (true, 31_337)).unwrap();
        assert!(
            started.inputs.is_empty(),
            "10 rests on 9 but is the branch the writer left"
        );
        assert_eq!(heads::tests::stand(&started.heads), [9], "10's push too");
    }

    /// Spec: SYNC 7.8 (the successor's step 4: it goes on following the deployment until the state it follows is at the
    /// cursor the raise returned, or 1 s has passed, then stops following it)
    #[tokio::test(start_paused = true)]
    async fn a_start_stops_following_once_caught_up_or_after_one_second() {
        let following = Following::default();
        let dropped = crate::follow::tests::follow_forever(&following, "31337");
        let started = tokio::time::Instant::now();
        // the follower holds no state of the deployment: it never reaches the cursor
        let waited = tokio::time::timeout(
            Duration::from_secs(10),
            caught_up(
                &following,
                (&Registry::default(), "31337"),
                (31_337, None),
                Some(((7, B256::ZERO), 1)),
            ),
        )
        .await;
        assert!(waited.is_ok(), "the stop waited on the following");
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert!(dropped.load(Ordering::Acquire), "no longer followed");
    }

    /// Spec: SYNC 7.8 (the successor's step 4: a deployment with no row, its chain one the writer did not serve, has no
    /// cursor to reach: it is followed no longer as its first start begins)
    #[tokio::test(start_paused = true)]
    async fn a_first_start_stops_following_at_once() {
        let following = Following::default();
        let dropped = crate::follow::tests::follow_forever(&following, "31337");
        let started = tokio::time::Instant::now();
        let registry = Registry::default();
        caught_up(&following, (&registry, "31337"), (31_337, None), None).await;
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(dropped.load(Ordering::Acquire), "no longer followed");
    }

    /// Spec: SYNC 9 ("Planned handovers' outcomes": the rows read again with the backoff of SYNC 2.5 until they
    /// answer), CONTRIBUTING R24 (every task stops on shutdown): a count whose rows cannot be read goes on trying, and
    /// stops with the role while it waits
    #[tokio::test(start_paused = true)]
    async fn a_count_whose_rows_cannot_be_read_tries_again_until_the_role_ends() {
        // a closed pool fails every read at once, with no I/O: on the paused clock the count is in the backoff's wait
        // whenever the test's clock moves
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://127.0.0.1:1/none")
            .unwrap();
        pool.close().await;
        let stop = tokio_util::sync::CancellationToken::new();
        let counting = tokio::spawn({
            let stop = stop.clone();
            async move { count_planned(&pool, ("h", 2), &stop).await }
        });
        // past several reads, the waits grown to the 15 s cap
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!counting.is_finished(), "read again until it answers");
        stop.cancel();
        let stopped = tokio::time::timeout(Duration::from_millis(1), counting).await;
        assert!(
            stopped.is_ok(),
            "the count stops with the role, its wait cut short"
        );
    }
}
