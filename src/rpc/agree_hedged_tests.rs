//! Tests of hedged asks (SYNC.md 10.4, "Hedged asks"; 3.3): providers whose asks follow a plan on tokio's paused
//! clock, each ask and each batch after the first logged with its time from the read's start. Times are the plans'
//! own, so a test reads the order of the asks, not the machine's speed.

use super::*;
use crate::clock::Clock;
use crate::config::{Finality, FinalityTag};
use crate::rpc::agree::{ProvidersHealth, Settings};
use crate::rpc::transport::TransportError;
use crate::test_support::ManualClock;
use std::sync::Mutex;

/// The scripted answers have no block to dispute (SYNC.md 3.3 step 5's log).
impl Disputed for u8 {}

/// Asks are scripted: no request reaches a transport.
struct Unused;

impl RpcTransport for Unused {
    async fn post(&self, _: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        unreachable!("the asks are scripted")
    }
}

/// What one provider does when asked; times in milliseconds from its ask.
#[derive(Clone, Copy)]
enum Plan {
    /// Answers the value after a while.
    Answer(u8, u64),
    /// Says twice that it lacks the block, then never answers.
    Lacks,
    /// Says it lacks the block, then answers the value after a while.
    LacksThen(u8, u64),
    /// Says after a while that it lacks the block, then never answers.
    LacksAfter(u64),
    /// Never answers.
    Holds,
    /// Fails after a while.
    Fails(u64),
    /// Refuses the block as too big after a while.
    TooBig(u64),
    /// Sends a second batch after a while, then answers the value after as long again.
    TwoBatches(u8, u64),
}

struct Shared {
    plans: Vec<Plan>,
    start: Instant,
    /// Each ask (`ask`) and each later batch (`again`): the provider, what, when.
    log: Mutex<Vec<(usize, &'static str, u64)>>,
}

impl Shared {
    fn new(plans: Vec<Plan>) -> Arc<Shared> {
        Arc::new(Shared {
            plans,
            start: Instant::now(),
            log: Mutex::new(Vec::new()),
        })
    }

    fn note(&self, index: usize, what: &'static str) {
        let at = u64::try_from(self.start.elapsed().as_millis()).unwrap();
        self.log.lock().unwrap().push((index, what, at));
    }

    fn log(&self) -> Vec<(usize, &'static str, u64)> {
        self.log.lock().unwrap().clone()
    }

    async fn ask(&self, index: usize, lacking: Lacking) -> Answer<u8> {
        self.note(index, "ask");
        let wait = |ms: u64| tokio::time::sleep(Duration::from_millis(ms));
        match self.plans[index] {
            Plan::Answer(value, ms) => {
                wait(ms).await;
                Ok((value, vec![value]))
            }
            Plan::Lacks => {
                lacking.noted();
                lacking.noted();
                std::future::pending().await
            }
            Plan::LacksThen(value, ms) => {
                lacking.noted();
                wait(ms).await;
                Ok((value, vec![value]))
            }
            Plan::LacksAfter(ms) => {
                wait(ms).await;
                lacking.noted();
                std::future::pending().await
            }
            Plan::Holds => std::future::pending().await,
            Plan::Fails(ms) => {
                wait(ms).await;
                Err(Attempt::Failed {
                    attempts: 1,
                    error: RpcError::Decode("scripted".to_owned()),
                })
            }
            Plan::TooBig(ms) => {
                wait(ms).await;
                Err(Attempt::TooBig {
                    block: 100,
                    error: RpcError::Decode("scripted".to_owned()),
                })
            }
            Plan::TwoBatches(value, ms) => {
                wait(ms).await;
                self.note(index, "again");
                wait(ms).await;
                Ok((value, vec![value]))
            }
        }
    }
}

fn pool(providers: usize, threshold: usize, clock: &Arc<ManualClock>) -> Pool<Unused> {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: 120,
        max_head_lag: 64,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let providers = (0..providers)
        .map(|index| Provider::new(index, Unused))
        .collect();
    let clock: Arc<dyn Clock> = Arc::clone(clock) as Arc<dyn Clock>;
    Pool::new(providers, settings, clock)
}

/// The providers that have named the block, as the head trigger's view.
fn named(
    providers: &[usize],
) -> (
    watch::Sender<BTreeSet<usize>>,
    watch::Receiver<BTreeSet<usize>>,
) {
    watch::channel(providers.iter().copied().collect())
}

/// One hedged read of `shared`'s plans; `delay` in milliseconds, none for 0.
async fn asked(
    pool: &Pool<Unused>,
    shared: &Arc<Shared>,
    view: &watch::Receiver<BTreeSet<usize>>,
    delay: Option<u64>,
) -> Result<Agreed<u8>, AgreeError> {
    let hedging = Hedging {
        view: view.clone(),
        named: |named: &BTreeSet<usize>, index: usize| named.contains(&index),
        delay: delay.map(Duration::from_millis),
        counted: true,
    };
    pool.agree_hedged(
        Read::at("block 100 on its own", 100),
        |provider, lacking| {
            let shared = Arc::clone(shared);
            let index = provider.index();
            Box::pin(async move { shared.ask(index, lacking).await })
        },
        hedging,
    )
    .await
}

/// The read, unless it has not ended within a minute of the paused clock: then none.
async fn bounded(
    pool: &Pool<Unused>,
    shared: &Arc<Shared>,
    view: &watch::Receiver<BTreeSet<usize>>,
    delay: Option<u64>,
) -> Option<Result<Agreed<u8>, AgreeError>> {
    tokio::time::timeout(Duration::from_secs(60), asked(pool, shared, view, delay))
        .await
        .ok()
}

/// The read, which must end within a minute of the paused clock.
async fn read(
    pool: &Pool<Unused>,
    shared: &Arc<Shared>,
    view: &watch::Receiver<BTreeSet<usize>>,
    delay: Option<u64>,
) -> Result<Agreed<u8>, AgreeError> {
    bounded(pool, shared, view, delay)
        .await
        .expect("the read ends within a minute")
}

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new_for_test(1_000))
}

/// Spec: SYNC 2.5 (Not found: in a read of the live mode, the first answer that the provider lacks the block also asks
/// a provider that has named it, at once, while its retries go on), 10.4 (Hedged asks)
#[tokio::test(start_paused = true)]
async fn a_lacking_answer_asks_a_provider_that_has_named_the_block_at_once() {
    let shared = Shared::new(vec![Plan::LacksThen(1, 300), Plan::Answer(2, 500)]);
    let (_names, view) = named(&[0, 1]);
    let agreed = read(&pool(2, 1, &clock()), &shared, &view, Some(1_000)).await;
    assert_eq!(
        agreed.unwrap().value,
        1,
        "the first provider's retries go on beside"
    );
    assert_eq!(shared.log(), vec![(0, "ask", 0), (1, "ask", 0)]);
}

/// Spec: SYNC 10.4 (Hedged asks: `live.fetch_hedge_ms` after the read's last ask, a provider that has named the block
/// is asked too, without waiting for the ask in flight)
#[tokio::test(start_paused = true)]
async fn a_slow_answer_brings_in_a_provider_that_has_named_the_block_after_the_delay() {
    let shared = Shared::new(vec![Plan::Holds, Plan::Answer(2, 100)]);
    let (_names, view) = named(&[0, 1]);
    let agreed = read(&pool(2, 1, &clock()), &shared, &view, Some(1_000)).await;
    assert_eq!(agreed.unwrap().value, 2);
    assert_eq!(shared.log(), vec![(0, "ask", 0), (1, "ask", 1_000)]);
}

/// Spec: SYNC 10.4 (Hedged asks: only a provider that has named the block is asked; a trigger that finds none is kept,
/// and the next provider to name it is asked as it does)
#[tokio::test(start_paused = true)]
async fn a_provider_is_asked_once_it_names_the_block_not_before() {
    // the trigger kept is the delay's, then a lacking answer's with no trigger by time to fire again
    for (first, delay) in [(Plan::Lacks, None), (Plan::Holds, Some(1_000))] {
        let shared = Shared::new(vec![first, Plan::Answer(2, 100)]);
        let (names, view) = named(&[]);
        let later = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(3_000)).await;
            names.send_replace([1].into_iter().collect());
            names
        });
        let agreed = read(&pool(2, 1, &clock()), &shared, &view, delay).await;
        assert_eq!(agreed.unwrap().value, 2);
        assert_eq!(shared.log(), vec![(0, "ask", 0), (1, "ask", 3_000)]);
        drop(later.await.unwrap());
    }
}

/// Spec: SYNC 10.4 (Hedged asks: the first providers asked are the first `T` healthy ones that have named the block, in
/// list order; one that has not only while fewer than `T` have), CONFIG 3.4 (`rpc_http` in priority order)
#[tokio::test(start_paused = true)]
async fn the_providers_that_have_named_the_block_are_asked_first_in_list_order() {
    for (names, asked) in [
        (&[1, 2][..], [1, 2]),
        (&[0, 1, 2], [0, 1]),
        (&[2], [2, 0]),
        (&[], [0, 1]),
    ] {
        let shared = Shared::new(vec![Plan::Answer(1, 500); 3]);
        let (_names, view) = named(names);
        let agreed = read(&pool(3, 2, &clock()), &shared, &view, Some(1_000)).await;
        assert_eq!(agreed.unwrap().value, 1);
        let log = asked.map(|index| (index, "ask", 0));
        assert_eq!(shared.log(), log, "{names:?} have named it");
    }
}

/// Spec: SYNC 10.4 (Hedged asks: `live.fetch_hedge_ms` 0 turns the trigger by time off, not the one a lacking answer
/// sets off), CONFIG 3.4
#[tokio::test(start_paused = true)]
async fn a_delay_of_zero_leaves_only_the_lacking_answers_trigger() {
    let (_names, view) = named(&[0, 1]);
    let slow = Shared::new(vec![Plan::Holds, Plan::Answer(2, 0)]);
    assert!(
        bounded(&pool(2, 1, &clock()), &slow, &view, None)
            .await
            .is_none()
    );
    assert_eq!(slow.log(), vec![(0, "ask", 0)]);
    let lacking = Shared::new(vec![Plan::Lacks, Plan::Answer(2, 0)]);
    let agreed = read(&pool(2, 1, &clock()), &lacking, &view, None).await;
    assert_eq!(agreed.unwrap().value, 2);
}

/// Spec: SYNC 10.4 (Hedged asks: each provider is asked once per read; a provider's lack of the block asks one more
/// provider, however often it says so)
#[tokio::test(start_paused = true)]
async fn each_provider_is_asked_once_and_a_lack_brings_in_one() {
    let (_names, view) = named(&[0, 1, 2]);
    let once = Shared::new(vec![Plan::Lacks, Plan::Holds, Plan::Answer(3, 0)]);
    assert!(
        bounded(&pool(3, 1, &clock()), &once, &view, None)
            .await
            .is_none()
    );
    assert_eq!(once.log(), vec![(0, "ask", 0), (1, "ask", 0)]);
    let all = Shared::new(vec![Plan::Lacks, Plan::Lacks, Plan::Lacks]);
    assert!(
        bounded(&pool(3, 1, &clock()), &all, &view, Some(1_000))
            .await
            .is_none()
    );
    assert_eq!(all.log(), vec![(0, "ask", 0), (1, "ask", 0), (2, "ask", 0)]);
}

/// Spec: SYNC 10.4 (Hedged asks: `live.fetch_hedge_ms` counts from the read's last ask, a hedged one included, by time
/// or for a lacking answer)
#[tokio::test(start_paused = true)]
async fn the_delay_counts_from_the_reads_last_ask() {
    let shared = Shared::new(vec![Plan::Holds, Plan::Holds, Plan::Answer(3, 0)]);
    let (_names, view) = named(&[0, 1, 2]);
    let agreed = read(&pool(3, 1, &clock()), &shared, &view, Some(1_000)).await;
    assert_eq!(agreed.unwrap().value, 3);
    assert_eq!(
        shared.log(),
        vec![(0, "ask", 0), (1, "ask", 1_000), (2, "ask", 2_000)]
    );
    // the last ask a lacking answer's, at 500: the next by time at 1,500
    let lacking = Shared::new(vec![Plan::LacksAfter(500), Plan::Holds, Plan::Answer(3, 0)]);
    let agreed = read(&pool(3, 1, &clock()), &lacking, &view, Some(1_000)).await;
    assert_eq!(agreed.unwrap().value, 3);
    assert_eq!(
        lacking.log(),
        vec![(0, "ask", 0), (1, "ask", 500), (2, "ask", 1_500)]
    );
}

/// Spec: SYNC 10.4 (Hedged asks: once a value is accepted, the asks in flight are abandoned: no further batch of theirs
/// is sent), 3.3
#[tokio::test(start_paused = true)]
async fn the_value_is_taken_while_an_ask_is_in_flight_which_sends_no_more() {
    let (_names, view) = named(&[0, 1]);
    let one = Shared::new(vec![Plan::TwoBatches(1, 2_000), Plan::Answer(2, 100)]);
    let agreed = read(&pool(2, 1, &clock()), &one, &view, Some(1_000)).await;
    assert_eq!(agreed.unwrap().value, 2);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(one.log(), vec![(0, "ask", 0), (1, "ask", 1_000)]);
    let (_names, view) = named(&[0, 1, 2]);
    let two = Shared::new(vec![Plan::Holds, Plan::Answer(5, 0), Plan::Answer(5, 0)]);
    let agreed = read(&pool(3, 2, &clock()), &two, &view, Some(1_000))
        .await
        .unwrap();
    assert_eq!((agreed.value, agreed.votes), (5, vec![5, 5]));
    assert_eq!(
        two.log(),
        vec![(0, "ask", 0), (1, "ask", 0), (2, "ask", 1_000)]
    );
}

/// Spec: SYNC 10.4 (Hedged asks: an abandoned ask counts as neither a vote, nor a failed answer, nor an outvoted one),
/// 3.2 (failed answers for 10 s, at least 3, quarantine), 3.3 step 5
#[tokio::test(start_paused = true)]
async fn an_abandoned_ask_counts_as_nothing() {
    let clock = clock();
    let (_names, view) = named(&[0, 1]);
    let pool = pool(2, 1, &clock);
    for now in [1_000, 1_006, 1_012, 1_018] {
        clock.set_for_test(now);
        let shared = Shared::new(vec![Plan::Fails(5_000), Plan::Answer(2, 0)]);
        assert_eq!(
            read(&pool, &shared, &view, Some(1_000))
                .await
                .unwrap()
                .value,
            2
        );
    }
    assert!(
        pool.statuses().iter().all(|status| status.healthy),
        "never failed"
    );
    let (_names, view) = named(&[0, 1, 2]);
    let pool = self::pool(3, 2, &clock);
    let shared = Shared::new(vec![
        Plan::Answer(9, 5_000),
        Plan::Answer(5, 0),
        Plan::Answer(5, 0),
    ]);
    assert_eq!(
        read(&pool, &shared, &view, Some(1_000))
            .await
            .unwrap()
            .value,
        5
    );
    assert!(
        pool.statuses().iter().all(|status| status.healthy),
        "never outvoted"
    );
}

/// Spec: SYNC 10.4 (Hedged asks: a value still needs `T` votes from distinct providers), 3.3 step 3
#[tokio::test(start_paused = true)]
async fn a_hedged_read_still_needs_t_votes() {
    let shared = Shared::new(vec![Plan::Holds, Plan::Answer(5, 0), Plan::Answer(6, 0)]);
    let (_names, view) = named(&[0, 1, 2]);
    assert!(
        bounded(&pool(3, 2, &clock()), &shared, &view, Some(1_000))
            .await
            .is_none()
    );
    assert_eq!(
        shared.log(),
        vec![(0, "ask", 0), (1, "ask", 0), (2, "ask", 1_000)]
    );
}

/// Spec: SYNC 3.3 steps 4 and 5 in a hedged read (10.4): while `T` votes are out of reach, the next healthy provider in
/// list order is asked; an answer that arrived and differs from the accepted value is outvoted
#[tokio::test(start_paused = true)]
async fn a_hedged_read_asks_more_and_quarantines_the_outvoted() {
    let shared = Shared::new(vec![
        Plan::Answer(5, 0),
        Plan::Answer(9, 0),
        Plan::Answer(5, 1_500),
    ]);
    let (_names, view) = named(&[]);
    let pool = pool(3, 2, &clock());
    let agreed = read(&pool, &shared, &view, Some(1_000)).await.unwrap();
    assert_eq!(agreed.votes, vec![5, 5]);
    assert_eq!(
        shared.log(),
        vec![(0, "ask", 0), (1, "ask", 0), (2, "ask", 0)]
    );
    let healthy: Vec<bool> = pool
        .statuses()
        .iter()
        .map(|status| status.healthy)
        .collect();
    assert_eq!(healthy, vec![true, false, true]);
}

/// What the read of `plans` comes to with a threshold of `threshold`, every provider having named the block, and when.
async fn end_of(plans: Vec<Plan>, threshold: usize) -> (Result<u8, &'static str>, u64) {
    let count = plans.len();
    let shared = Shared::new(plans);
    let (_names, view) = named(&(0..count).collect::<Vec<_>>());
    let read = read(&pool(count, threshold, &clock()), &shared, &view, None).await;
    let end = match read {
        Ok(agreed) => Ok(agreed.value),
        Err(AgreeError::Unavailable { .. }) => Err("unavailable"),
        Err(AgreeError::Disagreement { .. }) => Err("disagreement"),
        Err(AgreeError::TooBig { .. }) => Err("too big"),
        Err(AgreeError::Split { .. }) => Err("split"),
    };
    let after = shared.start.elapsed().as_millis();
    (end, u64::try_from(after).unwrap())
}

/// Spec: SYNC 3.3 ("Hedged asks": the read ends as soon as the asks in flight can no longer change what it comes to:
/// too few answers once fewer than `T` providers can still answer, a disagreement once `T` have and no value can have
/// `T` votes; never before, so that what it comes to is what it would have come to with every answer), 3.6
#[tokio::test(start_paused = true)]
async fn a_read_ends_once_the_asks_in_flight_can_change_nothing() {
    use Plan::{Answer, Fails, Holds, TooBig};
    // too few answers: at the second failure of three, the third, asked at the first one, never waited for; but not
    // while two may still answer
    let two_fail = vec![Fails(100), Fails(200), Holds];
    assert_eq!(end_of(two_fail, 2).await, (Err("unavailable"), 200));
    let one_fails = vec![Fails(100), Answer(5, 200), Answer(5, 3_000)];
    assert_eq!(end_of(one_fails, 2).await, (Ok(5), 100 + 3_000));
    let all_fail = vec![Fails(0), Fails(2_000)];
    assert_eq!(end_of(all_fail, 1).await, (Err("unavailable"), 2_000));
    // a disagreement: three answers that differ, and a fourth that can give none a third vote
    let differ = vec![Answer(5, 100), Answer(6, 200), Answer(7, 300), Holds];
    assert_eq!(end_of(differ, 3).await, (Err("disagreement"), 300));
    // two that differ and one that failed: whether three will have answered is the fourth's to say, asked at 200
    for (last, end) in [
        (Answer(7, 900), "disagreement"),
        (Fails(900), "unavailable"),
    ] {
        let plans = vec![Answer(5, 100), Answer(6, 200), Fails(300), last];
        assert_eq!(end_of(plans, 3).await, (Err(end), 200 + 900));
    }
    // two of three that refuse the block as too big leave too few: the third's to say, asked at 100
    for (last, end) in [(TooBig(900), "too big"), (Fails(900), "unavailable")] {
        let plans = vec![TooBig(100), Fails(200), last];
        assert_eq!(end_of(plans, 2).await, (Err(end), 100 + 900));
    }
    let refused = vec![TooBig(100), TooBig(200), Holds];
    assert_eq!(end_of(refused, 2).await, (Err("too big"), 200));
}

/// Spec: SYNC 3.3 ("Hedged asks": an ask in flight at the end of a read with no value is abandoned and counts as no
/// failed answer; those that failed count, 3.2)
#[tokio::test(start_paused = true)]
async fn an_ask_in_flight_when_no_value_can_be_had_counts_as_nothing() {
    let clock = clock();
    let (_names, view) = named(&[0, 1, 2]);
    let pool = pool(3, 2, &clock);
    for now in [1_000, 1_005, 1_010] {
        clock.set_for_test(now);
        let shared = Shared::new(vec![Plan::Fails(5_000), Plan::Fails(0), Plan::Fails(0)]);
        assert!(read(&pool, &shared, &view, None).await.is_err());
    }
    assert_eq!(pool.healthy(), vec![0]);
}

/// Spec: SYNC 9 (`olobook_fetch_hedges_total{outcome}`: `used`, one of the accepted value's votes; `abandoned`, in
/// flight when a value was accepted; `failed`; `outvoted`, another value or a read that did not agree)
#[test]
fn a_hedged_asks_outcome() {
    let five: Answer<u8> = Ok((5, vec![5]));
    let failed: Answer<u8> = Err(Attempt::Failed {
        attempts: 1,
        error: RpcError::Decode("scripted".to_owned()),
    });
    let accepted = Some(normalize::digest(&[5]));
    assert_eq!(outcome(Some(&five), accepted), "used");
    assert_eq!(outcome::<u8>(None, accepted), "abandoned");
    assert_eq!(outcome(Some(&failed), accepted), "failed");
    assert_eq!(
        outcome(Some(&five), Some(normalize::digest(&[6]))),
        "outvoted"
    );
    assert_eq!(outcome(Some(&five), None), "outvoted");
}
