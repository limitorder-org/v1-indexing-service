//! A planned handover's row and the writer's part of it (SYNC.md 7.8; SCHEMA.md 2.6) on a database of its own: the
//! announcement fenced by the writer's epoch, one claim of many, at once too, the readiness under the epoch and the
//! takeover only the successor's, the writer's row read with the handover of its own epoch alone; the writer's steps 1
//! to 4 ending ready, not ready, unclaimed or fenced, never before their waits ran out, each read bounded by its wait,
//! and the stop at the next publish; the successor's queued wait for the lock, granted the moment it is released, and
//! its end with no waiter left.

use olobook_indexer::api::state::{Registry, Streams};
use olobook_indexer::handover::writer::{Handed, Writer};
use olobook_indexer::leader::Lock;
use olobook_indexer::store::handovers::{self, Handover, WriterRow};
use olobook_indexer::view::{FinalizedMessage, Publisher};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::api::{server, tls};
use crate::support::pg::TestDb;

/// The writer of instance `h` registered at `epoch`.
async fn registered(db: &TestDb, epoch: i64) {
    sqlx::query(
        "INSERT INTO instance_writer (instance, endpoint, since, epoch, heartbeat_at) VALUES ('h', 'http://w', now(), $1, now())
         ON CONFLICT (instance) DO UPDATE SET epoch = $1",
    )
    .bind(epoch)
    .execute(&db.pool)
    .await
    .unwrap();
}

/// Spec: SCHEMA 2.6 (the writer of `epoch` inserts the row only while `epoch` is the instance's; one follower's claim
/// finds it, while no one has claimed it and the epoch is still the instance's; the readiness and the takeover only as
/// that successor, the readiness while the epoch is still the instance's; a row of an older epoch is history), SYNC 7.8
/// (the row; the successor's claim; its step 3), 7.5 step 1
#[tokio::test]
async fn one_follower_claims_the_writers_handover() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut conn = db.pool.acquire().await.unwrap();
    registered(&db, 3).await;
    assert!(
        !handovers::announce(&mut conn, "h", 2).await.unwrap(),
        "an older epoch announces nothing"
    );
    assert!(handovers::announce(&mut conn, "h", 3).await.unwrap());
    let claims = [
        handovers::claim(&mut conn, ("h", 3), "http://a")
            .await
            .unwrap(),
        handovers::claim(&mut conn, ("h", 3), "http://b")
            .await
            .unwrap(),
    ];
    assert_eq!(claims, [true, false], "one claim");
    assert!(
        !handovers::ready(&mut conn, ("h", 3), "http://b")
            .await
            .unwrap(),
        "not b's"
    );
    assert!(
        handovers::ready(&mut conn, ("h", 3), "http://a")
            .await
            .unwrap()
    );
    assert!(
        handovers::ready(&mut conn, ("h", 3), "http://a")
            .await
            .unwrap(),
        "set once, still a's"
    );
    assert_eq!(
        handovers::read(&mut conn, "h", 3).await.unwrap(),
        Some(Handover {
            successor: Some("http://a".to_owned()),
            ready: true
        })
    );
    assert_eq!(
        handovers::writer_row(&mut conn, "h").await.unwrap(),
        Some(WriterRow {
            endpoint: "http://w".to_owned(),
            epoch: 3,
            handover: Some(Handover {
                successor: Some("http://a".to_owned()),
                ready: true
            }),
        })
    );
    assert!(
        handovers::taken(&mut conn, ("h", 3), "http://a")
            .await
            .unwrap()
    );
    registered(&db, 4).await;
    assert_eq!(
        handovers::writer_row(&mut conn, "h")
            .await
            .unwrap()
            .map(|row| row.handover),
        Some(None),
        "the handover of epoch 3 is history under epoch 4"
    );
}

/// Spec: SCHEMA 2.6 (a follower's claim and readiness only while the epoch is still the instance's), SYNC 7.8 (the
/// successor's claim; its step 3)
#[tokio::test]
async fn a_handover_of_an_old_epoch_is_neither_claimed_nor_readied() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut conn = db.pool.acquire().await.unwrap();
    registered(&db, 4).await;
    assert!(handovers::announce(&mut conn, "h", 4).await.unwrap());
    assert!(
        handovers::claim(&mut conn, ("h", 4), "http://a")
            .await
            .unwrap()
    );
    registered(&db, 5).await;
    assert!(
        !handovers::ready(&mut conn, ("h", 4), "http://a")
            .await
            .unwrap(),
        "no readiness once the epoch moved on"
    );
    assert!(handovers::announce(&mut conn, "h", 5).await.unwrap());
    registered(&db, 6).await;
    assert!(
        !handovers::claim(&mut conn, ("h", 5), "http://a")
            .await
            .unwrap(),
        "no claim once the epoch moved on"
    );
}

/// Spec: SYNC 9 (`olobook_planned_handovers_total{outcome}`: the instance's planned handovers of epochs before the
/// writer's, by what their rows show: `ready`, its successor ready; `not_ready`, claimed and never ready; `unclaimed`,
/// never claimed; another instance's rows and the writer's own epoch's are not counted), SCHEMA 2.6
#[tokio::test]
async fn the_planned_handovers_before_an_epoch_count_by_their_rows() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut conn = db.pool.acquire().await.unwrap();
    let outcomes = |ready, not_ready, unclaimed| handovers::Outcomes {
        ready,
        not_ready,
        unclaimed,
    };
    registered(&db, 1).await;
    assert_eq!(
        handovers::outcomes(&mut conn, "h", 1).await.unwrap(),
        outcomes(0, 0, 0),
        "none before the first writer"
    );
    // epoch 1: claimed and ready; 2: claimed and never ready; 3: never claimed; 4, the current one: claimed and ready
    for (epoch, claimed, ready) in [
        (1, true, true),
        (2, true, false),
        (3, false, false),
        (4, true, true),
    ] {
        registered(&db, epoch).await;
        assert!(handovers::announce(&mut conn, "h", epoch).await.unwrap());
        if claimed {
            assert!(
                handovers::claim(&mut conn, ("h", epoch), "http://a")
                    .await
                    .unwrap()
            );
        }
        if ready {
            assert!(
                handovers::ready(&mut conn, ("h", epoch), "http://a")
                    .await
                    .unwrap()
            );
        }
    }
    sqlx::query("INSERT INTO handovers (instance, epoch, announced_at) VALUES ('g', 1, now())")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        handovers::outcomes(&mut conn, "h", 4).await.unwrap(),
        outcomes(1, 1, 1),
        "the writer of epoch 4 counts epochs 1 to 3"
    );
    registered(&db, 5).await;
    assert_eq!(
        handovers::outcomes(&mut conn, "h", 5).await.unwrap(),
        outcomes(2, 1, 1),
        "the writer of epoch 5 counts epoch 4 too"
    );
}

/// Spec: SCHEMA 2.6, SYNC 7.8 (one follower's update finds the row: it is the successor, whatever the followers that
/// claim at once)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_followers_claiming_at_once_one_claims() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    for epoch in 1..=20 {
        registered(&db, epoch).await;
        let mut conn = db.pool.acquire().await.unwrap();
        assert!(handovers::announce(&mut conn, "h", epoch).await.unwrap());
        // two followers on two threads, each with its connection, sending their claims together
        let together = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let claim = |me: &'static str| {
            let (pool, together) = (db.pool.clone(), std::sync::Arc::clone(&together));
            tokio::spawn(async move {
                let mut conn = pool.acquire().await.unwrap();
                together.wait().await;
                handovers::claim(&mut conn, ("h", epoch), me).await.unwrap()
            })
        };
        let (a, b) = (claim("http://a"), claim("http://b"));
        let claims = [a.await.unwrap(), b.await.unwrap()];
        assert_eq!(
            claims.iter().filter(|claimed| **claimed).count(),
            1,
            "epoch {epoch}: {claims:?}"
        );
    }
}

/// The writer's part of a handover of `epoch`, waiting at most `wait` for the readiness.
fn writer<'a>(
    db: &'a TestDb,
    (streams, registry, idle): (&'a Streams, &'a Registry, &'a AtomicBool),
    (epoch, wait): (i64, Duration),
) -> Writer<'a> {
    Writer {
        pool: &db.pool,
        instance: "h",
        epoch,
        wait,
        streams,
        registry,
        executor_idle: idle,
    }
}

/// Waits until the handover of `epoch` is announced.
async fn announced(db: &TestDb, epoch: i64) {
    let mut conn = db.pool.acquire().await.unwrap();
    for _ in 0..1_000 {
        if handovers::read(&mut conn, "h", epoch)
            .await
            .unwrap()
            .is_some()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the handover of epoch {epoch} was never announced");
}

/// The writer's bound on its announcement and on a follower's claim (SYNC 7.8, the writer's step 3).
const ONE_SECOND: Duration = Duration::from_secs(1);

/// How long a step of the writer's part is run again while a stalled database explains its end: a shared CI runner can
/// stall PostgreSQL for several seconds, far past the writer's 1 s for its announcement and for a claim.
const STALLS_END_WITHIN: Duration = Duration::from_secs(60);

/// What a follower does while the writer hands over.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Follower {
    /// Nothing: no follower claims the handover.
    Away,
    /// It claims the handover once it is announced, and is never ready.
    Claims,
    /// It claims the handover once it is announced, then is ready at once.
    Readies,
}

impl Follower {
    /// What it does with the handover of `epoch`.
    async fn act(self, db: &TestDb, epoch: i64) {
        if self == Follower::Away {
            return;
        }
        announced(db, epoch).await;
        let mut conn = db.pool.acquire().await.unwrap();
        assert!(
            handovers::claim(&mut conn, ("h", epoch), "http://s")
                .await
                .unwrap()
        );
        if self == Follower::Readies {
            assert!(
                handovers::ready(&mut conn, ("h", epoch), "http://s")
                    .await
                    .unwrap()
            );
        }
    }
}

/// One step of the writer's part of a handover with `wait`, on the epoch `*epoch` (moved on for the next step): the
/// instance's writer registered at it, or at the next one when `deposed`, and `follower` acting meanwhile. A database
/// stalled past the writer's bounds (SYNC 7.8, the writer's step 3) ends it `Failed`, the announcement given up after
/// 1 s, or, where the follower claims, `Unclaimed` once the 1 s for a claim ran out, the claim or the reads that would
/// see it held up: after such an end the step is run again on a new epoch, until `STALLS_END_WITHIN` runs out. Any other
/// end, or one that came before those bounds, is no stall's. How the last run ended, and how long its writer took.
async fn step(
    db: &TestDb,
    shared: (&Streams, &Registry, &AtomicBool),
    epoch: &mut i64,
    (deposed, wait, follower): (bool, Duration, Follower),
) -> (Handed, Duration) {
    let until = Instant::now() + STALLS_END_WITHIN;
    loop {
        let this = *epoch;
        *epoch += 2;
        registered(db, if deposed { this + 1 } else { this }).await;
        let handing = writer(db, shared, (this, wait));
        let start = Instant::now();
        let mut ending = pin!(async { (handing.hand_over().await, start.elapsed()) });
        let mut acting = pin!(follower.act(db, this));
        let mut acted = false;
        let (handed, took) = loop {
            tokio::select! {
                end = &mut ending => break end,
                () = &mut acting, if !acted => acted = true,
            }
        };
        let stalled = match handed {
            Handed::Failed => took >= ONE_SECOND,
            Handed::Unclaimed => follower != Follower::Away && took >= ONE_SECOND.min(wait),
            Handed::Ready | Handed::NotReady | Handed::Fenced => false,
        };
        if !stalled {
            if !acted {
                acting.await;
            }
            return (handed, took);
        }
        // the follower's claim of this epoch, if it still lands, claims a handover no writer waits for
        if Instant::now() >= until {
            return (handed, took);
        }
    }
}

/// Spec: SYNC 7.8 (the writer's step 1: the announcement fenced by its epoch, then every stream closed with 1012,
/// which go on being served, and no command claimed; step 3: a claim within 1 s, `handover_wait_ms` when shorter, the
/// readiness within `handover_wait_ms`, each waited for until then, the announcement given up after 1 s; step 4), 7.4
/// step 2
#[tokio::test]
async fn the_writer_waits_for_a_claim_then_the_readiness() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (streams, registry, idle) = (
        Streams::default(),
        Registry::default(),
        AtomicBool::new(false),
    );
    let shared = (&streams, &registry, &idle);
    let mut epoch = 2;
    let (handed, _) = step(
        &db,
        shared,
        &mut epoch,
        (true, Duration::from_secs(5), Follower::Away),
    )
    .await;
    assert_eq!(handed, Handed::Fenced, "another writer's epoch");
    assert!(
        !idle.load(Ordering::Acquire),
        "nothing changes for a writer that is no longer one"
    );
    let (handed, took) = step(
        &db,
        shared,
        &mut epoch,
        (false, Duration::from_secs(5), Follower::Away),
    )
    .await;
    assert_eq!(handed, Handed::Unclaimed);
    assert!(took >= ONE_SECOND, "a claim not waited for 1 s: {took:?}");
    let closes = *streams.closes().borrow();
    assert_eq!(
        (closes.round, closes.refusing),
        (1, false),
        "streams closed, new ones served"
    );
    assert!(idle.load(Ordering::Acquire), "the executor claims nothing");
    let (handed, took) = step(
        &db,
        shared,
        &mut epoch,
        (false, Duration::from_millis(500), Follower::Away),
    )
    .await;
    assert_eq!(
        handed,
        Handed::Unclaimed,
        "a wait shorter than 1 s, with no claim"
    );
    assert!(
        took >= Duration::from_millis(500),
        "a claim not waited for the 500 ms: {took:?}"
    );

    let (handed, took) = step(
        &db,
        shared,
        &mut epoch,
        (false, Duration::from_millis(1_500), Follower::Claims),
    )
    .await;
    assert_eq!(handed, Handed::NotReady, "claimed, not ready in time");
    assert!(
        took >= Duration::from_millis(1_500),
        "the readiness not waited for the 1.5 s: {took:?}"
    );

    let (handed, _) = step(
        &db,
        shared,
        &mut epoch,
        (false, Duration::from_secs(30), Follower::Readies),
    )
    .await;
    assert_eq!(handed, Handed::Ready);
}

/// Spec: SYNC 7.8 (the writer's step 3: the announcement at most 1 s, given up after; a claim at most 1 s after it,
/// whatever the database; each read of the row bounded by what is left of the wait it serves)
#[tokio::test]
async fn a_writer_whose_pool_is_exhausted_still_stops_when_its_wait_runs_out() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (streams, registry, idle) = (
        Streams::default(),
        Registry::default(),
        AtomicBool::new(false),
    );
    // one connection, which the test takes once the writer has announced
    let one = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*db.pool.connect_options()).clone())
        .await
        .unwrap();
    registered(&db, 3).await;
    let handing = Writer {
        pool: &one,
        instance: "h",
        epoch: 3,
        wait: Duration::from_secs(30),
        streams: &streams,
        registry: &registry,
        executor_idle: &idle,
    };
    // the announcement itself, its connection taken: given up after 1 s
    let taken = one.acquire().await.unwrap();
    let start = Instant::now();
    assert_eq!(handing.hand_over().await, Handed::Failed);
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    drop(taken);
    let start = Instant::now();
    let held = async {
        announced(&db, 3).await;
        let conn = one.acquire().await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        drop(conn);
    };
    let ((handed, at), ()) =
        tokio::join!(async { (handing.hand_over().await, start.elapsed()) }, held);
    assert_eq!(handed, Handed::Unclaimed);
    assert!(
        at < Duration::from_secs(3),
        "the reads waited for a connection: {at:?}"
    );
}

/// Publishes the served state's finalized block again under the view as it is: a publish with no block.
fn publish_again(publisher: &Publisher) {
    let view = (*publisher.view()).clone();
    let hash = publisher.with_served(|served| served.state().book().cursor().finalized_hash);
    let message = FinalizedMessage {
        kind: "finalized",
        block: view.finalized_block,
        hash,
    };
    publisher.publish(&[], Some(message), view).unwrap();
}

/// Spec: SYNC 7.8 (the writer's step 4: once the successor is ready, it stops at the end of its next publish of any of
/// its deployments, or 1 s after it read the ready, whichever is first)
#[tokio::test]
async fn a_ready_successor_has_the_writer_stop_at_its_next_publish() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (_, api, cancel) = server(&db, None).await;
    let publisher = std::sync::Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let idle = AtomicBool::new(false);
    registered(&db, 3).await;
    let handing = writer(
        &db,
        (&api.streams, &api.registry, &idle),
        (3, Duration::from_secs(30)),
    );
    let done = AtomicBool::new(false);
    let ((handed, stopped), ready) = tokio::join!(
        async {
            let handed = handing.hand_over().await;
            done.store(true, Ordering::Release);
            (handed, Instant::now())
        },
        async {
            announced(&db, 3).await;
            let mut conn = db.pool.acquire().await.unwrap();
            assert!(
                handovers::claim(&mut conn, ("h", 3), "http://s")
                    .await
                    .unwrap()
            );
            assert!(
                handovers::ready(&mut conn, ("h", 3), "http://s")
                    .await
                    .unwrap()
            );
            let ready = Instant::now();
            // a deployment that publishes 400 ms after the ready, then every 20 ms
            tokio::time::sleep(Duration::from_millis(400)).await;
            let first = Instant::now();
            while !done.load(Ordering::Acquire) {
                publish_again(&publisher);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (ready, first)
        }
    );
    let (ready, first) = ready;
    assert_eq!(handed, Handed::Ready);
    assert!(
        stopped >= first,
        "the stop came before the next publish, {:?} after the ready",
        stopped.duration_since(ready)
    );
    let after = stopped.duration_since(ready);
    assert!(
        after < Duration::from_secs(1),
        "the stop waited for the 1 s, not the next publish: {after:?}"
    );
    cancel.cancel();
}

/// Spec: SYNC 7.8 (the successor's step 1: `pg_advisory_lock(k)` under a `lock_timeout` of 250 ms, asked again after
/// each timeout, queued, so that the lock is granted to it the moment the writer releases it, ahead of any follower's
/// `pg_try_advisory_lock`; a timeout lets it see its stop), 7.2
#[tokio::test]
async fn a_queued_successor_is_granted_the_lock_once_released() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let options = db.pool.connect_options();
    let writer = Lock::try_acquire(&options, "h").await.unwrap().unwrap();
    let (queued, queue) = watch::channel(true);
    let cancel = CancellationToken::new();
    let waiting = tokio::spawn({
        let (options, cancel) = ((*options).clone(), cancel.clone());
        async move { Lock::acquire_or_queue(&options, "h", &cancel, queue).await }
    });
    // queued across several of its timeouts before the release
    let mut conn = db.pool.acquire().await.unwrap();
    // this test's database only: the server's other databases are other tests'
    let waits = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
                   AND database = (SELECT oid FROM pg_database WHERE datname = current_database())";
    let mut queuing = false;
    for _ in 0..1_000 {
        let waiting: i64 = sqlx::query_scalar(waits)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        if waiting == 1 {
            queuing = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(queuing, "the successor never waited for the lock queued");
    tokio::time::sleep(Duration::from_millis(800)).await;
    writer.release().await.unwrap();
    // a follower that tries the lock meanwhile never takes it: the queued wait holds it from the release on
    for _ in 0..25 {
        assert!(
            Lock::try_acquire(&options, "h").await.unwrap().is_none(),
            "taken by a try, not by the queued successor"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let granted = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(granted.is_some(), "the queued wait was granted the lock");
    drop(queued);
    drop(granted);

    // a queued wait sees its stop at its next timeout
    let held = Lock::try_acquire(&options, "other").await.unwrap().unwrap();
    let (_queued, queue) = watch::channel(true);
    let cancel = CancellationToken::new();
    let waiting = tokio::spawn({
        let (options, cancel) = ((*options).clone(), cancel.clone());
        async move { Lock::acquire_or_queue(&options, "other", &cancel, queue).await }
    });
    cancel.cancel();
    let ended = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(ended.is_none(), "a cancelled queued wait ends");
    let left: i64 = sqlx::query_scalar(waits)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(left, 0, "no session left waiting for the lock");
    held.release().await.unwrap();
}

/// Spec: SCHEMA 5 ("The month cache": a successor reads whether the four partitions of the month of a deployment's
/// cursor time exist, and the new writer remembers it), SYNC 7.8 (the successor's step 2)
#[tokio::test]
async fn the_successor_reads_which_months_are_complete() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    use olobook_indexer::store::partitions::{self, Month};
    let month = Month::of(1_795_611_023).unwrap();
    partitions::ensure(&db.pool, &[month].into()).await.unwrap();
    let mut conn = db.pool.acquire().await.unwrap();
    assert!(partitions::complete(&mut conn, month).await.unwrap());
    assert!(
        !partitions::complete(&mut conn, month.next().next())
            .await
            .unwrap(),
        "no partition of that month"
    );
}

/// Spec: SYNC 7.5 (a deployment's following, once stopped, ends at once, after the frames its stream already holds;
/// its stream is then no longer up), 7.8 (the successor's step 4: it stops following each deployment on its own; step
/// 2: a deployment is prepared only while its stream from the writer is up)
#[tokio::test]
async fn a_stopped_following_is_no_longer_up() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _api, served) = server(&db, None).await;
    sqlx::query(
        "INSERT INTO instance_writer (instance, endpoint, since, epoch, heartbeat_at) \
         VALUES ('f', $1, now(), 1, now())",
    )
    .bind(&base)
    .execute(&db.pool)
    .await
    .unwrap();
    let text = "[service]\ninstance = \"f\"\n[database]\nurl = \"postgres://localhost/unused\"\n";
    let mut config =
        olobook_indexer::config::parse(text, &std::collections::BTreeMap::<String, String>::new())
            .unwrap();
    config.chains = vec![crate::api::acceptance_chain()];
    let following = std::sync::Arc::new(olobook_indexer::follow::Following::default());
    let stop = CancellationToken::new();
    let rows = tokio::spawn(olobook_indexer::follow::read_rows(
        db.pool.clone(),
        "f".to_owned(),
        std::sync::Arc::clone(&following),
        stop.clone(),
    ));
    let follower = olobook_indexer::follow::Follower {
        pool: db.pool.clone(),
        config: std::sync::Arc::new(config),
        shared: olobook_indexer::writer::Shared {
            registry: std::sync::Arc::default(),
            liveness: std::sync::Arc::default(),
            clock: std::sync::Arc::new(olobook_indexer::clock::SystemClock),
            role: std::sync::Arc::new(std::sync::RwLock::new(
                olobook_indexer::api::state::Role::Follower,
            )),
            controls: std::sync::Arc::default(),
            streams: std::sync::Arc::default(),
        },
        client: olobook_indexer::follow::client().unwrap(),
        following: std::sync::Arc::clone(&following),
    };
    let running = tokio::spawn(olobook_indexer::follow::run(follower, stop.clone()));
    for _ in 0..1_000 {
        if following.up("31337") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(following.up("31337"), "the stream never came up");
    let stopped = tokio::time::timeout(Duration::from_secs(2), following.stop("31337")).await;
    assert!(stopped.is_ok(), "the stop waited");
    assert!(!following.up("31337"), "a stopped following's stream is up");
    stop.cancel();
    rows.await.unwrap();
    assert_eq!(running.await.unwrap(), Ok(()));
    served.cancel();
}
