//! Tests of the successor's decisions (SYNC.md 7.8): its act on each read of the writer's row, when it abandons, which
//! deployments it prepares, and when it is ready and with which.

use super::*;
use crate::store::handovers::Handover;

fn row(epoch: i64, handover: Option<Option<&str>>) -> WriterRow {
    WriterRow {
        endpoint: "http://w".to_owned(),
        epoch,
        handover: handover.map(|successor| Handover {
            successor: successor.map(str::to_owned),
            ready: false,
        }),
    }
}

/// The lock not granted, the process not asked to stop.
const FREE: (bool, bool) = (false, false);

/// Spec: SYNC 7.8 (a follower claims a handover of the current epoch that no follower has claimed, only once it has
/// loaded the writer's snapshot of every deployment; the successor's step 4: nothing is claimed once the lock is
/// granted; step 5: it abandons the preparation when `instance_writer.epoch` is no longer the handover's)
#[test]
fn a_follower_claims_an_open_handover_once_loaded_and_abandons_it_with_its_epoch() {
    let open = row(3, Some(None));
    assert_eq!(act(None, FREE, Some(&open), true), Act::Claim(3));
    assert_eq!(
        act(None, FREE, Some(&open), false),
        Act::Nothing,
        "not loaded"
    );
    assert_eq!(
        act(None, (true, false), Some(&open), true),
        Act::Nothing,
        "the lock granted"
    );
    assert_eq!(
        act(None, FREE, Some(&row(3, Some(Some("http://b")))), true),
        Act::Nothing,
        "claimed by another"
    );
    assert_eq!(
        act(None, FREE, Some(&row(3, None)), true),
        Act::Nothing,
        "none announced"
    );
    assert_eq!(act(None, FREE, None, true), Act::Nothing, "no writer");
    assert_eq!(act(Some(3), FREE, Some(&open), true), Act::Nothing);
    assert_eq!(
        act(Some(3), FREE, Some(&row(4, None)), true),
        Act::Abandon,
        "another writer"
    );
    assert_eq!(act(Some(3), FREE, None, true), Act::Abandon, "no writer");
}

/// Spec: SYNC 7.6 ("Leaving": a leaving process claims no planned handover; one it claimed before its signal goes on by
/// 7.8), 7.8 (a follower claims never once it was asked to stop; the successor's step 5)
#[test]
fn a_leaving_follower_claims_nothing_and_goes_on_with_what_it_claimed() {
    let leaving = (false, true);
    let open = row(3, Some(None));
    assert_eq!(act(None, leaving, Some(&open), true), Act::Nothing);
    let claimed = row(3, Some(Some("http://me")));
    assert_eq!(
        act(Some(3), leaving, Some(&claimed), true),
        Act::Nothing,
        "claimed before its signal: prepared on"
    );
    assert_eq!(
        act(Some(3), leaving, Some(&row(4, None)), true),
        Act::Abandon,
        "another writer"
    );
}

/// Spec: SYNC 7.8 (the successor's step 5: it abandons after `handover_wait_ms` + 60 s without the lock, past the
/// writer's longest stay), CONFIG 3.1
#[test]
fn a_preparation_is_abandoned_past_the_writers_longest_stay() {
    let since = Instant::now();
    for wait in [0, 5_000, 60_000] {
        let wait = Duration::from_millis(wait);
        assert_eq!(
            abandon_at(since, wait),
            Some(since + wait + Duration::from_secs(60))
        );
    }
}

/// Spec: SYNC 7.8 (the successor's step 2: it prepares each deployment whose `chain_cursor.status` is `live`; what it
/// covers: a paused, resyncing or backfill deployment is not prepared)
#[test]
fn only_a_live_deployment_is_prepared() {
    let standing = |status| Standing {
        status,
        paused_reason: None,
        reducer_version: 1,
        live_since_block: None,
    };
    assert!(preparable(Some(&standing(CursorStatus::Live))));
    for status in [
        CursorStatus::Backfill,
        CursorStatus::Paused,
        CursorStatus::Resyncing,
    ] {
        assert!(!preparable(Some(&standing(status))), "{status:?}");
    }
    assert!(!preparable(None), "no cursor");
}

fn after(since: Instant, millis: u64) -> Instant {
    since + Duration::from_millis(millis)
}

/// Spec: SYNC 7.8 (the successor's step 3: ready the first time every deployment it prepares is prepared at once, at
/// once with none to prepare; from 2 s after its claim, the first time at least one is prepared and every one prepared
/// within the last 2 s is too; ready with the deployments prepared then; what it covers: a deployment that cannot be
/// prepared leaves the others to take over prepared)
#[test]
fn the_successor_is_ready_once_every_deployment_that_can_be_prepared_is() {
    let since = Instant::now();
    assert_eq!(
        Readiness::new(since, 0).at(since, &[]),
        Some(vec![]),
        "none to prepare"
    );

    let mut both = Readiness::new(since, 2);
    assert_eq!(both.at(after(since, 100), &[true, false]), None);
    assert_eq!(
        both.at(after(since, 300), &[true, true]),
        Some(vec![0, 1]),
        "both at once"
    );

    // the second never prepared: left out from 2 s after the claim
    let mut one = Readiness::new(since, 2);
    assert_eq!(one.at(after(since, 100), &[true, false]), None);
    assert_eq!(one.next(after(since, 100)), Some(after(since, 2_000)));
    assert_eq!(one.at(after(since, 1_999), &[true, false]), None);
    assert_eq!(one.at(after(since, 2_000), &[true, false]), Some(vec![0]));

    // none prepared at 2 s: not ready until one is
    let mut none = Readiness::new(since, 2);
    assert_eq!(none.at(after(since, 2_500), &[false, false]), None);
    assert_eq!(none.next(after(since, 2_500)), None);
    assert_eq!(none.at(after(since, 2_600), &[false, true]), Some(vec![1]));
}

/// Spec: SYNC 7.8 (the successor's step 3: a deployment prepared within the last 2 s still counts: the readiness waits
/// for it; one not prepared for 2 s cannot be prepared)
#[test]
fn a_deployment_prepared_within_the_last_two_seconds_is_waited_for() {
    let since = Instant::now();
    let mut readiness = Readiness::new(since, 2);
    assert_eq!(
        readiness.at(after(since, 100), &[true, true]),
        Some(vec![0, 1])
    );

    let mut flicker = Readiness::new(since, 2);
    assert_eq!(flicker.at(after(since, 100), &[true, false]), None);
    assert_eq!(
        flicker.at(after(since, 1_500), &[true, true]),
        Some(vec![0, 1])
    );

    // the second prepared until 2.5 s, then not: waited for until 4.5 s
    let mut lost = Readiness::new(since, 2);
    assert_eq!(lost.at(after(since, 2_400), &[false, true]), Some(vec![1]));
    let mut lost = Readiness::new(since, 2);
    assert_eq!(lost.at(after(since, 1_000), &[false, true]), None);
    assert_eq!(lost.at(after(since, 2_500), &[true, false]), None);
    assert_eq!(lost.next(after(since, 2_500)), Some(after(since, 4_500)));
    assert_eq!(lost.at(after(since, 4_499), &[true, false]), None);
    assert_eq!(
        lost.at(after(since, 4_500), &[true, false]),
        Some(vec![0]),
        "left out 2 s after it was last prepared"
    );
}

/// A successor's side with nothing claimed, on a database it never reaches.
fn successor() -> Arc<Successor> {
    let none = "postgres://localhost:1/none";
    let text = format!("[database]\nurl = \"{none}\"\n");
    let config =
        crate::config::parse(&text, &std::collections::BTreeMap::<String, String>::new()).unwrap();
    // each read fails within 100 ms, as the pool gives up its connection at once
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(100))
        .connect_lazy(none)
        .unwrap();
    Arc::new(Successor::new(
        (Arc::new(config), pool),
        (Arc::default(), Arc::default()),
        "http://me".to_owned(),
        (watch::channel(false).0, CancellationToken::new()),
    ))
}

/// Spec: SYNC 7.8 (the successor's step 4: once the lock is granted, it claims and prepares nothing; step 5: at its own
/// shutdown it abandons the preparation, which closes what it opened)
#[tokio::test]
async fn nothing_is_prepared_once_the_lock_is_granted_and_a_shutdown_abandons() {
    let granted = successor();
    assert!(granted.take().is_none(), "nothing claimed");
    granted.start(3);
    assert!(
        granted.take().is_none(),
        "the lock granted: nothing prepared"
    );

    let stopped = successor();
    stopped.start(3);
    let cancel = CancellationToken::new();
    cancel.cancel();
    Arc::clone(&stopped).run(cancel).await;
    assert!(stopped.take().is_none(), "abandoned at its shutdown");
}

/// Spec: SYNC 7.8 (the successor's step 3: ready once every deployment that can be prepared is prepared, and the
/// export's clients, the exporters and the months are read; every one prepared within the last 2 s counts, the time
/// those reads take included)
#[tokio::test(start_paused = true)]
async fn a_slow_read_beside_the_deployments_leaves_none_out() {
    let since = Instant::now();
    let (a, a_watched) = watch::channel(true);
    let (b, b_watched) = watch::channel(true);
    let mut watched = vec![("a".to_owned(), a_watched), ("b".to_owned(), b_watched)];
    // b unprepared from 2.5 s, as a new head comes, and prepared again at 3.5 s
    let flicker = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        b.send_replace(false);
        tokio::time::sleep(Duration::from_secs(1)).await;
        b.send_replace(true);
        b
    });
    // the export's clients and the months read in 3 s
    let beside = std::pin::pin!(tokio::time::sleep(Duration::from_secs(3)));
    let mut beside = (beside, false);
    let mut readiness = Readiness::new(since, watched.len());
    let stop = CancellationToken::new();
    let besides = (&mut beside.0, &mut beside.1);
    let ready = ready_with(&mut watched, &mut readiness, besides, &stop).await;
    assert_eq!(
        (ready, since.elapsed()),
        (
            Some(BTreeSet::from(["a".to_owned(), "b".to_owned()])),
            Duration::from_millis(3_500)
        ),
        "b, prepared 0.5 s before the reads ended, waited for"
    );
    drop((a, flicker.await.unwrap()));
}

/// Spec: SYNC 7.8 (the successor's step 3: a read of the deployments that fails is logged and counts as not ready: it
/// is made again, never taken as nothing to prepare)
#[tokio::test]
async fn deployments_that_cannot_be_read_are_read_again_never_taken_as_none() {
    let successor = successor();
    let stop = CancellationToken::new();
    let reading = successor.context.chains_until_read(3, &stop);
    let read = tokio::time::timeout(Duration::from_secs(1), reading).await;
    assert!(
        read.is_err(),
        "read as {:?} deployments",
        read.map(|chains| chains.map(|chains| chains.len()))
    );
    stop.cancel();
    assert!(
        successor
            .context
            .chains_until_read(3, &stop)
            .await
            .is_none(),
        "none once stopped"
    );
}

/// Spec: SYNC 7.8 (the successor's step 5: it abandons the preparation after `handover_wait_ms` + 60 s without the
/// lock), CONFIG 3.1 (`handover_wait_ms` 5,000 by default)
#[tokio::test(start_paused = true)]
async fn a_successor_without_the_lock_abandons_past_the_writers_longest_stay() {
    let successor = successor();
    successor.start(3);
    let cancel = CancellationToken::new();
    let running = tokio::spawn(Arc::clone(&successor).run(cancel.clone()));
    tokio::time::sleep(Duration::from_secs(64)).await;
    assert!(
        locked(&successor.claimed).preparing.is_some(),
        "still prepared 64 s after its claim"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(successor.take().is_none(), "abandoned at 65 s");
    cancel.cancel();
    running.await.unwrap();
}

/// What `left_out` (SYNC.md 9) logs for handover 7 at `now`, as a plain text subscriber writes it.
fn left_out_lines(
    diagnosed: &[(String, u64, Diagnosed)],
    carried: &BTreeSet<String>,
    now: Instant,
) -> String {
    /// A subscriber's output, kept.
    #[derive(Clone, Default)]
    struct Kept(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Kept {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let kept = Kept::default();
    let writer = kept.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || left_out(7, diagnosed, carried, now));
    String::from_utf8(kept.0.lock().unwrap().clone()).unwrap()
}

/// The `left_out` line (SYNC.md 9) of a deployment of chain 31,337 whose preparation saw `seen`, left out at `now`.
pub(crate) fn left_out_line(seen: &Diagnosis, now: Instant) -> String {
    let diagnosed = [(
        "31337".to_owned(),
        31_337,
        Arc::new(Mutex::new(seen.clone())),
    )];
    left_out_lines(&diagnosed, &BTreeSet::new(), now)
}

/// Spec: SYNC 9 ("A handover's logs": `left_out`, per deployment the readiness leaves out, with what its preparation
/// saw), 7.8 (the successor's step 3: the deployments it carries over are not left out)
#[test]
fn a_deployment_left_out_is_logged_with_why_and_one_carried_is_not() {
    let since = Instant::now();
    let seen = Diagnosis {
        head_read: true,
        block: Some(9),
        known: Some(11),
        inputs: 0,
        up: true,
        down_since: None,
        answered: false,
        fetching: Some(10),
        fetched: 3,
        late: 3,
        failed: 1,
        error: Some("unavailable"),
        reloads: 1,
        rollbacks: 2,
        looks: 40,
        prepared_looks: 0,
    };
    let line = left_out_line(&seen, since);
    for field in [
        "handover=7",
        "chain=31337",
        "block=9",
        "known=11",
        "inputs=0",
        "up=true",
        "head_read=true",
        "answered=false",
        "fetching=10",
        "fetched=3",
        "late=3",
        "failed=1",
        "error=\"unavailable\"",
        "reloads=1",
        "rollbacks=2",
        "looks=40",
        "prepared_looks=0",
        "step=\"left_out\"",
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }
    assert!(!line.contains("down_ms"), "up: no time down: {line}");
    let down = Diagnosis {
        up: false,
        down_since: Some(since),
        ..seen
    };
    let line = left_out_line(&down, since + Duration::from_millis(1_500));
    assert!(
        line.contains("up=false") && line.contains("down_ms=1500"),
        "{line}"
    );
    let diagnosed = [("31337".to_owned(), 31_337, Arc::new(Mutex::new(down)))];
    let carried: BTreeSet<String> = ["31337".to_owned()].into();
    let lines = left_out_lines(&diagnosed, &carried, since);
    assert!(lines.is_empty(), "carried over: not left out: {lines}");
}

/// Chain 31,337's deployment at path `31337`, its one provider never reached over HTTP, with the WebSocket `ws` when
/// given.
fn deployment(ws: Option<&str>) -> Chain {
    let ws = ws
        .map(|url| format!("rpc_ws = [\"{url}\"]\n"))
        .unwrap_or_default();
    let text = format!(
        "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
         rpc_http = [\"http://127.0.0.1:1\"]\n{ws}[chains.book]\n\
         address = \"0x1111111111111111111111111111111111111111\"\nstart_block = 1\n"
    );
    let chain = crate::config::parse(&text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0);
    Chain {
        path: "31337".to_owned(),
        chain,
        dep: 1,
        book_start: 1,
    }
}

/// A local WebSocket endpoint of chain 31,337 that answers its `eth_chainId` and subscriptions and sends no head.
async fn websocket() -> String {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(text))) = socket.next().await {
            let request: serde_json::Value = serde_json::from_str(&text).unwrap();
            let result = match request["method"].as_str().unwrap() {
                "eth_chainId" => "0x7a69",
                _ => "0xa1",
            };
            let answer =
                serde_json::json!({ "jsonrpc": "2.0", "id": request["id"], "result": result });
            if socket
                .send(Message::text(answer.to_string()))
                .await
                .is_err()
            {
                return;
            }
        }
    });
    url
}

/// Provider 0's value of the gauge `name` for chain 31,337, as `handle` renders it.
fn gauge(handle: &metrics_exporter_prometheus::PrometheusHandle, name: &str) -> Option<f64> {
    let series = format!("{name}{{chain=\"31337\",provider=\"0\"}} ");
    (handle.render().lines()).find_map(|line| line.strip_prefix(&series)?.parse::<f64>().ok())
}

/// Spec: SYNC 7.8 (the successor's step 5: the preparation abandoned, it closes the providers and connections it
/// opened), 9 ("Series at 0 from the start": a follower that abandons its preparation stays one with its gauges at 0,
/// `olobook_ws_connected` and `olobook_rpc_quarantined` among them, none of its looks setting them again: no provider
/// it no longer uses reads as quarantined or connected beside the writer's)
#[tokio::test]
async fn an_abandoned_preparation_leaves_none_of_its_providers_quarantined_or_connected() {
    drop(rustls::crypto::ring::default_provider().install_default());
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let successor = successor();
    let chain = deployment(Some(&websocket().await));
    let (stop, filled) = (CancellationToken::new(), Filled::default());
    drop(
        successor
            .context
            .prepare_chain(&chain, &filled, &stop)
            .unwrap(),
    );
    *locked(&successor.claimed) = Claimed {
        preparing: Some(Preparing {
            epoch: 3,
            since: Instant::now(),
            filled,
            stop: stop.drop_guard(),
        }),
        closed: false,
    };
    let until = |name: &'static str, value: f64| {
        let handle = handle.clone();
        tokio::time::timeout(Duration::from_secs(10), async move {
            while gauge(&handle, name) != Some(value) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
    };
    assert!(
        until("olobook_ws_connected", 1.0).await.is_ok(),
        "connected"
    );
    // as a look of the preparation finds its provider quarantined
    crate::metrics::rpc_quarantined("31337", 0, true);
    successor.abandon("another writer");
    assert_eq!(
        gauge(&handle, "olobook_rpc_quarantined"),
        Some(0.0),
        "0 as it abandons"
    );
    assert!(
        until("olobook_ws_connected", 0.0).await.is_ok(),
        "its connection closed"
    );
    assert_eq!(
        gauge(&handle, "olobook_rpc_quarantined"),
        Some(0.0),
        "set by none of the looks of its stopping tasks"
    );
}

/// Spec: SYNC 7.8 (the successor's step 5), 9 (a follower that abandons its preparation reports none of its providers
/// quarantined): a deployment whose providers open once the preparation was given up has them retired as they open,
/// their `olobook_rpc_quarantined` at 0
#[tokio::test]
async fn providers_that_open_after_the_preparation_was_given_up_are_retired() {
    drop(rustls::crypto::ring::default_provider().install_default());
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let successor = successor();
    let (stop, filled) = (CancellationToken::new(), Filled::default());
    stop.cancel();
    drop(
        successor
            .context
            .prepare_chain(&deployment(None), &filled, &stop)
            .unwrap(),
    );
    assert_eq!(gauge(&handle, "olobook_rpc_quarantined"), Some(0.0));
}
