//! The follower (SYNC.md 7.5) of a writer's API serving scenario A's deployment, on a database of its own: the status
//! it loads a deployment with is the one the writer last wrote, a following once stopped is no longer up, and a stream
//! that keeps failing at one block loads the snapshot again.

use axum::extract::ws::WebSocketUpgrade;
use axum::response::IntoResponse;
use olobook_indexer::api::state::{Registry, Role};
use olobook_indexer::follow::{self, FollowError, Follower, Following};
use olobook_indexer::store::cursor::CursorStatus;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::api::{acceptance_chain, server, tls};
use crate::support::pg::TestDb;

/// A follower of instance `f` on `db` whose writer's row names `base`, following the acceptance deployment.
struct Followed {
    following: Arc<Following>,
    registry: Arc<Registry>,
    stop: CancellationToken,
    rows: JoinHandle<()>,
    running: JoinHandle<Result<(), FollowError>>,
}

impl Followed {
    async fn start(db: &TestDb, base: &str) -> Followed {
        sqlx::query(
            "INSERT INTO instance_writer (instance, endpoint, since, epoch, heartbeat_at) \
             VALUES ('f', $1, now(), 1, now())",
        )
        .bind(base)
        .execute(&db.pool)
        .await
        .unwrap();
        let text =
            "[service]\ninstance = \"f\"\n[database]\nurl = \"postgres://localhost/unused\"\n";
        let mut config = olobook_indexer::config::parse(
            text,
            &std::collections::BTreeMap::<String, String>::new(),
        )
        .unwrap();
        config.chains = vec![acceptance_chain()];
        let (following, registry) = (
            Arc::new(Following::default()),
            Arc::new(Registry::default()),
        );
        let stop = CancellationToken::new();
        let rows = tokio::spawn(follow::read_rows(
            db.pool.clone(),
            "f".to_owned(),
            Arc::clone(&following),
            stop.clone(),
        ));
        let follower = Follower {
            pool: db.pool.clone(),
            config: Arc::new(config),
            shared: olobook_indexer::writer::Shared {
                registry: Arc::clone(&registry),
                liveness: Arc::default(),
                clock: Arc::new(olobook_indexer::clock::SystemClock),
                role: Arc::new(RwLock::new(Role::Follower)),
                controls: Arc::default(),
                streams: Arc::default(),
            },
            client: follow::client().unwrap(),
            following: Arc::clone(&following),
        };
        let running = tokio::spawn(follow::run(follower, stop.clone()));
        Followed {
            following,
            registry,
            stop,
            rows,
            running,
        }
    }

    /// Waits until its stream of the deployment is up, at most 10 s.
    async fn until_up(&self) {
        for _ in 0..1_000 {
            if self.following.up("31337") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the stream never came up");
    }

    async fn end(self) {
        self.stop.cancel();
        self.rows.await.unwrap();
        assert_eq!(self.running.await.unwrap(), Ok(()));
    }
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
    let followed = Followed::start(&db, &base).await;
    followed.until_up().await;
    let stopped =
        tokio::time::timeout(Duration::from_secs(2), followed.following.stop("31337")).await;
    assert!(stopped.is_ok(), "the stop waited");
    assert!(
        !followed.following.up("31337"),
        "a stopped following's stream is up"
    );
    followed.end().await;
    served.cancel();
}

/// Spec: SYNC 7.5 step 2 (a deployment is followed with the status the writer last wrote, `chain_cursor.status`, read
/// once its snapshot is in: a paused deployment is followed paused, never `live` by default), 6.4 step 3 and API 4.3
/// (the published view's status is what the follower's own heartbeats carry)
#[tokio::test]
async fn a_paused_deployment_is_followed_paused() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, served) = server(&db, None).await;
    // the writer paused the deployment (SYNC 6.4 step 2) and its view says so (step 3)
    sqlx::query("UPDATE chain_cursor SET status = 2, paused_reason = 'decode_error'")
        .execute(&db.pool)
        .await
        .unwrap();
    let writers = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    writers.update_view(|view| view.status = CursorStatus::Paused);
    let followed = Followed::start(&db, &base).await;
    followed.until_up().await;
    let view = followed.registry.get("31337").unwrap().publisher.view();
    assert_eq!(
        (view.block, view.status),
        (writers.view().block, CursorStatus::Paused)
    );
    followed.end().await;
    served.cancel();
}

/// The writer's API at `base`, but for its streams: each is opened, then dropped with no close. Its URL, and what was
/// asked of it, a `snapshot` or a `stream`, in order.
async fn dropping(base: String) -> (String, Arc<Mutex<Vec<&'static str>>>) {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let shared = Arc::clone(&asked);
    let app = axum::Router::new()
        .route(
            "/v1/{chain}/stream",
            axum::routing::get({
                let asked = Arc::clone(&shared);
                move |upgrade: WebSocketUpgrade| async move {
                    asked.lock().unwrap().push("stream");
                    upgrade.on_upgrade(|socket| async move { drop(socket) })
                }
            }),
        )
        .fallback(move |uri: axum::http::Uri| async move {
            if uri.path().ends_with("/snapshot") {
                shared.lock().unwrap().push("snapshot");
            }
            let answer = reqwest::get(format!("{base}{uri}")).await.unwrap();
            let name = "x-olobook-generation";
            let generation = answer.headers().get(name).cloned();
            let headers = generation.map(|value| [(name, value)]);
            (headers, answer.bytes().await.unwrap()).into_response()
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, asked)
}

/// Spec: SYNC 7.5 step 4 (a stream that drops resumes from its last applied block; a second one that fails so with the
/// same last applied block reloads from the writer's snapshot)
#[tokio::test]
async fn a_stream_that_fails_twice_at_one_block_loads_the_snapshot_again() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _api, served) = server(&db, None).await;
    let (url, asked) = dropping(base).await;
    let followed = Followed::start(&db, &url).await;
    for _ in 0..1_500 {
        if asked.lock().unwrap().len() >= 6 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let first: Vec<&str> = asked.lock().unwrap().iter().copied().take(6).collect();
    let round = ["snapshot", "stream", "stream"];
    assert_eq!(first, [round, round].concat());
    followed.end().await;
    served.cancel();
}
