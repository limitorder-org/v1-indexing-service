//! A TCP proxy between one process and PostgreSQL that cuts a batch's `COMMIT` off in flight (ACCEPTANCE.md 5, D2 and
//! D3). It reads the client's frontend messages (the PostgreSQL protocol: a startup message, then a type byte, a
//! length and a body each), remembers each prepared statement's text, and once armed acts at the `COMMIT` of a
//! transaction that executed the cursor's compare-and-set (SCHEMA.md 6 step 1): it forwards the `COMMIT` and drops its
//! answer (`Land`: the commit lands, its outcome unknown to the client), or never forwards it (`Drop`: the
//! transaction aborts with its connection). Then it partitions: every connection through it closes, and new ones are
//! refused until it heals. The client must not ask for TLS (`sslmode=disable`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// What the armed proxy does at the batch's `COMMIT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    /// Forward it, drop its answer, partition.
    Land,
    /// Partition without forwarding it.
    Drop,
}

struct Shared {
    upstream: String,
    armed: Mutex<Option<Cut>>,
    cut: AtomicBool,
    partition: watch::Sender<bool>,
}

/// The proxy, on a loopback port.
pub(crate) struct Proxy {
    pub(crate) port: u16,
    shared: Arc<Shared>,
}

impl Proxy {
    /// A proxy to `upstream` (`host:port`).
    pub(crate) async fn start(upstream: String) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::new(Shared {
            upstream,
            armed: Mutex::new(None),
            cut: AtomicBool::new(false),
            partition: watch::channel(false).0,
        });
        let accepting = Arc::clone(&shared);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if *accepting.partition.borrow() {
                    drop(client);
                    continue;
                }
                tokio::spawn(connection(client, Arc::clone(&accepting)));
            }
        });
        Proxy { port, shared }
    }

    /// The URL of `database` through the proxy: `OLOBOOK_TEST_PG_URL`'s, its user and password kept, at the proxy's
    /// address.
    pub(crate) fn url(&self, database: &str) -> String {
        let mut url = reqwest::Url::parse(&admin()).unwrap();
        url.set_host(Some("127.0.0.1")).unwrap();
        url.set_port(Some(self.port)).unwrap();
        url.set_path(database);
        url.set_query(Some("sslmode=disable"));
        url.to_string()
    }

    /// Arms the cut at the next batch's `COMMIT`.
    pub(crate) fn arm(&self, cut: Cut) {
        *self.shared.armed.lock().unwrap() = Some(cut);
    }

    /// Whether it cut a commit.
    pub(crate) fn cut(&self) -> bool {
        self.shared.cut.load(Ordering::SeqCst)
    }

    /// Ends the partition.
    pub(crate) fn heal(&self) {
        self.shared.partition.send_replace(false);
    }
}

fn admin() -> String {
    std::env::var("OLOBOOK_TEST_PG_URL")
        .unwrap_or_else(|_| "postgres://localhost/postgres".to_owned())
}

/// The upstream address of `OLOBOOK_TEST_PG_URL` (default `localhost:5432`).
pub(crate) fn upstream() -> String {
    let url = reqwest::Url::parse(&admin()).unwrap();
    format!(
        "{}:{}",
        url.host_str().unwrap_or("localhost"),
        url.port().unwrap_or(5432)
    )
}

async fn connection(client: TcpStream, shared: Arc<Shared>) {
    let Ok(server) = TcpStream::connect(&shared.upstream).await else {
        return;
    };
    let (from_client, to_client) = client.into_split();
    let (from_server, to_server) = server.into_split();
    let muted = Arc::new(AtomicBool::new(false));
    let mut partition = shared.partition.subscribe();
    tokio::select! {
        _ = down(from_server, to_client, Arc::clone(&muted)) => {}
        _ = up(from_client, to_server, (&shared, &muted)) => {}
        _ = partition.wait_for(|p| *p) => {}
    }
}

/// Server to client, byte for byte, unless muted.
async fn down(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    muted: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let n = from.read(&mut buffer).await?;
        if n == 0 {
            return Ok(());
        }
        if !muted.load(Ordering::SeqCst) {
            to.write_all(&buffer[..n]).await?;
        }
    }
}

/// The C string at the start of `bytes`, and what follows it.
fn c_string(bytes: &[u8]) -> (String, &[u8]) {
    let end = bytes.iter().position(|b| *b == 0).unwrap_or(bytes.len());
    (
        String::from_utf8_lossy(&bytes[..end]).into_owned(),
        bytes.get(end + 1..).unwrap_or_default(),
    )
}

/// The cursor's compare-and-set (src/store/cursor.rs `compare_and_set`).
fn is_compare_and_set(sql: &str) -> bool {
    sql.contains("UPDATE chain_cursor")
        && sql.contains("WHERE dep = $1 AND epoch = $2 AND block_number = $3")
}

/// Client to server, message by message, watching for the batch's `COMMIT`.
async fn up(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    (shared, muted): (&Shared, &AtomicBool),
) -> std::io::Result<()> {
    let length = from.read_i32().await?;
    let mut startup = vec![0_u8; usize::try_from(length - 4).unwrap()];
    from.read_exact(&mut startup).await?;
    to.write_i32(length).await?;
    to.write_all(&startup).await?;
    let mut statements: BTreeMap<String, String> = BTreeMap::new();
    let mut compared = false;
    loop {
        let kind = from.read_u8().await?;
        let length = from.read_i32().await?;
        let mut body = vec![0_u8; usize::try_from(length - 4).unwrap()];
        from.read_exact(&mut body).await?;
        match kind {
            b'P' => {
                let (name, rest) = c_string(&body);
                statements.insert(name, c_string(rest).0);
            }
            b'B' => {
                let (_portal, rest) = c_string(&body);
                let statement = c_string(rest).0;
                compared |= statements
                    .get(&statement)
                    .is_some_and(|sql| is_compare_and_set(sql));
            }
            b'Q' => {
                let sql = c_string(&body).0;
                if sql.trim().eq_ignore_ascii_case("BEGIN") {
                    compared = false;
                }
                let armed = *shared.armed.lock().unwrap();
                if let (true, true, Some(cut)) =
                    (compared, sql.trim().eq_ignore_ascii_case("COMMIT"), armed)
                {
                    if cut == Cut::Land {
                        muted.store(true, Ordering::SeqCst);
                        to.write_u8(kind).await?;
                        to.write_i32(length).await?;
                        to.write_all(&body).await?;
                        to.flush().await?;
                        // the server commits; its answer never reaches the client
                        tokio::time::sleep(Duration::from_millis(300)).await;
                    }
                    shared.cut.store(true, Ordering::SeqCst);
                    *shared.armed.lock().unwrap() = None;
                    shared.partition.send_replace(true);
                    return Ok(());
                }
            }
            _ => {}
        }
        to.write_u8(kind).await?;
        to.write_i32(length).await?;
        to.write_all(&body).await?;
    }
}
