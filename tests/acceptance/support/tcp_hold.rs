//! A TCP proxy in front of a process's API, on a loopback port, for scenario H3 (ACCEPTANCE.md 7): it forwards bytes
//! both ways, and once told to it holds what the process sends (kept, in order, never dropped) until it lets it through,
//! or cuts every connection and refuses new ones, or cuts every connection and accepts new ones that it never answers:
//! an address that stopped answering (scenario H9).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// What the proxy does with what the process sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Pass,
    Hold,
    Cut,
    Silent,
}

/// The proxy; it stops accepting when dropped.
pub(crate) struct TcpHold {
    /// Its base URL, `http://127.0.0.1:<port>`.
    pub(crate) url: String,
    mode: Arc<watch::Sender<Mode>>,
    upstream: Arc<Mutex<String>>,
    stalled: Arc<Mutex<Vec<TcpStream>>>,
    answered: Arc<AtomicUsize>,
    accept: tokio::task::JoinHandle<()>,
}

impl TcpHold {
    /// A proxy on a port of its own, bound before the process picks its ports, of the process whose address
    /// [`TcpHold::forward_to`] sets once it listens.
    pub(crate) async fn start() -> TcpHold {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mode = Arc::new(watch::channel(Mode::Pass).0);
        let upstream = Arc::new(Mutex::new(String::new()));
        let stalled = Arc::new(Mutex::new(Vec::new()));
        let answered = Arc::new(AtomicUsize::new(0));
        let (accepting, to, stalling, answering) = (
            Arc::clone(&mode),
            Arc::clone(&upstream),
            Arc::clone(&stalled),
            Arc::clone(&answered),
        );
        let accept = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let now = *accepting.borrow();
                if now == Mode::Cut {
                    drop(client);
                    continue;
                }
                if now == Mode::Silent {
                    // kept open, never read nor written, until the proxy is dropped
                    stalling.lock().unwrap().push(client);
                    continue;
                }
                let upstream = to.lock().unwrap().clone();
                let mode = accepting.subscribe();
                tokio::spawn(connection(client, upstream, mode, Arc::clone(&answering)));
            }
        });
        TcpHold {
            url,
            mode,
            upstream,
            stalled,
            answered,
            accept,
        }
    }

    /// Forwards to the process at `base` (`http://host:port`) from now on.
    pub(crate) fn forward_to(&self, base: &str) {
        *self.upstream.lock().unwrap() = base.trim_start_matches("http://").to_owned();
    }

    /// Holds what the process sends from now on, without closing anything.
    pub(crate) fn hold(&self) {
        self.mode.send_replace(Mode::Hold);
    }

    /// Lets everything held through, in order, and passes from then on.
    pub(crate) fn release(&self) {
        self.mode.send_replace(Mode::Pass);
    }

    /// Closes every connection, dropping what it held, and refuses new ones.
    pub(crate) fn cut(&self) {
        self.mode.send_replace(Mode::Cut);
    }

    /// Closes every connection, dropping what it held, and accepts new ones that it never answers.
    pub(crate) fn silence(&self) {
        self.mode.send_replace(Mode::Silent);
    }

    /// How many connections it accepted since [`TcpHold::silence`], none answered.
    pub(crate) fn stalled(&self) -> usize {
        self.stalled.lock().unwrap().len()
    }

    /// How many connections the process has answered through the proxy: a stream's once its handshake's answer went
    /// through.
    pub(crate) fn answered(&self) -> usize {
        self.answered.load(Ordering::SeqCst)
    }

    /// Waits until the process has answered a connection opened since [`TcpHold::answered`] gave `before`.
    pub(crate) async fn until_answered_after(&self, before: usize) {
        for _ in 0..1_200 {
            if self.answered() > before {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "{}: no connection answered after the first {before}",
            self.url
        );
    }
}

impl Drop for TcpHold {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

async fn connection(
    client: TcpStream,
    upstream: String,
    mut mode: watch::Receiver<Mode>,
    answered: Arc<AtomicUsize>,
) {
    let Ok(server) = TcpStream::connect(&upstream).await else {
        return;
    };
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let up = async move {
        let mut buffer = vec![0_u8; 16 * 1024];
        loop {
            let n = from_client.read(&mut buffer).await?;
            if n == 0 {
                return Ok::<(), std::io::Error>(());
            }
            to_server.write_all(&buffer[..n]).await?;
        }
    };
    let mut cut = mode.clone();
    let down = async move {
        let mut buffer = vec![0_u8; 16 * 1024];
        let mut first = true;
        loop {
            let n = from_server.read(&mut buffer).await?;
            if n == 0 {
                return Ok::<(), std::io::Error>(());
            }
            // held bytes wait here, in order, until the mode passes them or cuts
            let passing = mode.wait_for(|m| *m != Mode::Hold).await.map(|m| *m);
            if !matches!(passing, Ok(Mode::Pass)) {
                return Ok(());
            }
            to_client.write_all(&buffer[..n]).await?;
            if std::mem::take(&mut first) {
                answered.fetch_add(1, Ordering::SeqCst);
            }
        }
    };
    tokio::select! {
        _ = up => {}
        _ = down => {}
        _ = cut.wait_for(|m| matches!(m, Mode::Cut | Mode::Silent)) => {}
    }
}
