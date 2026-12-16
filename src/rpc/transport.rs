//! One JSON-RPC endpoint over HTTP (SYNC.md 2.5, 3.1): a request body out, the response body back, with the HTTP
//! status and text kept for the error classes of SYNC.md 2.5. The provider's URL may hold a key: it is never logged,
//! and errors name the provider by its index only (CONFIG.md 1).

use std::future::Future;
use std::time::Duration;

/// Every request has a client-side timeout of 30 s (SYNC.md 2.5).
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Why a request got no JSON-RPC answer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    /// An HTTP status other than 2xx, with the response's text.
    #[error("HTTP {status}: {body}")]
    Status {
        /// The status code.
        status: u16,
        /// The response's text, as the provider sent it.
        body: String,
    },
    /// No answer within [`REQUEST_TIMEOUT`].
    #[error("timeout")]
    Timeout,
    /// The connection failed: its error's text, with the causes' (never the URL).
    #[error("network: {0}")]
    Network(String),
}

/// Sends JSON-RPC request bodies to one provider. The production transport is [`HttpTransport`]; tests answer from
/// a script (CONTRIBUTING.md R21: a trait with one implementation exists only as a test seam).
pub trait RpcTransport: Send + Sync + 'static {
    /// Posts `body` (a request or a batch) and returns the response body.
    fn post(&self, body: Vec<u8>) -> impl Future<Output = Result<Vec<u8>, TransportError>> + Send;
}

/// A provider reached over HTTP(S).
#[derive(Clone, Debug)]
pub struct HttpTransport {
    client: reqwest::Client,
    url: reqwest::Url,
}

impl HttpTransport {
    /// A transport to `url`, a secret (CONFIG.md 1): kept here, never in an error or a log.
    pub fn new(client: reqwest::Client, url: reqwest::Url) -> Self {
        Self { client, url }
    }
}

impl RpcTransport for HttpTransport {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let response = self
            .client
            .post(self.url.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .timeout(REQUEST_TIMEOUT)
            .body(body)
            .send()
            .await
            .map_err(network)?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(network)?;
        if status.is_success() {
            Ok(bytes.to_vec())
        } else {
            Err(TransportError::Status {
                status: status.as_u16(),
                body: String::from_utf8_lossy(&bytes).into_owned(),
            })
        }
    }
}

/// A reqwest error without its URL (which may hold a key), with the text of its causes (SYNC.md 2.5 classifies on
/// them).
fn network(error: reqwest::Error) -> TransportError {
    if error.is_timeout() {
        return TransportError::Timeout;
    }
    let error = error.without_url();
    let mut text = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    TransportError::Network(text)
}
