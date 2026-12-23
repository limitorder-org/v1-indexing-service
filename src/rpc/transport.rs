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

    /// [`Self::post`], reading at most `most` bytes of the response body: none for a longer one. An HTTP status other
    /// than 2xx is an error whatever the body's length, its text the bytes read.
    fn post_up_to(
        &self,
        body: Vec<u8>,
        most: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, TransportError>> + Send {
        async move {
            let answer = self.post(body).await?;
            Ok((answer.len() <= most).then_some(answer))
        }
    }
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

    /// The response to `body`, its own body not read yet.
    async fn sent(&self, body: Vec<u8>) -> Result<reqwest::Response, TransportError> {
        self.client
            .post(self.url.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .timeout(REQUEST_TIMEOUT)
            .body(body)
            .send()
            .await
            .map_err(network)
    }
}

/// An HTTP status other than 2xx as its error, with the `bytes` read of the response's body.
fn succeeded(status: reqwest::StatusCode, bytes: &[u8]) -> Result<(), TransportError> {
    if status.is_success() {
        return Ok(());
    }
    Err(TransportError::Status {
        status: status.as_u16(),
        body: String::from_utf8_lossy(bytes).into_owned(),
    })
}

impl RpcTransport for HttpTransport {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let response = self.sent(body).await?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(network)?;
        succeeded(status, &bytes)?;
        Ok(bytes.to_vec())
    }

    async fn post_up_to(
        &self,
        body: Vec<u8>,
        most: usize,
    ) -> Result<Option<Vec<u8>>, TransportError> {
        let mut response = self.sent(body).await?;
        let status = response.status();
        let (mut bytes, mut longer) = (Vec::new(), false);
        while !longer && let Some(chunk) = response.chunk().await.map_err(network)? {
            // no more than `most` bytes are kept
            let left = most.saturating_sub(bytes.len());
            longer = chunk.len() > left;
            bytes.extend(chunk.into_iter().take(left));
        }
        // a longer body is not read further: its connection ends with the response
        succeeded(status, &bytes)?;
        Ok((!longer).then_some(bytes))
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

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
