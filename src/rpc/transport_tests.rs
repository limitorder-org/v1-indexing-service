//! Tests of a response read up to a size (SYNC.md 2.5, 5.3) against a server of raw connections: what is taken, and how
//! little of a longer body the server gets to send.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::*;

const MOST: usize = 16 * 1024;
const LONG: usize = 64 * 1024 * 1024;

/// The transport to a server that answers one request with `status` and a body of `length` bytes, and how many of them
/// it could send before the connection closed.
async fn answering(status: &'static str, length: usize) -> (HttpTransport, JoinHandle<usize>) {
    drop(rustls::crypto::ring::default_provider().install_default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0_u8; 4_096];
        assert!(stream.read(&mut request).await.unwrap() > 0);
        let head = format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\n\r\n");
        stream.write_all(head.as_bytes()).await.unwrap();
        let (part, mut sent) = ([b'a'; 8_192], 0);
        while sent < length {
            match stream.write(&part[..part.len().min(length - sent)]).await {
                Ok(written) => sent += written,
                Err(_) => break,
            }
        }
        sent
    });
    let transport = HttpTransport::new(reqwest::Client::new(), url.parse().unwrap());
    (transport, server)
}

/// Spec: SYNC 5.3 (a metadata call's response is read up to 16 KiB: one of as many bytes is taken whole; of a longer
/// one no more is read, so that the provider cannot send the rest)
#[tokio::test]
async fn a_response_is_read_up_to_its_limit() {
    let (transport, server) = answering("200 OK", MOST).await;
    let whole = transport.post_up_to(Vec::new(), MOST).await.unwrap();
    assert_eq!(whole, Some(vec![b'a'; MOST]));
    assert_eq!(server.await.unwrap(), MOST);

    let (transport, _server) = answering("200 OK", MOST + 1).await;
    assert_eq!(transport.post_up_to(Vec::new(), MOST).await, Ok(None));

    let (transport, server) = answering("200 OK", LONG).await;
    assert_eq!(transport.post_up_to(Vec::new(), MOST).await, Ok(None));
    drop(transport);
    // what the two sockets' buffers hold, far below the body
    let sent = server.await.unwrap();
    assert!(sent < LONG / 4, "{sent} bytes sent");
}

/// Spec: SYNC 5.3 (an HTTP status other than 2xx is a failed request whatever the length of its response), 2.5 (classed
/// by its status)
#[tokio::test]
async fn a_failed_request_is_one_whatever_its_length() {
    for length in [1, MOST, LONG] {
        let (transport, server) = answering("503 Service Unavailable", length).await;
        let failed = transport.post_up_to(Vec::new(), MOST).await.unwrap_err();
        let expected = TransportError::Status {
            status: 503,
            body: "a".repeat(length.min(MOST)),
        };
        assert_eq!(failed, expected);
        drop(transport);
        let sent = server.await.unwrap();
        assert!(sent <= length.min(LONG / 4), "{sent} bytes sent");
    }
}
