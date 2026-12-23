//! A pooled connection is reused only within 5 seconds of its last response.

#![cfg(feature = "async")]

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const RESPONSE: &str = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
const LONG_KEEP_ALIVE_RESPONSE: &str =
    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nKeep-Alive: timeout=60\r\n\r\n";

/// Answers every request on `sock`, never closing it first, and reports each as `connection`.
async fn serve(
    mut sock: TcpStream,
    connection: usize,
    response: &'static str,
    seen: mpsc::UnboundedSender<usize>,
) {
    let mut buf = [0u8; 1024];
    let mut acc = Vec::new();
    while let Ok(n) = sock.read(&mut buf).await {
        if n == 0 {
            return;
        }
        acc.extend_from_slice(&buf[..n]);
        if acc.ends_with(b"\r\n\r\n") {
            acc.clear();
            seen.send(connection).unwrap();
            sock.write_all(response.as_bytes()).await.unwrap();
        }
    }
}

/// Sends a request, then one more after each of `gaps`, and returns the connection, numbered from
/// 1, that carried each.
async fn connections_used(response: &'static str, gaps: &[Duration]) -> Vec<usize> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        for connection in 1..=usize::MAX {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(serve(sock, connection, response, seen_tx.clone()));
        }
    });

    let client = bitreq::Client::new(10);
    let mut used = Vec::new();
    for gap in std::iter::once(&Duration::ZERO).chain(gaps) {
        tokio::time::sleep(*gap).await;
        assert_eq!(client.send_async(bitreq::get(&url)).await.unwrap().status_code, 200);
        used.push(seen_rx.recv().await.unwrap());
    }
    server.abort();
    used
}

#[tokio::test]
async fn connection_is_reused_within_the_idle_limit() {
    assert_eq!(connections_used(RESPONSE, &[Duration::from_secs(3)]).await, [1, 1]);
}

#[tokio::test]
async fn connection_is_not_reused_after_the_idle_limit() {
    let gaps = [Duration::from_millis(5500)];
    // A server that offers to keep the connection for longer does not extend the limit.
    let (plain, long_keep_alive) = tokio::join!(
        connections_used(RESPONSE, &gaps),
        connections_used(LONG_KEEP_ALIVE_RESPONSE, &gaps),
    );
    assert_eq!(plain, [1, 2]);
    assert_eq!(long_keep_alive, [1, 2]);
}

#[tokio::test]
async fn idle_limit_counts_from_the_last_response() {
    // The third request goes out 6 seconds after the connection opened, but 3 after a response.
    let gaps = [Duration::from_secs(3), Duration::from_secs(3)];
    assert_eq!(connections_used(RESPONSE, &gaps).await, [1, 1, 1]);
}
