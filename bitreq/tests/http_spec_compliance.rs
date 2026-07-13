//! HTTP/1.1 connection persistence tests for RFC 9112 Sections 9.3 and 9.6.

#![cfg(feature = "async")]

use bitreq::{Error, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener as AsyncTcpListener, TcpStream as AsyncTcpStream};

const EMPTY_RESPONSE: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";

fn header_end(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n").map(|i| i + 4)
}

fn content_length(head: &[u8]) -> usize {
    String::from_utf8_lossy(head)
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0)
}

fn request_text(request: &[u8]) -> &str { std::str::from_utf8(request).unwrap() }

async fn read_async_request(stream: &mut AsyncTcpStream) -> Vec<u8> {
    let mut request = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        let read = match stream.read(&mut buf).await {
            Ok(read) => read,
            Err(_) => return request,
        };
        if read == 0 {
            return request;
        }
        request.extend_from_slice(&buf[..read]);
        if let Some(end) = header_end(&request) {
            if request.len() >= end + content_length(&request[..end]) {
                return request;
            }
        }
    }
}

async fn two_request_reuse(
    first_response: &[u8],
) -> (Result<Response, Error>, Result<Response, Error>, bool) {
    let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let first_response = first_response.to_vec();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        assert!(!read_async_request(&mut first).await.is_empty());
        first.write_all(&first_response).await.unwrap();

        let same_connection;
        let mut second;
        tokio::select! {
            request = read_async_request(&mut first) => {
                if request.is_empty() {
                    second = listener.accept().await.unwrap().0;
                    assert!(!read_async_request(&mut second).await.is_empty());
                    same_connection = false;
                } else {
                    second = first;
                    same_connection = true;
                }
            }
            accepted = listener.accept() => {
                second = accepted.unwrap().0;
                assert!(!read_async_request(&mut second).await.is_empty());
                same_connection = false;
            }
        }
        second.write_all(EMPTY_RESPONSE).await.unwrap();
        same_connection
    });

    let client = bitreq::Client::new(2);
    let url = format!("http://{addr}/");
    let first = client.send_async(bitreq::get(&url)).await;
    let second = client.send_async(bitreq::get(&url)).await;
    let same_connection = server.await.unwrap();
    (first, second, same_connection)
}

#[tokio::test]
async fn section_9_3_http_1_1_is_persistent_by_default() {
    // RFC 9112 Section 9.3: HTTP/1.1 connections persist unless Connection: close is present.
    let (first, second, same_connection) = two_request_reuse(EMPTY_RESPONSE).await;
    first.unwrap();
    second.unwrap();
    assert!(same_connection, "HTTP/1.1 reuse must not require explicit keep-alive");
}

#[tokio::test]
async fn section_9_3_explicit_http_1_1_keep_alive_is_persistent() {
    // RFC 9112 Section 9.3: an HTTP/1.1 connection without close can carry another request.
    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
    let (first, second, same_connection) = two_request_reuse(response).await;
    first.unwrap();
    second.unwrap();
    assert!(same_connection);
}

#[tokio::test]
async fn section_9_3_http_1_0_without_keep_alive_is_not_persistent() {
    // RFC 9112 Section 9.3: HTTP/1.0 without keep-alive does not persist.
    let response = b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n";
    let (first, second, same_connection) = two_request_reuse(response).await;
    first.unwrap();
    second.unwrap();
    assert!(!same_connection);
}

#[tokio::test]
async fn section_9_3_http_1_0_keep_alive_option_is_tokenized() {
    // RFC 9112 Section 9.3: HTTP/1.0 can persist when the case-insensitive keep-alive connection
    // option is present among other options.
    let response = b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\
                     Connection: custom, Keep-Alive\r\n\r\n";
    let (first, second, same_connection) = two_request_reuse(response).await;
    first.unwrap();
    second.unwrap();
    assert!(same_connection);
}

#[tokio::test]
async fn section_9_3_response_close_option_prevents_reuse() {
    // RFC 9112 Sections 9.3 and 9.6: a received close option makes the connection non-persistent.
    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\
                     Connection: custom, Close\r\n\r\n";
    let (first, second, same_connection) = two_request_reuse(response).await;
    first.unwrap();
    second.unwrap();
    assert!(!same_connection);
}

#[tokio::test]
async fn section_9_6_sent_close_option_prevents_reuse() {
    // RFC 9112 Section 9.6: after sending close, a client MUST NOT send another request on that
    // connection and MUST close it after the final response.
    let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let request = read_async_request(&mut first).await;
        assert!(request_text(&request).lines().any(|line| {
            let Some((name, value)) = line.split_once(':') else {
                return false;
            };
            name.eq_ignore_ascii_case("connection")
                && value.split(',').any(|value| value.trim().eq_ignore_ascii_case("close"))
        }));
        first
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
            .await
            .unwrap();
        tokio::select! {
            request = read_async_request(&mut first) => {
                let reused = !request.is_empty();
                if reused {
                    first.write_all(EMPTY_RESPONSE).await.unwrap();
                }
                reused
            },
            accepted = listener.accept() => {
                let mut second = accepted.unwrap().0;
                assert!(!read_async_request(&mut second).await.is_empty());
                second.write_all(EMPTY_RESPONSE).await.unwrap();
                false
            }
        }
    });

    let client = bitreq::Client::new(2);
    let url = format!("http://{addr}/");
    client.send_async(bitreq::get(&url).with_header("cOnNeCtIoN", "custom, Close")).await.unwrap();
    client.send_async(bitreq::get(&url)).await.unwrap();
    assert!(!server.await.unwrap(), "the second request reused a closing connection");
}

#[tokio::test]
async fn section_9_3_reads_complete_body_before_reuse() {
    // RFC 9112 Section 9.3: a client intending reuse MUST read the complete response body first.
    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
    let (first, second, same_connection) = two_request_reuse(response).await;
    assert_eq!(first.unwrap().as_bytes(), b"hello");
    second.unwrap();
    assert!(same_connection);
}
