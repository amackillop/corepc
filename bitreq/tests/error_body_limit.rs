//! A non-2xx response body is held to `max_error_body_size`.

#![cfg(feature = "std")]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;

use bitreq::{Error, Request};

const BODY_LEN: usize = 128 * 1024;
const MAX_BODY: usize = 16 * 1024 * 1024;
const MAX_ERROR_BODY: usize = 64 * 1024;
const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";

fn response(status: &str, body_len: usize) -> Vec<u8> {
    let mut response =
        format!("HTTP/1.1 {status}\r\nContent-Length: {body_len}\r\n\r\n").into_bytes();
    response.resize(response.len() + body_len, b'a');
    response
}

fn chunked_response(status: &str, body_len: usize) -> Vec<u8> {
    let mut response =
        format!("HTTP/1.1 {status}\r\nTransfer-Encoding: chunked\r\n\r\n{body_len:x}\r\n")
            .into_bytes();
    response.resize(response.len() + body_len, b'a');
    response.extend_from_slice(b"\r\n0\r\n\r\n");
    response
}

/// A response which declares a body and never sends it.
fn head_only(status: &str) -> Vec<u8> {
    format!("HTTP/1.1 {status}\r\nContent-Length: {BODY_LEN}\r\n\r\n").into_bytes()
}

/// Answers the first request with `first` and later ones with an empty 200, never closing a
/// connection. Returns the URL and the connection, numbered from 1, that carried each request.
fn serve(first: Vec<u8>) -> (String, mpsc::Receiver<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let (seen_tx, seen_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut first = Some(first);
        for (connection, sock) in (1..).zip(listener.incoming()) {
            let response = first.take().unwrap_or_else(|| OK.to_vec());
            let seen = seen_tx.clone();
            thread::spawn(move || answer(sock.unwrap(), connection, response, seen));
        }
    });
    (url, seen_rx)
}

fn answer(mut sock: TcpStream, connection: usize, first: Vec<u8>, seen: mpsc::Sender<usize>) {
    let mut response = first;
    let mut buf = [0u8; 1024];
    let mut request = Vec::new();
    while let Ok(n) = sock.read(&mut buf) {
        if n == 0 {
            return;
        }
        request.extend_from_slice(&buf[..n]);
        if request.ends_with(b"\r\n\r\n") {
            request.clear();
            let _ = seen.send(connection);
            // The client hangs up part-way through a response it rejects.
            let _ = sock.write_all(&response);
            response = OK.to_vec();
        }
    }
}

fn capped(request: Request) -> Request {
    request.with_max_body_size(MAX_BODY).with_max_error_body_size(MAX_ERROR_BODY).with_timeout(10)
}

fn assert_error_overflow<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(
        matches!(result, Err(Error::ErrorBodyOverflow { status: 500, limit: MAX_ERROR_BODY })),
        "{result:?}"
    );
}

fn oversized_error_responses() -> [Vec<u8>; 3] {
    let status = "500 Internal Server Error";
    [response(status, BODY_LEN), head_only(status), chunked_response(status, BODY_LEN)]
}

#[test]
fn sync_oversized_error_body_is_rejected() {
    for first in oversized_error_responses() {
        let (url, _seen) = serve(first);
        assert_error_overflow(capped(bitreq::get(url)).send());
    }
}

#[test]
fn sync_lazy_oversized_error_body_is_rejected() {
    let (url, _seen) = serve(head_only("500 Internal Server Error"));
    let mut response = capped(bitreq::get(url)).send_lazy().unwrap();
    assert_error_overflow(response.next().unwrap());
}

#[test]
fn sync_large_success_body_is_not_held_to_the_error_cap() {
    let (url, _seen) = serve(response("200 OK", BODY_LEN));
    let response = capped(bitreq::get(url)).send().unwrap();
    assert_eq!(response.as_bytes().len(), BODY_LEN);
}

#[test]
fn sync_error_body_at_the_cap_is_accepted() {
    let (url, _seen) = serve(response("500 Internal Server Error", MAX_ERROR_BODY));
    let response = capped(bitreq::get(url)).send().unwrap();
    assert_eq!(response.status_code, 500);
    assert_eq!(response.as_bytes().len(), MAX_ERROR_BODY);
}

#[test]
fn sync_body_limit_is_reported_when_it_is_the_smaller_one() {
    for status in ["200 OK", "500 Internal Server Error"] {
        let (url, _seen) = serve(response(status, BODY_LEN));
        let result = capped(bitreq::get(url)).with_max_body_size(1024).send();
        assert!(matches!(result, Err(Error::BodyOverflow)), "{result:?}");
    }
}

#[test]
fn sync_head_error_response_has_no_body_to_cap() {
    let (url, _seen) = serve(head_only("500 Internal Server Error"));
    assert_eq!(capped(bitreq::head(url)).send().unwrap().status_code, 500);
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_oversized_error_body_retires_the_connection() {
    for first in oversized_error_responses() {
        let (url, seen) = serve(first);
        let client = bitreq::Client::new(10);
        assert_error_overflow(client.send_async(capped(bitreq::get(&url))).await);
        let next = client.send_async(capped(bitreq::get(&url))).await.unwrap();
        assert_eq!(next.status_code, 200);
        assert_eq!([seen.recv().unwrap(), seen.recv().unwrap()], [1, 2]);
    }
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_large_success_body_is_not_held_to_the_error_cap() {
    let (url, _seen) = serve(response("200 OK", BODY_LEN));
    let response = capped(bitreq::get(url)).send_async().await.unwrap();
    assert_eq!(response.as_bytes().len(), BODY_LEN);
}

#[cfg(feature = "async")]
#[tokio::test]
async fn async_success_body_over_the_body_limit_is_a_body_overflow() {
    let (url, _seen) = serve(response("200 OK", BODY_LEN));
    let result = capped(bitreq::get(url)).with_max_body_size(1024).send_async().await;
    assert!(matches!(result, Err(Error::BodyOverflow)), "{result:?}");
}
