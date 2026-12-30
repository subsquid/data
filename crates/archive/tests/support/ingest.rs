//! A fake ingest data service: answers `POST /` with `{from, to}` by streaming blocks as NDJSON,
//! Hyperliquid fills blocks (with no fills) unless the test supplies its own lines. Each request follows the next scripted behaviour, then
//! `Behaviour::Normal`; a paced ingest (`FakeIngest::start_paced`) follows no script.

use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::{Arc, Mutex}
};

use axum::{
    body::{Body, Bytes},
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router
};
use futures::StreamExt;
use serde::Deserialize;

#[derive(Clone, Debug)]
pub enum Behaviour {
    /// Every available block of the range, then the end of the response
    Normal,
    /// `n` blocks, then the response stays open with nothing more
    StallAfter(usize),
    /// `n` blocks, then half of the next line, then the connection breaks
    CutMidLineAfter(usize),
    /// `n` blocks, then the connection breaks between lines
    ResetAfter(usize),
    /// The blocks before block `.0`, then a line that is not a block, wherever the request
    /// starts: a malformed block that stays malformed
    BadLineAt(u64),
    /// An HTTP error status, no body
    Status(u16)
}

#[derive(Deserialize)]
struct BlockRange {
    from: u64,
    to: Option<u64>
}

/// A head that grows in real time: block `n` becomes available at `start_ms + n * interval_ms`
/// (Unix milliseconds) and is the line `line(n, that time)`
#[derive(Clone, Copy)]
struct Paced {
    start_ms: i64,
    interval_ms: i64,
    line: fn(u64, i64) -> String
}

struct Inner {
    last_available: u64,
    block_line: fn(u64) -> String,
    paced: Option<Paced>,
    script: VecDeque<Behaviour>,
    requests: Vec<(u64, Option<u64>)>
}

#[derive(Clone)]
pub struct FakeIngest {
    inner: Arc<Mutex<Inner>>
}

impl FakeIngest {
    /// Serves blocks `0..=last_available`
    pub async fn start(last_available: u64, script: Vec<Behaviour>) -> (FakeIngest, SocketAddr) {
        FakeIngest::start_with_blocks(last_available, script, block_line).await
    }

    /// Like `start`, but block `n` is the line `block_line(n)` (one JSON block and a newline)
    pub async fn start_with_blocks(
        last_available: u64,
        script: Vec<Behaviour>,
        block_line: fn(u64) -> String
    ) -> (FakeIngest, SocketAddr) {
        let ingest = FakeIngest {
            inner: Arc::new(Mutex::new(Inner {
                last_available,
                block_line,
                paced: None,
                script: script.into(),
                requests: Vec::new()
            }))
        };
        let app = Router::new().route("/", post(handle)).with_state(ingest.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (ingest, addr)
    }

    /// Like `start`, but every response is close-delimited (HTTP/1.1 with neither
    /// `content-length` nor chunked encoding: the body ends when the connection closes), so a
    /// response cut short ends cleanly. Supports `Normal` and `CutMidLineAfter` only; the cut
    /// closes the connection cleanly after the half line.
    pub async fn start_close_delimited(last_available: u64, script: Vec<Behaviour>) -> (FakeIngest, SocketAddr) {
        let ingest = FakeIngest {
            inner: Arc::new(Mutex::new(Inner {
                last_available,
                block_line,
                paced: None,
                script: script.into(),
                requests: Vec::new()
            }))
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = ingest.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                tokio::spawn(serve_close_delimited(server.clone(), socket));
            }
        });
        (ingest, addr)
    }

    /// A source at the head of a chain that makes a block every `interval_ms`, from now on:
    /// block `n` becomes available `n * interval_ms` from now, as the line `line(n, the Unix
    /// milliseconds it became available at)`. Every response holds the blocks available, then
    /// ends.
    pub async fn start_paced(interval_ms: i64, line: fn(u64, i64) -> String) -> (FakeIngest, SocketAddr) {
        let (ingest, addr) = FakeIngest::start_with_blocks(0, vec![], block_line).await;
        ingest.inner.lock().unwrap().paced = Some(Paced {
            start_ms: unix_millis(),
            interval_ms,
            line
        });
        (ingest, addr)
    }

    /// `(from, to)` of every request so far
    pub fn requests(&self) -> Vec<(u64, Option<u64>)> {
        self.inner.lock().unwrap().requests.clone()
    }
}

pub fn block_hash(number: u64) -> String {
    format!("0x{:064x}", 0xabc000 + number)
}

pub fn block_line(number: u64) -> String {
    fills_block_line(number, 1_700_000_000_000i64 + number as i64 * 1000)
}

/// A Hyperliquid fills block with no fills, with the time `timestamp_ms`
pub fn fills_block_line(number: u64, timestamp_ms: i64) -> String {
    let parent = if number == 0 {
        format!("0x{:064x}", 0)
    } else {
        block_hash(number - 1)
    };
    format!(
        "{{\"header\":{{\"number\":{},\"hash\":\"{}\",\"parentHash\":\"{}\",\"timestamp\":{}}},\"fills\":[]}}\n",
        number,
        block_hash(number),
        parent,
        timestamp_ms
    )
}

pub fn unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

async fn handle(State(ingest): State<FakeIngest>, Json(range): Json<BlockRange>) -> Response {
    let (behaviour, last_available, block_line, paced) = {
        let mut inner = ingest.inner.lock().unwrap();
        inner.requests.push((range.from, range.to));
        (
            inner.script.pop_front().unwrap_or(Behaviour::Normal),
            inner.last_available,
            inner.block_line,
            inner.paced
        )
    };
    if let Some(paced) = paced {
        let elapsed = unix_millis() - paced.start_ms;
        if elapsed < 0 {
            return (StatusCode::OK, [("content-type", "text/plain")], Body::empty()).into_response();
        }
        let available = (elapsed / paced.interval_ms) as u64;
        let last = range.to.map_or(available, |to| to.min(available));
        let body: String = (range.from..=last)
            .map(|n| (paced.line)(n, paced.start_ms + n as i64 * paced.interval_ms))
            .collect();
        return (StatusCode::OK, [("content-type", "text/plain")], body).into_response();
    }
    let last = range.to.map_or(last_available, |to| to.min(last_available));
    let lines = (range.from..=last).map(block_line);

    let take = |n: usize| futures::stream::iter(lines.clone().take(n).map(|l| Ok::<_, std::io::Error>(Bytes::from(l))));
    let body = match behaviour {
        Behaviour::Normal => Body::from_stream(take(usize::MAX)),
        Behaviour::StallAfter(n) => Body::from_stream(take(n).chain(futures::stream::pending())),
        Behaviour::CutMidLineAfter(n) => {
            let next = lines.clone().nth(n).expect("a block to cut");
            let half = Bytes::from(next[..next.len() / 2].to_string());
            Body::from_stream(take(n).chain(futures::stream::iter([Ok(half)])).chain(broken()))
        }
        Behaviour::ResetAfter(n) => Body::from_stream(take(n).chain(broken())),
        Behaviour::BadLineAt(block) => {
            let bad = futures::stream::iter(vec![Ok(Bytes::from_static(b"{\"not\":\"a block\"}\n"))]);
            Body::from_stream(take(block.saturating_sub(range.from) as usize).chain(bad))
        }
        Behaviour::Status(code) => return StatusCode::from_u16(code).unwrap().into_response()
    };
    (StatusCode::OK, [("content-type", "text/plain")], body).into_response()
}

async fn serve_close_delimited(ingest: FakeIngest, mut socket: tokio::net::TcpStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // the request head, then a body of `content-length` bytes
    let mut request = Vec::new();
    let head_len = loop {
        if let Some(pos) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let mut buf = [0u8; 4096];
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0, "the request ended before its head");
        request.extend_from_slice(&buf[..n]);
    };
    let head = String::from_utf8_lossy(&request[..head_len]).to_ascii_lowercase();
    let body_len: usize = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length:"))
        .expect("a content-length")
        .trim()
        .parse()
        .unwrap();
    while request.len() < head_len + body_len {
        let mut buf = [0u8; 4096];
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0, "the request ended before its body");
        request.extend_from_slice(&buf[..n]);
    }
    let range: BlockRange = serde_json::from_slice(&request[head_len..head_len + body_len]).unwrap();

    let (behaviour, last_available, block_line) = {
        let mut inner = ingest.inner.lock().unwrap();
        inner.requests.push((range.from, range.to));
        (
            inner.script.pop_front().unwrap_or(Behaviour::Normal),
            inner.last_available,
            inner.block_line
        )
    };
    let last = range.to.map_or(last_available, |to| to.min(last_available));
    let mut lines = (range.from..=last).map(block_line);
    let body = match behaviour {
        Behaviour::Normal => lines.collect::<String>(),
        Behaviour::CutMidLineAfter(n) => {
            let mut body: String = lines.by_ref().take(n).collect();
            let next = lines.next().expect("a block to cut");
            body.push_str(&next[..next.len() / 2]);
            body
        }
        other => panic!("not supported on a close-delimited response: {other:?}")
    };
    socket
        .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    socket.write_all(body.as_bytes()).await.unwrap();
    // a clean close: the client sees the end of the body, not an error
    socket.shutdown().await.unwrap();
}

/// Breaks the connection, after a pause: an error right after the data can make the server drop
/// the connection before the response head and the data are flushed, which would test
/// something else (a request that got no response at all)
fn broken() -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> {
    futures::stream::once(async {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "cut"))
    })
}
