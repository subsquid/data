//! A fake ingest data service: answers `POST /` with `{from, to}` by streaming Hyperliquid fills
//! blocks (with no fills) as NDJSON. Each request follows the next scripted behaviour, then
//! `Behaviour::Normal`.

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

struct Inner {
    last_available: u64,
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
        let ingest = FakeIngest {
            inner: Arc::new(Mutex::new(Inner {
                last_available,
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

    /// `(from, to)` of every request so far
    pub fn requests(&self) -> Vec<(u64, Option<u64>)> {
        self.inner.lock().unwrap().requests.clone()
    }
}

pub fn block_hash(number: u64) -> String {
    format!("0x{:064x}", 0xabc000 + number)
}

pub fn block_line(number: u64) -> String {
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
        1_700_000_000_000u64 + number * 1000
    )
}

async fn handle(State(ingest): State<FakeIngest>, Json(range): Json<BlockRange>) -> Response {
    let (behaviour, last_available) = {
        let mut inner = ingest.inner.lock().unwrap();
        inner.requests.push((range.from, range.to));
        (
            inner.script.pop_front().unwrap_or(Behaviour::Normal),
            inner.last_available
        )
    };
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

/// Breaks the connection, after a pause: an error right after the data can make the server drop
/// the connection before the response head and the data are flushed, which would test
/// something else (a request that got no response at all)
fn broken() -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> {
    futures::stream::once(async {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "cut"))
    })
}
