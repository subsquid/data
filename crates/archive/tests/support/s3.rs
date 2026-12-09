//! A minimal in-memory S3 endpoint: path-style ListObjectsV2, PutObject and DeleteObject,
//! enough for the archive writer. A test can make chosen PUTs go unanswered.

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex}
};

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Router
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Put(String),
    Delete(String),
    List(String)
}

#[derive(Default)]
struct Inner {
    objects: BTreeMap<String, Vec<u8>>,
    events: Vec<Event>,
    /// PUTs of keys with this suffix get no response, `.1` times (`usize::MAX` = always)
    hang_puts: Option<(String, usize)>
}

#[derive(Clone, Default)]
pub struct FakeS3 {
    inner: Arc<Mutex<Inner>>
}

impl FakeS3 {
    pub async fn start() -> (FakeS3, SocketAddr) {
        let s3 = FakeS3::default();
        let app = Router::new().fallback(handle).with_state(s3.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (s3, addr)
    }

    /// Store the body of a PUT whose key ends with `suffix`, but never answer it, `times` times
    pub fn hang_puts(&self, suffix: &str, times: usize) {
        self.inner.lock().unwrap().hang_puts = Some((suffix.to_string(), times));
    }

    pub fn insert(&self, key: &str, body: &[u8]) {
        self.inner
            .lock()
            .unwrap()
            .objects
            .insert(key.to_string(), body.to_vec());
    }

    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.inner.lock().unwrap().objects.get(key).cloned()
    }

    pub fn keys(&self) -> Vec<String> {
        self.inner.lock().unwrap().objects.keys().cloned().collect()
    }

    pub fn events(&self) -> Vec<Event> {
        self.inner.lock().unwrap().events.clone()
    }
}

async fn handle(State(s3): State<FakeS3>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let path = uri.path().trim_start_matches('/');
    let (_bucket, key) = path.split_once('/').unwrap_or((path, ""));
    let key = percent_decode(key);
    let query: BTreeMap<String, String> = url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes())
        .into_owned()
        .collect();

    match method {
        Method::GET if key.is_empty() && query.get("list-type").map(String::as_str) == Some("2") => {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let delimiter = query.get("delimiter").cloned();
            let mut inner = s3.inner.lock().unwrap();
            inner.events.push(Event::List(prefix.clone()));
            list(&inner.objects, &prefix, delimiter.as_deref()).into_response()
        }
        Method::PUT if !key.is_empty() => {
            let data = decode_body(&headers, &body);
            let hang = {
                let mut inner = s3.inner.lock().unwrap();
                inner.objects.insert(key.clone(), data);
                inner.events.push(Event::Put(key.clone()));
                match &mut inner.hang_puts {
                    Some((suffix, times)) if key.ends_with(suffix.as_str()) && *times > 0 => {
                        if *times != usize::MAX {
                            *times -= 1;
                        }
                        true
                    }
                    _ => false
                }
            };
            if hang {
                // the object landed, but its response never comes
                std::future::pending::<()>().await;
            }
            (StatusCode::OK, [("ETag", "\"0\"")]).into_response()
        }
        Method::DELETE if !key.is_empty() => {
            let mut inner = s3.inner.lock().unwrap();
            inner.objects.remove(&key);
            inner.events.push(Event::Delete(key));
            StatusCode::NO_CONTENT.into_response()
        }
        _ => (StatusCode::NOT_IMPLEMENTED, format!("{method} {uri}")).into_response()
    }
}

fn list(objects: &BTreeMap<String, Vec<u8>>, prefix: &str, delimiter: Option<&str>) -> Response {
    let mut contents = String::new();
    let mut prefixes = std::collections::BTreeSet::new();
    let mut count = 0;
    for (key, data) in objects.range(prefix.to_string()..) {
        if !key.starts_with(prefix) {
            break;
        }
        let rest = &key[prefix.len()..];
        match delimiter.and_then(|d| rest.find(d).map(|i| (i, d))) {
            Some((i, d)) => {
                prefixes.insert(format!("{}{}{}", prefix, &rest[..i], d));
            }
            None => {
                count += 1;
                contents.push_str(&format!(
                    "<Contents><Key>{}</Key><Size>{}</Size></Contents>",
                    key,
                    data.len()
                ));
            }
        }
    }
    let common: String = prefixes
        .iter()
        .map(|p| format!("<CommonPrefixes><Prefix>{p}</Prefix></CommonPrefixes>"))
        .collect();
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>test-bucket</Name><Prefix>{prefix}</Prefix><KeyCount>{}</KeyCount>\
         <MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}{common}</ListBucketResult>",
        count + prefixes.len()
    );
    (StatusCode::OK, [("Content-Type", "application/xml")], xml).into_response()
}

/// Undo `aws-chunked` content encoding (used for trailing checksums), if present
fn decode_body(headers: &HeaderMap, body: &[u8]) -> Vec<u8> {
    let chunked = headers
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("aws-chunked"));
    if !chunked {
        return body.to_vec();
    }
    let mut out = Vec::new();
    let mut rest = body;
    loop {
        let line_end = rest.windows(2).position(|w| w == b"\r\n").expect("chunk size line");
        let line = std::str::from_utf8(&rest[..line_end]).unwrap();
        let size = usize::from_str_radix(line.split(';').next().unwrap().trim(), 16).unwrap();
        rest = &rest[line_end + 2..];
        if size == 0 {
            return out;
        }
        out.extend_from_slice(&rest[..size]);
        rest = &rest[size + 2..];
    }
}

fn percent_decode(s: &str) -> String {
    url::form_urlencoded::parse(format!("k={}", s.replace('+', "%2B")).as_bytes())
        .next()
        .map(|(_, v)| v.into_owned())
        .unwrap_or_default()
}
