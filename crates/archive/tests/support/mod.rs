#![allow(dead_code)]

pub mod ingest;
pub mod s3;

use std::{
    net::SocketAddr,
    process::{ExitStatus, Stdio},
    time::Duration
};

use tokio::process::{Child, Command};

pub const BUCKET: &str = "test-bucket";

/// The archive writer binary, pointed at a fake S3 and a fake ingest; writes chunks of about 10
/// rows (Hyperliquid fills unless spawned for another kind).
pub struct Writer {
    child: Child
}

impl Writer {
    pub fn spawn(s3: SocketAddr, ingest: SocketAddr, first_block: u64, last_block: Option<u64>) -> Writer {
        Writer::spawn_with(s3, ingest, first_block, last_block, &[])
    }

    pub fn spawn_with(
        s3: SocketAddr,
        ingest: SocketAddr,
        first_block: u64,
        last_block: Option<u64>,
        extra_args: &[&str]
    ) -> Writer {
        Writer::spawn_kind_with("hyperliquid-fills", s3, ingest, first_block, last_block, extra_args)
    }

    /// Like `spawn_with`, for the dataset kind `network_kind` (a `--network-kind` value)
    pub fn spawn_kind_with(
        network_kind: &str,
        s3: SocketAddr,
        ingest: SocketAddr,
        first_block: u64,
        last_block: Option<u64>,
        extra_args: &[&str]
    ) -> Writer {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_sqd-archive"));
        cmd.arg("--dest")
            .arg(format!("s3://{BUCKET}"))
            .arg("--src")
            .arg(format!("http://{ingest}/"))
            .arg("--network-kind")
            .arg(network_kind)
            .arg("--first-block")
            .arg(first_block.to_string())
            .arg("--max-num-rows")
            .arg("10")
            .arg("--chunk-size")
            .arg("1")
            .arg("--block-stream-interval")
            .arg("1");
        if let Some(last_block) = last_block {
            cmd.arg("--last-block").arg(last_block.to_string());
        }
        cmd.args(extra_args);
        cmd.env_clear()
            .env("AWS_S3_ENDPOINT", format!("http://{s3}"))
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env("AWS_REGION", "us-east-1")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_CONFIG_FILE", "/dev/null")
            .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
            .env("RUST_LOG", "sqd_archive=debug")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        Writer {
            child: cmd.spawn().expect("the writer binary starts")
        }
    }

    /// The exit status, or `None` if the writer is still running after `limit`
    pub async fn wait(&mut self, limit: Duration) -> Option<ExitStatus> {
        tokio::time::timeout(limit, self.child.wait())
            .await
            .ok()
            .map(|r| r.unwrap())
    }
}

/// `(first, last)` block of every chunk directory holding `blocks.parquet`, in order
pub fn complete_chunks(keys: &[String]) -> Vec<(u64, u64)> {
    let mut chunks: Vec<(u64, u64)> = keys
        .iter()
        .filter_map(|k| k.strip_suffix("/blocks.parquet"))
        .map(|dir| parse_chunk_dir(dir).expect("a canonical chunk dir"))
        .collect();
    chunks.sort();
    chunks
}

/// `(first, last)` from `<top>/<first>-<last>-<hash>`
pub fn parse_chunk_dir(dir: &str) -> Option<(u64, u64)> {
    let name = dir.split('/').nth(1)?;
    let mut parts = name.split('-');
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

/// Asserts the chunks cover `first..=last` with no hole and no overlap
pub fn assert_covers(chunks: &[(u64, u64)], first: u64, last: u64) {
    assert!(!chunks.is_empty(), "no complete chunk");
    assert_eq!(chunks[0].0, first, "first chunk starts at {}: {chunks:?}", chunks[0].0);
    for pair in chunks.windows(2) {
        assert_eq!(pair[0].1 + 1, pair[1].0, "hole or overlap between chunks: {chunks:?}");
    }
    assert_eq!(
        chunks.last().unwrap().1,
        last,
        "last chunk ends at {}: {chunks:?}",
        chunks.last().unwrap().1
    );
}

/// Block numbers in the `blocks.parquet` files of the complete chunks, chunk by chunk, in order
pub fn stored_blocks(s3: &s3::FakeS3) -> Vec<u64> {
    let mut dirs: Vec<(u64, String)> = s3
        .keys()
        .iter()
        .filter_map(|k| k.strip_suffix("/blocks.parquet"))
        .map(|dir| (parse_chunk_dir(dir).expect("a canonical chunk dir").0, dir.to_string()))
        .collect();
    dirs.sort();
    let mut numbers = Vec::new();
    for (_, dir) in dirs {
        let body = s3.get(&format!("{dir}/blocks.parquet")).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(body))
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let column = arrow::compute::cast(
                batch.column_by_name("number").unwrap(),
                &arrow::datatypes::DataType::UInt64
            )
            .unwrap();
            let column = column.as_any().downcast_ref::<arrow::array::UInt64Array>().unwrap();
            numbers.extend(column.values().iter().copied());
        }
    }
    numbers
}

/// Asserts the stored blocks are exactly `first..=last`, each once, in order
pub fn assert_stored_blocks(s3: &s3::FakeS3, first: u64, last: u64) {
    let numbers = stored_blocks(s3);
    let expected: Vec<u64> = (first..=last).collect();
    assert_eq!(numbers, expected, "stored blocks");
}

/// A local port that was free a moment ago
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The writer's metrics page, or `None` if its server does not answer (yet)
pub async fn scrape(port: u16) -> Option<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.ok()?;
    stream
        .write_all(b"GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .await
        .ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await.ok()?;
    let (_, body) = response.split_once("\r\n\r\n")?;
    Some(body.to_string())
}

/// The value of the sample `series` (name and labels exactly as exposed), if present
pub fn sample(page: &str, series: &str) -> Option<f64> {
    page.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .and_then(|value| value.split_whitespace().next()?.parse().ok())
}
