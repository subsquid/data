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

/// The archive writer binary, pointed at a fake S3 and a fake ingest; writes Hyperliquid fills
/// chunks of about 10 blocks.
pub struct Writer {
    child: Child
}

impl Writer {
    pub fn spawn(s3: SocketAddr, ingest: SocketAddr, first_block: u64, last_block: Option<u64>) -> Writer {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_sqd-archive"));
        cmd.arg("--dest")
            .arg(format!("s3://{BUCKET}"))
            .arg("--src")
            .arg(format!("http://{ingest}/"))
            .arg("--network-kind")
            .arg("hyperliquid-fills")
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
