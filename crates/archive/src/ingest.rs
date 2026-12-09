use std::{
    io::{Error, ErrorKind},
    time::Duration
};

use anyhow::Context;
use async_stream::try_stream;
use futures::{Stream, TryStreamExt};
use serde::{de::DeserializeOwned, Serialize};
use sqd_primitives::{Block, BlockNumber};
use tokio::io::AsyncBufReadExt;
use tokio_util::io::StreamReader;
use tracing::{error, info};
use url::Url;

#[derive(Serialize)]
struct BlockRange {
    from: BlockNumber,
    to: Option<BlockNumber>
}

pub fn ingest_from_service<B: Block + DeserializeOwned>(
    url: Url,
    from: BlockNumber,
    to: Option<BlockNumber>,
    block_stream_interval: Duration
) -> impl Stream<Item = anyhow::Result<B>> {
    // What ends the process and what is retried:
    // - a line that is not a block: fatal, at any point (retrying reads the same line again);
    // - an HTTP error status before any request succeeded: fatal (a misconfigured or broken
    //   service); later: retried;
    // - anything else (connect, reset, closed or timed out, with or without data): retried
    //   from the next block. At the head a service may hold an empty response open until its
    //   socket timeout closes it; that is not an error worth a restart.
    try_stream! {
        let client = reqwest::Client::new();
        let mut first_block = from;
        let mut had_response = false;

        while to.map_or(true, |last_block| first_block <= last_block) {
            let mut lines = match open(&client, url.clone(), first_block, to).await {
                Ok(lines) => {
                    had_response = true;
                    lines
                }
                Err(FetchError::Status(err)) if !had_response => Err(err)?,
                Err(err) => {
                    error!(err =? err, "data streaming error, will pause for 5 sec and try again");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue
                }
            };

            let mut stream_is_empty = true;
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        let block: B = serde_json::from_str(&line)
                            .with_context(|| format!("data service sent a line that is not a block after block {}", first_block.saturating_sub(1)))?;
                        stream_is_empty = false;
                        first_block = block.number() + 1;
                        yield block
                    }
                    Ok(None) => break,
                    Err(err) if err.kind() == ErrorKind::InvalidData => {
                        Err(anyhow::Error::new(err).context("data service sent a line that is not valid UTF-8"))?
                    }
                    Err(err) => {
                        stream_is_empty = false;
                        error!(err =? err, "data streaming error, will pause for 5 sec and try again");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        break
                    }
                }
            }

            if stream_is_empty {
                info!(
                    "no blocks were found. waiting {} sec for a new try",
                    block_stream_interval.as_secs()
                );
                tokio::time::sleep(block_stream_interval).await;
            }
        }
    }
}

// the fields are read through Debug, in the retry log
#[allow(dead_code)]
#[derive(Debug)]
enum FetchError {
    /// The service answered with an HTTP error status
    Status(reqwest::Error),
    /// The request did not get an answer
    Transport(reqwest::Error)
}

type Lines = tokio::io::Lines<
    StreamReader<std::pin::Pin<Box<dyn Stream<Item = std::io::Result<bytes::Bytes>> + Send>>, bytes::Bytes>
>;

async fn open(
    client: &reqwest::Client,
    url: Url,
    from: BlockNumber,
    to: Option<BlockNumber>
) -> Result<Lines, FetchError> {
    let response = client
        .post(url)
        .json(&BlockRange { from, to })
        .send()
        .await
        .map_err(FetchError::Transport)?
        .error_for_status()
        .map_err(FetchError::Status)?;

    // body errors are transport errors (kind Other); invalid UTF-8 shows up as InvalidData
    let byte_stream: std::pin::Pin<Box<dyn Stream<Item = std::io::Result<bytes::Bytes>> + Send>> =
        Box::pin(response.bytes_stream().map_err(|err| Error::new(ErrorKind::Other, err)));

    Ok(StreamReader::new(byte_stream).lines())
}
