//! Black-box tests of the archive writer: the real binary against a fake S3 endpoint and a fake
//! ingest data service.

mod support;

use std::time::Duration;

use support::{
    assert_covers, assert_stored_blocks, complete_chunks, free_port,
    ingest::{Behaviour, FakeIngest},
    parse_chunk_dir,
    s3::{Event, FakeS3},
    sample, scrape, Writer
};

const RUN: Duration = Duration::from_secs(60);

#[tokio::test]
async fn writes_the_range_as_contiguous_chunks_and_exits() {
    let (s3, s3_addr) = FakeS3::start().await;
    let (_ingest, ingest_addr) = FakeIngest::start(1000, vec![]).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");

    assert!(status.success(), "{status}");
    let chunks = complete_chunks(&s3.keys());
    assert!(chunks.len() > 1, "expected several chunks: {chunks:?}");
    assert_covers(&chunks, 0, 59);
    assert_stored_blocks(&s3, 0, 59);
}

#[tokio::test]
async fn uploads_blocks_parquet_last_in_each_chunk() {
    let (s3, s3_addr) = FakeS3::start().await;
    let (_ingest, ingest_addr) = FakeIngest::start(1000, vec![]).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(39))
        .wait(RUN)
        .await
        .expect("exits");
    assert!(status.success(), "{status}");

    // blocks.parquet marks a chunk complete, so it must be the chunk's last upload
    let puts: Vec<String> = s3
        .events()
        .into_iter()
        .filter_map(|e| match e {
            Event::Put(key) => Some(key),
            _ => None
        })
        .collect();
    let mut seen_complete = std::collections::HashSet::new();
    for key in &puts {
        let (dir, file) = key.rsplit_once('/').unwrap();
        assert!(
            !seen_complete.contains(dir),
            "{file} uploaded after blocks.parquet in {dir}: {puts:?}"
        );
        if file == "blocks.parquet" {
            seen_complete.insert(dir.to_string());
        }
    }
    assert!(puts.iter().any(|k| k.ends_with("/fills.parquet")), "{puts:?}");
}

#[tokio::test]
async fn resumes_after_the_last_complete_chunk_and_drops_an_incomplete_one() {
    let (s3, s3_addr) = FakeS3::start().await;
    let (_ingest, ingest_addr) = FakeIngest::start(1000, vec![]).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(29))
        .wait(RUN)
        .await
        .expect("exits");
    assert!(status.success(), "{status}");
    let first_run = complete_chunks(&s3.keys());
    assert_covers(&first_run, 0, 29);

    // a crash between a chunk's data files and its blocks.parquet leaves this behind
    let incomplete = format!(
        "0000000000/0000000030-0000000035-{}",
        &support::ingest::block_hash(35)[58..]
    );
    s3.insert(&format!("{incomplete}/fills.parquet"), b"partial");

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");
    assert!(status.success(), "{status}");

    let keys = s3.keys();
    assert!(
        !keys.iter().any(|k| k.starts_with(&incomplete)),
        "incomplete chunk kept: {keys:?}"
    );
    let chunks = complete_chunks(&keys);
    assert_covers(&chunks, 0, 59);
    assert!(
        chunks.starts_with(&first_run),
        "first run's chunks rewritten: {chunks:?}"
    );
}

#[tokio::test]
async fn reconnects_from_the_next_block_after_a_cut_mid_line() {
    let (s3, s3_addr) = FakeS3::start().await;
    let (ingest, ingest_addr) = FakeIngest::start(1000, vec![Behaviour::CutMidLineAfter(15)]).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");

    // the half line is a transport error, not a bad block: retried, nothing lost or repeated
    assert!(status.success(), "{status}");
    assert_covers(&complete_chunks(&s3.keys()), 0, 59);
    assert_stored_blocks(&s3, 0, 59);
    assert_eq!(ingest.requests(), vec![(0, Some(59)), (15, Some(59))]);
}

#[tokio::test]
async fn reconnects_after_a_close_delimited_response_ends_mid_line() {
    let (s3, s3_addr) = FakeS3::start().await;
    let script = vec![Behaviour::CutMidLineAfter(15)];
    let (ingest, ingest_addr) = FakeIngest::start_close_delimited(1000, script).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");

    // with no length or chunk framing a cut looks like a clean end; the half line it leaves
    // has no newline, so it is a cut, not a bad block
    assert!(status.success(), "{status}");
    assert_covers(&complete_chunks(&s3.keys()), 0, 59);
    assert_stored_blocks(&s3, 0, 59);
    assert_eq!(ingest.requests(), vec![(0, Some(59)), (15, Some(59))]);
}

#[tokio::test]
async fn polls_again_when_the_ingest_has_no_more_blocks() {
    let (s3, s3_addr) = FakeS3::start().await;
    // the ingest has blocks 0..=24 only; at the head the writer asks again, it does not exit
    let (ingest, ingest_addr) = FakeIngest::start(24, vec![]).await;

    let mut writer = Writer::spawn(s3_addr, ingest_addr, 0, None);

    assert!(writer.wait(Duration::from_secs(8)).await.is_none(), "the writer exited");
    let chunks = complete_chunks(&s3.keys());
    assert!(!chunks.is_empty(), "nothing written");
    assert!(chunks.last().unwrap().1 <= 24, "{chunks:?}");
    let requests = ingest.requests();
    assert!(requests.len() >= 2, "no new poll: {requests:?}");
    assert!(requests[1..].iter().all(|&(from, _)| from == 25), "{requests:?}");
}

#[tokio::test]
async fn fails_when_the_first_request_gets_an_http_error() {
    let (s3, s3_addr) = FakeS3::start().await;
    let (_ingest, ingest_addr) = FakeIngest::start(1000, vec![Behaviour::Status(500)]).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");

    assert!(!status.success(), "{status}");
    assert!(complete_chunks(&s3.keys()).is_empty());
}

#[tokio::test]
async fn retries_when_the_first_response_breaks_before_any_block() {
    let (s3, s3_addr) = FakeS3::start().await;
    let script = vec![Behaviour::ResetAfter(0), Behaviour::CutMidLineAfter(0)];
    let (ingest, ingest_addr) = FakeIngest::start(1000, script).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");

    // e.g. a service at the head whose socket timeout closes an empty response
    assert!(status.success(), "{status}");
    assert_covers(&complete_chunks(&s3.keys()), 0, 59);
    assert_stored_blocks(&s3, 0, 59);
    assert_eq!(ingest.requests(), vec![(0, Some(59)); 3]);
}

#[tokio::test]
async fn retries_an_http_error_once_a_request_has_succeeded() {
    let (s3, s3_addr) = FakeS3::start().await;
    let script = vec![Behaviour::ResetAfter(15), Behaviour::Status(503)];
    let (ingest, ingest_addr) = FakeIngest::start(1000, script).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");

    assert!(status.success(), "{status}");
    assert_covers(&complete_chunks(&s3.keys()), 0, 59);
    assert_stored_blocks(&s3, 0, 59);
    assert_eq!(ingest.requests(), vec![(0, Some(59)), (15, Some(59)), (15, Some(59))]);
}

#[tokio::test]
async fn fails_on_a_line_that_is_not_a_block() {
    let (s3, s3_addr) = FakeS3::start().await;
    let (ingest, ingest_addr) = FakeIngest::start(1000, vec![Behaviour::BadLineAt(5)]).await;

    let status = Writer::spawn(s3_addr, ingest_addr, 0, Some(59))
        .wait(RUN)
        .await
        .expect("exits");

    // reading it again would give the same line: a restart is the honest outcome
    assert!(!status.success(), "{status}");
    assert_eq!(ingest.requests().len(), 1, "{:?}", ingest.requests());
    let _ = s3;
}

#[tokio::test]
async fn retries_a_put_whose_response_never_comes() {
    let (s3, s3_addr) = FakeS3::start().await;
    s3.hang_puts("blocks.parquet", 1);
    let (_ingest, ingest_addr) = FakeIngest::start(1000, vec![]).await;

    let started = std::time::Instant::now();
    let status = Writer::spawn_with(s3_addr, ingest_addr, 0, Some(59), &["--s3-timeout-base", "2"])
        .wait(RUN)
        .await
        .expect("exits");

    assert!(status.success(), "{status}");
    let chunks = complete_chunks(&s3.keys());
    assert_covers(&chunks, 0, 59);
    assert_stored_blocks(&s3, 0, 59);
    let marker_puts = s3
        .events()
        .iter()
        .filter(|e| matches!(e, Event::Put(k) if k.ends_with("blocks.parquet")))
        .count();
    assert_eq!(marker_puts, chunks.len() + 1, "one marker PUT retried");
    assert!(started.elapsed() >= Duration::from_secs(2), "no attempt timed out");
}

#[tokio::test]
async fn fails_when_put_responses_never_come() {
    let (s3, s3_addr) = FakeS3::start().await;
    s3.hang_puts("blocks.parquet", usize::MAX);
    let (_ingest, ingest_addr) = FakeIngest::start(1000, vec![]).await;

    let args = ["--s3-timeout-base", "1", "--s3-max-attempts", "2"];
    let status = Writer::spawn_with(s3_addr, ingest_addr, 0, Some(59), &args)
        .wait(RUN)
        .await
        .expect("exits instead of hanging");

    assert!(!status.success(), "{status}");
    let marker_puts = s3
        .events()
        .iter()
        .filter(|e| matches!(e, Event::Put(k) if k.ends_with("blocks.parquet")))
        .count();
    assert_eq!(marker_puts, 2, "one PUT per attempt");
    assert!(parse_chunk_dir(s3.keys()[0].rsplit_once('/').unwrap().0).is_some());
}

fn unix_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

const START: &str = "sqd_writer_current_chunk_start_timestamp_seconds";
const DEADLINE: &str = "sqd_writer_current_chunk_deadline_timestamp_seconds";
const PUT_TIMEOUTS: &str = r#"sqd_writer_s3_attempts_total{operation="PutObject",result="timeout"}"#;
const PUT_OKS: &str = r#"sqd_writer_s3_attempts_total{operation="PutObject",result="ok"}"#;

#[tokio::test]
async fn exposes_the_chunk_in_hand_and_counts_a_timed_out_attempt() {
    let (s3, s3_addr) = FakeS3::start().await;
    s3.hang_puts("blocks.parquet", 1);
    // blocks 0..=59 only: afterwards the writer idles at the head and keeps serving metrics
    let (_ingest, ingest_addr) = FakeIngest::start(59, vec![]).await;
    let port = free_port();
    let port_arg = port.to_string();
    let args = [
        "--s3-timeout-base",
        "3",
        "--stall-timeout",
        "600",
        "--prom-port",
        &port_arg
    ];
    let mut writer = Writer::spawn_with(s3_addr, ingest_addr, 0, None, &args);

    // while the first marker PUT hangs, the chunk is in hand, with at least the 600 s floor
    let hung = async {
        loop {
            let marker_put = s3
                .events()
                .iter()
                .any(|e| matches!(e, Event::Put(k) if k.ends_with("blocks.parquet")));
            if marker_put {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(RUN, hung).await.expect("a marker PUT arrives");
    let page = scrape(port).await.expect("metrics are served");
    let start = sample(&page, START).expect("start is exposed");
    let deadline = sample(&page, DEADLINE).expect("deadline is exposed");
    let now = unix_now();
    assert!(start > now - 30.0 && start <= now + 1.0, "start {start}, now {now}");
    assert!(deadline >= start + 599.0, "start {start}, deadline {deadline}");

    // once the retried marker is saved, nothing is in hand (the writer waits at the head with a
    // partial chunk, which it closes only on size), and the hung attempt was counted
    let released = async {
        loop {
            if let Some(page) = scrape(port).await {
                // between two chunks START is 0 too, with more queued: wait for an empty queue
                if sample(&page, START) == Some(0.0)
                    && sample(&page, DEADLINE) == Some(0.0)
                    && sample(&page, "sqd_writer_pending_chunks") == Some(0.0)
                    && sample(&page, PUT_TIMEOUTS).is_some()
                {
                    return page;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    let page = tokio::time::timeout(RUN, released)
        .await
        .expect("the chunk is released");
    assert_eq!(sample(&page, DEADLINE), Some(0.0), "{page}");
    // the chunks that queued up behind the hung PUT are all taken
    assert_eq!(sample(&page, "sqd_writer_pending_chunks"), Some(0.0), "{page}");
    assert_eq!(sample(&page, PUT_TIMEOUTS), Some(1.0), "{page}");
    assert!(sample(&page, PUT_OKS).is_some_and(|n| n >= 1.0), "{page}");
    let chunks = complete_chunks(&s3.keys());
    assert!(!chunks.is_empty(), "nothing saved");
    assert_covers(&chunks, 0, chunks.last().unwrap().1);
    assert!(
        writer.wait(Duration::from_millis(10)).await.is_none(),
        "the writer exited"
    );
}

#[tokio::test]
async fn the_watchdog_never_stops_a_writer_idle_at_the_head() {
    let (s3, s3_addr) = FakeS3::start().await;
    let (_ingest, ingest_addr) = FakeIngest::start(24, vec![]).await;

    // a 1 s floor and S3 bounds of about 1 s: a chunk left in hand by mistake would trip the
    // watchdog well within the observation time, so only a released chunk passes
    let args = [
        "--stall-timeout",
        "1",
        "--s3-timeout-base",
        "1",
        "--s3-max-attempts",
        "1",
        "--s3-min-upload-rate",
        "1000000000"
    ];
    let mut writer = Writer::spawn_with(s3_addr, ingest_addr, 0, None, &args);

    assert!(writer.wait(Duration::from_secs(8)).await.is_none(), "the writer exited");
    let chunks = complete_chunks(&s3.keys());
    assert!(!chunks.is_empty(), "nothing saved");
    assert_covers(&chunks, 0, chunks.last().unwrap().1);
}

#[tokio::test]
async fn shows_the_queue_filling_behind_a_stuck_upload() {
    let (s3, s3_addr) = FakeS3::start().await;
    s3.hang_puts("blocks.parquet", usize::MAX);
    let (_ingest, ingest_addr) = FakeIngest::start(1000, vec![]).await;
    let port = free_port();
    let port_arg = port.to_string();
    let args = ["--s3-timeout-base", "600", "--prom-port", &port_arg];
    let _writer = Writer::spawn_with(s3_addr, ingest_addr, 0, None, &args);

    // the first chunk's marker PUT never ends; the next chunks pile up in the queue of 5
    let full = async {
        loop {
            if let Some(page) = scrape(port).await {
                if sample(&page, "sqd_writer_pending_chunks") == Some(5.0) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::time::timeout(RUN, full)
        .await
        .expect("the gauge shows a full queue");
}

/// RLP hex of a Tempo T14 configurable account signature, as the node sends it
const CONFIGURABLE_ACCOUNT_RLP: &str = "0xf8d894cb5b1b4aac606ffe21b8d03bc08765170c72cfae";

/// An EVM block; block 5 carries Tempo `0x76` transactions signed by a configurable account
/// (blocks 52855031 on tempo-mainnet and 45752197 on moderato have this form): the bare form
/// with one in `aaAuthorizationList`, and the form inside a keychain signature with one in
/// `keyAuthorization`
fn evm_block_line(number: u64) -> String {
    let parent = if number == 0 {
        format!("0x{:064x}", 0)
    } else {
        support::ingest::block_hash(number - 1)
    };
    let transactions = if number == 5 {
        let rlp = CONFIGURABLE_ACCOUNT_RLP;
        let tx = |index: u64, signature: serde_json::Value, extra: serde_json::Value| {
            let mut tx = serde_json::json!({
                "transactionIndex": index,
                "hash": format!("0x{:064x}", 0xdead00 + index),
                "nonce": index,
                "from": format!("0x{:040x}", 0xbeef00 + index),
                "type": 118,
                "gas": "0x8000",
                "calls": [{"to": format!("0x{:040x}", 0xca11), "value": "0x0", "input": "0x"}],
                "signature": signature,
                "cumulativeGasUsed": "0x8000",
                "gasUsed": "0x8000",
                "logsBloom": "0x00",
                "status": 1
            });
            tx.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            tx
        };
        serde_json::json!([
            tx(
                0,
                serde_json::json!(rlp),
                serde_json::json!({
                    "aaAuthorizationList": [{
                        "chainId": "0x1079", "address": format!("0x{:040x}", 0xa11), "nonce": 1, "signature": rlp
                    }]
                })
            ),
            tx(
                1,
                serde_json::json!({"userAddress": format!("0x{:040x}", 0x1234), "version": "v2", "signature": rlp}),
                serde_json::json!({
                    "keyAuthorization": {
                        "chainId": "0x1079", "keyType": "secp256k1", "keyId": format!("0x{:040x}", 0x4e7), "signature": rlp
                    }
                })
            )
        ])
    } else {
        serde_json::json!([])
    };
    let block = serde_json::json!({
        "header": {
            "number": number,
            "hash": support::ingest::block_hash(number),
            "parentHash": parent,
            "timestamp": 1_760_000_000 + number,
            "transactionsRoot": format!("0x{:064x}", 2),
            "receiptsRoot": format!("0x{:064x}", 3),
            "stateRoot": format!("0x{:064x}", 4),
            "logsBloom": "0x00",
            "sha3Uncles": format!("0x{:064x}", 5),
            "extraData": "0x",
            "miner": format!("0x{:040x}", 1),
            "size": 1000,
            "gasLimit": "0x1c9c380",
            "gasUsed": "0x0"
        },
        "transactions": transactions
    });
    format!("{block}\n")
}

#[tokio::test]
async fn stores_tempo_configurable_account_signatures() {
    use arrow::array::{Array, AsArray};

    let (s3, s3_addr) = FakeS3::start().await;
    let (_ingest, ingest_addr) = FakeIngest::start_with_blocks(1000, vec![], evm_block_line).await;

    let status = Writer::spawn_kind_with("evm", s3_addr, ingest_addr, 0, Some(9), &[])
        .wait(RUN)
        .await
        .expect("exits");

    // the old model refused the block as "not a block": a fatal error, the writer stalled at it
    assert!(status.success(), "{status}");
    assert_covers(&complete_chunks(&s3.keys()), 0, 9);
    assert_stored_blocks(&s3, 0, 9);

    let mut signatures = Vec::new();
    let mut key_signatures = Vec::new();
    let mut aa_signatures = Vec::new();
    for key in s3.keys().iter().filter(|k| k.ends_with("/transactions.parquet")) {
        let body = s3.get(key).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(body))
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let member = |array: &dyn Array, path: &[&str]| {
                let mut array = array.as_struct().column_by_name(path[0]).unwrap().clone();
                for name in &path[1..] {
                    array = array.as_struct().column_by_name(name).unwrap().clone();
                }
                array
            };
            let strings = |array: &dyn Array| -> Vec<Option<String>> {
                array.as_string::<i32>().iter().map(|v| v.map(str::to_string)).collect()
            };
            let signature = batch.column_by_name("signature").unwrap();
            signatures.extend(
                strings(&member(signature, &["primitive", "configurable_account"]))
                    .into_iter()
                    .zip(strings(&member(signature, &["user_address"])))
            );
            let key_authorization = batch.column_by_name("key_authorization").unwrap();
            key_signatures.extend(strings(&member(
                key_authorization,
                &["signature", "configurable_account"]
            )));
            let aa = batch
                .column_by_name("aa_authorization_list")
                .unwrap()
                .as_list::<i32>()
                .clone();
            aa_signatures.extend(strings(&member(
                aa.values().as_ref(),
                &["signature", "primitive", "configurable_account"]
            )));
        }
    }

    let rlp = Some(CONFIGURABLE_ACCOUNT_RLP.to_string());
    signatures.sort();
    assert_eq!(
        signatures,
        vec![(rlp.clone(), None), (rlp.clone(), Some(format!("0x{:040x}", 0x1234)))]
    );
    key_signatures.sort();
    assert_eq!(key_signatures, vec![None, rlp.clone()]);
    assert_eq!(aa_signatures, vec![rlp]);
}
