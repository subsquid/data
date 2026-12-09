//! Black-box tests of the archive writer: the real binary against a fake S3 endpoint and a fake
//! ingest data service.

mod support;

use std::time::Duration;

use support::{
    assert_covers, assert_stored_blocks, complete_chunks,
    ingest::{Behaviour, FakeIngest},
    parse_chunk_dir,
    s3::{Event, FakeS3},
    Writer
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
