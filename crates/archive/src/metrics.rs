use std::sync::{
    atomic::{AtomicI64, AtomicU64},
    LazyLock
};

use prometheus_client::{
    metrics::{counter::Counter, family::Family, gauge::Gauge},
    registry::Registry
};

type Labels = Vec<(&'static str, String)>;

pub static PROGRESS: LazyLock<Gauge<f64, AtomicU64>> = LazyLock::new(Gauge::default);
pub static LATEST_BLOCK_TIMESTAMP: LazyLock<Gauge<i64, AtomicI64>> = LazyLock::new(Gauge::default);
pub static LATEST_BLOCK: LazyLock<Gauge<u64, AtomicU64>> = LazyLock::new(Gauge::default);
pub static LATEST_SAVED_BLOCK: LazyLock<Gauge<u64, AtomicU64>> = LazyLock::new(Gauge::default);
pub static LAST_BLOCK: LazyLock<Counter> = LazyLock::new(Counter::default);
pub static LAST_SAVED_BLOCK: LazyLock<Counter> = LazyLock::new(Counter::default);

pub static CURRENT_CHUNK_START: LazyLock<Gauge<f64, AtomicU64>> = LazyLock::new(Gauge::default);
pub static CURRENT_CHUNK_DEADLINE: LazyLock<Gauge<f64, AtomicU64>> = LazyLock::new(Gauge::default);
pub static PENDING_CHUNKS: LazyLock<Gauge<i64, AtomicI64>> = LazyLock::new(Gauge::default);
static S3_ATTEMPTS: LazyLock<Family<Labels, Counter>> = LazyLock::new(Family::default);
static SOURCE_RECONNECTS: LazyLock<Family<Labels, Counter>> = LazyLock::new(Family::default);
static BLOCK_TIME_ANOMALIES: LazyLock<Family<Labels, Counter>> = LazyLock::new(Family::default);
pub static FOLLOWING_HEAD: LazyLock<Gauge<i64, AtomicI64>> = LazyLock::new(Gauge::default);

pub fn s3_attempt(operation: &str, result: &'static str) {
    S3_ATTEMPTS
        .get_or_create(&vec![
            ("operation", operation.to_string()),
            ("result", result.to_string()),
        ])
        .inc();
}

pub fn source_reconnect(reason: &'static str) {
    SOURCE_RECONNECTS
        .get_or_create(&vec![("reason", reason.to_string())])
        .inc();
}

pub fn block_time_anomaly(anomaly: &'static str) {
    BLOCK_TIME_ANOMALIES
        .get_or_create(&vec![("anomaly", anomaly.to_string())])
        .inc();
}

pub fn register_metrics(registry: &mut Registry) {
    registry.register(
        "sqd_progress_blocks_per_second",
        "Overall block processing speed",
        PROGRESS.clone()
    );
    registry.register(
        "sqd_latest_processed_block_number",
        "Latest processed block number",
        LATEST_BLOCK.clone()
    );
    registry.register(
        "sqd_latest_processed_block_timestamp",
        "Latest processed block timestamp (in seconds)",
        LATEST_BLOCK_TIMESTAMP.clone()
    );
    registry.register(
        "sqd_latest_saved_block_number",
        "Latest saved block number",
        LATEST_SAVED_BLOCK.clone()
    );

    // kept for compatibility with the old metrics
    registry.register("sqd_last_block", "Last ingested block", LAST_BLOCK.clone());
    registry.register("sqd_last_saved_block", "Last saved block", LAST_SAVED_BLOCK.clone());

    registry.register(
        "sqd_writer_current_chunk_start_timestamp_seconds",
        "Unix time the uploader took its current chunk; 0 when it holds none",
        CURRENT_CHUNK_START.clone()
    );
    registry.register(
        "sqd_writer_current_chunk_deadline_timestamp_seconds",
        "Unix time after which the watchdog ends the process if the current chunk is not saved; 0 when \
         the uploader holds none",
        CURRENT_CHUNK_DEADLINE.clone()
    );
    registry.register(
        "sqd_writer_pending_chunks",
        "Chunks waiting for the uploader",
        PENDING_CHUNKS.clone()
    );
    registry.register(
        "sqd_writer_s3_attempts",
        "S3 call attempts by operation and result (ok, timeout, error)",
        S3_ATTEMPTS.clone()
    );
    registry.register(
        "sqd_writer_source_reconnects",
        "Reconnects to the data source by reason",
        SOURCE_RECONNECTS.clone()
    );
    registry.register(
        "sqd_writer_block_time_anomalies",
        "Block time anomalies found, by anomaly (step_back, missing_after_known, \
         ahead_of_wall_clock, behind_wall_clock)",
        BLOCK_TIME_ANOMALIES.clone()
    );
    registry.register(
        "sqd_writer_following_head",
        "1 while blocks come at about the pace the chain makes them, so block times are checked \
         against the wall clock; 0 otherwise",
        FOLLOWING_HEAD.clone()
    );
}
