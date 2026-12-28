use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering}
    },
    time::{Duration, Instant}
};

use anyhow::bail;
use parking_lot::Mutex;
use prometheus_client::{
    collector::Collector,
    encoding::{DescriptorEncoder, EncodeLabelSet, EncodeLabelValue, LabelValueEncoder, NoLabelSet},
    metrics::{
        MetricType,
        counter::Counter,
        family::Family,
        gauge::Gauge,
        histogram::{Histogram, exponential_buckets}
    },
    registry::Registry
};
use sqd_primitives::BlockNumber;
use sqd_storage::db::{
    CF_BLOCK_HASHES, CF_CHUNKS, CF_DATASETS, CF_DELETED_TABLES, CF_DIRTY_TABLES, CF_TABLES, CF_TRANSACTION_HASHES,
    DatasetId, HashIndexWriteMetrics, ReadSnapshot
};
use tracing::error;

use crate::{
    errors::{DataAvailabilityChangedDuringFinalizedReplay, UnapplicableFork},
    query::QueryExecutorCollector,
    types::{ClientId, DBRef}
};

#[derive(Copy, Clone, Hash, Debug, Default, Ord, PartialOrd, Eq, PartialEq, EncodeLabelSet)]
struct DatasetLabel {
    dataset: DatasetValue
}

#[derive(Copy, Clone, Hash, Debug, Default, Ord, PartialOrd, Eq, PartialEq)]
struct DatasetValue(DatasetId);

impl EncodeLabelValue for DatasetValue {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> Result<(), std::fmt::Error> {
        encoder.write_str(self.0.as_str())
    }
}

macro_rules! dataset_label {
    ($dataset_id:expr) => {
        DatasetLabel {
            dataset: DatasetValue($dataset_id)
        }
    };
}

type Labels = Vec<(&'static str, String)>;

fn buckets(start: f64, count: usize) -> impl Iterator<Item = f64> {
    std::iter::successors(Some(start), |x| Some(x * 10.))
        .flat_map(|x| [x, x * 1.5, x * 2.5, x * 5.0])
        .take(count)
}

pub static HTTP_STATUS: LazyLock<Family<Labels, Counter>> = LazyLock::new(Default::default);
pub static HTTP_TTFB: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(buckets(0.001, 20))));

pub static QUERY_ERROR_TOO_MANY_TASKS: LazyLock<Counter> = LazyLock::new(Default::default);
pub static QUERY_ERROR_TOO_MANY_DATA_WAITERS: LazyLock<Counter> = LazyLock::new(Default::default);
pub static QUERY_ERROR_WORKER_PANIC: LazyLock<Counter> = LazyLock::new(Default::default);

pub static COMPLETED_QUERIES: LazyLock<Counter> = LazyLock::new(Default::default);

static INGEST_WITHHELD_FLUSHES: LazyLock<Family<DatasetLabel, Counter>> = LazyLock::new(Default::default);

static INGEST_FLUSH_FLOOR: LazyLock<Family<DatasetLabel, Gauge>> = LazyLock::new(Default::default);

pub static STREAM_DURATIONS: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(0.01, 2.0, 20))));
pub static STREAM_BYTES: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(1000., 2.0, 20))));
pub static STREAM_BLOCKS: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(1., 2.0, 30))));
pub static STREAM_CHUNKS: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(buckets(1., 20))));
pub static STREAM_BYTES_PER_SECOND: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(100., 3.0, 20))));
pub static STREAM_BLOCKS_PER_SECOND: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(1., 3.0, 20))));

pub static QUERIED_BLOCKS: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(1., 2.0, 30))));
pub static QUERIED_CHUNKS: LazyLock<Family<Labels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(buckets(1., 20))));

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq)]
pub(crate) enum WriteStage {
    Prepare,
    Tables,
    Commit,
    Retention,
    BlockHashIndex,
    TransactionHashIndex
}

impl WriteStage {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Prepare => "prepare",
            Self::Tables => "tables",
            Self::Commit => "commit",
            Self::Retention => "retention",
            Self::BlockHashIndex => "block_hash_index",
            Self::TransactionHashIndex => "transaction_hash_index"
        }
    }
}

impl EncodeLabelValue for WriteStage {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> Result<(), std::fmt::Error> {
        encoder.write_str(self.as_str())
    }
}

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq)]
enum WriteOutcome {
    Success,
    Error
}

impl EncodeLabelValue for WriteOutcome {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> Result<(), std::fmt::Error> {
        encoder.write_str(match self {
            Self::Success => "success",
            Self::Error => "error"
        })
    }
}

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq, EncodeLabelSet)]
struct WriteLabels {
    dataset: DatasetValue,
    stage: WriteStage,
    outcome: WriteOutcome
}

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq, EncodeLabelSet)]
struct EpochFailureLabels {
    dataset: DatasetValue,
    reason: &'static str,
    cause: &'static str
}

static DATASET_EPOCH_FAILURES: LazyLock<Family<EpochFailureLabels, Counter>> = LazyLock::new(Default::default);

pub(crate) fn report_dataset_epoch_failure(dataset_id: DatasetId, err: &anyhow::Error) {
    // Never label by message — it carries block numbers and hashes. `cause` splits the fork class
    // by `UnapplicableFork::reason`: a stale-ingest refusal that self-heals next epoch and a source
    // rewriting finalized history are otherwise indistinguishable here.
    let fork = err.chain().find_map(|e| e.downcast_ref::<UnapplicableFork>());
    let (reason, cause) = match fork {
        Some(fork) => ("unapplicable_fork", fork.reason.as_str()),
        None if err
            .chain()
            .any(|e| e.is::<DataAvailabilityChangedDuringFinalizedReplay>()) =>
        {
            ("other", "data_availability_changed_during_finalized_replay")
        }
        None => ("other", "unspecified")
    };
    DATASET_EPOCH_FAILURES
        .get_or_create(&EpochFailureLabels {
            dataset: DatasetValue(dataset_id),
            reason,
            cause
        })
        .inc();
}

static WRITE_DURATION: LazyLock<Family<WriteLabels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(buckets(0.0001, 28))));

pub(crate) fn report_write_duration(dataset_id: DatasetId, stage: WriteStage, duration: Duration, success: bool) {
    let labels = WriteLabels {
        dataset: DatasetValue(dataset_id),
        stage,
        outcome: if success {
            WriteOutcome::Success
        } else {
            WriteOutcome::Error
        }
    };
    WRITE_DURATION.get_or_create(&labels).observe(duration.as_secs_f64());
}

pub(crate) fn report_hash_index_write_metrics(dataset_id: DatasetId, metrics: &HashIndexWriteMetrics, success: bool) {
    if let Some(duration) = metrics.block_hash_index_duration() {
        report_write_duration(dataset_id, WriteStage::BlockHashIndex, duration, success);
    }
    if let Some(duration) = metrics.transaction_hash_index_duration() {
        report_write_duration(dataset_id, WriteStage::TransactionHashIndex, duration, success);
    }
}

pub(crate) fn report_withheld_flush(dataset_id: DatasetId) {
    INGEST_WITHHELD_FLUSHES.get_or_create(&dataset_label!(dataset_id)).inc();
}

/// The block a fork replay must reach before it may emit a chunk, `None` once it has. Set where the
/// floor is *set*, not at a flush attempt: a source stopping below the floor never reaches one, and
/// that stall is otherwise invisible (GAP-43). Alert on
/// `min_over_time(hotblocks_ingest_flush_floor[10m]) >= 0`.
pub(crate) fn report_flush_floor(dataset_id: DatasetId, floor: Option<BlockNumber>) {
    INGEST_FLUSH_FLOOR
        .get_or_create(&dataset_label!(dataset_id))
        .set(floor.map_or(-1, |block| i64::try_from(block).unwrap_or(i64::MAX)));
}

/// What a dataset's ingest task is doing at a given moment.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum IngestPhase {
    /// Awaiting the source; not counted.
    Waiting,
    /// Polling the source (which decompresses, splits and parses its responses there) or
    /// handling the event it yielded.
    Busy,
    /// Blocked on the write side.
    WriteWait
}

/// Per-dataset time totals. They outlive the ingest task, so a restart does not reset them.
struct IngestTime {
    /// The clock that may move this dataset's phase; a superseded task's clock may not.
    owner: u64,
    phase: IngestPhase,
    since: Instant,
    busy: f64,
    write_wait: f64
}

impl IngestTime {
    fn enter(&mut self, phase: IngestPhase, now: Instant) -> IngestPhase {
        let elapsed = now.saturating_duration_since(self.since).as_secs_f64();
        match self.phase {
            IngestPhase::Waiting => {}
            IngestPhase::Busy => self.busy += elapsed,
            IngestPhase::WriteWait => self.write_wait += elapsed
        }
        self.since = now;
        std::mem::replace(&mut self.phase, phase)
    }

    /// Busy and write-wait seconds as of `now`, the phase in progress included: a long event or
    /// wait accrues at every scrape instead of landing in one jump when it ends.
    fn totals(&self, now: Instant) -> (f64, f64) {
        let elapsed = now.saturating_duration_since(self.since).as_secs_f64();
        match self.phase {
            IngestPhase::Waiting => (self.busy, self.write_wait),
            IngestPhase::Busy => (self.busy + elapsed, self.write_wait),
            IngestPhase::WriteWait => (self.busy, self.write_wait + elapsed)
        }
    }
}

static INGEST_TIME: LazyLock<Mutex<BTreeMap<DatasetId, Arc<Mutex<IngestTime>>>>> = LazyLock::new(Default::default);
static INGEST_CLOCK_OWNERS: AtomicU64 = AtomicU64::new(0);

/// Where a dataset's ingest task spends its wall-clock time. The task is one serial pipeline
/// (poll the source, push the block into the chunk builder, finish a chunk, hand it to the write
/// side), so `rate(hotblocks_ingest_busy_seconds_total[..])` is the fraction of time it is
/// working: near 1 it is saturated, whatever the process's total CPU says. The rest is waiting --
/// on the source, or on the write side (`hotblocks_ingest_write_wait_seconds_total`).
///
/// A new clock for a dataset takes over from the previous one, whose later moves are ignored: an
/// aborted task may be dropped after its replacement has started.
pub(crate) struct IngestClock {
    owner: u64,
    time: Arc<Mutex<IngestTime>>
}

impl IngestClock {
    pub(crate) fn new(dataset_id: DatasetId) -> Self {
        let owner = INGEST_CLOCK_OWNERS.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let time = INGEST_TIME
            .lock()
            .entry(dataset_id)
            .or_insert_with(|| {
                Arc::new(Mutex::new(IngestTime {
                    owner,
                    phase: IngestPhase::Waiting,
                    since: now,
                    busy: 0.0,
                    write_wait: 0.0
                }))
            })
            .clone();
        {
            let mut time = time.lock();
            time.enter(IngestPhase::Waiting, now);
            time.owner = owner;
        }
        Self { owner, time }
    }

    /// Switches to `phase`, crediting the time since the last switch to the phase being left,
    /// which is returned.
    pub(crate) fn enter(&self, phase: IngestPhase) -> IngestPhase {
        let mut time = self.time.lock();
        if time.owner != self.owner {
            return phase;
        }
        time.enter(phase, Instant::now())
    }
}

impl Drop for IngestClock {
    fn drop(&mut self) {
        self.enter(IngestPhase::Waiting);
    }
}

/// Reads a dataset's ingest time totals the way a scrape does.
#[cfg(test)]
pub(crate) struct IngestTimeProbe(pub DatasetId);

#[cfg(test)]
impl IngestTimeProbe {
    fn totals(&self) -> (f64, f64) {
        INGEST_TIME
            .lock()
            .get(&self.0)
            .map_or((0.0, 0.0), |time| time.lock().totals(Instant::now()))
    }

    pub(crate) fn busy_seconds(&self) -> f64 {
        self.totals().0
    }

    pub(crate) fn write_wait_seconds(&self) -> f64 {
        self.totals().1
    }
}

const INGEST_BUSY_HELP: &str = "Wall-clock time the dataset's ingest task spent working: polling its sources \
     (response decompression, line splitting and block parsing happen there, including blocks \
     of other sources that are then discarded) and handling what they yield (pushing blocks into \
     the chunk builder, spills to disk, finishing chunks, fork resets). Not CPU time, and not \
     time waiting on the source or the write side. The task is serial, so its rate is the busy \
     fraction; near 1 ingest cannot keep up with a faster chain. Work in progress is included \
     at every scrape. Time between a wake-up and the task actually being polled counts as \
     waiting, so with starved runtime workers ingest can lag at a low busy fraction";
const INGEST_WRITE_WAIT_HELP: &str = "Wall-clock time the dataset's ingest task spent blocked on the write side: \
     handing over a finished chunk or finalized head, or waiting for a fork's rollback point. A \
     wait in progress is included at every scrape, and so is any delay before the runtime polls \
     the task again once the write side is ready";

struct IngestTimeCollector;

impl std::fmt::Debug for IngestTimeCollector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IngestTimeCollector")
    }
}

impl Collector for IngestTimeCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let now = Instant::now();
        let totals: Vec<(DatasetId, (f64, f64))> = INGEST_TIME
            .lock()
            .iter()
            .map(|(dataset_id, time)| (*dataset_id, time.lock().totals(now)))
            .collect();

        let mut busy = encoder.encode_descriptor(
            "hotblocks_ingest_busy_seconds",
            INGEST_BUSY_HELP,
            None,
            MetricType::Counter
        )?;
        for (dataset_id, (seconds, _)) in &totals {
            busy.encode_family(&dataset_label!(*dataset_id))?
                .encode_counter::<NoLabelSet, f64, u64>(seconds, None)?;
        }

        let mut write_wait = encoder.encode_descriptor(
            "hotblocks_ingest_write_wait_seconds",
            INGEST_WRITE_WAIT_HELP,
            None,
            MetricType::Counter
        )?;
        for (dataset_id, (_, seconds)) in &totals {
            write_wait
                .encode_family(&dataset_label!(*dataset_id))?
                .encode_counter::<NoLabelSet, f64, u64>(seconds, None)?;
        }
        Ok(())
    }
}

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq)]
pub(crate) enum ShadowOutcome {
    Match,
    Mismatch,
    LegacyError,
    NewError,
    BothError,
    Skipped
}

impl ShadowOutcome {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Match => "match",
            Self::Mismatch => "mismatch",
            Self::LegacyError => "legacy_error",
            Self::NewError => "new_error",
            Self::BothError => "both_error",
            Self::Skipped => "skipped"
        }
    }
}

/// The engine whose time is over the slow ratio and margin of the other's.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum ShadowSlower {
    Legacy,
    New
}

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq, EncodeLabelSet)]
struct ShadowRunLabels {
    dataset: DatasetValue,
    outcome: &'static str
}

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq, EncodeLabelSet)]
struct ShadowEngineLabels {
    dataset: DatasetValue,
    engine: &'static str
}

static SHADOW_QUERIES: LazyLock<Family<DatasetLabel, Counter>> = LazyLock::new(Default::default);
static SHADOW_RUNS: LazyLock<Family<ShadowRunLabels, Counter>> = LazyLock::new(Default::default);
static SHADOW_SLOW_RUNS: LazyLock<Family<DatasetLabel, Counter>> = LazyLock::new(Default::default);
static SHADOW_LEGACY_SLOW_RUNS: LazyLock<Family<DatasetLabel, Counter>> = LazyLock::new(Default::default);
static SHADOW_RUN_DURATION: LazyLock<Family<ShadowEngineLabels, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(buckets(0.0001, 24))));
static SHADOW_PERCENT: LazyLock<Gauge<f64, std::sync::atomic::AtomicU64>> = LazyLock::new(Default::default);
static SHADOW_IN_FLIGHT: LazyLock<Gauge> = LazyLock::new(Default::default);

pub(crate) fn report_shadow_query(dataset_id: DatasetId) {
    SHADOW_QUERIES.get_or_create(&dataset_label!(dataset_id)).inc();
}

pub(crate) fn report_shadow_run(dataset_id: DatasetId, outcome: ShadowOutcome) {
    let labels = ShadowRunLabels {
        dataset: DatasetValue(dataset_id),
        outcome: outcome.as_str()
    };
    SHADOW_RUNS.get_or_create(&labels).inc();
}

pub(crate) fn report_shadow_timing(
    dataset_id: DatasetId,
    legacy: Duration,
    new: Duration,
    slower: Option<ShadowSlower>
) {
    for (engine, duration) in [("legacy", legacy), ("new", new)] {
        let labels = ShadowEngineLabels {
            dataset: DatasetValue(dataset_id),
            engine
        };
        SHADOW_RUN_DURATION
            .get_or_create(&labels)
            .observe(duration.as_secs_f64());
    }
    let slow_runs = match slower {
        Some(ShadowSlower::New) => &SHADOW_SLOW_RUNS,
        Some(ShadowSlower::Legacy) => &SHADOW_LEGACY_SLOW_RUNS,
        None => return
    };
    slow_runs.get_or_create(&dataset_label!(dataset_id)).inc();
}

pub(crate) fn set_shadow_percent(percent: f64) {
    SHADOW_PERCENT.set(percent);
}

pub(crate) fn report_shadow_run_started() {
    SHADOW_IN_FLIGHT.inc();
}

pub(crate) fn report_shadow_run_finished() {
    SHADOW_IN_FLIGHT.dec();
}

/// The `QuerySlot::run` call site of a query task.
#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq)]
pub(crate) enum QueryStep {
    /// Compiles a new-engine query before it waits for the head.
    Compile,
    /// Opens the response stream.
    First,
    /// Fills the buffer for the next data pack of an open stream.
    Next
}

impl QueryStep {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Compile => "compile",
            Self::First => "first",
            Self::Next => "next"
        }
    }
}

impl EncodeLabelValue for QueryStep {
    fn encode(&self, encoder: &mut LabelValueEncoder) -> Result<(), std::fmt::Error> {
        encoder.write_str(self.as_str())
    }
}

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq, EncodeLabelSet)]
struct QueryStepLabel {
    step: QueryStep
}

static QUERY_TASK_QUEUE_DURATION: LazyLock<Family<QueryStepLabel, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(0.0001, 2.0, 18))));
static QUERY_TASK_RUN_DURATION: LazyLock<Family<QueryStepLabel, Histogram>> =
    LazyLock::new(|| Family::new_with_constructor(|| Histogram::new(exponential_buckets(0.0001, 2.0, 18))));
static QUERY_TASKS_QUEUED: LazyLock<Gauge> = LazyLock::new(Default::default);
static QUERY_THREAD_PER_TASK: LazyLock<Gauge> = LazyLock::new(Default::default);
static QUERY_SLOW_TASKS: LazyLock<Family<Labels, Counter>> = LazyLock::new(Default::default);

pub(crate) fn set_query_thread_per_task(on: bool) {
    QUERY_THREAD_PER_TASK.set(on as i64);
}

pub(crate) fn report_query_task_spawned() {
    QUERY_TASKS_QUEUED.inc();
}

pub(crate) fn report_query_task_started(step: QueryStep, queued: Duration) {
    QUERY_TASKS_QUEUED.dec();
    QUERY_TASK_QUEUE_DURATION
        .get_or_create(&QueryStepLabel { step })
        .observe(queued.as_secs_f64());
}

pub(crate) fn report_query_task_finished(step: QueryStep, ran: Duration) {
    QUERY_TASK_RUN_DURATION
        .get_or_create(&QueryStepLabel { step })
        .observe(ran.as_secs_f64());
}

pub(crate) fn report_slow_query_task(dataset_id: DatasetId, client_id: &ClientId, step: QueryStep) {
    let labels = vec![
        ("client_id", client_id.as_str().to_owned()),
        ("dataset_name", dataset_id.as_str().to_owned()),
        ("step", step.as_str().to_owned()),
    ];
    QUERY_SLOW_TASKS.get_or_create(&labels).inc();
}

pub fn report_query_too_many_tasks_error() {
    QUERY_ERROR_TOO_MANY_TASKS.inc();
}

pub fn report_query_too_many_data_waiters_error() {
    QUERY_ERROR_TOO_MANY_DATA_WAITERS.inc();
}

pub fn report_query_worker_panic() {
    QUERY_ERROR_WORKER_PANIC.inc();
}

pub fn report_http_response(labels: &Vec<(&'static str, String)>, to_first_byte: Duration) {
    HTTP_STATUS.get_or_create(&labels).inc();
    HTTP_TTFB.get_or_create(&labels).observe(to_first_byte.as_secs_f64());
}

#[derive(Debug)]
pub struct DatasetMetricsCollector {
    pub db: DBRef,
    pub datasets: Vec<DatasetId>
}

impl Collector for DatasetMetricsCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let db = self.db.snapshot();

        for dataset_id in self.datasets.iter().copied() {
            if let Err(err) = collect_dataset_metrics(&mut encoder, &db, dataset_id) {
                return if err.is::<std::fmt::Error>() {
                    Err(err.downcast().unwrap())
                } else {
                    // subsequent metric collection most likely will fail as well,
                    // hence let's terminate metric collection entirely
                    error!(
                        err =? err,
                        "failed to collect metrics for dataset {}",
                        dataset_id
                    );
                    Ok(())
                };
            }
        }

        Ok(())
    }
}

fn collect_dataset_metrics(
    encoder: &mut DescriptorEncoder,
    db: &ReadSnapshot,
    dataset_id: DatasetId
) -> anyhow::Result<()> {
    let Some(label) = db.get_label(dataset_id)? else {
        return Ok(());
    };

    let Some(first_chunk) = db.get_first_chunk(dataset_id)? else {
        return Ok(());
    };

    let Some(last_chunk) = db.get_last_chunk(dataset_id)? else {
        bail!("first chunk exists, while last does not")
    };

    encoder
        .encode_descriptor("hotblocks_first_block", "First block", None, MetricType::Gauge)?
        .encode_family(&dataset_label!(dataset_id))?
        .encode_gauge(&first_chunk.first_block())?;

    encoder
        .encode_descriptor("hotblocks_last_block", "Last block", None, MetricType::Gauge)?
        .encode_family(&dataset_label!(dataset_id))?
        .encode_gauge(&last_chunk.last_block())?;

    encoder
        .encode_descriptor(
            "hotblocks_last_block_timestamp_ms",
            "Timestamp of the last block",
            None,
            MetricType::Gauge
        )?
        .encode_family(&dataset_label!(dataset_id))?
        .encode_gauge(&last_chunk.last_block_time().unwrap_or(0))?;

    encoder
        .encode_descriptor(
            "hotblocks_last_finalized_block",
            "Last finalized block",
            None,
            MetricType::Gauge
        )?
        .encode_family(&dataset_label!(dataset_id))?
        .encode_gauge(&label.finalized_head().map_or(0, |h| h.number))?;

    Ok(())
}

/// RocksDB write-pressure and maintenance gauges collected from intrinsic properties.
///
/// Property reads happen only during a Prometheus scrape and do not require RocksDB's
/// optional statistics collection. Labels are bounded by the configured column
/// families.
#[derive(Debug)]
pub struct RocksDbCollector {
    pub db: DBRef
}

#[derive(Copy, Clone)]
enum PropertyMetricType {
    Gauge,
    Counter
}

impl PropertyMetricType {
    const fn metric_type(self) -> MetricType {
        match self {
            Self::Gauge => MetricType::Gauge,
            Self::Counter => MetricType::Counter
        }
    }
}

struct RocksDbPropertyMetric {
    metric: &'static str,
    help: &'static str,
    property: &'static str,
    metric_type: PropertyMetricType
}

// DB-wide properties are exposed through any existing column-family handle.
const ROCKSDB_DB_WIDE: &[RocksDbPropertyMetric] = &[
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_write_stopped",
        help: "1 while RocksDB has hard-stopped all writes",
        property: "rocksdb.is-write-stopped",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_actual_delayed_write_rate_bytes_per_second",
        help: "Current RocksDB soft-stall write rate in bytes per second; 0 when writes are not delayed",
        property: "rocksdb.actual-delayed-write-rate",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_running_compactions",
        help: "Number of RocksDB compactions currently running",
        property: "rocksdb.num-running-compactions",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_running_flushes",
        help: "Number of RocksDB memtable flushes currently running",
        property: "rocksdb.num-running-flushes",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_snapshots",
        help: "Number of unreleased RocksDB snapshots",
        property: "rocksdb.num-snapshots",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_oldest_snapshot_time_seconds",
        help: "Unix timestamp of the oldest unreleased RocksDB snapshot; 0 when none exist",
        property: "rocksdb.oldest-snapshot-time",
        metric_type: PropertyMetricType::Gauge
    }
];

const ROCKSDB_PER_CF: &[RocksDbPropertyMetric] = &[
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_files_at_level0",
        help: "Number of RocksDB SST files at level 0",
        property: "rocksdb.num-files-at-level0",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_pending_compaction_bytes",
        help: "Estimated bytes RocksDB must compact to bring levels under their targets",
        property: "rocksdb.estimate-pending-compaction-bytes",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_compaction_pending",
        help: "1 when RocksDB has determined that a column family needs compaction",
        property: "rocksdb.compaction-pending",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_immutable_memtables",
        help: "Number of immutable RocksDB memtables waiting to be flushed",
        property: "rocksdb.num-immutable-mem-table",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_memtable_flush_pending",
        help: "1 while a RocksDB memtable flush is pending",
        property: "rocksdb.mem-table-flush-pending",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_memtable_bytes",
        help: "Approximate bytes in active and unflushed immutable RocksDB memtables",
        property: "rocksdb.cur-size-all-mem-tables",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_estimated_keys",
        help: "Estimated live keys in a RocksDB column family, including memtables and SST files",
        property: "rocksdb.estimate-num-keys",
        metric_type: PropertyMetricType::Gauge
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_background_errors",
        help: "Accumulated RocksDB background flush and compaction errors",
        property: "rocksdb.background-errors",
        metric_type: PropertyMetricType::Counter
    },
    RocksDbPropertyMetric {
        metric: "hotblocks_rocksdb_live_sst_files_bytes",
        help: "Bytes in RocksDB SST files belonging to the current LSM version",
        property: "rocksdb.live-sst-files-size",
        metric_type: PropertyMetricType::Gauge
    }
];

const ROCKSDB_COLUMN_FAMILIES: &[&str] = &[
    CF_DATASETS,
    CF_CHUNKS,
    CF_TABLES,
    CF_DIRTY_TABLES,
    CF_DELETED_TABLES,
    CF_BLOCK_HASHES,
    CF_TRANSACTION_HASHES
];

#[derive(Copy, Clone, Hash, Debug, Eq, PartialEq, EncodeLabelSet)]
struct ColumnFamilyLabel {
    cf: &'static str
}

impl Collector for RocksDbCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        match collect_rocksdb_metrics(&mut encoder, &self.db) {
            Ok(()) => Ok(()),
            Err(err) => match err.downcast::<std::fmt::Error>() {
                Ok(err) => Err(err),
                Err(err) => {
                    error!(error =? err, "failed to collect RocksDB metrics");
                    Ok(())
                }
            }
        }
    }
}

fn collect_rocksdb_metrics(encoder: &mut DescriptorEncoder, db: &DBRef) -> anyhow::Result<()> {
    for spec in ROCKSDB_DB_WIDE {
        let Some(value) = db.get_int_property(CF_TABLES, spec.property)? else {
            continue;
        };

        encoder
            .encode_descriptor(spec.metric, spec.help, None, spec.metric_type.metric_type())?
            .encode_gauge(&value)?;
    }

    for spec in ROCKSDB_PER_CF {
        let mut metric = encoder.encode_descriptor(spec.metric, spec.help, None, spec.metric_type.metric_type())?;

        for &cf in ROCKSDB_COLUMN_FAMILIES {
            let Some(value) = db.get_int_property(cf, spec.property)? else {
                continue;
            };

            let label = ColumnFamilyLabel { cf };
            let mut sample = metric.encode_family(&label)?;
            match spec.metric_type {
                PropertyMetricType::Gauge => sample.encode_gauge(&value)?,
                PropertyMetricType::Counter => sample.encode_counter::<ColumnFamilyLabel, u64, u64>(&value, None)?
            }
        }
    }

    Ok(())
}

pub fn build_metrics_registry() -> Registry {
    let mut top_registry = Registry::default();
    let registry = top_registry.sub_registry_with_prefix("hotblocks");

    registry.register(
        "query_error_too_many_tasks",
        "Number of query tasks rejected due to task queue overflow",
        QUERY_ERROR_TOO_MANY_TASKS.clone()
    );

    registry.register(
        "query_error_too_many_data_waiters",
        "Number of queries rejected, because data is not yet available and there are too many data waiters",
        QUERY_ERROR_TOO_MANY_DATA_WAITERS.clone()
    );

    registry.register(
        "query_error_worker_panic",
        "Number of query worker panics that aborted an in-flight response stream",
        QUERY_ERROR_WORKER_PANIC.clone()
    );

    registry.register(
        "ingest_source_errors",
        "Upstream data source ingestion errors, by source endpoint (host:port/path) and kind \
         (connect/timeout/http/decode/io/request/other). Covers both the pre-ingest head probe \
         and the stream loop",
        sqd_data_source::metrics::INGEST_SOURCE_ERRORS.clone()
    );

    registry.register(
        "ingest_fork_signals",
        "Fork signals from upstream data sources, by source endpoint and whether the source \
         held the contested position (standing=at_tip) or contested one above its own tip \
         (standing=above_tip). GAP-21: an honest source can also land in above_tip when its \
         hint window misses the parent across a hole wider than 100 positions",
        sqd_data_source::metrics::INGEST_FORK_SIGNALS.clone()
    );

    registry.register(
        "ingest_fork_consensus_duration_seconds",
        "Time from the first upstream fork signal until fork consensus, by decision path \
         (majority/all_active/timeout)",
        sqd_data_source::metrics::INGEST_FORK_CONSENSUS_DURATION.clone()
    );

    registry.register(
        "dataset_epoch_failures",
        "Dataset update task failures, by dataset and cause; each one parks ingestion for \
         60s before a full restart. reason=unapplicable_fork is a divergence reaching below \
         finalized data, and cause names which one (below_retained_window, \
         rewrites_finalized_history, finality_contradicts_chunk, ...)",
        DATASET_EPOCH_FAILURES.clone()
    );

    registry.register("http_status", "Number of sent HTTP responses", HTTP_STATUS.clone());
    registry.register(
        "http_seconds_to_first_byte",
        "Time to first byte of HTTP responses",
        HTTP_TTFB.clone()
    );
    registry.register(
        "write_duration_seconds",
        "Write-pipeline stage duration; hash-index stages are nested within commit or retention",
        WRITE_DURATION.clone()
    );

    registry.register("stream_bytes", "Number of bytes per stream", STREAM_BYTES.clone());
    registry.register("stream_blocks", "Number of blocks per stream", STREAM_BLOCKS.clone());
    registry.register("stream_chunks", "Number of chunks per stream", STREAM_CHUNKS.clone());
    registry.register(
        "stream_bytes_per_second",
        "Completed streams bandwidth",
        STREAM_BYTES_PER_SECOND.clone()
    );
    registry.register(
        "stream_blocks_per_second",
        "Completed streams speed in blocks",
        STREAM_BLOCKS_PER_SECOND.clone()
    );
    registry.register(
        "stream_duration_seconds",
        "Durations of completed streams",
        STREAM_DURATIONS.clone()
    );
    registry.register(
        "queried_blocks",
        "Number of blocks per running query",
        QUERIED_BLOCKS.clone()
    );
    registry.register(
        "queried_chunks",
        "Number of chunks per running query",
        QUERIED_CHUNKS.clone()
    );
    registry.register(
        "completed_queries",
        "Number of completed queries",
        COMPLETED_QUERIES.clone()
    );
    registry.register(
        "query_task_queue_seconds",
        "Time a query task waited in the query pool's queue before a worker took it, by step \
         (first opens a stream, next fills each later data pack)",
        QUERY_TASK_QUEUE_DURATION.clone()
    );
    registry.register(
        "query_task_run_seconds",
        "Time a query task held a query pool worker, by step",
        QUERY_TASK_RUN_DURATION.clone()
    );
    registry.register(
        "query_tasks_queued",
        "Query tasks waiting in the query pool's queue; active_queries minus this is the number \
         of running tasks",
        QUERY_TASKS_QUEUED.clone()
    );
    registry.register(
        "query_thread_per_task",
        "1 when new query tasks run on a single thread each, 0 when they share the query pool",
        QUERY_THREAD_PER_TASK.clone()
    );
    registry.register(
        "query_slow_tasks",
        "Query tasks that held a query pool worker longer than the slow-task threshold, not \
         counting other tasks the worker ran inside them, by dataset, client and step",
        QUERY_SLOW_TASKS.clone()
    );
    registry.register(
        "shadow_queries",
        "Queries sampled for the new query engine's shadow comparison",
        SHADOW_QUERIES.clone()
    );
    registry.register(
        "shadow_runs",
        "Chunks of shadowed queries run by both engines, by outcome: match, mismatch (values \
         differ), legacy_error or new_error (only that engine failed), both_error, or skipped \
         (every shadow slot was taken)",
        SHADOW_RUNS.clone()
    );
    registry.register(
        "shadow_slow_runs",
        "Shadow runs where the new engine exceeded the slow ratio and margin",
        SHADOW_SLOW_RUNS.clone()
    );
    registry.register(
        "shadow_legacy_slow_runs",
        "Shadow runs where the legacy engine exceeded the slow ratio and margin",
        SHADOW_LEGACY_SLOW_RUNS.clone()
    );
    registry.register(
        "shadow_run_duration_seconds",
        "Time each engine took to answer one chunk of a shadowed query",
        SHADOW_RUN_DURATION.clone()
    );
    registry.register(
        "shadow_percent",
        "Share of queries sampled for the shadow comparison, in percent",
        SHADOW_PERCENT.clone()
    );
    registry.register(
        "shadow_in_flight",
        "Shadow runs started and not yet counted in shadow_runs",
        SHADOW_IN_FLIGHT.clone()
    );
    registry.register(
        "ingest_withheld_flushes",
        "Fork replays whose chunk was held back until it covered the finalized head",
        INGEST_WITHHELD_FLUSHES.clone()
    );
    registry.register(
        "ingest_flush_floor",
        "Block a fork replay must still reach before it may emit a chunk; -1 when none is \
         pending. Non-negative for long means the replay is not getting there -- a source stopped \
         below the floor is otherwise only visible as a stale last-block timestamp",
        INGEST_FLUSH_FLOOR.clone()
    );
    top_registry.register_collector(Box::new(IngestTimeCollector));

    top_registry
}

impl Collector for QueryExecutorCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let active_queries = self.get_active_queries();

        encoder
            .encode_descriptor(
                "hotblocks_active_queries",
                "Number of currently active queries",
                None,
                MetricType::Gauge
            )?
            .encode_gauge(&active_queries)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering}
        },
        thread,
        time::{Duration, Instant}
    };

    use sqd_storage::db::{Chunk, DatabaseSettings, DatasetId, DatasetKind};

    use super::*;
    use crate::errors::{DataAvailabilityChangedDuringFinalizedReplay, UnapplicableForkReason};

    #[test]
    fn write_duration_exposes_bounded_stage_and_outcome_labels() {
        let dataset_id = DatasetId::from_str("write-metrics-test");
        let stages = [
            WriteStage::Prepare,
            WriteStage::Tables,
            WriteStage::Commit,
            WriteStage::Retention,
            WriteStage::BlockHashIndex,
            WriteStage::TransactionHashIndex
        ];

        for stage in stages {
            report_write_duration(dataset_id, stage, Duration::from_millis(1), true);
        }
        report_write_duration(dataset_id, WriteStage::Commit, Duration::from_millis(2), false);

        let registry = build_metrics_registry();
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &registry).unwrap();

        for stage in stages {
            assert!(
                output.lines().any(|line| {
                    line.starts_with("hotblocks_write_duration_seconds_count")
                        && line.contains("dataset=\"write-metrics-test\"")
                        && line.contains(&format!("stage=\"{}\"", stage.as_str()))
                        && line.contains("outcome=\"success\"")
                }),
                "missing successful {} stage:\n{output}",
                stage.as_str()
            );
        }
        assert!(
            output.lines().any(|line| {
                line.starts_with("hotblocks_write_duration_seconds_count")
                    && line.contains("dataset=\"write-metrics-test\"")
                    && line.contains("stage=\"commit\"")
                    && line.contains("outcome=\"error\"")
            }),
            "missing error outcome:\n{output}"
        );
    }

    // `cause` separates refusals inside the `unapplicable_fork` class, without admitting a block
    // number or hash into a label.
    #[test]
    fn epoch_failure_splits_the_fork_bucket_by_cause() {
        let dataset_id = DatasetId::from_str("epoch-failure-test");

        report_dataset_epoch_failure(
            dataset_id,
            &anyhow::Error::new(UnapplicableFork {
                reason: UnapplicableForkReason::BelowRetainedWindow
            })
            .context("chunk 0-9 starts below window start 6")
        );
        report_dataset_epoch_failure(
            dataset_id,
            &anyhow::Error::new(UnapplicableFork {
                reason: UnapplicableForkReason::StaleRollbackBoundary
            })
            .context("chunk 6-9 starts inside compacted chunk 0-9")
        );
        report_dataset_epoch_failure(
            dataset_id,
            &anyhow::Error::new(DataAvailabilityChangedDuringFinalizedReplay { block_number: 42 })
        );
        report_dataset_epoch_failure(dataset_id, &anyhow::anyhow!("storage transaction failed"));

        let registry = build_metrics_registry();
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &registry).unwrap();

        let epoch_failures = output
            .lines()
            .filter(|line| line.starts_with("hotblocks_dataset_epoch_failures_total"))
            .filter(|line| line.contains("dataset=\"epoch-failure-test\""))
            .collect::<Vec<_>>();
        assert!(
            epoch_failures
                .iter()
                .any(|line| line.contains("reason=\"unapplicable_fork\"")
                    && line.contains("cause=\"below_retained_window\"")),
            "missing fork cause:\n{output}"
        );
        assert!(
            epoch_failures
                .iter()
                .any(|line| line.contains("reason=\"unapplicable_fork\"")
                    && line.contains("cause=\"stale_rollback_boundary\"")),
            "missing stale-boundary cause:\n{output}"
        );
        assert!(
            epoch_failures.iter().any(|line| {
                line.contains("reason=\"other\"")
                    && line.contains("cause=\"data_availability_changed_during_finalized_replay\"")
            }),
            "missing data-availability cause:\n{output}"
        );
        assert!(
            epoch_failures
                .iter()
                .any(|line| line.contains("reason=\"other\"") && line.contains("cause=\"unspecified\"")),
            "missing non-fork failure:\n{output}"
        );
        assert!(
            !output.contains("window start 6") && !output.contains("compacted chunk 0-9"),
            "the error message reached a label:\n{output}"
        );
    }

    // GAP-43: a source stopping below the floor never reaches a flush, so the counter and warning
    // stay silent. The pending floor does not depend on a flush being tried.
    #[test]
    fn flush_floor_gauge_holds_a_pending_replay() {
        let dataset_id = DatasetId::from_str("flush-floor-test");
        let floor_line = |output: &str| -> String {
            output
                .lines()
                .find(|line| line.starts_with("hotblocks_ingest_flush_floor") && line.contains("flush-floor-test"))
                .unwrap_or_else(|| panic!("no flush floor series:\n{output}"))
                .to_string()
        };

        report_flush_floor(dataset_id, Some(1234));
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &build_metrics_registry()).unwrap();
        assert!(floor_line(&output).ends_with(" 1234"), "{}", floor_line(&output));

        report_flush_floor(dataset_id, Some(0));
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &build_metrics_registry()).unwrap();
        assert!(floor_line(&output).ends_with(" 0"), "{}", floor_line(&output));

        report_flush_floor(dataset_id, None);
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &build_metrics_registry()).unwrap();
        assert!(floor_line(&output).ends_with(" -1"), "{}", floor_line(&output));
    }

    #[test]
    fn ingest_time_credits_each_phase_and_includes_the_one_in_progress() {
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        let mut time = IngestTime {
            owner: 0,
            phase: IngestPhase::Waiting,
            since: t0,
            busy: 0.0,
            write_wait: 0.0
        };

        assert_eq!(time.enter(IngestPhase::Busy, at(1000)), IngestPhase::Waiting);
        assert_eq!(time.totals(at(2500)), (1.5, 0.0), "a busy phase in progress accrues");
        assert_eq!(time.enter(IngestPhase::WriteWait, at(2750)), IngestPhase::Busy);
        assert_eq!(time.totals(at(3250)), (1.75, 0.5), "a write wait in progress accrues");
        assert_eq!(time.enter(IngestPhase::Waiting, at(3500)), IngestPhase::WriteWait);
        assert_eq!(
            time.totals(at(9000)),
            (1.75, 0.75),
            "waiting on the source is not counted"
        );
    }

    #[test]
    fn a_superseded_ingest_clock_no_longer_moves_the_phase() {
        let dataset_id = DatasetId::from_str("ingest-clock-owner-test");
        let old = IngestClock::new(dataset_id);
        old.enter(IngestPhase::Busy);
        let new = IngestClock::new(dataset_id);
        new.enter(IngestPhase::WriteWait);
        // The aborted task's clock is dropped after its replacement started.
        drop(old);
        assert_eq!(
            new.time.lock().phase,
            IngestPhase::WriteWait,
            "the old clock reset its replacement's phase"
        );
    }

    #[test]
    fn ingest_time_is_exposed_per_dataset_in_seconds_while_in_progress() {
        let dataset_id = DatasetId::from_str("ingest-time-test");
        let clock = IngestClock::new(dataset_id);
        clock.enter(IngestPhase::Busy);
        thread::sleep(Duration::from_millis(20));

        let scrape = || {
            let mut output = String::new();
            prometheus_client::encoding::text::encode(&mut output, &build_metrics_registry()).unwrap();
            output
        };
        let value = |output: &str, metric: &str| -> f64 {
            output
                .lines()
                .find(|line| line.starts_with(metric) && line.contains("dataset=\"ingest-time-test\""))
                .unwrap_or_else(|| panic!("no {metric} series:\n{output}"))
                .rsplit_once(' ')
                .unwrap()
                .1
                .parse()
                .unwrap()
        };

        let first = scrape();
        assert!(
            first.contains("# TYPE hotblocks_ingest_busy_seconds counter"),
            "{first}"
        );
        assert!(
            first.contains("# TYPE hotblocks_ingest_write_wait_seconds counter"),
            "{first}"
        );
        let busy = value(&first, "hotblocks_ingest_busy_seconds_total{");
        assert!(busy >= 0.02, "the busy phase in progress is not exposed: {busy}");
        assert_eq!(value(&first, "hotblocks_ingest_write_wait_seconds_total{"), 0.0);

        thread::sleep(Duration::from_millis(20));
        let later = value(&scrape(), "hotblocks_ingest_busy_seconds_total{");
        assert!(
            later >= busy + 0.02,
            "busy did not advance between scrapes: {busy} -> {later}"
        );
    }

    #[test]
    fn rocksdb_collector_exposes_global_and_per_cf_properties() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(DatabaseSettings::default().open(dir.path()).unwrap());
        let mut registry = Registry::default();
        registry.register_collector(Box::new(RocksDbCollector { db }));

        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &registry).unwrap();

        for spec in ROCKSDB_DB_WIDE {
            assert_metric_exposed(&output, spec.metric);
        }

        for spec in ROCKSDB_PER_CF {
            assert_metric_exposed(&output, spec.metric);
            for cf in ROCKSDB_COLUMN_FAMILIES {
                let metric = match spec.metric_type {
                    PropertyMetricType::Gauge => spec.metric.to_owned(),
                    PropertyMetricType::Counter => format!("{}_total", spec.metric)
                };
                assert!(
                    output
                        .lines()
                        .any(|line| { line.starts_with(&metric) && line.contains(&format!("cf=\"{cf}\"")) }),
                    "missing {metric} for column family {cf}:\n{output}"
                );
            }
        }
    }

    fn assert_metric_exposed(output: &str, metric: &str) {
        assert!(
            output
                .lines()
                .any(|line| line.starts_with(metric) && !line.starts_with('#')),
            "missing metric {metric}:\n{output}"
        );
    }

    /// Reproducible manual check that continuous Prometheus collection does not create
    /// meaningful contention on RocksDB reads or writes. The scraper intentionally runs
    /// without the production scrape interval, making this a much harsher workload.
    #[test]
    #[ignore = "manual RocksDB metrics overhead benchmark"]
    fn benchmark_rocksdb_metrics_overhead() {
        const PREPARE_WRITES: u64 = 500;
        const MEASURED_WRITES: u64 = 2_000;
        const MEASURED_READS: usize = 20_000;
        const MEASURED_SCRAPES: usize = 1_000;

        let baseline_dir = tempfile::tempdir().unwrap();
        let baseline_db = Arc::new(DatabaseSettings::default().open(baseline_dir.path()).unwrap());
        let stressed_dir = tempfile::tempdir().unwrap();
        let stressed_db = Arc::new(DatabaseSettings::default().open(stressed_dir.path()).unwrap());
        let dataset_id = DatasetId::from_str("metrics-benchmark");
        let dataset_kind = DatasetKind::from_str("benchmark");

        for db in [&baseline_db, &stressed_db] {
            db.create_dataset(dataset_id, dataset_kind).unwrap();
            write_chunks(db, dataset_id, 0, PREPARE_WRITES);
        }

        let scrape_latencies = measure_scrapes(Arc::clone(&baseline_db), MEASURED_SCRAPES);
        let baseline_writes = measure_writes(
            &baseline_db,
            dataset_id,
            PREPARE_WRITES,
            PREPARE_WRITES + MEASURED_WRITES
        );

        let stop = Arc::new(AtomicBool::new(false));
        let scraper = spawn_continuous_scraper(Arc::clone(&stressed_db), Arc::clone(&stop));
        let stressed_writes = measure_writes(
            &stressed_db,
            dataset_id,
            PREPARE_WRITES,
            PREPARE_WRITES + MEASURED_WRITES
        );
        stop.store(true, Ordering::Relaxed);
        let write_scrapes = scraper.join().unwrap();

        let baseline_reads = measure_reads(&baseline_db, dataset_id, MEASURED_READS);
        stop.store(false, Ordering::Relaxed);
        let scraper = spawn_continuous_scraper(Arc::clone(&stressed_db), Arc::clone(&stop));
        let stressed_reads = measure_reads(&stressed_db, dataset_id, MEASURED_READS);
        stop.store(true, Ordering::Relaxed);
        let read_scrapes = scraper.join().unwrap();

        eprintln!("full scrape:        {}", summarize(scrape_latencies));
        eprintln!("writes baseline:    {}", summarize(baseline_writes));
        eprintln!(
            "writes + scraping:  {} ({write_scrapes} concurrent scrapes)",
            summarize(stressed_writes)
        );
        eprintln!("reads baseline:     {}", summarize(baseline_reads));
        eprintln!(
            "reads + scraping:   {} ({read_scrapes} concurrent scrapes)",
            summarize(stressed_reads)
        );
    }

    fn write_chunks(db: &DBRef, dataset_id: DatasetId, from: u64, to: u64) {
        for block in from..to {
            db.insert_chunk(dataset_id, &chunk(block)).unwrap();
        }
    }

    fn measure_writes(db: &DBRef, dataset_id: DatasetId, from: u64, to: u64) -> Vec<Duration> {
        (from..to)
            .map(|block| {
                let started = Instant::now();
                db.insert_chunk(dataset_id, &chunk(block)).unwrap();
                started.elapsed()
            })
            .collect()
    }

    fn measure_reads(db: &DBRef, dataset_id: DatasetId, count: usize) -> Vec<Duration> {
        (0..count)
            .map(|_| {
                let started = Instant::now();
                let snapshot = db.snapshot();
                assert!(snapshot.get_last_chunk(dataset_id).unwrap().is_some());
                started.elapsed()
            })
            .collect()
    }

    fn measure_scrapes(db: DBRef, count: usize) -> Vec<Duration> {
        let mut registry = Registry::default();
        registry.register_collector(Box::new(RocksDbCollector { db }));
        let mut output = String::with_capacity(16 * 1024);

        (0..count)
            .map(|_| {
                output.clear();
                let started = Instant::now();
                prometheus_client::encoding::text::encode(&mut output, &registry).unwrap();
                started.elapsed()
            })
            .collect()
    }

    fn spawn_continuous_scraper(db: DBRef, stop: Arc<AtomicBool>) -> thread::JoinHandle<u64> {
        thread::spawn(move || {
            let mut registry = Registry::default();
            registry.register_collector(Box::new(RocksDbCollector { db }));
            let mut output = String::with_capacity(16 * 1024);
            let mut scrapes = 0;

            while !stop.load(Ordering::Relaxed) {
                output.clear();
                prometheus_client::encoding::text::encode(&mut output, &registry).unwrap();
                scrapes += 1;
            }

            scrapes
        })
    }

    fn chunk(block: u64) -> Chunk {
        Chunk::V0 {
            first_block: block,
            last_block: block,
            last_block_hash: format!("hash-{block}"),
            parent_block_hash: if block == 0 {
                "genesis".to_owned()
            } else {
                format!("hash-{}", block - 1)
            },
            tables: Default::default()
        }
    }

    fn summarize(mut samples: Vec<Duration>) -> String {
        samples.sort_unstable();
        let total: Duration = samples.iter().sum();
        format!(
            "n={}, total={:.3}s, p50={:?}, p95={:?}, p99={:?}, max={:?}",
            samples.len(),
            total.as_secs_f64(),
            percentile(&samples, 50),
            percentile(&samples, 95),
            percentile(&samples, 99),
            samples.last().copied().unwrap_or_default()
        )
    }

    fn percentile(samples: &[Duration], percentile: usize) -> Duration {
        let index = samples.len().saturating_sub(1) * percentile / 100;
        samples[index]
    }
}
