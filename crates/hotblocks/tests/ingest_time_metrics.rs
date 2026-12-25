//! Per-dataset ingest time accounting. The ingest task is a serial pipeline, so it can saturate
//! one thread long before the process's total CPU looks busy, and it keeps up until the moment it
//! falls behind. `hotblocks_ingest_busy_seconds_total` is what shows it coming: its rate is the
//! fraction of time the task spends working. That only holds if waiting is excluded -- a quiet
//! chain must read as idle, not as busy.

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use sqd_hotblocks_harness::{
    chain::Solana,
    driver::Metrics,
    harness::{Harness, HarnessConfig},
    sim::Numbering
};

const START: u64 = 1_000;
const IDLE: Duration = Duration::from_secs(3);

#[tokio::test(flavor = "multi_thread")]
async fn ingest_busy_time_advances_with_blocks_and_not_while_the_source_is_idle() -> Result<()> {
    let mut cfg = HarnessConfig::from_block(env!("CARGO_BIN_EXE_sqd-hotblocks"), Arc::new(Solana), START);
    cfg.numbering = Numbering::Sparse;
    let mut h = Harness::start(cfg).await?;
    let dataset = h.dataset.clone();

    let busy = |metrics: &Metrics| {
        metrics
            .get("hotblocks_ingest_busy_seconds_total", Some(("dataset", &dataset)))
            .context("hotblocks_ingest_busy_seconds_total is not exposed for the dataset")
    };

    h.produce(60)?;
    h.finalize_with_lag(5)?;
    h.settle().await?;

    let metrics = h.client.metrics().await?;
    let after_ingest = busy(&metrics)?;
    assert!(after_ingest > 0.0, "ingesting 60 blocks advanced no busy time");
    assert!(
        metrics
            .get("hotblocks_ingest_write_wait_seconds_total", Some(("dataset", &dataset)))
            .is_some(),
        "hotblocks_ingest_write_wait_seconds_total is not exposed for the dataset"
    );

    // The source keeps answering, with nothing new: long-polls that end empty.
    tokio::time::sleep(IDLE).await;
    let idle_busy = busy(&h.client.metrics().await?)? - after_ingest;
    assert!(
        idle_busy < IDLE.as_secs_f64() * 0.05,
        "an idle source was counted as busy: {idle_busy}s of busy time in {IDLE:?} without blocks"
    );

    Ok(())
}
