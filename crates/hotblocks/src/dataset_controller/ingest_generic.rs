use std::{
    fmt::{Display, Formatter},
    future::Future,
    time::{Duration, Instant}
};

use anyhow::ensure;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use sqd_data_core::{BlockChunkBuilder, ChunkProcessor, PreparedChunk};
use sqd_data_source::{DataEvent, DataSource};
use sqd_primitives::{Block, BlockNumber, BlockRef, DataMask, DisplayBlockRefOption};
use sqd_storage::db::DatasetId;
use tracing::{debug, field::valuable, info, warn};

use crate::{
    dataset_controller::write_controller::Rollback,
    errors::DataAvailabilityChangedDuringFinalizedReplay,
    metrics::{IngestTimeCounters, WriteStage, report_withheld_flush, report_write_duration}
};

pub enum IngestMessage {
    FinalizedHead(BlockRef),
    NewChunk(NewChunk),
    Fork {
        prev_blocks: Vec<BlockRef>,
        rollback_sender: tokio::sync::oneshot::Sender<Rollback>
    }
}

pub struct NewChunk {
    pub finalized_head: Option<BlockRef>,
    pub parent_block_hash: String,
    pub first_block: BlockNumber,
    pub last_block: BlockNumber,
    pub last_block_hash: String,
    pub first_block_time: Option<i64>,
    pub last_block_time: Option<i64>,
    pub tables: PreparedChunk
}

impl Display for NewChunk {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}-{}-{} with finalized_head = {}",
            self.first_block,
            self.last_block,
            &self.last_block_hash,
            DisplayBlockRefOption(self.finalized_head.as_ref())
        )
    }
}

/// Default for `--spill-bound-bytes`: `maybe_flush` spills builder contents to the
/// processor beyond this size.
pub(crate) const DEFAULT_SPILL_BOUND_BYTES: usize = 30 * 1024 * 1024;

struct DataBuilder<CB> {
    builder: CB,
    processor: Option<ChunkProcessor>,
    spill_bound_bytes: usize
}

impl<CB: BlockChunkBuilder> DataBuilder<CB> {
    pub fn new(builder: CB, spill_bound_bytes: usize) -> Self {
        Self {
            builder,
            processor: None,
            spill_bound_bytes
        }
    }

    pub fn push_block(&mut self, block: &CB::Block) -> anyhow::Result<()> {
        self.builder.push(block)
    }

    pub fn num_rows(&self) -> usize {
        self.builder.max_num_rows() + self.processor.as_ref().map_or(0, |p| p.max_num_rows())
    }

    pub fn in_memory_buffered_bytes(&self) -> usize {
        self.builder.byte_size()
    }

    pub fn flush_to_processor(&mut self) -> anyhow::Result<()> {
        if self.processor.is_none() {
            let processor = self.builder.new_chunk_processor()?;
            self.processor = Some(processor);
        }
        self.builder.submit_to_processor(self.processor.as_mut().unwrap())?;
        self.builder.clear();
        Ok(())
    }

    pub fn finish(&mut self) -> anyhow::Result<PreparedChunk> {
        if self.processor.is_none() && self.builder.byte_size() <= self.spill_bound_bytes {
            // no spill and within the spill bound — skip the temp files. The bound is
            // re-checked here: a row-count-triggered flush can carry an oversized final
            // block that maybe_flush's byte check never saw.
            return self.builder.prepare_in_memory();
        }
        self.flush_to_processor()?;
        self.processor.take().unwrap().finish()
    }

    pub fn clear(&mut self) {
        self.builder.clear();
        self.processor = None;
    }
}

pub struct IngestGeneric<DC, CB> {
    dataset_id: DatasetId,
    message_sender: tokio::sync::mpsc::Sender<IngestMessage>,
    data_source: DC,
    builder: Option<DataBuilder<CB>>,
    finalized_head: Option<BlockRef>,
    buffered_blocks: usize,
    parent_block_hash: String,
    first_block: BlockNumber,
    first_block_time: Option<i64>,
    last_block: BlockNumber,
    last_block_hash: String,
    last_block_time: Option<i64>,
    data_mask: DataMask,
    /// No chunk may be emitted before it covers this block ([`Rollback::reach_at_least`]).
    flush_floor: Option<BlockNumber>,
    /// Whether the current withholding episode has already been warned about and counted.
    withholding: bool,
    time: IngestTimeCounters,
    /// Write-side wait accrued while handling the current source event; not busy time.
    event_write_wait: Duration
}

impl<DS, CB> IngestGeneric<DS, CB>
where
    DS: DataSource,
    CB: BlockChunkBuilder<Block = DS::Block> + Send + 'static
{
    pub fn new(
        dataset_id: DatasetId,
        data_source: DS,
        chunk_builder: CB,
        message_sender: tokio::sync::mpsc::Sender<IngestMessage>,
        spill_bound_bytes: usize
    ) -> Self {
        let first_block = data_source.get_next_block();
        Self {
            dataset_id,
            message_sender,
            data_source,
            builder: Some(DataBuilder::new(chunk_builder, spill_bound_bytes)),
            finalized_head: None,
            buffered_blocks: 0,
            parent_block_hash: String::new(),
            first_block,
            first_block_time: None,
            last_block: 0,
            last_block_hash: String::new(),
            last_block_time: None,
            data_mask: DataMask::default(),
            flush_floor: None,
            withholding: false,
            time: IngestTimeCounters::new(dataset_id),
            event_write_wait: Duration::ZERO
        }
    }

    /// Handling an event is busy time, minus what it spends blocked on the write side. Awaiting
    /// `next()` is not: that is waiting on the source. The source parses blocks inside `next()`,
    /// and that work is counted by the parser instead (`ingest::timed_parse`).
    pub async fn run(mut self) -> anyhow::Result<()> {
        while let Some(event) = self.data_source.next().await {
            let started = Instant::now();
            self.event_write_wait = Duration::ZERO;
            let handled = self.handle_event(event).await;
            self.time
                .add_busy(started.elapsed().saturating_sub(self.event_write_wait));
            handled?
        }
        Ok(())
    }

    async fn handle_event(&mut self, event: DataEvent<CB::Block>) -> anyhow::Result<()> {
        match event {
            DataEvent::FinalizedHead(head) => {
                self.set_finalized_head(head.number, &head.hash);
                if head.number < self.first_block {
                    let (sent, waited) = timed(self.message_sender.send(IngestMessage::FinalizedHead(head))).await;
                    self.add_write_wait(waited);
                    sent?;
                }
            }
            DataEvent::Block { block, is_final } => {
                let data_mask = block.data_availability_mask();
                if self.data_mask != data_mask {
                    self.flush().await?;
                    // Masks can't share a chunk, and the flush floor can't be waived.
                    ensure!(
                        self.buffered_blocks == 0,
                        DataAvailabilityChangedDuringFinalizedReplay {
                            block_number: block.number()
                        }
                    );
                    self.data_mask = data_mask
                }
                self.push_block(block, is_final)?;
                self.maybe_flush().await?
            }
            DataEvent::Fork(prev_blocks) => self.handle_fork(prev_blocks).await?,
            DataEvent::MaybeOnHead => self.flush().await?
        }
        Ok(())
    }

    async fn handle_fork(&mut self, prev_blocks: Vec<BlockRef>) -> anyhow::Result<()> {
        info!(
            stream_from = self.first_block,
            upstream_blocks = valuable(&prev_blocks),
            "fork received"
        );

        let (rollback_sender, rollback_recv) = tokio::sync::oneshot::channel();

        let (sent, waited) = timed(self.message_sender.send(IngestMessage::Fork {
            prev_blocks,
            rollback_sender
        }))
        .await;
        self.add_write_wait(waited);
        sent?;

        self.with_blocking_builder(|b| b.clear()).await;
        let (rollback, waited) = timed(rollback_recv).await;
        self.add_write_wait(waited);
        let rollback = rollback?;

        info!(
            resume_from = rollback.resume_from,
            expected_parent_hash =? rollback.expected_parent_hash,
            reach_at_least =? rollback.reach_at_least,
            "resetting ingest position"
        );

        self.buffered_blocks = 0;
        self.finalized_head = None;
        self.first_block = rollback.resume_from;
        self.flush_floor = rollback.reach_at_least;
        self.withholding = false;
        self.data_source
            .set_position(rollback.resume_from, rollback.expected_parent_hash.as_deref());

        Ok(())
    }

    fn push_block(&mut self, block: CB::Block, is_final: bool) -> anyhow::Result<()> {
        self.builder.as_mut().unwrap().push_block(&block)?;
        if self.buffered_blocks == 0 {
            self.parent_block_hash.clear();
            self.parent_block_hash.push_str(block.parent_hash());
            self.first_block_time = block.timestamp();
        } else {
            ensure!(
                self.last_block_hash == block.parent_hash(),
                "chain continuity was violated around block {}#{}",
                block.number(),
                block.hash()
            );
        }
        self.buffered_blocks += 1;
        self.last_block = block.number();
        self.last_block_hash.clear();
        self.last_block_hash.push_str(block.hash());
        self.last_block_time = block.timestamp();
        if is_final {
            self.set_finalized_head(block.number(), block.hash());
        }
        Ok(())
    }

    async fn maybe_flush(&mut self) -> anyhow::Result<()> {
        if self.builder_ref().num_rows() > 200_000 {
            self.flush().await?;
        }
        // Not `else`: a withheld flush leaves every row in place, so `num_rows` stays above the
        // bound and the replay would grow in memory until it reached the floor.
        if self.builder_ref().in_memory_buffered_bytes() > self.builder_ref().spill_bound_bytes {
            return self.with_blocking_builder(|b| b.flush_to_processor()).await;
        }
        Ok(())
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        if self.buffered_blocks == 0 {
            return Ok(());
        }

        // Emitting here would swap the finalized block out of storage; keep buffering. Warned once
        // per episode, since the row bound is re-crossed by every subsequent block — and only where
        // a flush is attempted, so `ingest_flush_floor` carries the shape where none ever is.
        // FUTURE: nothing caps how long a replay may withhold (GAP-43).
        if let Some(floor) = self.flush_floor.filter(|floor| self.last_block < *floor) {
            if !self.withholding {
                self.withholding = true;
                warn!(
                    buffered_blocks = self.buffered_blocks,
                    last_block = self.last_block,
                    reach_at_least = floor,
                    "withholding a chunk until the replay reaches the finalized head"
                );
                report_withheld_flush(self.dataset_id);
            }
            return Ok(());
        }
        self.flush_floor = None;
        self.withholding = false;

        let parent_block_hash = self.parent_block_hash.clone();
        let first_block = self.first_block;
        let last_block = self.last_block;
        let last_block_hash = self.last_block_hash.clone();

        // informational only (DEF-4, CN-8): an unrepresentable value must not fail the flush
        let last_block_time = DateTime::<Utc>::from_timestamp_millis(self.last_block_time.unwrap_or(0));

        debug!(
            first_block = first_block,
            last_block = last_block,
            last_block_hash = %last_block_hash,
            last_block_time = ?last_block_time,
            last_block_time_ms = ?self.last_block_time,
            finalized_head = valuable(&self.finalized_head),
            "received new chunk"
        );

        let started = Instant::now();
        let tables = self.with_blocking_builder(|b| b.finish()).await;
        report_write_duration(self.dataset_id, WriteStage::Prepare, started.elapsed(), tables.is_ok());
        let mut tables = tables?;

        tables.retain(|&name, _| CB::Block::has_data(self.data_mask, name));

        self.buffered_blocks = 0;
        self.first_block = last_block + 1;

        let chunk = IngestMessage::NewChunk(NewChunk {
            finalized_head: self.finalized_head.clone(),
            parent_block_hash,
            first_block,
            last_block,
            last_block_hash,
            first_block_time: self.first_block_time,
            last_block_time: self.last_block_time,
            tables
        });
        let (sent, waited) = timed(self.message_sender.send(chunk)).await;
        self.add_write_wait(waited);
        sent?;

        Ok(())
    }

    /// Time blocked on the write side (the channel has room for one message): not busy time.
    fn add_write_wait(&mut self, waited: Duration) {
        self.event_write_wait += waited;
        self.time.add_write_wait(waited);
    }

    async fn with_blocking_builder<R, F>(&mut self, cb: F) -> R
    where
        F: FnOnce(&mut DataBuilder<CB>) -> R + Send + 'static,
        R: Send + 'static
    {
        let mut builder = std::mem::take(&mut self.builder).unwrap();

        let (result, builder) = tokio::task::spawn_blocking(move || {
            let result = cb(&mut builder);
            (result, builder)
        })
        .await
        .unwrap();

        self.builder = Some(builder);

        result
    }

    fn builder_ref(&self) -> &DataBuilder<CB> {
        self.builder.as_ref().unwrap()
    }

    fn set_finalized_head(&mut self, number: BlockNumber, hash: &str) {
        if let Some(current) = self.finalized_head.as_mut() {
            current.number = number;
            current.hash.clear();
            current.hash.push_str(hash);
        } else {
            self.finalized_head = Some(BlockRef {
                number,
                hash: hash.to_string()
            })
        }
    }
}

async fn timed<F: Future>(future: F) -> (F::Output, Duration) {
    let started = Instant::now();
    let output = future.await;
    (output, started.elapsed())
}

#[cfg(test)]
mod tests {
    use std::{
        pin::Pin,
        task::{Context, Poll}
    };

    use futures::Stream;
    use sqd_data::hyperliquid_fills::{model::Block, tables::HyperliquidFillsChunkBuilder};

    use super::*;

    struct TestSource {
        next_block: BlockNumber,
        parent_block_hash: Option<String>
    }

    impl Stream for TestSource {
        type Item = DataEvent<Block>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl DataSource for TestSource {
        type Block = Block;

        fn set_position(&mut self, next_block: BlockNumber, parent_block_hash: Option<&str>) {
            self.next_block = next_block;
            self.parent_block_hash = parent_block_hash.map(str::to_string);
        }

        fn get_next_block(&self) -> BlockNumber {
            self.next_block
        }

        fn get_parent_block_hash(&self) -> Option<&str> {
            self.parent_block_hash.as_deref()
        }
    }

    /// Replays `events`, then stays pending forever: an idle source.
    struct ScriptedSource {
        events: std::collections::VecDeque<DataEvent<Block>>,
        next_block: BlockNumber
    }

    impl Stream for ScriptedSource {
        type Item = DataEvent<Block>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.events.pop_front() {
                Some(event) => Poll::Ready(Some(event)),
                None => Poll::Pending
            }
        }
    }

    impl DataSource for ScriptedSource {
        type Block = Block;

        fn set_position(&mut self, next_block: BlockNumber, _parent_block_hash: Option<&str>) {
            self.next_block = next_block;
        }

        fn get_next_block(&self) -> BlockNumber {
            self.next_block
        }

        fn get_parent_block_hash(&self) -> Option<&str> {
            None
        }
    }

    fn chained_fills_block(number: BlockNumber) -> Block {
        serde_json::from_value(serde_json::json!({
            "header": {
                "number": number,
                "hash": format!("0x{number:x}"),
                "parentHash": format!("0x{:x}", number - 1),
                "timestamp": 1_760_000_000_000i64 + number as i64
            },
            "fills": []
        }))
        .unwrap()
    }

    fn block_event(number: BlockNumber) -> DataEvent<Block> {
        DataEvent::Block {
            block: chained_fills_block(number),
            is_final: false
        }
    }

    async fn expect_chunk(receiver: &mut tokio::sync::mpsc::Receiver<IngestMessage>) -> (BlockNumber, BlockNumber) {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(10), receiver.recv())
            .await
            .expect("ingest must emit a chunk")
            .expect("ingest must still be running");
        let IngestMessage::NewChunk(chunk) = msg else {
            panic!("expected a new chunk")
        };
        (chunk.first_block, chunk.last_block)
    }

    /// `MaybeOnHead` closes the buffered blocks into one chunk; the next chunk starts after it.
    #[tokio::test]
    async fn run_emits_a_chunk_per_head_signal() {
        let (message_sender, mut message_receiver) = tokio::sync::mpsc::channel(1);
        let source = ScriptedSource {
            events: [
                block_event(100),
                block_event(101),
                block_event(102),
                DataEvent::MaybeOnHead,
                block_event(103),
                DataEvent::MaybeOnHead
            ]
            .into(),
            next_block: 100
        };
        let ingest = IngestGeneric::new(
            DatasetId::from_str("run-emits-chunks"),
            source,
            HyperliquidFillsChunkBuilder::new(),
            message_sender,
            DEFAULT_SPILL_BOUND_BYTES
        );
        let task = tokio::spawn(ingest.run());

        assert_eq!(expect_chunk(&mut message_receiver).await, (100, 102));
        assert_eq!(expect_chunk(&mut message_receiver).await, (103, 103));
        task.abort();
    }

    /// Busy time is handling source events, not waiting: neither on a source with nothing new nor
    /// on a write side that has not taken the previous chunk yet. A current-thread runtime runs the
    /// ingest task only while this test awaits, so its counters are read between its steps.
    #[tokio::test]
    async fn busy_time_excludes_waiting_on_the_source_and_the_write_side() {
        const WRITE_STALL: std::time::Duration = std::time::Duration::from_millis(300);

        let dataset_id = DatasetId::from_str("ingest-busy-excludes-waits");
        let time = IngestTimeCounters::new(dataset_id);
        let (message_sender, mut message_receiver) = tokio::sync::mpsc::channel(1);
        let source = ScriptedSource {
            events: [
                block_event(100),
                block_event(101),
                DataEvent::MaybeOnHead,
                block_event(102),
                DataEvent::MaybeOnHead
            ]
            .into(),
            next_block: 100
        };
        let ingest = IngestGeneric::new(
            dataset_id,
            source,
            HyperliquidFillsChunkBuilder::new(),
            message_sender,
            DEFAULT_SPILL_BOUND_BYTES
        );
        let task = tokio::spawn(ingest.run());

        // The first chunk fills the channel; handing over the second blocks until it is taken.
        tokio::time::sleep(WRITE_STALL).await;
        assert_eq!(expect_chunk(&mut message_receiver).await, (100, 101));
        assert_eq!(expect_chunk(&mut message_receiver).await, (102, 102));
        // Let the task account for the second hand-over and go back to waiting on the source.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let busy = time.busy_seconds();
        let write_wait = time.write_wait_seconds();
        assert!(busy > 0.0, "handling blocks advanced no busy time");
        assert!(
            write_wait >= WRITE_STALL.as_secs_f64() * 0.5,
            "the stalled hand-over was not counted as write wait: {write_wait}s"
        );
        assert!(
            busy < write_wait,
            "busy time {busy}s must not include the {write_wait}s spent blocked on the write side"
        );

        // The source has nothing more: an idle ingest accrues no busy time.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(
            time.busy_seconds(),
            busy,
            "waiting on an idle source was counted as busy"
        );
        assert_eq!(time.write_wait_seconds(), write_wait);
        task.abort();
    }

    fn fills_block() -> Block {
        serde_json::from_value(serde_json::json!({
            "header": {
                "number": 10_000,
                "hash": "0xabc",
                "parentHash": "0xabb",
                "timestamp": 1_760_000_000_000i64
            },
            "fills": [{
                "fillIndex": 0,
                "user": "0x1111111111111111111111111111111111111111",
                "coin": "BTC",
                "px": 123.25,
                "sz": 0.5,
                "side": "B",
                "time": 1_760_000_000_000i64,
                "startPosition": 1.25,
                "dir": "Open Long",
                "closedPnl": 0.25,
                "hash": "0x2222222222222222222222222222222222222222",
                "oid": 42,
                "crossed": true,
                "fee": 0.01,
                "tid": 43,
                "feeToken": "USDC",
                "cloid": "x".repeat(64 * 1024)
            }]
        }))
        .unwrap()
    }

    const TEST_BOUND: usize = 256 * 1024;

    fn unspilled(bound: usize, fill_over_bytes: usize) -> DataBuilder<HyperliquidFillsChunkBuilder> {
        let mut b = DataBuilder::new(HyperliquidFillsChunkBuilder::new(), bound);
        let block = fills_block();
        while b.in_memory_buffered_bytes() <= fill_over_bytes {
            b.push_block(&block).unwrap();
        }
        b
    }

    /// A row-count-triggered flush can hand `finish` an unspilled builder above the spill
    /// bound — `maybe_flush`'s byte check never saw the final block. Such a chunk must
    /// spill instead of being copied in memory. The two paths are told apart by
    /// `into_processor`, which in-memory tables refuse.
    #[test]
    fn oversized_unspilled_chunk_spills_at_finish() {
        let mut b = unspilled(TEST_BOUND, TEST_BOUND);
        let mut chunk = b.finish().unwrap();
        let (_, table) = chunk.pop_first().unwrap();
        assert!(table.into_processor().is_ok(), "expected the spill path");
    }

    #[test]
    fn bounded_unspilled_chunk_is_prepared_in_memory() {
        let mut b = unspilled(TEST_BOUND, 1);
        let mut chunk = b.finish().unwrap();
        let (_, table) = chunk.pop_first().unwrap();
        assert!(table.into_processor().is_err(), "expected the in-memory path");
    }

    #[tokio::test]
    async fn a_second_fork_replaces_a_withheld_replay_episode() -> anyhow::Result<()> {
        let (message_sender, mut message_receiver) = tokio::sync::mpsc::channel(1);
        let source = TestSource {
            next_block: 10_000,
            parent_block_hash: Some("initial-parent".to_string())
        };
        let mut ingest = IngestGeneric::new(
            DatasetId::from_str("second-fork-while-withholding"),
            source,
            HyperliquidFillsChunkBuilder::new(),
            message_sender,
            DEFAULT_SPILL_BOUND_BYTES
        );

        let first_reply = async {
            let Some(IngestMessage::Fork { rollback_sender, .. }) = message_receiver.recv().await else {
                panic!("expected the first fork request")
            };
            rollback_sender
                .send(Rollback {
                    resume_from: 10_000,
                    expected_parent_hash: Some("first-parent".to_string()),
                    reach_at_least: Some(10_001)
                })
                .expect("the first fork handler must still be waiting");
        };
        let (first_result, ()) = tokio::join!(
            ingest.handle_fork(vec![BlockRef {
                number: 10_000,
                hash: "first-hint".to_string()
            }]),
            first_reply
        );
        first_result?;

        ingest.push_block(fills_block(), true)?;
        ingest.flush().await?;
        assert!(ingest.withholding, "the first replay must be withheld below its floor");
        assert_eq!(ingest.buffered_blocks, 1);
        assert!(ingest.builder_ref().num_rows() > 0);

        let second_reply = async {
            let Some(IngestMessage::Fork { rollback_sender, .. }) = message_receiver.recv().await else {
                panic!("expected the second fork request")
            };
            rollback_sender
                .send(Rollback {
                    resume_from: 9_990,
                    expected_parent_hash: Some("second-parent".to_string()),
                    reach_at_least: Some(10_005)
                })
                .expect("the second fork handler must still be waiting");
        };
        let (second_result, ()) = tokio::join!(
            ingest.handle_fork(vec![BlockRef {
                number: 9_999,
                hash: "second-hint".to_string()
            }]),
            second_reply
        );
        second_result?;

        assert_eq!(ingest.buffered_blocks, 0, "the superseded replay must be discarded");
        assert_eq!(
            ingest.builder_ref().num_rows(),
            0,
            "the superseded builder must be cleared"
        );
        assert_eq!(ingest.finalized_head, None);
        assert_eq!(ingest.first_block, 9_990);
        assert_eq!(ingest.flush_floor, Some(10_005));
        assert!(!ingest.withholding, "the replacement replay starts a fresh episode");
        assert_eq!(ingest.data_source.get_next_block(), 9_990);
        assert_eq!(ingest.data_source.get_parent_block_hash(), Some("second-parent"));
        Ok(())
    }
}
