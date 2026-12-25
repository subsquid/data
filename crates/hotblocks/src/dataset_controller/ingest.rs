use std::time::Instant;

use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use serde::de::DeserializeOwned;
use sqd_data_client::reqwest::ReqwestDataClient;
use sqd_data_source::{DataSource, StandardDataSource};
use sqd_primitives::BlockNumber;
use sqd_storage::db::DatasetId;

use crate::{
    dataset_controller::ingest_generic::{IngestGeneric, IngestMessage},
    metrics::IngestTimeCounters,
    types::DatasetKind
};

pub fn ingest<'a, 'b>(
    dataset_id: DatasetId,
    message_sender: tokio::sync::mpsc::Sender<IngestMessage>,
    sources: Vec<ReqwestDataClient>,
    dataset_kind: DatasetKind,
    first_block: BlockNumber,
    parent_block_hash: Option<&'a str>,
    spill_bound_bytes: usize
) -> BoxFuture<'b, anyhow::Result<()>> {
    macro_rules! run {
        ($builder:expr) => {{
            let parse = timed_parse(IngestTimeCounters::new(dataset_id));
            let mut data_source = StandardDataSource::new(sources, parse);
            data_source.set_position(first_block, parent_block_hash);
            IngestGeneric::new(dataset_id, data_source, $builder, message_sender, spill_bound_bytes)
                .run()
                .boxed()
        }};
    }

    match dataset_kind {
        DatasetKind::Evm => {
            run!(sqd_data::evm::tables::EvmChunkBuilder::new())
        }
        DatasetKind::Solana => {
            run!(sqd_data::solana::tables::SolanaChunkBuilder::new())
        }
        DatasetKind::Bitcoin => {
            run!(sqd_data::bitcoin::tables::BitcoinChunkBuilder::new())
        }
        DatasetKind::HyperliquidFills => {
            run!(sqd_data::hyperliquid_fills::tables::HyperliquidFillsChunkBuilder::new())
        }
        DatasetKind::HyperliquidReplicaCmds => {
            run!(sqd_data::hyperliquid_replica_cmds::tables::HyperliquidReplicaCmdsChunkBuilder::new())
        }
        DatasetKind::Tron => {
            run!(sqd_data::tron::tables::TronChunkBuilder::new())
        }
    }
}

fn from_json_bytes<T: DeserializeOwned>(bytes: Bytes) -> anyhow::Result<T> {
    serde_json::from_slice(&bytes).map_err(|err| err.into())
}

/// The source parses each block on the ingest task, inside the `next()` that `IngestGeneric`
/// counts as waiting. Parsing is work, so it is added to busy time here.
fn timed_parse<T: DeserializeOwned>(time: IngestTimeCounters) -> impl Fn(Bytes) -> anyhow::Result<T> + Unpin {
    move |bytes| {
        let started = Instant::now();
        let block = from_json_bytes(bytes);
        time.add_busy(started.elapsed());
        block
    }
}

#[cfg(test)]
mod tests {
    use sqd_storage::db::DatasetId;

    use super::*;

    #[test]
    fn parsing_a_block_is_busy_time() {
        let time = IngestTimeCounters::new(DatasetId::from_str("timed-parse-test"));
        let parse = timed_parse::<serde_json::Value>(time.clone());

        let large = format!("{{\"data\":\"{}\"}}", "x".repeat(4 * 1024 * 1024));
        parse(Bytes::from(large)).unwrap();
        assert!(time.busy_seconds() > 0.0, "parsing advanced no busy time");
        assert_eq!(time.write_wait_seconds(), 0.0);
    }
}
