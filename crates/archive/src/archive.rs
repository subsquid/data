use std::time::Duration;

use anyhow::{ensure, Context};
use prometheus_client::registry::Registry;
use sqd_data::{
    bitcoin::tables::BitcoinChunkBuilder, evm::tables::EvmChunkBuilder,
    hyperliquid_fills::tables::HyperliquidFillsChunkBuilder,
    hyperliquid_replica_cmds::tables::HyperliquidReplicaCmdsChunkBuilder, solana::tables::SolanaChunkBuilder,
    tron::tables::TronChunkBuilder
};
use sqd_primitives::BlockNumber;

use crate::{
    block_time::BlockTimeChecks,
    cli::{Cli, NetworkKind},
    fs::{create_fs, S3Options},
    ingest::ingest_from_service,
    layout::Layout,
    metrics,
    proc::Proc,
    server::run_server,
    watchdog::Watchdog,
    writer::Writer
};

pub async fn run(args: Cli) -> anyhow::Result<()> {
    ensure!(
        args.first_block <= args.last_block.unwrap_or(BlockNumber::MAX),
        "--first-block is greater than --last-block"
    );

    let fs = create_fs(
        &args.dest,
        S3Options {
            attempt_timeout_base: Duration::from_secs(args.s3_timeout_base),
            min_upload_bytes_per_sec: args.s3_min_upload_rate,
            max_attempts: args.s3_max_attempts
        }
    )
    .await?;
    let layout = Layout::new(fs.clone());

    let chunk_tracker = layout
        .create_chunk_tracker(&chunk_check, args.top_dir_size, args.first_block, args.last_block)
        .await?;

    if let Some(last_block) = args.last_block {
        if chunk_tracker.next_block() > last_block {
            tracing::info!("nothing to do");
            return Ok(());
        }
    }

    if let Some(prom_port) = args.prom_port {
        let mut metrics_registry = Registry::default();
        metrics::register_metrics(&mut metrics_registry);
        let server = run_server(metrics_registry, prom_port);
        tokio::spawn(server);
    }

    let block_time_config = args.block_time_config();
    tracing::info!(config = ?block_time_config, "block time checks");

    let (chunk_sender, chunk_receiver) = tokio::sync::mpsc::channel(5);

    macro_rules! proc {
        ($chunk_builder:expr) => {{
            let block_stream = ingest_from_service(
                args.src,
                chunk_tracker.next_block(),
                args.last_block,
                Duration::from_secs(args.block_stream_interval.into())
            );
            let mut proc = Proc::new($chunk_builder, chunk_tracker, chunk_sender)?;
            proc.set_max_chunk_size(args.chunk_size);
            proc.set_max_num_rows(args.max_num_rows);
            proc.set_validate_chain_continuity(args.validate_chain_continuity);
            proc.set_block_time_checks(BlockTimeChecks::new(block_time_config.clone(), args.dest.clone()));
            tokio::spawn(proc.run(block_stream))
        }};
    }

    let proc_task = match args.network_kind {
        NetworkKind::Bitcoin => proc!(BitcoinChunkBuilder::default()),
        NetworkKind::Solana => proc!(SolanaChunkBuilder::default()),
        NetworkKind::HyperliquidFills => proc!(HyperliquidFillsChunkBuilder::default()),
        NetworkKind::HyperliquidReplicaCmds => proc!(HyperliquidReplicaCmdsChunkBuilder::default()),
        NetworkKind::Evm => proc!(EvmChunkBuilder::default()),
        NetworkKind::Tron => proc!(TronChunkBuilder::default())
    };

    let watchdog = Watchdog::new(Duration::from_secs(args.stall_timeout));
    watchdog.spawn(|stall| {
        // the log and the normal exit (which flushes stdout) may block on a wedged output; the
        // process ends anyway
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_secs(10));
            std::process::abort();
        });
        tracing::error!(
            chunk = stall.chunk,
            phase = stall.phase,
            elapsed_secs = stall.elapsed.as_secs(),
            "the uploader holds a chunk past its deadline, exiting"
        );
        std::process::exit(1);
    });

    let attach_idx_field = args.attach_idx_field;
    let write_task = tokio::spawn(async move {
        let mut writer = Writer::new(fs, chunk_receiver, attach_idx_field, watchdog);
        writer.start().await
    });

    match write_task.await.context("write task panicked") {
        Ok(Ok(_)) => {
            proc_task.await.context("processing task panicked")??;
        }
        Ok(Err(err)) => {
            proc_task.abort();
            return Err(err);
        }
        Err(err) => {
            proc_task.abort();
            return Err(err);
        }
    }

    Ok(())
}

fn chunk_check(filelist: &[String]) -> bool {
    for file in filelist {
        if file.starts_with("blocks.parquet") {
            return true;
        }
    }
    false
}
