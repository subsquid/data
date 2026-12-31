use clap::{value_parser, Parser, ValueEnum};
use sqd_primitives::BlockNumber;
use url::Url;

use crate::block_time::{self, CheckMode};

#[derive(ValueEnum, Clone, Debug)]
pub enum NetworkKind {
    Bitcoin,
    Solana,
    HyperliquidFills,
    HyperliquidReplicaCmds,
    Evm,
    Tron
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
pub struct Cli {
    /// First block of a range to write
    #[arg(long, value_name = "N", default_value_t = 0)]
    pub first_block: BlockNumber,

    /// Last block of a range to write
    #[arg(long, value_name = "N")]
    pub last_block: Option<BlockNumber>,

    /// URL of the data ingestion service
    #[arg(short, long, value_name = "URL")]
    pub src: Url,

    /// Target dir or s3 location to write data to
    #[arg(short, long, value_name = "ARCHIVE")]
    pub dest: String,

    /// Number of chunks in top-level dir
    #[arg(long, value_name = "N", default_value_t = 1000)]
    pub top_dir_size: usize,

    /// Data chunk size in megabytes
    #[arg(long, value_name = "MB", default_value_t = 2048)]
    pub chunk_size: usize,

    /// Upper limit on the per-file rows
    #[arg(long, value_name = "N", default_value_t = 200_000)]
    pub max_num_rows: usize,

    /// Check if block parent hash matches previous block hash
    /// (on when omitted or given bare; `--validate-chain-continuity=false` turns it off)
    #[arg(
        long,
        action = clap::ArgAction::Set,
        require_equals = true,
        num_args = 0..=1,
        default_value_t = true,
        default_missing_value = "true"
    )]
    pub validate_chain_continuity: bool,

    /// Network kind
    #[arg(long, value_enum)]
    pub network_kind: NetworkKind,

    /// Whether the logs should be structured in JSON format
    #[arg(long)]
    pub json_log: bool,

    /// Port to use for built-in prometheus metrics server
    #[arg(long)]
    pub prom_port: Option<u16>,

    // Interval between attempts to stream new blocks in seconds
    #[arg(long, value_parser = value_parser!(u16).range(1..), default_value_t = 300)]
    pub block_stream_interval: u16,

    /// Whether to attach an index field to each record
    #[arg(long)]
    pub attach_idx_field: bool,

    /// Per-attempt timeout of an S3 list or delete, and the fixed part of a PUT's, in seconds
    #[arg(long, value_name = "SECS", default_value_t = 120, value_parser = value_parser!(u64).range(1..))]
    pub s3_timeout_base: u64,

    /// Slowest upload rate an S3 PUT attempt is allowed before it is timed out and retried, in
    /// bytes per second
    #[arg(long, value_name = "BYTES", default_value_t = 524_288, value_parser = value_parser!(u64).range(1..))]
    pub s3_min_upload_rate: u64,

    /// Attempts per S3 call, the first included
    #[arg(long, value_name = "N", default_value_t = 5, value_parser = value_parser!(u32).range(1..))]
    pub s3_max_attempts: u32,

    /// Least time the uploader may hold one chunk before the process ends with an error, in
    /// seconds. Large chunks get more: the bound grows with the time their uploads may take,
    /// retries included
    #[arg(long, value_name = "SECS", default_value_t = 3 * 3600, value_parser = value_parser!(u64).range(1..))]
    pub stall_timeout: u64,

    /// End the process with an error, before writing the block, on a block time anomaly found by
    /// a check in `full` mode. Off by default: an anomaly is logged and counted, and the block is
    /// written
    #[arg(long)]
    pub block_time_strict: bool,

    /// Check that a block's time is not earlier than its parent's and is present when an
    /// earlier block's was. Default: flag-only for solana and bitcoin, whose block times can
    /// step back; full for the other kinds
    #[arg(long, value_enum, value_name = "MODE")]
    pub block_time_order: Option<CheckMode>,

    /// How far a block's time may be earlier than its parent's, in seconds. Default: 60 for
    /// solana, 7200 for bitcoin, 0 for the other kinds
    #[arg(long, value_name = "SECS")]
    pub block_time_max_step_back: Option<u64>,

    /// While the writer follows the head of its source, check that block times are close to the
    /// wall clock. Default: off for bitcoin, whose block times can be hours off the wall clock;
    /// full for the other kinds
    #[arg(long, value_enum, value_name = "MODE")]
    pub block_time_wall_clock: Option<CheckMode>,

    /// How far a block's time may be behind the wall clock while the writer follows the head, in
    /// seconds
    #[arg(long, value_name = "SECS", default_value_t = block_time::DEFAULT_MAX_LAG_SECS)]
    pub block_time_max_lag: u64,

    /// How far a block's time may be ahead of the wall clock while the writer follows the head,
    /// in seconds
    #[arg(long, value_name = "SECS", default_value_t = block_time::DEFAULT_MAX_LEAD_SECS)]
    pub block_time_max_lead: u64,

    /// Time spent waiting for the source over which the writer measures whether it follows the
    /// head, in seconds
    #[arg(
        long,
        value_name = "SECS",
        default_value_t = block_time::DEFAULT_HEAD_WINDOW_SECS,
        value_parser = value_parser!(u64).range(1..)
    )]
    pub block_time_head_window: u64
}

impl Cli {
    /// The block time checks, with the network kind's defaults for what is not given
    pub fn block_time_config(&self) -> block_time::Config {
        let (order, max_step_back, wall_clock) = block_time::kind_defaults(&self.network_kind);
        let ms = |secs: u64| i64::try_from(secs.saturating_mul(1000)).unwrap_or(i64::MAX);
        block_time::Config {
            strict: self.block_time_strict,
            order: self.block_time_order.unwrap_or(order),
            max_step_back_ms: ms(self.block_time_max_step_back.unwrap_or(max_step_back)),
            wall_clock: self.block_time_wall_clock.unwrap_or(wall_clock),
            max_lag_ms: ms(self.block_time_max_lag),
            max_lead_ms: ms(self.block_time_max_lead),
            head_window: std::time::Duration::from_secs(self.block_time_head_window)
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::Cli;

    fn parse(extra: &[&str]) -> Cli {
        parse_kind("evm", extra)
    }

    fn parse_kind(kind: &str, extra: &[&str]) -> Cli {
        let base = [
            "sqd-archive",
            "--src",
            "http://localhost:3000",
            "--dest",
            "/tmp/x",
            "--network-kind",
            kind
        ];
        Cli::try_parse_from(base.iter().chain(extra)).unwrap()
    }

    #[test]
    fn definition_is_consistent() {
        // clap checks this only in debug builds, where an inconsistent argument panics at startup
        Cli::command().debug_assert();
    }

    #[test]
    fn chain_continuity_validation_is_on_unless_turned_off() {
        assert!(parse(&[]).validate_chain_continuity);
        assert!(parse(&["--validate-chain-continuity"]).validate_chain_continuity);
        // the solana chart passes it bare, followed by more arguments
        let cli = parse(&["--validate-chain-continuity", "--json-log"]);
        assert!(cli.validate_chain_continuity && cli.json_log);
        assert!(parse(&["--validate-chain-continuity=true"]).validate_chain_continuity);
        assert!(!parse(&["--validate-chain-continuity=false"]).validate_chain_continuity);
    }

    #[test]
    fn s3_bounds_are_generous_by_default() {
        let cli = parse(&[]);
        assert_eq!(cli.s3_timeout_base, 120);
        assert_eq!(cli.s3_min_upload_rate, 512 * 1024);
        assert_eq!(cli.s3_max_attempts, 5);
        assert_eq!(cli.stall_timeout, 3 * 3600);
    }

    #[test]
    fn block_time_checks_flag_by_default_with_per_kind_defaults() {
        use std::time::Duration;

        use crate::block_time::{CheckMode, Config};

        let config = |kind: &str| parse_kind(kind, &[]).block_time_config();
        let common = Config {
            strict: false,
            order: CheckMode::Full,
            max_step_back_ms: 0,
            wall_clock: CheckMode::Full,
            max_lag_ms: 1_200_000,
            max_lead_ms: 300_000,
            head_window: Duration::from_secs(900)
        };
        for kind in ["evm", "tron", "hyperliquid-fills", "hyperliquid-replica-cmds"] {
            assert_eq!(config(kind), common, "{kind}");
        }
        assert_eq!(
            config("solana"),
            Config {
                order: CheckMode::FlagOnly,
                max_step_back_ms: 60_000,
                ..common.clone()
            }
        );
        assert_eq!(
            config("bitcoin"),
            Config {
                order: CheckMode::FlagOnly,
                max_step_back_ms: 7_200_000,
                wall_clock: CheckMode::Off,
                ..common.clone()
            }
        );
    }

    #[test]
    fn block_time_options_override_the_kind_defaults() {
        use std::time::Duration;

        use crate::block_time::CheckMode;

        let args = [
            "--block-time-strict",
            "--block-time-order",
            "full",
            "--block-time-max-step-back",
            "5",
            "--block-time-wall-clock",
            "flag-only",
            "--block-time-max-lag",
            "60",
            "--block-time-max-lead",
            "10",
            "--block-time-head-window",
            "30"
        ];
        let config = parse_kind("bitcoin", &args).block_time_config();
        assert!(config.strict);
        assert_eq!(config.order, CheckMode::Full);
        assert_eq!(config.max_step_back_ms, 5_000);
        assert_eq!(config.wall_clock, CheckMode::FlagOnly);
        assert_eq!(config.max_lag_ms, 60_000);
        assert_eq!(config.max_lead_ms, 10_000);
        assert_eq!(config.head_window, Duration::from_secs(30));
        assert_eq!(
            parse(&["--block-time-order", "off"]).block_time_config().order,
            CheckMode::Off
        );
    }
}
