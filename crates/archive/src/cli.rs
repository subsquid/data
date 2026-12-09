use clap::{value_parser, Parser, ValueEnum};
use sqd_primitives::BlockNumber;
use url::Url;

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
    pub stall_timeout: u64
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::Cli;

    fn parse(extra: &[&str]) -> Cli {
        let base = [
            "sqd-archive",
            "--src",
            "http://localhost:3000",
            "--dest",
            "/tmp/x",
            "--network-kind",
            "evm"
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
}
