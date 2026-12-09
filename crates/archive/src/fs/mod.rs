use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{anyhow, bail, ensure};
use async_trait::async_trait;
pub use s3::S3Options;
use url::Url;

use crate::fs::{local::LocalFs, s3::S3Fs};

mod attempts;
pub mod local;
pub mod s3;

pub type FSRef = Arc<dyn Fs + Sync + Send>;

#[async_trait]
pub trait Fs {
    fn cd(&self, path: &str) -> FSRef;

    async fn ls(&self) -> anyhow::Result<Vec<String>>;

    async fn move_local(&self, local_src: &Path, dest: &str) -> anyhow::Result<()>;

    async fn delete(&self, path: &str) -> anyhow::Result<()>;

    /// Longest a `move_local` of a `len`-byte file may take, all retries included, if the store
    /// bounds its calls; zero if it does not
    fn upload_bound(&self, _len: u64) -> Duration {
        Duration::ZERO
    }
}

pub async fn create_fs(url: &str, s3_options: S3Options) -> anyhow::Result<FSRef> {
    match Url::parse(url) {
        Ok(u) => {
            if u.scheme() == "s3" {
                ensure!(!u.cannot_be_a_base(), "invalid s3 url - {}", url);

                let bucket = u.host_str().ok_or_else(|| anyhow!("bucket is missing in {}", url))?;

                // Every call is bounded: without these, a request whose response is lost (the
                // object may well have landed) waits forever and the writer stops silently.
                // A timed-out attempt is retried; the last failure ends the process.
                let mut config_loader = aws_config::from_env()
                    .timeout_config(
                        aws_config::timeout::TimeoutConfig::builder()
                            .connect_timeout(Duration::from_secs(5))
                            // lists and deletes; each PUT gets its own, scaled to its size
                            .operation_attempt_timeout(s3_options.attempt_timeout_base)
                            .build()
                    )
                    .retry_config(aws_config::retry::RetryConfig::standard().with_max_attempts(s3_options.max_attempts))
                    // explicit rather than left to the behaviour version; default grace period
                    .stalled_stream_protection(
                        aws_config::stalled_stream_protection::StalledStreamProtectionConfig::enabled().build()
                    );
                if let Ok(s3_endpoint) = std::env::var("AWS_S3_ENDPOINT") {
                    config_loader = config_loader.endpoint_url(s3_endpoint);
                }
                let config = config_loader.load().await;
                let s3_config = aws_sdk_s3::config::Builder::from(&config)
                    .interceptor(attempts::AttemptMetrics)
                    .build();
                let s3_client = aws_sdk_s3::Client::from_conf(s3_config);

                let fs = S3Fs::new(s3_client, bucket.to_string(), s3_options).cd(u.path());
                Ok(fs)
            } else {
                bail!("unsupported protocol - {}", u.scheme())
            }
        }
        Err(_) => {
            let path = Path::new(url);
            if path.is_absolute() || path.is_relative() {
                let fs = LocalFs::new(path);
                Ok(Arc::new(fs))
            } else {
                bail!("unsupported filesystem - {url}")
            }
        }
    }
}
