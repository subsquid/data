use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{ensure, Context};
use async_trait::async_trait;
use aws_sdk_s3::primitives::ByteStream;

use crate::fs::{FSRef, Fs};

/// Bounds of the S3 calls
#[derive(Clone, Copy, Debug)]
pub struct S3Options {
    /// Per-attempt timeout of a list or delete, and the fixed part of a PUT's
    pub attempt_timeout_base: Duration,
    /// Slowest upload rate a PUT attempt is allowed, in bytes per second
    pub min_upload_bytes_per_sec: u64,
    /// Attempts per call, the first included
    pub max_attempts: u32
}

impl S3Options {
    /// Time allowed for one attempt to PUT `len` bytes
    pub fn put_attempt_timeout(&self, len: usize) -> Duration {
        self.attempt_timeout_base + Duration::from_secs_f64(len as f64 / self.min_upload_bytes_per_sec.max(1) as f64)
    }

    /// Longest a PUT of `len` bytes may take: every attempt timing out, plus the retry backoff
    /// (the standard retry strategy waits at most 20 s between attempts)
    pub fn put_bound(&self, len: usize) -> Duration {
        self.put_attempt_timeout(len) * self.max_attempts
            + Duration::from_secs(20) * self.max_attempts.saturating_sub(1)
    }
}

pub struct S3Fs {
    client: aws_sdk_s3::Client,
    bucket: String,
    path: Vec<String>,
    options: S3Options
}

impl S3Fs {
    pub fn new(s3_client: aws_sdk_s3::Client, bucket: String, options: S3Options) -> Self {
        Self {
            client: s3_client,
            bucket,
            path: Vec::new(),
            options
        }
    }

    async fn put(&self, key: &str, body: Vec<u8>) -> anyhow::Result<()> {
        let attempt_timeout = self.options.put_attempt_timeout(body.len());
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(ByteStream::from(body))
            .customize()
            .config_override(
                aws_sdk_s3::config::Builder::default().timeout_config(
                    aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                        .operation_attempt_timeout(attempt_timeout)
                        .build()
                )
            )
            .send()
            .await
            .with_context(|| format!("failed to upload s3://{}/{}", self.bucket, key))?;
        Ok(())
    }

    fn resolve(&self, mut path: &str) -> Vec<String> {
        let mut result = self.path.clone();

        if path.starts_with('/') {
            result.clear();
            path = &path[1..];
        }

        if path.ends_with('/') {
            path = &path[0..path.len() - 1];
        }

        for seg in path.split('/') {
            match seg {
                "." | "" => {}
                ".." => {
                    result.pop();
                }
                s => {
                    result.push(s.to_string());
                }
            }
        }

        result
    }

    fn resolve_key(&self, path: &str) -> String {
        let key_segments = self.resolve(path);

        let mut key =
            String::with_capacity(key_segments.len() + key_segments.iter().map(|s| s.len()).sum::<usize>() + 1);

        for seg in key_segments {
            key.push_str(&seg);
            key.push('/');
        }
        key.pop();

        key
    }

    fn resolve_item_key(&self, path: &str) -> anyhow::Result<String> {
        let key = self.resolve_key(path);
        ensure!(!key.is_empty(), "'{}' resolves to a root path, not to an item", path);
        Ok(key)
    }

    async fn upload_directory(&self, local_src: &Path, dest: &str) -> anyhow::Result<()> {
        let mut dir = tokio::fs::read_dir(local_src).await?;

        while let Some(entry) = dir.next_entry().await? {
            let path = entry.path();
            let file_name = entry.file_name().into_string().unwrap();
            let dest_path = format!("{}/{}", dest, file_name);

            if path.is_dir() {
                Box::pin(self.upload_directory(&path, &dest_path)).await?;
            } else {
                let buffer = tokio::fs::read(&path).await?;
                self.put(&self.resolve_item_key(&dest_path)?, buffer).await?;
            }
        }

        Ok(())
    }
}

#[async_trait]
impl Fs for S3Fs {
    fn upload_bound(&self, len: u64) -> Duration {
        self.options.put_bound(len as usize)
    }

    fn cd(&self, path: &str) -> FSRef {
        Arc::new(Self {
            client: self.client.clone(),
            bucket: self.bucket.clone(),
            path: self.resolve(path),
            options: self.options
        })
    }

    async fn ls(&self) -> anyhow::Result<Vec<String>> {
        let mut prefix = self.resolve_key(".");

        if !self.path.is_empty() {
            prefix.push('/');
        }

        let mut stream = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .delimiter('/')
            .prefix(&prefix)
            .into_paginator()
            .send();

        let mut items = vec![];

        while let Some(result) = stream.next().await {
            let output = result?;

            for common_prefix in output.common_prefixes() {
                if let Some(common_prefix) = common_prefix.prefix() {
                    let dir = common_prefix
                        .strip_prefix(&prefix)
                        .context("unexpected file name")?
                        .strip_suffix("/")
                        .context("unexpected file name")?
                        .to_string();

                    items.push(dir);
                }
            }

            for object in output.contents() {
                if let Some(key) = object.key() {
                    let file = key.strip_prefix(&prefix).context("unexpected file name")?.to_string();
                    items.push(file);
                }
            }
        }

        Ok(items)
    }

    async fn move_local(&self, local_src: &Path, dest: &str) -> anyhow::Result<()> {
        let dest_key = self.resolve_item_key(dest)?;

        if local_src.is_dir() {
            self.upload_directory(local_src, &dest_key).await?;
            tokio::fs::remove_dir_all(local_src).await?;
        } else {
            let buffer = tokio::fs::read(local_src).await?;
            self.put(&dest_key, buffer).await?;
            tokio::fs::remove_file(local_src).await?;
        }

        Ok(())
    }

    async fn delete(&self, path: &str) -> anyhow::Result<()> {
        let mut prefix = self.resolve_item_key(path)?;
        prefix.push('/');

        let output = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(&prefix)
            .send()
            .await?;

        ensure!(
            !output.is_truncated.unwrap_or(false),
            "too many items under '{}', can't delete that much",
            prefix
        );

        if let Some(contents) = output.contents {
            for object in contents {
                if let Some(key) = object.key() {
                    self.client.delete_object().bucket(&self.bucket).key(key).send().await?;
                }
            }
        } else {
            prefix.pop();
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(&prefix)
                .send()
                .await?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::S3Options;

    #[test]
    fn put_attempt_timeout_scales_with_size() {
        let options = S3Options {
            attempt_timeout_base: Duration::from_secs(60),
            min_upload_bytes_per_sec: 2_000_000,
            max_attempts: 5
        };
        assert_eq!(options.put_attempt_timeout(0), Duration::from_secs(60));
        assert_eq!(options.put_attempt_timeout(500_000_000), Duration::from_secs(310));
        // 5 attempts of 310 s, and 4 backoffs of at most 20 s
        assert_eq!(options.put_bound(500_000_000), Duration::from_secs(5 * 310 + 4 * 20));
    }
}
