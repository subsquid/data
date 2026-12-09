//! Counts S3 call attempts by outcome, and logs each attempt that timed out.
//!
//! The SDK retries a timed-out attempt on its own, and the attempt-completion hook does not run
//! for it (the timeout cancels the attempt). So an attempt that started but never completed is
//! counted as a timeout: when the next attempt starts, or when the call ends.

use aws_sdk_s3::config::{
    interceptors::{BeforeTransmitInterceptorContextRef, FinalizerInterceptorContextRef},
    ConfigBag, Intercept, RuntimeComponents
};
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{orchestrator::Metadata, retries::RequestAttempts}
};
use aws_smithy_types::config_bag::{Storable, StoreReplace};

use crate::metrics;

/// Attempts of the current call whose outcome has been counted
#[derive(Clone, Copy, Debug, Default)]
struct Accounted(u32);

impl Storable for Accounted {
    type Storer = StoreReplace<Self>;
}

#[derive(Debug)]
pub struct AttemptMetrics;

fn operation(cfg: &ConfigBag) -> String {
    cfg.load::<Metadata>()
        .map(|m| m.name().to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

fn attempts(cfg: &ConfigBag) -> u32 {
    cfg.load::<RequestAttempts>().map(|a| a.attempts()).unwrap_or(0)
}

/// Counts every started attempt up to `upto` that has no outcome yet as timed out
fn account_timeouts(cfg: &mut ConfigBag, upto: u32) {
    let mut accounted = cfg.load::<Accounted>().copied().unwrap_or_default();
    while accounted.0 < upto {
        accounted.0 += 1;
        let operation = operation(cfg);
        tracing::warn!(operation, attempt = accounted.0, "S3 attempt timed out");
        metrics::s3_attempt(&operation, "timeout");
    }
    cfg.interceptor_state().store_put(accounted);
}

impl Intercept for AttemptMetrics {
    fn name(&self) -> &'static str {
        "AttemptMetrics"
    }

    fn read_before_attempt(
        &self,
        _context: &BeforeTransmitInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag
    ) -> Result<(), BoxError> {
        let current = attempts(cfg);
        account_timeouts(cfg, current.saturating_sub(1));
        Ok(())
    }

    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag
    ) -> Result<(), BoxError> {
        let result = match context.output_or_error() {
            Some(Ok(_)) => "ok",
            Some(Err(err)) if err.is_timeout_error() || err.as_connector_error().is_some_and(|e| e.is_timeout()) => {
                "timeout"
            }
            _ => "error"
        };
        metrics::s3_attempt(&operation(cfg), result);
        let mut accounted = cfg.load::<Accounted>().copied().unwrap_or_default();
        accounted.0 += 1;
        cfg.interceptor_state().store_put(accounted);
        Ok(())
    }

    fn read_after_execution(
        &self,
        _context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag
    ) -> Result<(), BoxError> {
        let current = attempts(cfg);
        account_timeouts(cfg, current);
        Ok(())
    }
}
