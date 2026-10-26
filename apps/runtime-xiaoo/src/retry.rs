//! Turn-scoped model throttling. Provider errors remain private to the worker.
use agent_runtime_protocol::RuntimeEvent;
use agent_types::LlmError;
use rand::Rng;
use serde_json::{json, Value};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

// The SDK error uses zero for an absent hint. Keep an explicit Responses zero distinct.
pub(crate) const ZERO_RETRY_AFTER_MESSAGE: &str = "rate limited with explicit zero retry-after";

#[derive(Clone, Debug)]
pub(crate) struct RetryConfig {
    max_retries: u32,
    max_wait_ms: u64,
}

impl RetryConfig {
    pub(crate) fn from_env() -> Result<Self, String> {
        fn value(name: &str, default: u64, max: u64) -> Result<u64, String> {
            match std::env::var(name) {
                Err(std::env::VarError::NotPresent) => Ok(default),
                Ok(raw) => raw
                    .parse::<u64>()
                    .ok()
                    .filter(|v| *v <= max)
                    .ok_or_else(|| format!("{name} must be an integer in 0..={max}")),
                Err(_) => Err(format!("invalid {name}")),
            }
        }
        Ok(Self {
            max_retries: value("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_RETRIES", 10, 50)? as u32,
            max_wait_ms: value("XGOVERNOR_XIAOO_RATE_LIMIT_MAX_WAIT_MS", 900_000, 3_600_000)?,
        })
    }
}

#[derive(Default)]
struct Progress {
    waited_ms: u64,
    exhausted: Option<u64>,
    wait_cancelled: bool,
}

pub(crate) struct TurnRetry {
    config: RetryConfig,
    pub(crate) cancel: CancellationToken,
    events: mpsc::UnboundedSender<RuntimeEvent>,
    progress: Mutex<Progress>,
}

impl TurnRetry {
    pub(crate) fn new(
        config: RetryConfig,
        cancel: CancellationToken,
        events: mpsc::UnboundedSender<RuntimeEvent>,
    ) -> Self {
        Self {
            config,
            cancel,
            events,
            progress: Mutex::new(Progress::default()),
        }
    }

    pub(crate) fn clear_failure(&self) {
        let mut progress = self.progress.lock().expect("retry progress lock");
        progress.exhausted = None;
        progress.wait_cancelled = false;
    }

    pub(crate) fn failure(&self) -> Option<u64> {
        self.progress.lock().expect("retry progress lock").exhausted
    }

    pub(crate) fn was_wait_cancelled(&self) -> bool {
        self.progress
            .lock()
            .expect("retry progress lock")
            .wait_cancelled
    }

    fn cancel_wait(&self) -> LlmError {
        self.progress
            .lock()
            .expect("retry progress lock")
            .wait_cancelled = true;
        LlmError::Cancelled
    }

    pub(crate) async fn wait(
        &self,
        previous_retries: u32,
        suggested_ms: u64,
        explicit_zero: bool,
        output_started: bool,
    ) -> Result<(), LlmError> {
        let hint = (suggested_ms > 0 || explicit_zero).then_some(suggested_ms);
        let (wait_ms, attempt) = {
            let mut progress = self.progress.lock().expect("retry progress lock");
            let wait_ms = delay_ms(hint, previous_retries, rand::thread_rng().gen());
            if output_started
                || self.config.max_wait_ms == 0
                || previous_retries >= self.config.max_retries
                || wait_ms > self.config.max_wait_ms.saturating_sub(progress.waited_ms)
            {
                progress.exhausted = Some(hint.unwrap_or(wait_ms));
                // Do not return RateLimited: the SDK wrapper has its own retry.
                return Err(LlmError::RequestFailed {
                    message: "model rate limited".into(),
                });
            }
            (wait_ms, previous_retries + 1)
        };
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return Err(self.cancel_wait()),
            _ = tokio::time::sleep(Duration::from_millis(wait_ms)) => {}
        }
        if self.cancel.is_cancelled() {
            return Err(self.cancel_wait());
        }
        let mut progress = self.progress.lock().expect("retry progress lock");
        progress.waited_ms += wait_ms;
        let _ = self.events.send(RuntimeEvent::Extension {
            namespace: "xiaoo".into(),
            payload: json!({
                "kind": "model_rate_limit_retry", "attempt": attempt,
                "wait_ms": wait_ms, "total_wait_ms": progress.waited_ms,
                "reason": "rate_limited",
            }),
        });
        Ok(())
    }
}

fn delay_ms(suggested_ms: Option<u64>, previous_retries: u32, random: f64) -> u64 {
    if let Some(suggested_ms) = suggested_ms {
        suggested_ms.saturating_add((random * 1000.0) as u64)
    } else {
        let base = 2_000u64
            .saturating_mul(1u64 << previous_retries.min(6))
            .min(60_000);
        (base as f64 * (1.0 + random * 0.2)).min(60_000.0) as u64
    }
}

pub(crate) fn retry_after_ms(raw: &str) -> Option<u64> {
    if let Ok(seconds) = raw.parse::<u64>() {
        Some(seconds.saturating_mul(1000))
    } else {
        httpdate::parse_http_date(raw).ok().map(|date| {
            date.duration_since(SystemTime::now())
                .unwrap_or_default()
                .as_millis()
                .min(u64::MAX as u128) as u64
        })
    }
}

pub(crate) fn insufficient_quota(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .is_some_and(|value| {
            ["code", "type"]
                .iter()
                .any(|field| value["error"][field] == "insufficient_quota")
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_delay_and_structured_quota_markers() {
        for (n, base) in [2000, 4000, 8000, 16000, 32000, 60000]
            .into_iter()
            .enumerate()
        {
            assert_eq!(delay_ms(None, n as u32, 0.0), base);
            assert_eq!(delay_ms(None, n as u32, 1.0), (base * 12 / 10).min(60000));
        }
        assert_eq!(delay_ms(Some(u64::MAX), 0, 1.0), u64::MAX);
        assert_eq!(retry_after_ms("3"), Some(3000));
        for invalid in ["abc", "-1", ""] {
            assert_eq!(retry_after_ms(invalid), None);
        }
        assert!(insufficient_quota(
            r#"{"error":{"code":"insufficient_quota"}}"#
        ));
        assert!(insufficient_quota(
            r#"{"error":{"type":"insufficient_quota"}}"#
        ));
        assert!(!insufficient_quota(
            r#"{"error":{"message":"insufficient_quota"}}"#
        ));
    }
}
