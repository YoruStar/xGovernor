use super::*;
use serde_json::json;

/// Keep only known operation names, rejection codes and receipt flags.
pub(super) struct Cause {
    operation: String,
    stage: &'static str,
    pub(super) stopped: bool,
    cleanup: bool,
    idle: Option<(RuntimePhase, u32)>,
    pub(super) primary: Option<Value>,
}

impl Cause {
    pub(super) fn unknown(operation: &str, stage: &'static str) -> Self {
        Self {
            idle: None,
            operation: operation.into(),
            stage,
            stopped: false,
            cleanup: false,
            primary: None,
        }
    }

    pub(super) fn connection(operation: &str, confirmed: bool) -> Self {
        Self {
            idle: None,
            operation: operation.into(),
            stage: "connection",
            stopped: confirmed,
            cleanup: confirmed,
            primary: None,
        }
    }

    pub(super) fn bridge(params: &Value) -> Self {
        let operation = params["operation"].as_str().unwrap_or_default();
        let stage = match operation {
            "terminal/create" | "fs/write_text_file" => return Self::unknown(operation, "receipt"),
            "terminal/kill" | "terminal/release" => "cleanup",
            "terminal/wait_for_exit" | "terminal/output" => "exit",
            _ => return Self::unknown("bridge", "notification"),
        };
        Self {
            idle: None,
            operation: operation.into(),
            stage,
            stopped: params["stopConfirmed"] == true,
            cleanup: params["cleanupConfirmed"] == true,
            primary: match params["primaryFailure"]["code"].as_str() {
                Some("not_started") => Some("not_started"),
                Some("permission_denied") => Some("permission_denied"),
                Some("invalid_path") => Some("invalid_path"),
                _ => None,
            }
            .map(|code| json!({"operation":"terminal/wait_for_exit","code":code})),
        }
    }

    pub(super) fn idle(phase: RuntimePhase, seconds: u32, fenced: bool) -> Self {
        Self {
            operation: match phase {
                RuntimePhase::Model => "model",
                RuntimePhase::Terminal => "terminal",
                _ => "tool",
            }
            .into(),
            stage: "idle",
            stopped: fenced,
            cleanup: fenced,
            idle: Some((phase, seconds)),
            primary: None,
        }
    }

    fn code(&self, settled: bool, unknown: bool) -> &'static str {
        if let Some((phase, _)) = self.idle {
            return if phase == RuntimePhase::Model {
                MODEL_IDLE_TIMEOUT
            } else {
                TOOL_IDLE_TIMEOUT
            };
        }
        if settled && !unknown && self.stopped && self.cleanup {
            EXECUTION_ENVIRONMENT_UNUSABLE
        } else {
            OPERATION_RESULT_UNKNOWN
        }
    }

    fn message(&self) -> String {
        format!(
            "{} failed during {} (stop_confirmed={}, cleanup_confirmed={})",
            self.operation, self.stage, self.stopped, self.cleanup
        )
    }

    pub(super) fn failure(&self, settled: bool, complete: bool, unknown: bool) -> RuntimeFailure {
        let mut message = self.message();
        let confirmed = self.idle.is_none() || (settled && !unknown);
        if let Some((_, seconds)) = self.idle {
            message = format!(
                "{} idle for {seconds}s (cleanup_confirmed={})",
                self.operation,
                settled && !unknown
            );
        }
        if !settled {
            message.push_str(", turn cleanup unconfirmed");
        }
        let mut failure = RuntimeFailure {
            code: self.code(settled, unknown).into(),
            message,
            retryable: false,
            details: json!({"operation": self.operation, "stage": self.stage,
                "stop_confirmed": confirmed && self.stopped, "cleanup_confirmed": confirmed && self.cleanup,
                "turn_cleanup_confirmed": settled, "has_unknown_outcome": unknown,
                "usage_complete": complete}),
        };
        if let Some((_, seconds)) = self.idle {
            failure.details["idle_timeout_s"] = seconds.into();
        }
        if let Some(primary) = &self.primary {
            failure.details["primary_failure"] = primary.clone();
        }
        failure
    }
}

#[derive(Default)]
pub(super) struct Environment {
    cause: OnceLock<Cause>,
    has_unknown_outcome: AtomicBool,
    settlement: OnceLock<(bool, bool)>,
    pub blocked: CancellationToken,
}

impl Environment {
    pub(super) fn idle_timeout(&self) -> Option<(RuntimePhase, u32)> {
        self.cause.get()?.idle
    }

    pub(super) fn unknown(&self) -> bool {
        self.has_unknown_outcome.load(Ordering::Acquire)
    }

    pub fn fail(&self, cause: Cause) {
        // A later missing receipt changes settlement, never the first diagnostic.
        if !cause.stopped || !cause.cleanup {
            self.has_unknown_outcome.store(true, Ordering::Release);
        }
        if self.cause.set(cause).is_ok() {
            self.blocked.cancel();
        }
    }

    pub fn finish(&self, settled: bool, complete: bool) -> Option<RuntimeFailure> {
        let cause = self.cause.get()?;
        let &(settled, complete) = self.settlement.get_or_init(|| (settled, complete));
        Some(cause.failure(
            settled,
            complete,
            self.has_unknown_outcome.load(Ordering::Acquire),
        ))
    }

    pub fn check(&self) -> Result<(), RuntimeError> {
        if let Some(cause) = self.cause.get() {
            let (settled, complete) = self.settlement.get().copied().unwrap_or((true, false));
            let failure = cause.failure(
                settled,
                complete,
                self.has_unknown_outcome.load(Ordering::Acquire),
            );
            return Err(RuntimeError::InvalidRequest {
                code: failure.code,
                message: failure.message,
            });
        }
        Ok(())
    }
}
