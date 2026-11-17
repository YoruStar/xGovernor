//! Test-only backend for exercising the compatibility assertions.
use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use orchestration_compat::Fixture;
use orchestration_contract::execution::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

type Files = BTreeMap<String, String>;

#[derive(Default)]
struct Memory {
    states: BTreeMap<String, Files>,
    branches: BTreeMap<String, Files>,
    jobs: BTreeMap<String, JobState>,
    receipts: BTreeMap<(String, String), (Value, Value)>,
    next: u64,
    lose_fork_response: bool,
}

impl Memory {
    fn id(&mut self, prefix: &str) -> String {
        self.next += 1;
        format!("{prefix}-{}", self.next)
    }

    fn branch(&self, branch: &str) -> BackendResult<&Files> {
        self.branches
            .get(branch)
            .ok_or_else(|| rejected(ErrorCode::BranchNotFound))
    }

    fn mutation<T: Serialize, R: Serialize + DeserializeOwned>(
        &mut self,
        method: &str,
        context: &MutationContext,
        request: &T,
        execute: impl FnOnce(&mut Self) -> BackendResult<R>,
    ) -> BackendResult<R> {
        let key = (method.into(), context.idempotency_key.clone());
        let params = serde_json::to_value(request).unwrap();
        if let Some((original, result)) = self.receipts.get(&key) {
            if original != &params {
                return Err(rejected(ErrorCode::IdempotencyConflict));
            }
            return Ok(serde_json::from_value(result.clone()).unwrap());
        }
        let result = execute(self)?;
        self.receipts
            .insert(key, (params, serde_json::to_value(&result).unwrap()));
        Ok(result)
    }
}

fn rejected(code: ErrorCode) -> BackendError {
    BackendError::Rejected {
        code,
        message: "memory fixture rejection".into(),
    }
}

struct Backend(Mutex<Memory>);

#[async_trait]
impl ExecutionBackend for Backend {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            capabilities: [
                Capability::Snapshot,
                Capability::Fork,
                Capability::AgentTurn,
                Capability::CancelJob,
                Capability::Inspect,
                Capability::Exec,
                Capability::FileRead,
                Capability::FileWrite,
                Capability::Diff,
                Capability::Release,
            ]
            .into_iter()
            .collect(),
            network_policies: [NetworkPolicy::Offline].into_iter().collect(),
            isolation: Isolation::None,
            joint_snapshots: false,
            independent_branches: true,
            can_reset_history: true,
        }
    }

    async fn snapshot(&self, r: SnapshotRequest) -> BackendResult<Snapshot> {
        self.0
            .lock()
            .unwrap()
            .mutation("host.snapshot", &r.context, &r, |m| {
                let files = m.branch(&r.branch_id)?.clone();
                let state_id = m.id("state");
                m.states.insert(state_id.clone(), files);
                Ok(Snapshot {
                    state_id,
                    expires_at: "2099-01-01T00:00:00Z".into(),
                })
            })
    }

    async fn fork(&self, r: ForkRequest) -> BackendResult<Branch> {
        let mut m = self.0.lock().unwrap();
        let result = m.mutation("host.fork", &r.context, &r, |m| {
            if r.network_policy != NetworkPolicy::Offline {
                return Err(rejected(ErrorCode::Unsupported));
            }
            let files = m
                .states
                .get(&r.parent_state_id)
                .ok_or_else(|| rejected(ErrorCode::StateExpired))?
                .clone();
            let branch_id = m.id("branch");
            m.branches.insert(branch_id.clone(), files);
            Ok(Branch { branch_id })
        })?;
        if m.lose_fork_response {
            m.lose_fork_response = false;
            return Err(BackendError::OutcomeUnknown {
                operation: OperationIdentity {
                    run_id: r.context.call.run_id,
                    method: "host.fork".into(),
                    idempotency_key: r.context.idempotency_key,
                },
                message: "injected response loss after fork".into(),
            });
        }
        Ok(result)
    }

    async fn agent_turn(&self, r: AgentTurnRequest) -> BackendResult<JobReceipt> {
        self.0
            .lock()
            .unwrap()
            .mutation("host.agent_turn", &r.context, &r, |m| {
                m.branch(&r.branch_id)?;
                let job_id = m.id("job");
                m.jobs.insert(
                    job_id.clone(),
                    JobState::Completed(JobCompleted {
                        output: "memory Agent output".into(),
                        usage: BTreeMap::new(),
                        exit_code: None,
                        truncated: false,
                    }),
                );
                Ok(JobReceipt {
                    job_id,
                    status: Accepted::Accepted,
                })
            })
    }

    async fn cancel_job(&self, r: CancelJobRequest) -> BackendResult<CancelJobResponse> {
        self.0
            .lock()
            .unwrap()
            .mutation("host.cancel_job", &r.context, &r, |m| {
                let job = m
                    .jobs
                    .get_mut(&r.job_id)
                    .ok_or_else(|| rejected(ErrorCode::JobNotFound))?;
                if matches!(job, JobState::Accepted | JobState::Running) {
                    *job = JobState::Failed(JobFailed {
                        failure: Failure {
                            code: "cancelled".into(),
                            message: r.reason.clone(),
                        },
                        usage: BTreeMap::new(),
                    });
                }
                Ok(CancelJobResponse {
                    job_id: r.job_id.clone(),
                    status: CancelJobStatus::Stopped,
                })
            })
    }

    async fn inspect(&self, r: InspectRequest) -> BackendResult<Content> {
        let m = self.0.lock().unwrap();
        Ok(Content {
            content: format!("{} files", m.branch(&r.branch_id)?.len()),
        })
    }

    async fn exec(&self, r: ExecRequest) -> BackendResult<JobReceipt> {
        self.0
            .lock()
            .unwrap()
            .mutation("host.exec", &r.context, &r, |m| {
                m.branch(&r.branch_id)?;
                let job_id = m.id("job");
                let state = if r.argv == ["blocking"] {
                    JobState::Running
                } else {
                    JobState::Completed(JobCompleted {
                        output: "compat-exec".into(),
                        usage: BTreeMap::new(),
                        exit_code: Some(7),
                        truncated: false,
                    })
                };
                m.jobs.insert(job_id.clone(), state);
                Ok(JobReceipt {
                    job_id,
                    status: Accepted::Accepted,
                })
            })
    }

    async fn file_read(&self, r: FileReadRequest) -> BackendResult<FileContent> {
        let m = self.0.lock().unwrap();
        Ok(FileContent {
            content_base64: m
                .branch(&r.branch_id)?
                .get(&r.path)
                .ok_or_else(|| rejected(ErrorCode::InvalidParams))?
                .clone(),
        })
    }

    async fn file_write(&self, r: FileWriteRequest) -> BackendResult<FileWritten> {
        self.0
            .lock()
            .unwrap()
            .mutation("host.file_write", &r.context, &r, |m| {
                m.branch(&r.branch_id)?;
                m.branches
                    .get_mut(&r.branch_id)
                    .unwrap()
                    .insert(r.path.clone(), r.content_base64.clone());
                // Fixtures use exactly three-byte values, without base64 padding.
                Ok(FileWritten { written_bytes: 3 })
            })
    }

    async fn diff(&self, r: DiffRequest) -> BackendResult<Content> {
        let m = self.0.lock().unwrap();
        let base = m
            .states
            .get(&r.base_state_id)
            .ok_or_else(|| rejected(ErrorCode::StateExpired))?;
        let mut content = String::new();
        for (path, value) in m.branch(&r.branch_id)? {
            if base.get(path) != Some(value) {
                content.push_str(&format!("--- a/{path}\n+++ b/{path}\n+one\n"));
            }
        }
        Ok(Content { content })
    }

    async fn release(&self, r: ReleaseRequest) -> BackendResult<Released> {
        self.0
            .lock()
            .unwrap()
            .mutation("host.release", &r.context, &r, |m| {
                m.branches.remove(&r.branch_id);
                Ok(Released { released: true })
            })
    }

    async fn wait_job(&self, _: CallContext, job_id: &str) -> BackendResult<JobState> {
        self.0
            .lock()
            .unwrap()
            .jobs
            .get(job_id)
            .cloned()
            .ok_or_else(|| rejected(ErrorCode::JobNotFound))
    }

    async fn reconcile(
        &self,
        _: CallContext,
        operation: OperationIdentity,
    ) -> BackendResult<OperationResolution> {
        let m = self.0.lock().unwrap();
        match m
            .receipts
            .get(&(operation.method, operation.idempotency_key))
        {
            Some((_, result)) => Ok(OperationResolution::Succeeded(MutationResult::Fork(
                serde_json::from_value(result.clone()).unwrap(),
            ))),
            None => Ok(OperationResolution::NotStarted),
        }
    }
}

macro_rules! case {
    ($name:ident, $lose_response:expr) => {
        #[tokio::test]
        async fn $name() {
            let backend = Backend(Mutex::new(Memory {
                states: [("root".into(), Files::new())].into_iter().collect(),
                lose_fork_response: $lose_response,
                ..Memory::default()
            }));
            let fixture = Fixture {
                backend: &backend,
                context: CallContext {
                    plugin_id: "algorithm".into(),
                    run_id: stringify!($name).into(),
                    timeout_ms: 1000,
                },
                root_state_id: "root".into(),
                network_policy: NetworkPolicy::Offline,
                test_path: "compat.txt".into(),
                exec_argv: vec!["complete".into()],
                cancellable_argv: vec!["blocking".into()],
                cwd: ".".into(),
                turn_input: "emit output".into(),
            };
            orchestration_compat::$name(&fixture).await;
            assert!(backend.0.lock().unwrap().branches.is_empty());
        }
    };
}

case!(snapshot, false);
case!(fork, false);
case!(agent_turn, false);
case!(cancel_job, false);
case!(inspect, false);
case!(exec, false);
case!(file_read, false);
case!(file_write, false);
case!(diff, false);
case!(release, false);
case!(outcome_unknown, true);
