//! Experimental public-SDK adapter; never registered with SessionApplication.
use agent_runtime_protocol::{
    decode_worker_response, encode_worker_request, RuntimeEvent, RuntimeStateSnapshot,
    RuntimeTurnRequest, WorkerRequest, WorkerResponse,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::os::unix::fs::OpenOptionsExt;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};
use thinkthread_agent_extension::*;

fn trace(stage: &str) {
    if let Some(dir) = std::env::var_os("XGOVERNOR_TT_POC_TRACE_DIR") {
        use std::io::Write;
        if let Ok(mut f) = fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(PathBuf::from(dir).join(format!("extension-{}.log", std::process::id())))
        {
            let _ = writeln!(f, "{stage}");
        }
    }
}
const MAX_BUFFER: usize = 8 * 1024 * 1024;
fn format() -> SessionFormat {
    SessionFormat {
        id: "xgovernor.xiaoo.worker.poc".into(),
        version: 1,
    }
}
fn fail(code: &str) -> ExtensionError {
    ExtensionError::provider(
        "xiaoo_poc",
        code,
        "Experimental worker adapter rejected the operation",
    )
    .unwrap()
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    worker_state: RuntimeStateSnapshot,
}
fn validated(path: &Path) -> ProviderResult<Vec<u8>> {
    let m = fs::symlink_metadata(path).map_err(|_| fail("state_missing"))?;
    if !m.file_type().is_file() || m.len() > MAX_BUFFER as u64 {
        return Err(fail("state_invalid"));
    }
    let bytes = fs::read(path).map_err(|_| fail("state_read"))?;
    let r: Record = serde_json::from_slice(&bytes).map_err(|_| fail("state_invalid"))?;
    if r.version != 1 {
        return Err(fail("state_version"));
    }
    r.worker_state
        .validate("xiaoo", 1)
        .map_err(|_| fail("state_version"))?;
    Ok(bytes)
}
#[derive(Default)]
struct Adapter {
    dir: Option<PathBuf>,
    buffer: Vec<u8>,
    ready: bool,
    active: Option<MessageId>,
    output: String,
    state_seen: bool,
}
impl Adapter {
    fn path(&self) -> ProviderResult<PathBuf> {
        self.dir
            .as_ref()
            .map(|p| p.join("session.json"))
            .ok_or_else(|| fail("unprepared"))
    }
    fn boundary(&self) -> ProviderResult<CheckpointBoundary> {
        if !self.ready || self.active.is_some() || !self.buffer.is_empty() {
            return Err(fail("busy"));
        }
        let bytes = validated(&self.path()?)?;
        let r: Record = serde_json::from_slice(&bytes).map_err(|_| fail("state_invalid"))?;
        let kind = if r
            .worker_state
            .state
            .get("turn_count")
            .and_then(|v| v.as_u64())
            == Some(0)
            && r.worker_state
                .state
                .get("messages")
                .and_then(|v| v.as_array())
                .is_some_and(|m| m.is_empty())
        {
            CheckpointBoundaryKind::Initial
        } else {
            CheckpointBoundaryKind::Terminal
        };
        Ok(CheckpointBoundary {
            kind,
            proof: format!("sha256:{:x}", Sha256::digest(bytes)),
        })
    }
    fn seal(&self, dir: &Path) -> ProviderResult<SessionFormat> {
        self.boundary()?;
        let bytes = validated(&self.path()?)?;
        let p = dir.join("session.json");
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&p)
            .map_err(|_| fail("seal_write"))?;
        f.write_all(&bytes)
            .and_then(|_| f.sync_all())
            .map_err(|_| fail("seal_write"))?;
        fs::File::open(dir)
            .and_then(|f| f.sync_all())
            .map_err(|_| fail("seal_write"))?;
        Ok(format())
    }
    fn materialize(&self, req: MaterializeSessionRequest) -> ProviderResult<SessionFormat> {
        if req.source_format != format() {
            return Err(fail("state_version"));
        }
        let bytes = validated(&req.checkpoint_dir.join("session.json"))?;
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(req.session_dir.join("session.json"))
            .map_err(|_| fail("materialize_write"))?;
        f.write_all(&bytes)
            .and_then(|_| f.sync_all())
            .map_err(|_| fail("materialize_write"))?;
        fs::File::open(req.session_dir)
            .and_then(|f| f.sync_all())
            .map_err(|_| fail("materialize_write"))?;
        Ok(format())
    }
    fn ingest(&mut self, bytes: &[u8]) -> ProviderResult<Option<TurnResult>> {
        if self.buffer.len() + bytes.len() > MAX_BUFFER {
            return Err(fail("worker_output_limit"));
        }
        self.buffer.extend_from_slice(bytes);
        let mut terminal = None;
        while let Some(end) = self.buffer.iter().position(|b| *b == b'\n') {
            let raw: Vec<u8> = self.buffer.drain(..=end).collect();
            let line = std::str::from_utf8(&raw).map_err(|_| fail("worker_encoding"))?;
            if line.trim().is_empty() {
                continue;
            }
            let response = decode_worker_response(line).map_err(|_| fail("worker_protocol"))?;
            match response {
                WorkerResponse::Ready => {
                    if self.active.is_some() {
                        return Err(fail("unexpected_ready"));
                    }
                    validated(&self.path()?)?;
                    self.ready = true;
                }
                WorkerResponse::State { state } => {
                    if self.active.is_none() {
                        return Err(fail("unexpected_state"));
                    }
                    state
                        .validate("xiaoo", 1)
                        .map_err(|_| fail("state_version"))?;
                    // The trusted bridge durably writes this exact record before forwarding it.
                    let record: Record = serde_json::from_slice(&validated(&self.path()?)?)
                        .map_err(|_| fail("state_invalid"))?;
                    if record.worker_state != state {
                        return Err(fail("state_mismatch"));
                    }
                    self.state_seen = true;
                }
                WorkerResponse::Event {
                    event: RuntimeEvent::OutputDelta { delta, .. },
                } => {
                    if self.active.is_none() {
                        return Err(fail("unexpected_event"));
                    }
                    if self.output.len() + delta.len() > MAX_BUFFER {
                        return Err(fail("worker_output_limit"));
                    }
                    self.output.push_str(&delta);
                }
                WorkerResponse::Event { event } if event.is_terminal() => {
                    if terminal.is_some() || !self.state_seen {
                        return Err(fail("uncommitted_terminal"));
                    }
                    let id = self
                        .active
                        .take()
                        .ok_or_else(|| fail("duplicate_terminal"))?;
                    let outcome = match serde_json::to_value(&event)
                        .map_err(|_| fail("worker_protocol"))?
                        .get("outcome")
                        .and_then(|v| v.as_str())
                    {
                        Some("cancelled") => TurnOutcome::Interrupted,
                        Some("complete") => TurnOutcome::Completed,
                        Some(_) => TurnOutcome::Failed,
                        None => TurnOutcome::Failed,
                    };
                    let mut result = TurnResult {
                        message_id: id,
                        outcome,
                        text: std::mem::take(&mut self.output),
                        truncated: false,
                    };
                    result.enforce_size_limit();
                    terminal = Some(result);
                    self.ready = true;
                }
                WorkerResponse::Error { .. }
                | WorkerResponse::Unknown
                | WorkerResponse::Event {
                    event: RuntimeEvent::Unknown,
                } => return Err(fail("worker_failure")),
                WorkerResponse::Event { .. } => {
                    if self.active.is_none() {
                        return Err(fail("unexpected_event"));
                    }
                }
            }
        }
        Ok(terminal)
    }
}
impl AgentExtension for Adapter {
    fn describe(&mut self) -> ProviderResult<ExtensionDescription> {
        trace("describe");
        Ok(ExtensionDescription {
            name: "xiaoo".into(),
            version: "0.1.0".into(),
            child_tui: true,
            model_binding: false,
            turn_results: true,
            interrupt_turn: false,
            session_format: format(),
            refresh_observation: false,
            session_fork: Some(SessionForkSupport { format: format() }),
            checkpoint: Some(CheckpointSupport {
                capture: true,
                restore: true,
                format: format(),
            }),
            agent_events: None,
        })
    }
    fn prepare(&mut self, c: AgentLaunchContext) -> ProviderResult<LaunchPlan> {
        trace("prepare");
        trace(&format!(
            "model_present={};resources={}",
            c.models.is_some(),
            c.resources.len()
        ));
        if c.models.is_some() {
            return Err(fail("models_unsupported"));
        }
        if c.resources.iter().any(|r| {
            matches!(r,ExtensionResource::Instruction{version,..} if *version!=1) && r.required()
        }) {
            return Err(fail("resources_unsupported"));
        }
        let exe = c.executable.ok_or_else(|| fail("launcher_required"))?;
        self.dir = Some(c.session_dir.clone());
        let mut cmd = vec![
            "/usr/bin/python3".into(),
            exe.display().to_string(),
            "--session".into(),
            c.session_dir.display().to_string(),
            "--workspace".into(),
            c.fs.display().to_string(),
        ];
        cmd.extend(c.args);
        cmd.extend(["--identity".into(), c.thinkthread_id.to_string()]);
        for r in &c.resources {
            if matches!(r, ExtensionResource::Instruction { version: 1, .. }) {
                cmd.extend([
                    "--instruction".into(),
                    r.readable_path().display().to_string(),
                ]);
            }
        }
        Ok(LaunchPlan {
            command: cmd,
            env: BTreeMap::new(),
            resource_integrations: c
                .resources
                .iter()
                .map(|r| ResourceIntegration {
                    id: r.id().into(),
                    status: if matches!(r, ExtensionResource::Instruction { version: 1, .. }) {
                        ResourceIntegrationStatus::Integrated
                    } else {
                        ResourceIntegrationStatus::Unsupported
                    },
                })
                .collect(),
        })
    }
    fn observe(&mut self, c: TerminalChunk) -> ProviderResult<AgentObservation> {
        let completed = self.ingest(&c.decode().map_err(|_| fail("worker_encoding"))?)?;
        Ok(AgentObservation {
            session_state: if self.active.is_some() {
                SessionState::Busy
            } else if self.ready {
                SessionState::Ready
            } else {
                SessionState::Starting
            },
            input_ready: self.ready && self.active.is_none(),
            buffer_empty: self.buffer.is_empty(),
            completed_turn: completed,
            delivery_aborted: None,
            actions: vec![],
        })
    }
    fn deliver(&mut self, d: AgentDelivery) -> ProviderResult<DeliveryOutcome> {
        if !self.ready || self.active.is_some() {
            return Ok(DeliveryOutcome::Deferred);
        }
        let line = encode_worker_request(&WorkerRequest::SubmitTurn(RuntimeTurnRequest {
            runtime_id: "thinkthread-poc".into(),
            turn_id: d.message_id.to_string(),
            text: d.text,
            entry: Default::default(),
            llm: None,
            reasoning_effort: None,
            ext: Default::default(),
        }))
        .map_err(|_| fail("worker_protocol"))?;
        self.active = Some(d.message_id);
        self.ready = false;
        self.state_seen = false;
        self.output.clear();
        Ok(DeliveryOutcome::Delivered {
            actions: vec![TerminalAction::write(
                line.as_bytes(),
                d.terminal_epoch.get(),
            )],
        })
    }
    fn seal_session(&mut self, r: SealSessionRequest) -> ProviderResult<SealedSession> {
        Ok(SealedSession {
            format: self.seal(&r.checkpoint_dir)?,
        })
    }
    fn materialize_session(
        &mut self,
        r: MaterializeSessionRequest,
    ) -> ProviderResult<SessionFormat> {
        self.materialize(r)
    }
    fn inspect_checkpoint_boundary(
        &mut self,
        _: JsonSafeU64,
    ) -> ProviderResult<CheckpointBoundary> {
        self.boundary()
    }
    fn seal_checkpoint(&mut self, r: SealCheckpointRequest) -> ProviderResult<SealedCheckpoint> {
        let before = self.boundary()?;
        if before != r.expected_boundary {
            return Err(fail("boundary_changed"));
        }
        let format = self.seal(&r.checkpoint_dir)?;
        if self.boundary()? != before {
            return Err(fail("boundary_changed"));
        }
        Ok(SealedCheckpoint {
            format,
            boundary: before,
        })
    }
    fn materialize_checkpoint(
        &mut self,
        r: MaterializeSessionRequest,
    ) -> ProviderResult<SessionFormat> {
        self.materialize(r)
    }
    fn restored_event_baseline(&mut self) -> ProviderResult<RestoredEventBaseline> {
        Ok(RestoredEventBaseline {
            source_cursor: None,
        })
    }
    fn shutdown(&mut self) -> ProviderResult<Vec<TerminalAction>> {
        Ok(vec![])
    }
}
fn main() -> std::process::ExitCode {
    trace("main");
    match serve_stdio(Adapter::default()) {
        Ok(()) => {
            trace("exit_ok");
            std::process::ExitCode::SUCCESS
        }
        Err(e) => {
            trace(match e {
                RuntimeError::Frame(_) => "exit_frame",
                RuntimeError::InvalidOutput(_) => "exit_invalid_output",
                RuntimeError::Handshake(_) => "exit_handshake",
                RuntimeError::InvalidRequest(_) => "exit_invalid_request",
            });
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn adapter() -> (tempfile::TempDir, Adapter) {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("session.json"), json!({"version":1,"worker_state":{"runtime_kind":"xiaoo","schema_version":1,"state":{"turn_count":0,"messages":[]}}}).to_string()).unwrap();
        let a = Adapter {
            dir: Some(dir.path().into()),
            ready: true,
            ..Default::default()
        };
        (dir, a)
    }
    fn delivery(a: &mut Adapter) {
        a.deliver(serde_json::from_value(json!({"messageId":"msg-00000000-0000-4000-8000-000000000001","senderThinkthreadId":null,"text":"hello","expectsReply":true,"terminalEpoch":1})).unwrap()).unwrap();
    }
    #[test]
    fn advertised_capabilities_validate_with_public_sdk() {
        Adapter::default().describe().unwrap().validate().unwrap();
    }
    fn launch_context(version: u32) -> AgentLaunchContext {
        serde_json::from_value(json!({"thinkthreadId":"tt-00000000-0000-4000-8000-000000000001","parentId":null,"fs":"/workspace","sessionDir":"/session","args":[],"executable":"/launcher.py","models":null,"resources":[{"kind":"instruction","id":"rules","version":version,"required":true,"path":"/readonly/rules"}]})).unwrap()
    }
    #[test]
    fn required_instruction_is_explicitly_integrated() {
        let plan = Adapter::default().prepare(launch_context(1)).unwrap();
        assert_eq!(
            plan.resource_integrations[0].status,
            ResourceIntegrationStatus::Integrated
        );
        assert!(plan
            .command
            .windows(2)
            .any(|p| p == ["--instruction", "/readonly/rules"]));
    }
    #[test]
    fn unknown_required_instruction_version_is_rejected() {
        assert_eq!(
            Adapter::default()
                .prepare(launch_context(2))
                .unwrap_err()
                .code(),
            "provider.xiaoo_poc.resources_unsupported"
        );
    }
    #[test]
    fn rejects_unknown_state_version() {
        let (d, a) = adapter();
        fs::write(d.path().join("session.json"),json!({"version":2,"worker_state":{"runtime_kind":"xiaoo","schema_version":1,"state":{}}}).to_string()).unwrap();
        assert_eq!(
            a.boundary().unwrap_err().code(),
            "provider.xiaoo_poc.state_version"
        );
    }
    #[test]
    fn busy_turn_cannot_seal_or_publish_boundary() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        assert_eq!(a.boundary().unwrap_err().code(), "provider.xiaoo_poc.busy");
    }
    #[test]
    fn terminal_without_durable_state_is_rejected() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        assert_eq!(a.ingest(b"{\"kind\":\"event\",\"event\":{\"kind\":\"completed\",\"outcome\":\"complete\",\"usage\":{}}}\n").unwrap_err().code(),"provider.xiaoo_poc.uncommitted_terminal");
    }
    #[test]
    fn fragmented_lines_are_buffered_until_complete() {
        let (_d, mut a) = adapter();
        assert!(a.ingest(b"{\"kind\":\"rea").unwrap().is_none());
        assert!(!a.buffer.is_empty());
        assert!(a.ingest(b"dy\"}\r\n").unwrap().is_none());
        assert!(a.buffer.is_empty());
    }
    #[test]
    fn boundary_changes_reject_sealing() {
        let (d, mut a) = adapter();
        let b = a.boundary().unwrap();
        let target = tempfile::tempdir().unwrap();
        fs::write(d.path().join("session.json"),json!({"version":1,"worker_state":{"runtime_kind":"xiaoo","schema_version":1,"state":{"turn_count":1,"messages":[]}}}).to_string()).unwrap();
        assert_eq!(
            a.seal_checkpoint(SealCheckpointRequest {
                checkpoint_dir: target.path().into(),
                expected_boundary: b
            })
            .unwrap_err()
            .code(),
            "provider.xiaoo_poc.boundary_changed"
        );
        assert!(!target.path().join("session.json").exists());
    }
    #[test]
    fn materialization_preserves_only_validated_worker_record() {
        let (_d, a) = adapter();
        let source = tempfile::tempdir().unwrap();
        a.seal(source.path()).unwrap();
        let target = tempfile::tempdir().unwrap();
        a.materialize(MaterializeSessionRequest {
            checkpoint_dir: source.path().into(),
            session_dir: target.path().into(),
            source_format: format(),
        })
        .unwrap();
        assert_eq!(
            validated(&source.path().join("session.json")).unwrap(),
            validated(&target.path().join("session.json")).unwrap()
        );
        assert_eq!(fs::read_dir(target.path()).unwrap().count(), 1);
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(target.path().join("session.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    #[test]
    fn materialize_never_overwrites_existing_target() {
        let (_d, a) = adapter();
        let source = tempfile::tempdir().unwrap();
        a.seal(source.path()).unwrap();
        assert_eq!(
            a.materialize(MaterializeSessionRequest {
                checkpoint_dir: source.path().into(),
                session_dir: source.path().into(),
                source_format: format()
            })
            .unwrap_err()
            .code(),
            "provider.xiaoo_poc.materialize_write"
        );
    }
    #[test]
    fn oversized_terminal_transport_rejected() {
        let (_d, mut a) = adapter();
        assert_eq!(
            a.ingest(&vec![b'x'; MAX_BUFFER + 1]).unwrap_err().code(),
            "provider.xiaoo_poc.worker_output_limit"
        );
    }
}
