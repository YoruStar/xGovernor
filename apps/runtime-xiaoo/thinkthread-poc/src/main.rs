//! Experimental public-SDK adapter; never registered with SessionApplication.
use agent_runtime_protocol::{
    decode_worker_response, encode_worker_request, RuntimeCancelRequest, RuntimeEvent,
    RuntimeStateSnapshot, RuntimeTurnRequest, WorkerRequest, WorkerResponse,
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
    #[serde(default)]
    policy_binding: Option<PolicyBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_turn: Option<MessageId>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RolePolicy {
    system_prompt: String,
    max_turns: u32,
    tools_enabled: bool,
    allow_interaction: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyBinding {
    initial: RolePolicy,
    step: RolePolicy,
    completed_turns: u64,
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
    if let Some(p) = &r.policy_binding {
        for role in [&p.initial, &p.step] {
            if role.system_prompt.len() > 65536
                || !(1..=1000).contains(&role.max_turns)
                || role.allow_interaction
            {
                return Err(fail("policy_invalid"));
            }
        }
        if (p.step.tools_enabled && !p.initial.tools_enabled) || p.completed_turns == u64::MAX {
            return Err(fail("policy_invalid"));
        }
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
    last_terminal: Option<([u8; 32], [u8; 32])>,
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
        if r.pending_turn.is_some() || self.path()?.with_file_name("session.failed").exists() {
            return Err(fail("uncommitted_terminal"));
        }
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
        if self.path()?.with_file_name("session.failed").exists() {
            return Err(fail("worker_failure"));
        }
        let result = self.ingest_inner(bytes);
        if result.is_err() {
            fs::write(
                self.path()?.with_file_name("session.failed"),
                b"protocol failure\n",
            )
            .map_err(|_| fail("state_write"))?;
            self.ready = false;
        }
        result
    }
    fn commit_policy(&self, id: &MessageId) -> ProviderResult<()> {
        let path = self.path()?;
        let mut record: Record =
            serde_json::from_slice(&validated(&path)?).map_err(|_| fail("state_invalid"))?;
        if let Some(binding) = &mut record.policy_binding {
            if record.pending_turn.as_ref() != Some(id) {
                return Err(fail("turn_mismatch"));
            }
            binding.completed_turns = binding
                .completed_turns
                .checked_add(1)
                .filter(|v| *v < u64::MAX)
                .ok_or_else(|| fail("policy_invalid"))?;
            record.pending_turn = None;
            let bytes = serde_json::to_vec(&record).map_err(|_| fail("state_invalid"))?;
            let pending = path.with_file_name(format!(".commit-{}", std::process::id()));
            use std::io::Write;
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&pending)
                .map_err(|_| fail("state_write"))?;
            let result = file
                .write_all(&bytes)
                .and_then(|_| file.sync_all())
                .and_then(|_| fs::rename(&pending, &path))
                .and_then(|_| fs::File::open(path.parent().unwrap())?.sync_all());
            if result.is_err() {
                let _ = fs::remove_file(&pending);
                return Err(fail("state_write"));
            }
        }
        Ok(())
    }
    fn ingest_inner(&mut self, bytes: &[u8]) -> ProviderResult<Option<TurnResult>> {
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
            let record: Record = serde_json::from_slice(&validated(&self.path()?)?)
                .map_err(|_| fail("state_invalid"))?;
            if record.policy_binding.is_some()
                && matches!(
                    &response,
                    WorkerResponse::State { .. } | WorkerResponse::Event { .. }
                )
            {
                let frame: serde_json::Value =
                    serde_json::from_str(line).map_err(|_| fail("worker_protocol"))?;
                let identity = frame
                    .get("bridge_turn_id")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| fail("turn_mismatch"))?;
                if let Some(active) = &self.active {
                    if active.to_string() != identity
                        || record.pending_turn.as_ref() != Some(active)
                    {
                        return Err(fail("turn_mismatch"));
                    }
                } else if !matches!(&response, WorkerResponse::Event { event } if event.is_terminal())
                {
                    return Err(fail("turn_mismatch"));
                }
            }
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
                    let event_hash: [u8; 32] = Sha256::digest(line.trim().as_bytes()).into();
                    let state_hash: [u8; 32] = Sha256::digest(validated(&self.path()?)?).into();
                    if self.active.is_none() {
                        // Retransmission is idempotent only within the unchanged committed boundary.
                        if self.last_terminal == Some((event_hash, state_hash)) {
                            continue;
                        }
                        return Err(fail("duplicate_terminal"));
                    }
                    if !self.state_seen {
                        return Err(fail("uncommitted_terminal"));
                    }
                    let id = self
                        .active
                        .clone()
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
                    self.commit_policy(&result.message_id)?;
                    self.active = None;
                    terminal = Some(result);
                    let committed_hash = Sha256::digest(validated(&self.path()?)?).into();
                    self.last_terminal = Some((event_hash, committed_hash));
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
            interrupt_turn: true,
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
        self.last_terminal = None;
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
    fn interrupt(&mut self, epoch: JsonSafeU64) -> ProviderResult<Vec<TerminalAction>> {
        let Some(id) = &self.active else {
            return Ok(vec![]);
        };
        let line = encode_worker_request(&WorkerRequest::Cancel(RuntimeCancelRequest {
            runtime_id: "thinkthread-poc".into(),
            turn_id: Some(id.to_string()),
        }))
        .map_err(|_| fail("worker_protocol"))?;
        // The action requests interruption; only committed terminal observation ends the turn.
        Ok(vec![TerminalAction::write(line.as_bytes(), epoch.get())])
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
    #[test]
    fn interrupt_preserves_busy_boundary_until_worker_commits() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        let actions = a.interrupt(JsonSafeU64::new(1).unwrap()).unwrap();
        let line = actions[0].decode_write().unwrap().unwrap();
        let request: serde_json::Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(request["kind"], "cancel");
        assert_eq!(request["turn_id"], a.active.as_ref().unwrap().to_string());
        assert_eq!(a.boundary().unwrap_err().code(), "provider.xiaoo_poc.busy");
        assert_eq!(actions, a.interrupt(JsonSafeU64::new(1).unwrap()).unwrap());
    }
    #[test]
    fn idle_interrupt_does_not_create_an_action() {
        let (_d, mut a) = adapter();
        assert!(a
            .interrupt(JsonSafeU64::new(1).unwrap())
            .unwrap()
            .is_empty());
        assert!(a.boundary().is_ok());
    }
    #[test]
    fn checkpoint_policy_rejects_unknown_fields_and_authority_expansion() {
        let (d, a) = adapter();
        let path = d.path().join("session.json");
        let mut record: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let role = json!({"system_prompt":"init", "max_turns":1, "tools_enabled":false,"allow_interaction":false});
        record["policy_binding"] = json!({"initial":role,"step":role,"completed_turns":0});
        fs::write(&path, record.to_string()).unwrap();
        assert!(a.boundary().is_ok());
        record["policy_binding"]["step"]["tools_enabled"] = json!(true);
        fs::write(&path, record.to_string()).unwrap();
        assert_eq!(
            a.boundary().unwrap_err().code(),
            "provider.xiaoo_poc.policy_invalid"
        );
        record["policy_binding"]["step"]["extra"] = json!(true);
        fs::write(&path, record.to_string()).unwrap();
        assert_eq!(
            a.boundary().unwrap_err().code(),
            "provider.xiaoo_poc.state_invalid"
        );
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

    fn wire(value: serde_json::Value) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(&value).unwrap();
        bytes.push(b'\n');
        bytes
    }
    fn commit_turn_state(a: &mut Adapter) {
        let mut record: Record =
            serde_json::from_slice(&validated(&a.path().unwrap()).unwrap()).unwrap();
        record.worker_state.state["turn_count"] = json!(1);
        fs::write(a.path().unwrap(), serde_json::to_vec(&record).unwrap()).unwrap();
        a.ingest(&wire(json!({"kind":"state","state":record.worker_state})))
            .unwrap();
    }
    fn completed(outcome: &str) -> Vec<u8> {
        wire(
            json!({"kind":"event","event":{"kind":"completed","outcome":outcome,"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}),
        )
    }
    fn bound_adapter() -> (tempfile::TempDir, Adapter) {
        let (dir, mut adapter) = adapter();
        delivery(&mut adapter);
        let mut record: serde_json::Value =
            serde_json::from_slice(&fs::read(adapter.path().unwrap()).unwrap()).unwrap();
        let policy = json!({"system_prompt":"initial","max_turns":2,"tools_enabled":false,"allow_interaction":false});
        record["policy_binding"] = json!({"initial":policy,"step":policy,"completed_turns":0});
        record["pending_turn"] = json!(adapter.active.as_ref().unwrap());
        fs::write(adapter.path().unwrap(), record.to_string()).unwrap();
        (dir, adapter)
    }
    fn scoped(a: &Adapter, mut value: serde_json::Value) -> Vec<u8> {
        value["bridge_turn_id"] = json!(a.active.as_ref().unwrap());
        wire(value)
    }
    fn bound_state(a: &mut Adapter) {
        let record: Record =
            serde_json::from_slice(&validated(&a.path().unwrap()).unwrap()).unwrap();
        a.ingest(&scoped(
            a,
            json!({"kind":"state","state":record.worker_state}),
        ))
        .unwrap();
    }
    fn cursor(a: &Adapter) -> u64 {
        let record: Record =
            serde_json::from_slice(&validated(&a.path().unwrap()).unwrap()).unwrap();
        record.policy_binding.unwrap().completed_turns
    }
    #[test]
    fn invalid_terminal_cannot_advance_policy_cursor_or_reopen_boundary() {
        for committed_state in [false, true] {
            let (_dir, mut a) = bound_adapter();
            if committed_state {
                bound_state(&mut a);
            }
            let event = scoped(
                &a,
                json!({"kind":"event","event":{"kind":"completed","outcome":"complete"}}),
            );
            assert!(a.ingest(&event).is_err());
            assert_eq!(cursor(&a), 0);
            assert!(a.path().unwrap().with_file_name("session.failed").exists());
            assert!(a.boundary().is_err());
        }
    }
    #[test]
    fn valid_but_uncommitted_terminal_cannot_advance_policy_cursor() {
        let (_dir, mut a) = bound_adapter();
        let event = scoped(
            &a,
            json!({"kind":"event","event":{"kind":"completed","outcome":"complete","usage":{}}}),
        );
        assert_eq!(
            a.ingest(&event).unwrap_err().code(),
            "provider.xiaoo_poc.uncommitted_terminal"
        );
        assert_eq!(cursor(&a), 0);
    }
    #[test]
    fn validated_terminal_commits_cursor_once_and_preserves_receipt() {
        let (_dir, mut a) = bound_adapter();
        bound_state(&mut a);
        let event = scoped(
            &a,
            json!({"kind":"event","event":{"kind":"completed","outcome":"complete","usage":{}}}),
        );
        assert_eq!(cursor(&a), 0);
        assert!(a.ingest(&event).unwrap().is_some());
        assert_eq!(cursor(&a), 1);
        assert!(a.ingest(&event).unwrap().is_none());
        assert_eq!(cursor(&a), 1);
        assert!(a.boundary().is_ok());
    }
    #[test]
    fn late_old_terminal_cannot_be_assigned_to_a_new_active_message() {
        let (_dir, mut a) = bound_adapter();
        bound_state(&mut a);
        let old = scoped(
            &a,
            json!({"kind":"event","event":{"kind":"completed","outcome":"complete","usage":{}}}),
        );
        a.ingest(&old).unwrap().unwrap();
        a.deliver(serde_json::from_value(json!({"messageId":"msg-00000000-0000-4000-8000-000000000002","senderThinkthreadId":null,"text":"next","expectsReply":true,"terminalEpoch":2})).unwrap()).unwrap();
        let new_id = a.active.clone();
        let mut record: serde_json::Value =
            serde_json::from_slice(&fs::read(a.path().unwrap()).unwrap()).unwrap();
        record["pending_turn"] = json!(new_id);
        fs::write(a.path().unwrap(), record.to_string()).unwrap();
        bound_state(&mut a);
        assert_eq!(
            a.ingest(&old).unwrap_err().code(),
            "provider.xiaoo_poc.turn_mismatch"
        );
        assert_eq!(a.active, new_id);
        assert_eq!(cursor(&a), 1);
        assert!(a.boundary().is_err());
    }
    fn delta(text: &str) -> Vec<u8> {
        wire(
            json!({"kind":"event","event":{"kind":"output_delta","stream_id":"assistant","sequence":1,"delta":text}}),
        )
    }
    #[test]
    fn committed_terminal_matches_the_original_delivery() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        let original = a.active.clone().unwrap();
        a.ingest(&delta("hello")).unwrap();
        commit_turn_state(&mut a);
        let result = a.ingest(&completed("complete")).unwrap().unwrap();
        assert_eq!(result.message_id, original);
        assert_eq!(result.outcome, TurnOutcome::Completed);
        assert_eq!(result.text, "hello");
        assert!(!result.truncated);
    }
    #[test]
    fn identical_terminals_in_one_chunk_publish_one_result() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        let mut bytes = completed("complete");
        bytes.extend_from_slice(&completed("complete"));
        let original = a.active.clone().unwrap();
        let result = a.ingest(&bytes).unwrap().unwrap();
        assert_eq!(result.message_id, original);
        assert_eq!(result.outcome, TurnOutcome::Completed);
        assert!(a.ingest(b"").unwrap().is_none());
        assert_eq!(a.boundary().unwrap().kind, CheckpointBoundaryKind::Terminal);
    }
    #[test]
    fn duplicate_terminal_in_later_chunk_cannot_create_another_result() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        assert!(a.ingest(&completed("complete")).unwrap().is_some());
        let boundary = a.boundary().unwrap();
        assert!(a.ingest(&completed("complete")).unwrap().is_none());
        assert_eq!(a.boundary().unwrap(), boundary);
    }
    #[test]
    fn fragmented_duplicate_preserves_the_committed_boundary() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        a.ingest(&completed("complete")).unwrap().unwrap();
        let boundary = a.boundary().unwrap();
        let bytes = completed("complete");
        assert!(a.ingest(&bytes[..bytes.len() - 1]).unwrap().is_none());
        assert_eq!(a.boundary().unwrap_err().code(), "provider.xiaoo_poc.busy");
        assert!(a.ingest(&bytes[bytes.len() - 1..]).unwrap().is_none());
        assert_eq!(a.boundary().unwrap(), boundary);
    }
    #[test]
    fn conflicting_terminal_is_not_an_idempotent_duplicate() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        a.ingest(&completed("complete")).unwrap().unwrap();
        assert_eq!(
            a.ingest(&completed("cancelled")).unwrap_err().code(),
            "provider.xiaoo_poc.duplicate_terminal"
        );
    }
    #[test]
    fn changed_record_cannot_reuse_a_previous_terminal() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        a.ingest(&completed("complete")).unwrap().unwrap();
        let mut record: Record =
            serde_json::from_slice(&validated(&a.path().unwrap()).unwrap()).unwrap();
        record.worker_state.state["turn_count"] = json!(2);
        fs::write(a.path().unwrap(), serde_json::to_vec(&record).unwrap()).unwrap();
        assert_eq!(
            a.ingest(&completed("complete")).unwrap_err().code(),
            "provider.xiaoo_poc.duplicate_terminal"
        );
    }
    #[test]
    fn extra_fields_are_not_silently_deduplicated() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        a.ingest(&completed("complete")).unwrap().unwrap();
        let changed = wire(
            json!({"kind":"event","event":{"kind":"completed","outcome":"complete","usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5},"extra":true}}),
        );
        assert_eq!(
            a.ingest(&changed).unwrap_err().code(),
            "provider.xiaoo_poc.duplicate_terminal"
        );
    }
    #[test]
    fn incomplete_and_cancelled_outcomes_are_not_complete_replies() {
        for (outcome, expected) in [
            ("max_turns", TurnOutcome::Failed),
            ("budget_exhausted", TurnOutcome::Failed),
            ("cancelled", TurnOutcome::Interrupted),
        ] {
            let (_d, mut a) = adapter();
            delivery(&mut a);
            commit_turn_state(&mut a);
            assert_eq!(
                a.ingest(&completed(outcome)).unwrap().unwrap().outcome,
                expected
            );
        }
    }
    #[test]
    fn runtime_failure_is_not_a_successful_reply() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        let event = wire(
            json!({"kind":"event","event":{"kind":"failed","error":{"code":"worker_unavailable","message":"worker exited","retryable":false},"usage":{}}}),
        );
        assert_eq!(
            a.ingest(&event).unwrap().unwrap().outcome,
            TurnOutcome::Failed
        );
    }
    #[test]
    fn multibyte_reply_truncation_preserves_utf8_and_sets_the_flag() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        a.ingest(&delta(&"界".repeat(30000))).unwrap();
        commit_turn_state(&mut a);
        let result = a.ingest(&completed("complete")).unwrap().unwrap();
        assert!(result.truncated);
        assert_eq!(result.text.len(), 65535);
        assert!(result.text.chars().all(|c| c == '界'));
    }
    #[test]
    fn reply_at_the_public_sdk_limit_is_not_marked_truncated() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        a.ingest(&delta(&"x".repeat(65536))).unwrap();
        commit_turn_state(&mut a);
        let result = a.ingest(&completed("complete")).unwrap().unwrap();
        assert_eq!(result.text.len(), 65536);
        assert!(!result.truncated);
    }
    #[test]
    fn partial_terminal_frame_cannot_publish_a_checkpoint_boundary() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        let mut bytes = completed("complete");
        bytes.pop();
        assert!(a.ingest(&bytes).unwrap().is_none());
        assert_eq!(a.boundary().unwrap_err().code(), "provider.xiaoo_poc.busy");
    }
    #[test]
    fn output_and_committed_state_without_terminal_remain_busy() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        assert!(a.ingest(&delta("partial reply")).unwrap().is_none());
        commit_turn_state(&mut a);
        assert!(a.ingest(b"").unwrap().is_none());
        assert_eq!(a.boundary().unwrap_err().code(), "provider.xiaoo_poc.busy");
    }
    #[test]
    fn the_next_delivery_requires_its_own_committed_state() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        a.ingest(&completed("complete")).unwrap().unwrap();
        delivery(&mut a);
        assert_eq!(
            a.ingest(&completed("complete")).unwrap_err().code(),
            "provider.xiaoo_poc.uncommitted_terminal"
        );
    }
    #[test]
    fn state_different_from_the_saved_record_is_rejected() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        let record: Record =
            serde_json::from_slice(&validated(&a.path().unwrap()).unwrap()).unwrap();
        let mut state = record.worker_state;
        state.state["turn_count"] = json!(2);
        assert_eq!(
            a.ingest(&wire(json!({"kind":"state","state":state})))
                .unwrap_err()
                .code(),
            "provider.xiaoo_poc.state_mismatch"
        );
    }
    #[test]
    fn unknown_worker_event_is_rejected_before_completion() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        assert_eq!(
            a.ingest(&wire(
                json!({"kind":"event","event":{"kind":"future_event"}})
            ))
            .unwrap_err()
            .code(),
            "provider.xiaoo_poc.worker_failure"
        );
    }
    #[test]
    fn absent_usage_envelope_is_a_worker_protocol_error() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        assert_eq!(
            a.ingest(&wire(
                json!({"kind":"event","event":{"kind":"completed","outcome":"complete"}})
            ))
            .unwrap_err()
            .code(),
            "provider.xiaoo_poc.worker_protocol"
        );
    }
    #[test]
    fn empty_usage_fields_are_indistinguishable_from_explicit_zero_on_decode() {
        let empty = wire(
            json!({"kind":"event","event":{"kind":"completed","outcome":"complete","usage":{}}}),
        );
        let zero = wire(
            json!({"kind":"event","event":{"kind":"completed","outcome":"complete","usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}),
        );
        assert_eq!(
            decode_worker_response(std::str::from_utf8(&empty).unwrap()).unwrap(),
            decode_worker_response(std::str::from_utf8(&zero).unwrap()).unwrap()
        );
    }
    #[test]
    fn native_turn_result_contains_no_usage_proof() {
        let (_d, mut a) = adapter();
        delivery(&mut a);
        commit_turn_state(&mut a);
        let result = a.ingest(&completed("complete")).unwrap().unwrap();
        assert!(serde_json::to_value(result).unwrap().get("usage").is_none());
    }
}
