use super::*;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;
use tokio::time::Instant;
use RuntimePhase::*;

pub(super) const TERMINAL_OWNER: &str = "org.openeuler.xgovernor/toolCallId";

pub(super) struct Progress {
    start: Instant,
    limits: ToolLimits,
    events: mpsc::WeakUnboundedSender<RuntimeEvent>,
    state: StdMutex<State>,
}

// ACP updates replace individual output fields. Keep a fingerprint per
// field so a repeated snapshot or status cannot advance the operation.
#[derive(Default)]
struct Output {
    size: usize,
    fingerprint: Option<u64>,
}

impl Output {
    fn update_content(&mut self, items: &[ToolCallContent]) -> usize {
        use std::borrow::Cow;
        let mut size = 0;
        let mut hash = DefaultHasher::new();
        let mut text = Cow::Borrowed("");
        for item in items {
            match item {
                ToolCallContent::Content(block) => {
                    if let ContentBlock::Text(chunk) = &block.content {
                        if !chunk.text.is_empty() {
                            size += chunk.text.len();
                            if text.is_empty() {
                                text = Cow::Borrowed(chunk.text.as_str());
                            } else {
                                text.to_mut().push_str(&chunk.text);
                            }
                        }
                    }
                }
                ToolCallContent::Diff(diff) => {
                    // Only a diff separates text runs. Ignore display metadata
                    // and terminal references when comparing output snapshots.
                    text.hash(&mut hash);
                    text = Cow::Borrowed("");
                    (&diff.path, &diff.old_text, &diff.new_text).hash(&mut hash);
                    size += diff.path.as_os_str().len()
                        + diff.old_text.as_ref().map_or(0, String::len)
                        + diff.new_text.len();
                }
                _ => {}
            }
        }
        text.hash(&mut hash);
        self.record(hash.finish(), || size)
    }

    fn structured(&mut self, value: &Value) -> usize {
        // Value hashes objects independently of insertion order, including nested ones.
        let mut hash = DefaultHasher::new();
        value.hash(&mut hash);
        self.record(hash.finish(), || match value {
            Value::String(text) => text.len(),
            _ => value.to_string().len(),
        })
    }

    fn record(&mut self, fingerprint: u64, size: impl FnOnce() -> usize) -> usize {
        if self.fingerprint == Some(fingerprint) {
            return 0;
        }
        let size = size();
        if size == 0 {
            return 0;
        }
        self.fingerprint = Some(fingerprint);
        let added = if size > self.size {
            size - self.size
        } else {
            size
        };
        self.size = size;
        added
    }
}

#[derive(Default)]
struct ToolClock {
    last: Option<Instant>,
    terminals: Vec<TerminalId>,
    content: Output,
    raw: Output,
}

struct TerminalClock {
    owner: Option<String>,
    last: Option<Instant>,
}

struct PermissionWait {
    since: Instant,
    count: usize,
}

struct State {
    sent: Instant,
    observation: RuntimeProgress,
    model: Option<Instant>,
    tools: HashMap<String, ToolClock>,
    finished: BTreeSet<String>,
    permissions: HashMap<String, PermissionWait>,
    model_paused_at: Instant,
    terminals: HashMap<TerminalId, TerminalClock>,
    files: HashMap<String, Instant>,
    cleanup: bool,
}

impl State {
    fn phase(&self) -> RuntimePhase {
        if self.cleanup {
            Cleanup
        } else if !self.files.is_empty()
            || self
                .tools
                .iter()
                .any(|(id, t)| t.last.is_some() && !self.permissions.contains_key(id))
        {
            Tool
        } else if !self.terminals.is_empty() {
            // Registration excludes model time even without a command observer.
            // Only a started clock can take over an outer tool's deadline.
            RuntimePhase::Terminal
        } else if !self.permissions.is_empty() {
            Permission
        } else if self.model.is_some() {
            Model
        } else {
            Unknown
        }
    }

    fn owns_terminal(&self, id: &str, tool: &ToolClock) -> bool {
        self.terminals.iter().any(|(terminal, clock)| {
            clock.last.is_some()
                && (clock.owner.as_deref() == Some(id) || tool.terminals.contains(terminal))
        })
    }

    fn finish_terminal(&mut self, id: &TerminalId) -> Option<usize> {
        let clock = self.terminals.remove(id)?;
        if clock.last.is_some() {
            let now = Instant::now();
            for (key, tool) in &mut self.tools {
                if tool.terminals.contains(id) || clock.owner.as_ref() == Some(key) {
                    if let Some(last) = &mut tool.last {
                        *last = now;
                    }
                }
            }
        }
        Some(0)
    }
}

impl Progress {
    pub(super) fn new(limits: ToolLimits, events: mpsc::UnboundedSender<RuntimeEvent>) -> Self {
        let start = Instant::now();
        Self {
            start,
            limits,
            events: events.downgrade(),
            state: StdMutex::new(State {
                sent: start,
                model: None,
                tools: HashMap::new(),
                finished: BTreeSet::new(),
                permissions: HashMap::new(),
                model_paused_at: start,
                terminals: HashMap::new(),
                files: HashMap::new(),
                cleanup: false,
                observation: RuntimeProgress {
                    phase: Unknown,
                    elapsed_ms: 0,
                    sequence: 0,
                    bytes: 0,
                    idle_timeout_s: None,
                    stop_confirmed: None,
                },
            }),
        }
    }

    fn monitors_commands(&self) -> bool {
        self.limits.tool_idle_timeout_s.is_some()
    }

    fn enabled(&self) -> bool {
        self.limits.model_idle_timeout_s.is_some() || self.monitors_commands()
    }

    fn record(&self, change: impl FnOnce(&mut State) -> Option<usize>) {
        if !self.enabled() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if state.cleanup {
            return;
        }
        let Some(bytes) = change(&mut state) else {
            return;
        };
        let phase = state.phase();
        let changed = state.observation.phase != phase;
        let now = Instant::now();
        state.observation.phase = phase;
        state.observation.elapsed_ms = self.start.elapsed().as_millis() as u64;
        state.observation.bytes += bytes as u64;
        state.observation.sequence += 1;
        if changed || now.duration_since(state.sent) >= Duration::from_secs(1) {
            state.sent = now;
            self.publish(state.observation);
        }
    }

    pub(super) fn model(&self, count: usize) {
        if count > 0 {
            self.record(|s| {
                if !matches!(s.phase(), Tool | RuntimePhase::Terminal) {
                    s.model = Some(Instant::now());
                }
                Some(count)
            });
        }
    }

    pub(super) fn tool(
        &self,
        id: &str,
        status: Option<ToolCallStatus>,
        content: Option<&[ToolCallContent]>,
        raw: Option<&Value>,
    ) {
        self.record(|s| {
            if s.finished.contains(id) {
                return None;
            }
            let tool = s.tools.entry(id.to_owned()).or_default();
            let mut added = 0;
            if let Some(items) = content {
                tool.terminals = items
                    .iter()
                    .filter_map(|item| match item {
                        ToolCallContent::Terminal(t) => Some(t.terminal_id.clone()),
                        _ => None,
                    })
                    .collect();
                added += tool.content.update_content(items);
            }
            added += match raw {
                Some(Value::Null) | None => 0,
                Some(value) => tool.raw.structured(value),
            };
            if matches!(
                status,
                Some(ToolCallStatus::Completed | ToolCallStatus::Failed)
            ) {
                s.tools.remove(id);
                s.finished.insert(id.to_owned());
            } else {
                // Only a confirmed start arms a tool. Partial updates can
                // refresh an existing clock when they carry new output.
                let previous = tool.last;
                tool.last = match status {
                    Some(ToolCallStatus::InProgress) if previous.is_none() => Some(Instant::now()),
                    Some(ToolCallStatus::InProgress) | None => {
                        previous.map(|last| if added > 0 { Instant::now() } else { last })
                    }
                    _ => None,
                };
                if s.model.is_none() && previous == tool.last && added == 0 {
                    return None;
                }
            }
            s.model = None;
            Some(added)
        });
    }

    pub(super) fn cleanup(&self) {
        self.record(|s| {
            s.cleanup = true;
            Some(0)
        });
    }

    pub(super) fn enter(self: &Arc<Self>, activity: Activity) -> ActivityGuard {
        self.record(|s| {
            match &activity {
                Activity::Permission(id) => {
                    let now = Instant::now();
                    if s.permissions.is_empty() {
                        s.model_paused_at = now;
                    }
                    s.permissions
                        .entry(id.clone())
                        .or_insert(PermissionWait {
                            since: now,
                            count: 0,
                        })
                        .count += 1;
                }
                Activity::File(id) => {
                    s.files.insert(id.clone(), Instant::now());
                }
                Activity::Terminal(id, owner) => {
                    s.terminals.insert(
                        id.clone(),
                        TerminalClock {
                            owner: owner.clone(),
                            last: None,
                        },
                    );
                }
            }
            if !matches!(activity, Activity::Permission(_)) {
                s.model = None;
            }
            Some(0)
        });
        ActivityGuard(self.clone(), activity)
    }

    pub(super) fn idle(&self, phase: RuntimePhase, limit: u32, confirmed: bool) {
        // The stop receipt can arrive after cleanup or another terminal's output.
        let mut state = self.state.lock().unwrap();
        state.observation.sequence += 1;
        self.publish(RuntimeProgress {
            phase,
            elapsed_ms: self.start.elapsed().as_millis() as u64,
            idle_timeout_s: Some(limit),
            stop_confirmed: Some(confirmed),
            ..state.observation
        });
    }

    fn publish(&self, progress: RuntimeProgress) {
        if let Some(events) = self.events.upgrade() {
            let _ = events.send(RuntimeEvent::Progress { progress });
        }
    }

    pub(super) async fn expired(&self) -> (RuntimePhase, u32) {
        if !self.enabled() {
            return std::future::pending().await;
        }
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let s = self.state.lock().unwrap();
            let (last, limit) = match s.phase() {
                Model => (s.model, self.limits.model_idle_timeout_s),
                Tool => {
                    // Only an explicitly linked, live terminal owns its timeout.
                    let oldest = s
                        .tools
                        .iter()
                        .filter(|(id, tool)| {
                            !s.permissions.contains_key(*id) && !s.owns_terminal(id, tool)
                        })
                        .filter_map(|(_, tool)| tool.last)
                        .chain(s.files.values().copied())
                        .min();
                    (oldest, self.limits.tool_idle_timeout_s)
                }
                _ => continue,
            };
            if let (Some(last), Some(seconds)) = (last, limit) {
                if last.elapsed() >= Duration::from_secs(seconds.into()) {
                    return (s.observation.phase, seconds);
                }
            }
        }
    }

    pub(super) fn command(self: &Arc<Self>, id: TerminalId) -> Option<Arc<Command>> {
        self.monitors_commands().then(|| {
            Arc::new(Command {
                progress: self.clone(),
                id,
                started: Default::default(),
                finished_first: AtomicBool::new(false),
            })
        })
    }
}

pub(super) enum Activity {
    Permission(String),
    File(String),
    Terminal(TerminalId, Option<String>),
}

pub(super) struct ActivityGuard(Arc<Progress>, Activity);
impl Drop for ActivityGuard {
    fn drop(&mut self) {
        self.0.record(|s| {
            let now = Instant::now();
            match &self.1 {
                Activity::Permission(id) => {
                    let wait = s.permissions.get_mut(id)?;
                    wait.count -= 1;
                    if wait.count == 0 {
                        let since = s.permissions.remove(id)?.since;
                        if let Some(last) = s.tools.get_mut(id).and_then(|t| t.last.as_mut()) {
                            *last += now.duration_since(since.max(*last));
                        }
                    }
                    if s.permissions.is_empty() {
                        if let Some(last) = &mut s.model {
                            *last += now.duration_since(s.model_paused_at.max(*last));
                        }
                    }
                }
                Activity::File(id) => {
                    s.files.remove(id);
                }
                Activity::Terminal(id, _) => return s.finish_terminal(id),
            }
            Some(0)
        });
    }
}

pub(super) struct Command {
    progress: Arc<Progress>,
    id: TerminalId,
    started: tokio::sync::Notify,
    finished_first: AtomicBool,
}

impl Command {
    pub(super) fn advance(&self, event: platform_execution::CommandEvent) {
        use platform_execution::CommandEvent::*;
        let count = match event {
            Started => 0,
            Output(0) => return,
            Output(n) => n,
            Exited { stopped } => {
                self.finished_first.store(!stopped, Ordering::Release);
                self.progress.record(|s| s.finish_terminal(&self.id));
                return;
            }
        };
        self.progress.record(|s| {
            let clock = s.terminals.get_mut(&self.id)?;
            if clock.last.replace(Instant::now()).is_none() {
                s.model = None;
                self.started.notify_one();
            }
            Some(count)
        });
    }

    pub(super) fn stopped_idle(&self, seconds: u32) {
        self.progress.idle(RuntimePhase::Terminal, seconds, true);
    }

    pub(super) fn finished_first(&self) -> bool {
        self.finished_first.load(Ordering::Acquire)
    }

    pub(super) async fn expired(&self) -> u32 {
        let Some(seconds) = self.progress.limits.tool_idle_timeout_s else {
            return std::future::pending().await;
        };
        let duration = Duration::from_secs(seconds.into());
        loop {
            // Backends that cannot observe a running command never arm the clock.
            let last = self
                .progress
                .state
                .lock()
                .unwrap()
                .terminals
                .get(&self.id)
                .and_then(|t| t.last);
            if let Some(last) = last {
                if last.elapsed() >= duration {
                    return seconds;
                }
                tokio::time::sleep_until(last + duration).await;
            } else {
                self.started.notified().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{advance, timeout};
    use ToolCallStatus::{Completed, InProgress, Pending};

    fn monitored_turn() -> Arc<Progress> {
        Arc::new(Progress::new(
            ToolLimits {
                tool_idle_timeout_s: Some(1),
                model_idle_timeout_s: Some(1),
                ..Default::default()
            },
            mpsc::unbounded_channel().0,
        ))
    }

    async fn expect_idle(progress: &Progress, phase: RuntimePhase, within_ms: u64) {
        let result = timeout(Duration::from_millis(within_ms), progress.expired()).await;
        assert_eq!(result.unwrap(), (phase, 1));
    }

    async fn stays_active(progress: &Progress, ms: u64) {
        assert!(timeout(Duration::from_millis(ms), progress.expired())
            .await
            .is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn partial_updates_cannot_establish_execution() {
        let progress = monitored_turn();
        progress.model(1);
        progress.tool("a", None, None, None);
        progress.tool("a", None, None, Some(&Value::from("output")));
        progress.tool("b", Some(Pending), None, None);
        progress.tool("b", None, None, Some(&Value::from("output")));
        stays_active(&progress, 1500).await;
        progress.tool("a", Some(InProgress), None, None);
        expect_idle(&progress, Tool, 1200).await;
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_notifications_cannot_starve_idle_checks() {
        let task = tokio::spawn(async {
            let progress = monitored_turn();
            let start = Instant::now();
            let updates = async {
                while start.elapsed() < Duration::from_secs(2) {
                    progress.tool("call", Some(InProgress), None, Some(&Value::from("same")));
                    tokio::task::consume_budget().await;
                }
            };
            prompt_or_idle(updates, &progress).await
        });
        for _ in 0..25 {
            advance(Duration::from_millis(100)).await;
        }
        assert_eq!(task.await.unwrap(), Err((Tool, 1)));
    }

    #[tokio::test(start_paused = true)]
    async fn ready_prompt_wins_over_idle_check() {
        let progress = monitored_turn();
        progress.model(1);
        let reply = tokio::time::sleep(Duration::from_secs(1));
        // Make the prompt and the overdue check ready in the same poll.
        let (result, ()) = tokio::join!(
            biased;
            prompt_or_idle(reply, &progress),
            advance(Duration::from_secs(2))
        );
        assert_eq!(result, Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn linked_terminal_only_takes_over_after_start() {
        for via_owner in [false, true] {
            let progress = monitored_turn();
            let id = TerminalId::new("shell");
            let owner = via_owner.then(|| "command".into());
            let content = [ToolCallContent::Terminal(crate::schema::Terminal::new(
                id.clone(),
            ))];
            progress.tool(
                "command",
                Some(InProgress),
                (!via_owner).then_some(&content[..]),
                None,
            );
            let _guard = progress.enter(Activity::Terminal(id.clone(), owner));
            let command = progress.command(id).unwrap();
            // A disconnected stream before Ready delivers no command events.
            expect_idle(&progress, Tool, 1200).await;

            use platform_execution::CommandEvent::{Output, Started};
            command.advance(Started);
            stays_active(&progress, 700).await;
            command.advance(Output(1));
            assert!(timeout(Duration::from_millis(700), command.expired())
                .await
                .is_err());
            command.advance(Output(0));
            assert_eq!(
                timeout(Duration::from_millis(500), command.expired())
                    .await
                    .unwrap(),
                1
            );
            progress.tool("other", Some(InProgress), None, None);
            command.advance(Output(1));
            expect_idle(&progress, Tool, 1200).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn late_tool_results_leave_model_deadline_intact() {
        let progress = monitored_turn();
        progress.tool("a", Some(InProgress), None, None);
        progress.tool("a", Some(Completed), None, None);
        progress.model(1);
        advance(Duration::from_millis(900)).await;
        for status in [ToolCallStatus::Completed, ToolCallStatus::Failed] {
            progress.tool("a", Some(status), None, Some(&Value::from("late")));
        }
        expect_idle(&progress, Model, 250).await;
    }

    #[tokio::test(start_paused = true)]
    async fn model_excludes_permission_wait_and_refreshes_on_new_text() {
        let progress = monitored_turn();
        progress.model(1);
        stays_active(&progress, 800).await;
        progress.model(1);
        stays_active(&progress, 400).await;
        let permission = progress.enter(Activity::Permission("read".into()));
        stays_active(&progress, 1500).await;
        drop(permission);
        stays_active(&progress, 450).await;
        expect_idle(&progress, Model, 350).await;
    }

    #[tokio::test(start_paused = true)]
    async fn permission_pauses_only_its_own_call() {
        for file in [false, true] {
            let progress = monitored_turn();
            progress.tool("waiting", Some(InProgress), None, None);
            let operation = if file {
                Some(progress.enter(Activity::File("read".into())))
            } else {
                progress.tool("other", Some(InProgress), None, None);
                None
            };
            advance(Duration::from_millis(400)).await;
            let wait = progress.enter(Activity::Permission("waiting".into()));
            let nested = progress.enter(Activity::Permission("waiting".into()));
            drop(wait);
            expect_idle(&progress, Tool, 800).await;
            drop(operation);
            if !file {
                progress.tool("other", Some(Completed), None, None);
            }
            stays_active(&progress, 1200).await;
            drop(nested);
            stays_active(&progress, 450).await;
            expect_idle(&progress, Tool, 350).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_changed_output_refreshes_the_call() {
        let text = |s: &str| ToolCallContent::from(ContentBlock::from(s.to_owned()));
        let diff = |path: &str, old: &str, new: &str, label: &str| {
            serde_json::from_value(serde_json::json!({
                "type":"diff", "path":path, "oldText":old, "newText":new, "_meta":{"label":label}
            }))
            .unwrap()
        };
        let progress = monitored_turn();
        progress.tool("a", Some(InProgress), None, None);
        for items in [
            vec![text("a")],
            vec![text("a"), text("b")],
            vec![diff("/a", "x", "y", "one")],
            vec![diff("/b", "x", "y", "one")],
            vec![diff("/b", "z", "y", "one")],
            vec![diff("/b", "z", "w", "one")],
        ] {
            stays_active(&progress, 700).await;
            progress.tool("a", None, Some(&items), None);
        }
        stays_active(&progress, 700).await;
        let reference = ToolCallContent::Terminal(crate::schema::Terminal::new("shell"));
        progress.tool(
            "a",
            None,
            Some(&[diff("/b", "z", "w", "two"), reference]),
            None,
        );
        expect_idle(&progress, Tool, 500).await;

        let progress = monitored_turn();
        progress.tool("a", Some(InProgress), Some(&[text("ab")]), None);
        stays_active(&progress, 700).await;
        progress.tool(
            "a",
            Some(InProgress),
            Some(&[text("a"), text(""), text("b")]),
            None,
        );
        progress.model(10);
        expect_idle(&progress, Tool, 500).await;
    }

    #[tokio::test(start_paused = true)]
    async fn structured_output_only_refreshes_its_own_clock_on_change() {
        let progress = monitored_turn();
        let row = |line| serde_json::json!({"result":{"lines":[line],"count":1}});
        progress.tool("a", Some(InProgress), None, Some(&row(1)));
        stays_active(&progress, 700).await;
        progress.tool("a", None, None, Some(&row(2)));
        stays_active(&progress, 700).await;
        let same = serde_json::json!({"result":{"count":1,"lines":[2]}});
        progress.tool("a", Some(InProgress), None, Some(&same));
        progress.tool("b", Some(InProgress), None, Some(&row(3)));
        expect_idle(&progress, Tool, 500).await;
    }
}
