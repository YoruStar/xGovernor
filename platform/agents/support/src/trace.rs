//! Capture native notifications in the order observed by an adapter.
use platform_contracts_agent::{
    RuntimeStepKind, RuntimeStepTiming, RuntimeToolActivityStatus, RuntimeTurnStep,
    RuntimeTurnTrace,
};
use std::{
    collections::HashMap,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Default)]
pub struct TurnTraceCapture {
    steps: Vec<RuntimeTurnStep>,
    tools: HashMap<String, (usize, Instant)>,
    text_block: Option<(RuntimeTurnStep, Instant)>,
}

impl TurnTraceCapture {
    pub fn text(&mut self, kind: RuntimeStepKind, delta: &str) {
        if delta.is_empty() {
            return;
        }
        if let Some((step, _)) = &mut self.text_block {
            if step.kind == kind {
                step.text_excerpt
                    .get_or_insert_with(String::new)
                    .push_str(delta);
                return;
            }
        }
        self.end_text();
        let mut step = observed_step(kind);
        step.text_excerpt = Some(delta.into());
        self.text_block = Some((step, Instant::now()));
    }

    /// Close the current text block at the next step or the end of the prompt,
    /// before any time spent draining operations or tearing down the session.
    pub fn end_text(&mut self) {
        if let Some((mut step, started)) = self.text_block.take() {
            step.duration_ms = Some(started.elapsed().as_millis() as u64);
            self.steps.push(step);
        }
    }

    pub fn start_tool(&mut self, id: &str, name: Option<&str>, args: Option<String>) {
        self.end_text();
        let mut step = observed_step(RuntimeStepKind::Tool);
        step.tool = name.map(str::to_owned);
        step.status = Some(RuntimeToolActivityStatus::Running);
        step.args_excerpt = args;
        self.tools
            .insert(id.into(), (self.steps.len(), Instant::now()));
        self.steps.push(step);
    }

    pub fn finish_tool(
        &mut self,
        id: &str,
        name: Option<&str>,
        status: Option<RuntimeToolActivityStatus>,
        args: Option<String>,
        output: Option<String>,
    ) {
        if let Some((index, started)) = self.tools.remove(id) {
            let step = &mut self.steps[index];
            step.duration_ms = Some(started.elapsed().as_millis() as u64);
            step.status = status;
            step.args_excerpt = args.or_else(|| step.args_excerpt.take());
            step.output_excerpt = output;
        } else {
            self.end_text();
            let mut step = observed_step(RuntimeStepKind::Tool);
            step.tool = name.map(str::to_owned);
            step.status = status;
            step.args_excerpt = args;
            step.output_excerpt = output;
            self.steps.push(step);
        }
    }

    pub fn finish(mut self, complete: bool) -> RuntimeTurnTrace {
        self.end_text();
        RuntimeTurnTrace::new(self.steps, complete && self.tools.is_empty())
    }
}

fn observed_step(kind: RuntimeStepKind) -> RuntimeTurnStep {
    let mut step = RuntimeTurnStep::new(kind);
    step.at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|elapsed| elapsed.as_millis() as u64);
    step.timing_source = Some(RuntimeStepTiming::Observed);
    step
}

#[cfg(test)]
mod tests {
    use super::*;
    use platform_contracts_agent::RuntimeTraceCoverage;
    use RuntimeStepKind::{Reply, Thought, Tool};
    use RuntimeToolActivityStatus::Succeeded;

    #[test]
    fn text_blocks_keep_observed_time_and_order_across_tool_calls() {
        let mut trace = TurnTraceCapture::default();
        trace.text(Thought, "plan");
        std::thread::sleep(std::time::Duration::from_millis(2));
        trace.text(Thought, " more");
        trace.text(Reply, "checking");
        trace.start_tool("a", Some("read"), Some("{}".into()));
        trace.text(Reply, "done");
        trace.finish_tool("a", None, Some(Succeeded), None, Some("ok".into()));

        let trace = trace.finish(true);
        assert_eq!(trace.coverage, RuntimeTraceCoverage::Complete);
        assert_eq!(
            trace.steps.iter().map(|step| step.kind).collect::<Vec<_>>(),
            [Thought, Reply, Tool, Reply]
        );
        assert_eq!(trace.steps[0].text_excerpt.as_deref(), Some("plan more"));
        assert!(trace.steps[0].duration_ms.unwrap() > 0);
        assert!(trace
            .steps
            .iter()
            .all(|step| step.timing_source == Some(RuntimeStepTiming::Observed)));
    }
}
