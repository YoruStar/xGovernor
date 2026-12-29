// Pure replay computations over run records (urn:xgovernor:run-record:1).
// No DOM access: app.js renders what these functions return.
(function (root) {
  "use strict";

  const modes = typeof displays !== "undefined" ? displays : typeof require === "function"
    ? Object.fromEntries(Object.entries(require("../../algorithms/common/resources/catalog.json").algorithms)
        .map(([id, spec]) => [id, spec.display])) : {};
  const display = id => Object.hasOwn(modes, id) ? modes[id] : null;
  const treeOnly = new Set(["parent_choice", "epoch", "challenge_started", "challenge_result"]);
  const supports = payload => display(payload?.namespace) === "tree" ||
    (display(payload?.namespace) === "flat" && !treeOnly.has(payload.name));

  const FORMAT = "urn:xgovernor:run-record:1";
  const UNSUPPORTED_RECORD = "无法打开运行记录，请检查文件是否完整、格式是否正确。";
  const RECORD_FILES = ["state.json", "config.json", "usage.json", "result.json", "selection.json", "cleanup.json", "failure.json", "events.jsonl", "selected.patch", "workspace.tar"];
  const TERMINAL = new Set(["completed", "cancelled", "failed", "interrupted"]);
  const STATUS_TEXT = {
    accepted: "已接受", running: "运行中", cancelling: "取消中", completed: "已完成",
    cancelled: "已取消", failed: "失败", interrupted: "中断",
  };
  const CLEANUP_TEXT = { pending: "进行中", complete: "已完成", unknown: "未确认", failed: "失败" };
  const STOP_TEXT = {
    early_stop_satisfied: "达到满分早停阈值且 Author 已空闲",
    all_pass: "所有候选通过全部检查", leader_pass: "领先候选通过全部检查",
    all_equal: "所有候选加权得分相同", no_repair_target: "领先候选在有效检查中没有可修复的失败项",
    no_valid_tests: "没有有效测试", matrix_budget: "交叉验证预算不足", crosssolve_early_stop: "CrossSolve 提前停止",
    node_budget: "扩展额度耗尽", no_expandable_nodes: "无可扩展节点", no_candidates: "无合格候选",
    invalid_scoring_basis: "评分依据无效", challenge_satisfied: "挑战达成", user_cancelled: "用户取消", execution_error: "执行故障",
  };
  // Older CrossSolve runs used the MCTS reason even without an Author.
  function stopReason(namespace, data) {
    if (namespace !== "crosssolve" || data.reason !== "early_stop_satisfied") return data.reason;
    return ["all_pass", "leader_pass", "no_repair_target", "all_equal", "no_valid_tests"].includes(data.condition)
      ? data.condition : "crosssolve_early_stop";
  }

  function extensionData(payload) {
    const data = payload.data && typeof payload.data === "object" ? payload.data : {};
    if (payload.name !== "search_stopped") return data;
    return { ...data, reason: stopReason(payload.namespace, data) };
  }

  function resultStop(record, state) {
    const reason = record.result?.stop_reason;
    if (reason !== "early_stop_satisfied") return reason || state.stopped?.reason;
    const event = record.events?.findLast(e => e.type === "extension" && e.payload?.name === "search_stopped");
    const namespace = event?.payload.namespace || state.algorithm || record.request?.config?.algorithm?.namespace;
    return stopReason(namespace, { reason, condition: event?.payload.data?.condition });
  }

  const STAGE_TEXT = { completed: "完成", cancelled: "已取消", preparing: "准备", materializing: "写入", snapshotting: "保存快照", retrying: "重试",
    author_revision: "修订", stopped: "停止", discarded: "丢弃", fork_failed: "分叉失败", forking: "分叉", solving: "解题", pending_score: "待评分", scoring: "评分", failed: "失败" };
  const PURPOSE_TEXT = { solver: "解题评分", retest: "交叉复测", matrix_cell: "交叉检查", parent_retest: "父节点复测", epoch_retest: "整树重测", challenge_retest: "挑战复测" };
  const PHASE_TEXT = { started: "开始", completed: "完成", failed: "失败", unchanged: "未改动" };
  const MODE_TEXT = { all_pass: "全部通过", any_pass: "任一通过" };
  const NODE_TEXT = { prepared: "就绪", running: "进行中", completed: "完成", failed: "失败", cancelled: "已取消" };
  const active = new Set(["preparing", "running", "started", "forking", "solving", "materializing",
    "snapshotting", "pending", "pending_score", "scoring", "retry", "retrying", "author_revision"]);
  function nodeTone(node) {
    const status = String(node.status || "").toLowerCase();
    if (/fail|error/.test(status) || (!status && node.failure != null)) return "failed";
    return active.has(status) ? "running" : "done";
  }
  const label = (table, key) => (key == null ? "—" : table[key] || String(key));

  function parseLines(text, last) {
    const events = [];
    const lines = text.split("\n");
    lines.pop(); // The writer may still be appending the final line.
    for (const line of lines) {
      if (!line.trim()) continue;
      let event;
      try { event = JSON.parse(line); } catch (_) { break; }
      const sequence = event?.sequence ?? 0;
      if (!Number.isInteger(sequence) || (Number.isInteger(last) && sequence > last)) break;
      if (sequence > 0) events.push(event);
    }
    return events;
  }

  function parseJson(text, strict = false) {
    if (text === undefined) return null;
    try { return JSON.parse(text); } catch (_) {
      if (strict) throw new Error(UNSUPPORTED_RECORD);
      return null;
    }
  }

  function isObject(value) {
    return value !== null && typeof value === "object" && !Array.isArray(value);
  }

  // File objects expose the archive size without loading its contents.
  async function readDirectory(entry) {
    const files = {};
    const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
    for (const name of RECORD_FILES) {
      const file = entry[name];
      if (!file || name === "selected.patch") continue;
      if (name === "workspace.tar") files[name] = file;
      else if (name === "events.jsonl") files[name] = await file.text();
      else {
        try { files[name] = decoder.decode(await file.arrayBuffer()); }
        catch (_) { files[name] = ""; }
      }
    }
    const run = parseJson(files["state.json"]);
    const file = entry["selected.patch"];
    if (run?.patch_view?.status === "delivered" && file && file.size === run.patch_view.bytes) {
      try { files["selected.patch"] = await file.arrayBuffer(); }
      catch (_) { /* An unreadable registered patch is damaged. */ }
    }
    return fromFiles(files, run);
  }

  function fromFiles(files, run = parseJson(files["state.json"])) {
    const projection = run?.record === undefined ? {} : run.record;
    const patchView = run?.patch_view;
    if (!isObject(patchView) || !isObject(projection)) throw new Error(UNSUPPORTED_RECORD);
    let patch = null;
    const bytes = files["selected.patch"];
    if (patchView.status === "delivered" && bytes?.byteLength === patchView.bytes) {
      try { patch = new TextDecoder("utf-8", { fatal: true }).decode(bytes); }
      catch (_) { /* Invalid UTF-8 leaves the registered patch damaged. */ }
    }
    delete run.record;
    delete run.patch_view;
    const projected = (key, filename) => Object.hasOwn(projection, key) ? projection[key] : parseJson(files[filename]);
    const archive = files["workspace.tar"];
    const omitted = archive ? [{ artifact_id: "workspace.tar", bytes: archive.size, reason: "binary" }] : [];
    const record = {
      format: FORMAT,
      exported_at: null,
      run,
      request: parseJson(files["config.json"], true),
      usage: projected("usage", "usage.json"),
      result: projected("result", "result.json"),
      failure: projected("failure", "failure.json"),
      last_model_error: projection.last_model_error,
      events: parseLines(files["events.jsonl"] ?? "", projection.last_sequence),
      selection: parseJson(files["selection.json"], true),
      patch,
      patch_view: patchView,
      cleanup: parseJson(files["cleanup.json"], true),
      omitted,
    };
    return normalize(record);
  }

  // Accept an exported record; unknown top-level fields are kept untouched.
  function normalize(input, { deferPatch = false } = {}) {
    if (input?.format !== FORMAT || !isObject(input.request)) throw new Error(UNSUPPORTED_RECORD);
    const { status, bytes } = input.patch_view ?? {};
    if (!["delivered", "omitted", "damaged", "unregistered"].includes(status) ||
        (["delivered", "omitted"].includes(status) && (!Number.isInteger(bytes) || bytes < 0))) {
      throw new Error(UNSUPPORTED_RECORD);
    }
    const record = Object.assign({}, input);
    record.events = Array.isArray(input.events) ? input.events.filter((e) => e && typeof e === "object") : [];
    record.events.sort((a, b) => (Number(a.sequence) || 0) - (Number(b.sequence) || 0));
    for (const key of ["run", "request", "usage", "result", "failure", "last_model_error", "selection", "patch", "cleanup"]) {
      if (record[key] === undefined) record[key] = null;
    }
    if (status !== "delivered") record.patch = null;
    else if (!deferPatch && typeof record.patch !== "string") record.patch_view = { status: "damaged" };
    record.omitted = (input.omitted || []).filter((item) => item.artifact_id !== "selected.patch");
    if (record.patch_view.status === "damaged" || status === "omitted") {
      record.omitted.unshift({
        artifact_id: "selected.patch", bytes: status === "omitted" ? bytes : 0,
        reason: status === "omitted" ? "size_limit" : "damaged",
      });
    }
    if (!record.run && record.events.length) record.run = { run_id: record.events[0].run_id || null };
    return record;
  }

  // Append events delivered after a cursor (follow mode); keeps sequences unique.
  function merge(record, update, options) {
    const next = normalize(Object.assign({}, record, update, { events: [] }), options);
    const seen = new Set();
    const events = [];
    for (const event of record.events.concat(update.events || [])) {
      const key = Number(event.sequence);
      if (seen.has(key)) continue;
      seen.add(key);
      events.push(event);
    }
    next.events = events.sort((a, b) => Number(a.sequence) - Number(b.sequence));
    return next;
  }

  function lastSequence(record) {
    const events = record.events;
    return events.length ? Number(events[events.length - 1].sequence) || 0 : 0;
  }

  function primaryScore(metrics) {
    if (!metrics || typeof metrics !== "object") return null;
    if (typeof metrics.score === "number") return { name: "score", value: metrics.score };
    const names = Object.keys(metrics).filter((name) => typeof metrics[name] === "number").sort();
    return names.length ? { name: names[0], value: metrics[names[0]] } : null;
  }

  function nodeOf(state, id, sequence) {
    let node = state.nodes.get(id);
    if (!node) {
      node = {
        id, parents: [], role: null, status: null, firstSequence: sequence, history: [], scores: [],
        details: [], expandedFrom: null, oracleRevision: null, failure: null, sequences: [],
        stages: [], evaluations: [], messages: [], retries: [], choices: [], forkSource: null,
      };
      state.nodes.set(id, node);
      state.order.push(id);
    }
    return node;
  }

  // MCTS author rounds: each draft or revision of the scoring script, in order.
  function authorStatus(state, node, status, timestamp, sequence) {
    const rounds = state.authorRounds;
    const open = rounds.length ? rounds[rounds.length - 1] : null;
    const isOpen = open && open.end === null && !open.failed;
    const value = String(status || "").toLowerCase();
    if (/running|pending|started|retry/.test(value)) {
      if (!isOpen) rounds.push({ node: node.id, start: timestamp, end: null, version: null, failed: false, revision: rounds.length > 0, sequences: [sequence] });
      else open.sequences.push(sequence);
    } else if (isOpen) {
      open.end = timestamp;
      open.failed = /fail|error|cancel/.test(value);
      open.sequences.push(sequence);
    }
  }

  function authorRevision(state, node, revision, timestamp, sequence) {
    const rounds = state.authorRounds;
    const pending = rounds.find((round) => round.version === null && !round.failed);
    if (pending) {
      pending.version = revision;
      if (pending.end === null) pending.end = timestamp;
      pending.sequences.push(sequence);
    } else {
      rounds.push({ node: node.id, start: null, end: timestamp, version: revision, failed: false, revision: true, sequences: [sequence] });
    }
  }

  function advanceRevision(state, revision) {
    if (!Number.isInteger(revision) || (state.revision != null && revision <= state.revision)) return;
    state.revision = revision;
    clearCurrentScores(state);
  }

  function clearCurrentScores(state) {
    for (const node of state.nodes.values()) node.currentEvaluation = null;
  }

  function addParents(node, parents) {
    for (const parent of parents) if (typeof parent === "string" && !node.parents.includes(parent)) node.parents.push(parent);
  }

  const detailLabels = {
    dispatch: "调度", solver_input: "求解输入", selection_decision: "终选依据",
    candidate_artifact: "候选补丁", candidate_retention: "补丁留存", selected_artifact: "交付核对",
    author_round: "出题轮次", branch_message: "分支对话", parent_choice: "选父",
    node_stage: "阶段", retry: "重试", evaluation: "评分反馈", evaluation_failed: "评分失败", official_evaluation: "官方评测",
  };

  function uctText(value) {
    return typeof value === "number" ? formatNumber(value) : "未访问";
  }

  function failedAuthorRound(version) {
    return version == null ? "未产出" : `失败，沿用 v${version}`;
  }

  const CHALLENGE_TEXT = {
    running: "挑战中", interrupted: "挑战中断", unchanged: "评分脚本未修改",
    author_revision_failed: "评分脚本修订失败", passed: "挑战达成", not_passed: "挑战未通过",
    cancelled: "挑战已取消", execution_error: "挑战执行故障",
  };

  function challengeView(challenge, runStatus) {
    const status = challenge.result?.status ?? (TERMINAL.has(runStatus) ? "interrupted" : "running");
    const missing = { interrupted: "运行已中断，未收到挑战结果", cancelled: "运行已取消，未收到挑战结果",
      failed: "运行失败，未收到挑战结果" };
    const text = status === "interrupted" ? missing[runStatus] || "未收到挑战结果" : label(CHALLENGE_TEXT, status);
    return { status, text, success: challenge.result?.success ?? null,
      incomplete: !["passed", "not_passed", "running"].includes(status) };
  }

  function challengeResultText(data) {
    const versions = [data.revision, data.revised_revision, data.final_revision].filter(v => v != null);
    return [`第 ${data.batch_id} 批`, label(CHALLENGE_TEXT, data.status),
      data.author_round != null && `出题第 ${data.author_round + 1} 轮`,
      [...new Set(versions)].map(v => "v" + v).join(" → "), label(MODE_TEXT, data.mode),
      data.passed_nodes?.length && "通过 " + data.passed_nodes.join("、")].filter(Boolean).join(" · ");
  }

  function detailText(name, d) {
    switch (name) {
      case "dispatch": return `#${d.dispatch_index} · ${d.action} · 深度 ${d.depth}`;
      case "solver_input": return d.parent_revision == null ? "独立求解" : `父反馈 v${d.parent_revision}`;
      case "selection_decision": return [d.reason || d.label, `送审 ${d.submitted_chars} 字`, d.truncated && "已截断"].filter(Boolean).join(" · ");
      case "candidate_artifact": return d.reason || `${d.bytes} 字节 · ${d.sha256}`;
      case "candidate_retention": return `${d.status} · ${d.bytes} 字节`;
      case "selected_artifact": return d.comparable ? "摘要一致" : "无法确认与候选一致";
      case "author_round": {
        const retained = d.revision ?? d.base_revision;
        const status = d.phase === "failed" && retained != null ? failedAuthorRound(retained)
          : label(PHASE_TEXT, d.phase) + (d.revision == null ? "" : " · v" + d.revision);
        const trigger = d.trigger_nodes?.length ? "由 " + d.trigger_nodes.join("、") + " 触发" : "初稿";
        return [`第 ${(d.round ?? 0) + 1} 轮`, status, trigger, d.reason].filter(Boolean).join(" · ");
      }
      case "branch_message": return [d.attempt ? `补救 #${d.attempt}` : null, firstLine(d.summary), d.tools?.length ? "工具 " + d.tools.join(" → ") : null].filter(Boolean).join(" · ");
      case "parent_choice": return `第 ${d.round} 轮选父 · 访问 ${d.visits ?? 0} · UCT ${uctText(d.uct)}${d.candidates?.length > 1 ? ` · 候选 ${d.candidates.length} 个` : ""}`;
      case "node_stage": return [label(STAGE_TEXT, d.stage), d.failed_stage && label(STAGE_TEXT, d.failed_stage),
        d.fork_source ? "由 " + d.fork_source + " 触发补出" : null, d.reason || d.error_class].filter(Boolean).join(" · ");
      case "evaluation_failed": return [label(PURPOSE_TEXT, d.purpose), `v${d.revision}`, d.error_code, d.reason].filter(Boolean).join(" · ");
      case "retry": return `第 ${d.attempt} 次补救 · ${d.reason}`;
      case "evaluation": return `${label(PURPOSE_TEXT, d.purpose)} · v${d.revision ?? "?"} · ${formatNumber(d.score)}${d.checks?.length ? ` · ${d.checks.filter((c) => c.result === "pass").length}/${d.checks.length} 项通过` : ""}`;
      case "official_evaluation": return [d.status, d.reason].filter(Boolean).join(" · ");
    }
  }

  // The visible conclusion: the solution block when present, otherwise the first line.
  function firstLine(text) {
    const value = String(text ?? "");
    const solution = /<solution>([\s\S]*?)(?:<\/solution>|$)/.exec(value);
    const body = (solution ? solution[1] : value).trim();
    const line = body.split("\n").find((part) => part.trim()) || "";
    return line.length > 120 ? line.slice(0, 119) + "…" : line.trim();
  }

  function recordRound(state, event, data) {
    if (!state.explicitRounds) {
      state.authorRounds = [];
      state.explicitRounds = true;
    }
    let round = state.authorRounds.find((r) => r.number === data.round);
    if (!round) {
      round = { number: data.round, node: data.node_id, start: null, end: null, version: null,
        revision: data.base_revision != null, triggers: data.trigger_nodes || [], reason: data.reason ?? null,
        diff: null, sequences: [] };
      state.authorRounds.push(round);
    }
    round.sequences.push(event.sequence);
    if (data.phase === "started") round.start = event.timestamp;
    else {
      round.end = event.timestamp;
      round.failed = data.phase === "failed";
      round.unchanged = data.phase === "unchanged";
      round.version = round.failed ? null : data.revision ?? null;
      if (round.failed) {
        round.retainedVersion = data.revision ?? data.base_revision ?? null;
        round.failureReason = data.reason ?? null;
      }
      round.diff = data.revision_diff ?? null;
    }
  }

  function projectExtension(state, event, data, sequence) {
    const name = event.payload.name;
    const id = typeof data.node_id === "string" ? data.node_id : null;
    const at = { sequence, timestamp: event.timestamp || null };
    if (name === "selection_review" || name === "paired") {
      state[name] = data;
      return true;
    }
    if (name === "scoring_exec") {
      state.jobs.set(data.job_id, { ...state.jobs.get(data.job_id), ...data });
      return true;
    }
    if (name === "turn_binding") {
      state.bindings.set(data.job_id, data);
      return true;
    }
    if (name === "epoch") {
      state.epochs.push(Object.assign({ revision: data.revision ?? null, nodes: data.node_count ?? null, ms: data.rescore_ms ?? null }, at));
      return true;
    }
    if (name === "challenge_started" || name === "challenge_result") {
      const parent = data.parent_id;
      let challenge = state.challenges.find(item => item.batch_id === data.batch_id && item.revision === data.revision);
      if (!challenge) {
        challenge = { parent, batch_id: data.batch_id, revision: data.revision, mode: data.mode,
          trigger_nodes: data.trigger_nodes, start: null, result: null, sequences: [] };
        state.challenges.push(challenge);
      }
      challenge.sequences.push(sequence);
      if (name === "challenge_started") {
        challenge.start = at;
        challenge.before = data.before;
      } else {
        challenge.result = { ...data, sequence };
        const round = state.authorRounds.find(item => item.number === data.author_round);
        if (round) round.challengeBatch = data.batch_id;
      }
      if (parent) nodeOf(state, parent, sequence).sequences.push(sequence);
      return true;
    }
    if (id && Object.hasOwn(detailLabels, name)) {
      const node = nodeOf(state, id, sequence);
      node.details.push(event);
      const cellFailure = event.payload.namespace === "crosssolve" && name === "evaluation_failed" && data.test_id != null;
      if (!cellFailure && !["invalid_scoring_basis", "no_valid_tests"].includes(state.stopped?.reason) &&
          Number.isInteger(data.revision) && ["evaluation", "evaluation_failed", "selection_decision"].includes(name)) {
        advanceRevision(state, data.revision);
        if (data.revision === state.revision) node.currentEvaluation = data;
      }
      node.sequences.push(sequence);
      if (name === "dispatch") {
        node.depth = data.depth;
        addParents(node, [data.parent_id]);
      } else if (name === "candidate_artifact") {
        node.artifact = data;
        if (data.complete && data.bytes > 0 && /^[0-9a-f]{64}$/.test(data.sha256)) {
          const key = JSON.stringify([event.run_id, data.base_state_id, data.sha256]);
          const group = state.products.get(key) || { sources: [], shallowest: Infinity };
          group.sources.push(id);
          if (!group.first || group.first.sequence > data.pending_sequence)
            group.first = { node: id, depth: node.depth, sequence: data.pending_sequence };
          group.shallowest = Math.min(group.shallowest, node.depth ?? Infinity);
          node.product = group;
          state.products.set(key, group);
        }
      } else if (name === "candidate_retention") node.retention = data.status;
      else if (name === "selected_artifact") node.comparable = data.comparable;
      else if (name === "selection_decision") {
        node.decision = data;
        if (node.product && data.group === node.artifact.sha256 && data.representative)
          node.product.representative = data.representative;
      } else if (name === "author_round") {
        recordRound(state, event, data);
        node.role = "author";
        if (data.base_revision == null) node.status = data.phase === "started" ? "running" : data.phase;
        else node.status ??= "completed";
        advanceRevision(state, data.revision);
      } else if (name === "node_stage") {
        if (typeof data.parent_id === "string") addParents(node, [data.parent_id]);
        if (data.error_class) node.failure = data.error_class;
        if (typeof data.fork_source === "string") node.forkSource = data.fork_source;
        if (data.stage === "scoring") state.scorableAt ??= event.timestamp;
        node.stages.push(Object.assign({ stage: data.stage, stateRef: data.state_ref ?? null, error: data.error_class ?? null }, at));
        node.status = data.stage;
        node.role ??= "solver";
      } else if (name === "parent_choice") {
        state.round = data.round;
        const choice = Object.assign({ round: data.round, node: id, candidates: Array.isArray(data.candidates) ? data.candidates : [] }, at);
        state.choices.push(choice);
        node.choices.push(choice);
      } else if (name === "official_evaluation") state.official = data;
      else if (name === "evaluation") {
        // Legacy CrossSolve marked the solver completed before pending_score.
        if (event.payload.namespace === "crosssolve" && node.status === "pending_score") node.status = "completed";
        if (data.passed === true && node.product && node.artifact.state_ref === data.state_ref)
          state.qualifiedAt ??= event.timestamp;
        node.evaluations.push(Object.assign({}, data, {
          purpose: data.purpose ?? null, revision: data.revision ?? null, score: data.score ?? null,
          feedback: data.feedback ?? null, checks: Array.isArray(data.checks) ? data.checks : [], truncated: data.truncated === true,
        }, at));
      } else if (name === "branch_message") {
        node.messages.push(Object.assign({ round: data.round ?? null, attempt: data.attempt ?? 0, summary: data.summary ?? "",
          query: data.query ?? null, tools: Array.isArray(data.tools) ? data.tools : [], stop: data.stop_reason ?? null, truncated: data.truncated === true }, at));
      } else if (name === "retry") {
        node.retries.push(Object.assign({ round: data.round ?? null, attempt: data.attempt, reason: data.reason ?? null }, at));
      }
      return true;
    }
    if (name === "expansion" && id) {
      const node = nodeOf(state, id, sequence);
      node.expandedFrom = typeof data.parent_id === "string" ? data.parent_id : null;
      if (node.expandedFrom) addParents(node, [node.expandedFrom]);
      node.sequences.push(sequence);
      return true;
    }
    if (name === "oracle" && id) {
      const node = nodeOf(state, id, sequence);
      node.oracleRevision = data.revision === undefined ? null : data.revision;
      node.sequences.push(sequence);
      if (id === "author") {
        advanceRevision(state, node.oracleRevision);
        if (!state.explicitRounds) authorRevision(state, node, node.oracleRevision, event.timestamp || null, sequence);
      }
      return true;
    }
    if (name === "turn_failed" && id) {
      const node = nodeOf(state, id, sequence);
      node.failure = typeof data.reason === "string" ? data.reason : "";
      node.sequences.push(sequence);
      return true;
    }
    if (name === "search_stopped") {
      const reason = data.reason;
      state.stopped = { reason: reason || null, sequence };
      if (reason === "invalid_scoring_basis" || reason === "no_valid_tests") clearCurrentScores(state);
      return true;
    }
    if (typeof name === "string" && name.startsWith("plugin.")) {
      if (typeof data.summary === "string") state.progress.push({ sequence, text: data.summary });
      return true;
    }
    return false;
  }

  function project(record, upto) {
    const state = {
      sequence: 0, status: null, summary: null, cleanup: null, nodes: new Map(), order: [], selection: null,
      algorithm: null, authorRounds: [], revision: null, round: null, official: null, currentEvent: null,
      artifacts: [], executions: 0, stopped: null, progress: [], unknown: 0,
      firstTimestamp: null, lastTimestamp: null, lastEvent: null,
      epochs: [], challenges: [], choices: [],
      products: new Map(), jobs: new Map(), bindings: new Map(),
    };
    return projectEvents(state, record.events, upto);
  }

  function projectEvents(state, events, limit = Infinity) {
    for (const event of events) {
      const sequence = Number(event.sequence) || 0;
      if (sequence > limit) break;
      state.sequence = sequence;
      state.lastEvent = event;
      if (["node", "score", "selection", "lifecycle"].includes(event.type) ||
          (event.type === "extension" && supports(event.payload) &&
           typeof event.payload.name === "string" && !event.payload.name.startsWith("plugin."))) {
        state.currentEvent = event;
      }
      if (typeof event.timestamp === "string") {
        if (!state.firstTimestamp) state.firstTimestamp = event.timestamp;
        state.lastTimestamp = event.timestamp;
      }
      const payload = event.payload && typeof event.payload === "object" ? event.payload : {};
      switch (event.type) {
        case "lifecycle":
          if (TERMINAL.has(payload.status)) state.terminalAt ??= event.timestamp;
          state.status = payload.status || state.status;
          state.summary = payload.summary ?? state.summary;
          state.cleanup = payload.cleanup || state.cleanup;
          break;
        case "node": {
          if (typeof payload.node_id !== "string") { state.unknown += 1; break; }
          const node = nodeOf(state, payload.node_id, sequence);
          addParents(node, Array.isArray(payload.parents) ? payload.parents : []);
          node.role = payload.role ?? node.role;
          node.status = payload.status ?? node.status;
          node.history.push({ sequence, status: payload.status ?? null, timestamp: event.timestamp || null });
          node.sequences.push(sequence);
          if (node.role === "author" && !state.explicitRounds) authorStatus(state, node, payload.status, event.timestamp || null, sequence);
          break;
        }
        case "score": {
          if (typeof payload.node_id !== "string") { state.unknown += 1; break; }
          const node = nodeOf(state, payload.node_id, sequence);
          node.scores.push({ sequence, metrics: payload.metrics || {}, version: payload.evaluation_version ?? null });
          node.sequences.push(sequence);
          break;
        }
        case "selection":
          for (const id of Array.isArray(payload.candidate_ids) ? payload.candidate_ids : []) {
            const group = state.nodes.get(id)?.product;
            if (group) group.winner = id;
          }
          state.selection = {
            candidates: Array.isArray(payload.candidate_ids) ? payload.candidate_ids.slice() : [],
            reason: payload.reason ?? null, sequence,
          };
          break;
        case "artifact":
          if (payload.reference) state.artifacts.push(Object.assign({ sequence }, payload.reference));
          break;
        case "execution":
          state.executions += 1;
          break;
        case "extension": {
          const data = extensionData(payload);
          if (payload.namespace === "agent" && ["job_started", "job_usage"].includes(payload.name)) {
            state.jobs.set(data.job_id, { ...state.jobs.get(data.job_id), ...data });
            if (payload.name === "job_usage" && data.model_error) state.last_model_error = data.model_error;
            if (data.run_usage) state.usage = data.run_usage;
            break;
          }
          if (payload.namespace === "run-manager" && ["candidate_artifact", "candidate_retention", "selected_artifact"].includes(payload.name)) {
            projectExtension(state, event, data, sequence);
            break;
          }
          if (!supports(payload) || !projectExtension(state, event, data, sequence)) state.unknown += 1;
          else if (!state.algorithm) state.algorithm = payload.namespace;
          break;
        }
        default:
          state.unknown += 1;
      }
    }
    return state;
  }

  function nodeScore(node) {
    const current = node.currentEvaluation;
    if (!current?.valid || !current.eligible || typeof current.score !== "number") return null;
    return { name: "score", value: current.score, version: `oracle-v${current.revision}` };
  }

  // Ancestors of the selected candidates through every recorded parent.
  function selectedPath(state) {
    const path = new Set();
    const stack = state.selection ? state.selection.candidates.slice() : [];
    while (stack.length) {
      const id = stack.pop();
      if (path.has(id) || !state.nodes.has(id)) continue;
      path.add(id);
      stack.push(...state.nodes.get(id).parents);
    }
    return path;
  }

  // Layered layout: the first known parent places a node; further parents are extra edges.
  // `skip` leaves nodes drawn elsewhere (such as the MCTS author lane) out of the tree.
  function layout(state, skip) {
    const children = new Map();
    const roots = [];
    const primary = new Map();
    const order = skip ? state.order.filter((id) => !skip.has(id)) : state.order;
    const known = (id) => state.nodes.has(id) && !(skip && skip.has(id));
    for (const id of order) {
      const node = state.nodes.get(id);
      const parent = node.parents.find((candidate) => candidate !== id && known(candidate));
      if (parent === undefined) { roots.push(id); continue; }
      primary.set(id, parent);
      if (!children.has(parent)) children.set(parent, []);
      children.get(parent).push(id);
    }
    const positions = new Map();
    let leaf = 0;
    const visiting = new Set();
    function place(id, depth) {
      if (positions.has(id) || visiting.has(id)) return;
      visiting.add(id);
      const kids = (children.get(id) || []).filter((kid) => !positions.has(kid) && !visiting.has(kid));
      for (const kid of kids) place(kid, depth + 1);
      const placed = kids.filter((kid) => positions.has(kid) && positions.get(kid).depth === depth + 1);
      const x = placed.length ? (positions.get(placed[0]).x + positions.get(placed[placed.length - 1]).x) / 2 : leaf++;
      positions.set(id, { x, depth });
      visiting.delete(id);
    }
    for (const id of roots) place(id, 0);
    // Parent cycles leave nodes unplaced; put them in a final row instead of dropping them.
    const maxDepth = Math.max(0, ...Array.from(positions.values(), (p) => p.depth));
    for (const id of order) if (!positions.has(id)) positions.set(id, { x: leaf++, depth: maxDepth + 1 });
    const edges = [];
    for (const id of order) {
      for (const parent of state.nodes.get(id).parents) {
        if (parent === id || !known(parent)) continue;
        edges.push({ from: parent, to: id, primary: primary.get(id) === parent });
      }
    }
    return { positions, edges, width: Math.max(leaf, 1), depth: Math.max(0, ...Array.from(positions.values(), (p) => p.depth)) };
  }

  function codeSourceText(source) {
    if (!source || typeof source !== "object") return null;
    switch (source.kind) {
      case "task": return [source.task, source.reference].filter(Boolean).join(" · ");
      case "local_repository": return "本机仓库 " + (source.path ?? "");
      case "workspace_package": return "工作区包 " + String(source.digest || "").slice(0, 12);
      case "snapshot": return "快照 " + (source.state_id ?? "");
      default: return source.kind ? String(source.kind) : null;
    }
  }

  function officialEvaluation(record) {
    const evidence = record.selection && Array.isArray(record.selection.evidence) ? record.selection.evidence : [];
    const report = evidence.find((item) => item && item.kind === "official_report");
    if (!report) return null;
    const content = String(report.content ?? "");
    const match = /(?:^|[;\s])status=([A-Za-z_]+)/.exec(content);
    const status = match ? match[1] : null;
    const text = status === "passed" ? "通过" : status === "failed" ? "未通过" : status === "not_run" ? "未运行" : (status || content.trim() || "无数据");
    return { status, text, candidate: String(report.evidence_id || "").replace(/^official:/, "") || null };
  }

  function durationText(from, to) {
    const start = Date.parse(from);
    const end = Date.parse(to);
    if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return null;
    let seconds = Math.round((end - start) / 1000);
    const hours = Math.floor(seconds / 3600);
    seconds -= hours * 3600;
    const minutes = Math.floor(seconds / 60);
    seconds -= minutes * 60;
    if (hours) return `${hours} 小时 ${minutes} 分`;
    if (minutes) return `${minutes} 分 ${seconds} 秒`;
    return `${seconds} 秒`;
  }

  function summarize(record, state, atEnd) {
    const request = record.request || {};
    const run = record.run || {};
    let best = null;
    for (const id of state.order) {
      const score = nodeScore(state.nodes.get(id));
      if (score && (!best || score.value > best.value || (score.value === best.value && id < best.node))) best = Object.assign({ node: id }, score);
    }
    const scored = state.order.filter((id) => state.nodes.get(id).evaluations.length).length;
    const result = atEnd ? record.result : null;
    const stop = (atEnd ? resultStop(record, state) : state.stopped?.reason) || null;
    const selected = state.selection ? state.selection.candidates : (result && result.selected_candidate_id ? [result.selected_candidate_id] : []);
    const usage = atEnd ? record.usage : state.usage ?? null;
    const status = atEnd ? (run.status || state.status) : state.status;
    const challenge = state.challenges.at(-1) || null;
    return {
      runId: run.run_id || null,
      goal: request.goal ?? null,
      task: codeSourceText(request.code_source),
      status, statusText: status ? (STATUS_TEXT[status] || status) : null, terminal: TERMINAL.has(status),
      backend: run.backend ?? null,
      nodes: state.order.length, scored, round: state.round, revision: state.revision,
      best,
      duration: durationText(state.firstTimestamp, state.terminalAt || state.lastTimestamp),
      scorable: durationText(state.firstTimestamp, state.scorableAt),
      qualified: durationText(state.firstTimestamp, state.qualifiedAt),
      selected,
      stop, stopText: stop ? (STOP_TEXT[stop] || stop) : null,
      usage,
      cleanup: atEnd ? ((record.run && record.run.cleanup) || state.cleanup) : state.cleanup,
      official: atEnd ? officialEvaluation(record) : null,
      last_model_error: (atEnd ? record : state).last_model_error ?? null,
      failure: atEnd ? (record.failure || null) : null,
      failureReason: atEnd && status === "failed" ? record.failure?.message ?? run.summary : null,
      challenge: challenge ? challengeView(challenge, status) : null,
      epochs: state.epochs.length,
    };
  }

  // One plain sentence about an event, for the replay caption.
  function narrate(event, state) {
    const payload = event && event.payload && typeof event.payload === "object" ? event.payload : {};
    const d = extensionData(payload);
    if (event.type === "lifecycle") return `运行${STATUS_TEXT[payload.status] || payload.status || ""}${payload.summary ? "：" + payload.summary : ""}`;
    if (event.type === "selection") return `选中 ${(payload.candidate_ids || []).join("、") || "无候选"}，作为最终结果。`;
    if (event.type === "score") {
      const primary = primaryScore(payload.metrics);
      return `${payload.node_id} 得分 ${primary ? formatNumber(primary.value) : "—"}。`;
    }
    if (event.type === "node") return `${payload.node_id ?? "节点"}：${STAGE_TEXT[payload.status] || NODE_TEXT[payload.status] || payload.status || "—"}。`;
    if (event.type !== "extension" || !supports(payload)) return describe(event).text;
    switch (payload.name) {
      case "author_round":
        if (d.phase === "started") return d.trigger_nodes?.length
          ? `出题者开始第 ${(d.round ?? 0) + 1} 轮修订，由 ${d.trigger_nodes.join("、")} 触发${d.reason ? "（" + d.reason + "）" : ""}。`
          : "出题者开始编写评分脚本。";
        if (d.phase === "completed") return d.revision == null ? "出题者本轮未改动评分脚本。"
          : `出题者发布评分脚本 v${d.revision}${d.trigger_nodes?.length ? `（由 ${d.trigger_nodes.join("、")} 触发）` : ""}。`;
        if (d.phase === "failed" && (d.revision ?? d.base_revision) != null) {
          return `出题者第 ${(d.round ?? 0) + 1} 轮${failedAuthorRound(d.revision ?? d.base_revision)}。`;
        }
        return `出题者第 ${(d.round ?? 0) + 1} 轮${label(PHASE_TEXT, d.phase)}。`;
      case "parent_choice": return `第 ${d.round} 轮：从 ${d.node_id} 扩展${d.candidates?.length > 1 ? `（${d.candidates.length} 个候选中 UCT 最高）` : ""}。`;
      case "node_stage":
        if (d.stage === "forking") return `${d.node_id} 从 ${d.parent_id || "父节点"} 分叉${d.fork_source ? `（由 ${d.fork_source} 触发补出）` : ""}。`;
        if (d.stage === "solving") return `${d.node_id} 开始解题。`;
        if (d.stage === "pending_score") return `${d.node_id} 解题完成，等待评分。`;
          if (d.stage === "scoring") return `${d.node_id} 正在评分。`;
        return `${d.node_id} ${label(STAGE_TEXT, d.stage)}${d.error_class ? "：" + d.error_class : ""}。`;
      case "evaluation": return `${d.node_id} ${label(PURPOSE_TEXT, d.purpose)}：v${d.revision} 得分 ${formatNumber(d.score)}。`;
      case "branch_message": return `${d.node_id} 回复：${firstLine(d.summary) || "（无可见回复）"}`;
      case "retry": return `${d.node_id} 第 ${d.attempt} 次补救：${d.reason}。`;
      case "epoch": return `评分脚本更新到 v${d.revision}，整树重测 ${d.node_count} 个节点。`;
      case "challenge_started":
      case "challenge_result": return describe(event).text;
      case "search_stopped": return `停止搜索：${STOP_TEXT[d.reason] || d.reason || "—"}。`;
      default: return describe(event).text;
    }
  }

  // One line describing an event for the event list.
  function describe(event) {
    const payload = event && event.payload && typeof event.payload === "object" ? event.payload : {};
    switch (event.type) {
      case "lifecycle": return { kind: "lifecycle", label: "运行", text: `${STATUS_TEXT[payload.status] || payload.status || "—"}${payload.summary ? "：" + payload.summary : ""}` };
      case "node": return { kind: "node", label: "节点", text: `${payload.node_id ?? "—"} · ${payload.role ?? "—"} · ${payload.status ?? "—"}`, node: payload.node_id };
      case "score": {
        const primary = primaryScore(payload.metrics);
        return { kind: "score", label: "评分", text: `${payload.node_id ?? "—"} = ${primary ? formatNumber(primary.value) : "—"}${payload.evaluation_version ? " · " + payload.evaluation_version : ""}`, node: payload.node_id };
      }
      case "selection": return { kind: "selection", label: "选择", text: `${(payload.candidate_ids || []).join("、") || "无候选"}${payload.reason ? " · " + payload.reason : ""}` };
      case "artifact": return { kind: "artifact", label: "产物", text: `${payload.reference?.artifact_id ?? "—"} · ${payload.reference?.kind ?? "—"}` };
      case "execution": return { kind: "execution", label: "执行", text: `${payload.method ?? "—"} · ${payload.status ?? "—"}` };
      case "extension": {
        const data = extensionData(payload);
        const name = `${payload.namespace ?? "?"}.${payload.name ?? "?"}`;
        if (payload.namespace === "agent" && payload.name === "job_usage")
          return { kind: "extension", label: "用量", text: `${data.job_id} · ${data.total_tokens ?? "—"} tokens` };
        if (supports(payload) || payload.namespace === "run-manager") {
          const node = typeof data.node_id === "string" ? data.node_id : undefined;
          if (Object.hasOwn(detailLabels, payload.name)) {
            return { kind: "extension", label: detailLabels[payload.name], node,
              text: `${node || "—"} · ${detailText(payload.name, data)}${data.detail_artifact ? " · 完整详情 " + data.detail_artifact : ""}` };
          }
          switch (payload.name) {
            case "expansion": return { kind: "extension", label: "扩展", text: `${data.parent_id ?? "—"} → ${data.node_id ?? "—"}`, node };
            case "oracle": return { kind: "extension", label: "测试修订", text: `${data.node_id ?? "—"} · 第 ${data.revision ?? "—"} 版`, node };
            case "turn_failed": return { kind: "failure", label: "回合失败", text: `${data.node_id ?? "—"} · ${data.reason ?? ""}`, node };
            case "search_stopped": return { kind: "extension", label: "停止搜索", text: `${STOP_TEXT[data.reason] || data.reason || "—"}` };
            case "epoch": return { kind: "extension", label: "整树重测", text: `v${data.revision ?? "—"} · ${data.node_count ?? "—"} 个节点${typeof data.rescore_ms === "number" ? " · " + formatNumber(data.rescore_ms / 1000) + " 秒" : ""}` };
            case "challenge_started": return { kind: "extension", label: "满分挑战", node: data.parent_id,
              text: `第 ${data.batch_id} 批 · v${data.revision} 全部满分 · ${data.trigger_nodes.join("、")}` };
            case "challenge_result": return { kind: "extension", label: "挑战结果", node: data.parent_id,
              text: challengeResultText(data) };
            default:
              if (typeof data.summary === "string") return { kind: "extension", label: "进度", text: data.summary };
              if (payload.name === "plugin.completed") return { kind: "extension", label: "算法完成", text: data.result?.summary ?? "" };
          }
        }
        return { kind: "unknown", label: "扩展", text: name };
      }
      default: return { kind: "unknown", label: "未知事件", text: String(event.type ?? "—") };
    }
  }

  function formatNumber(value) {
    if (typeof value !== "number" || !Number.isFinite(value)) return "—";
    return Number.isInteger(value) ? String(value) : value.toFixed(value < 10 ? 2 : 1);
  }

  const api = {
    display, resultStop, nodeTone, NODE_TEXT, FORMAT, RECORD_FILES, TERMINAL, STATUS_TEXT, CLEANUP_TEXT, STOP_TEXT, STAGE_TEXT, PURPOSE_TEXT, MODE_TEXT,
    UNSUPPORTED_RECORD, readDirectory, fromFiles, normalize, merge, lastSequence, project, projectEvents, layout, selectedPath, nodeScore, primaryScore,
    summarize, describe, narrate, durationText, formatNumber, officialEvaluation, codeSourceText, uctText,
    failedAuthorRound, challengeView,
  };
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.Replay = api;
})(typeof globalThis !== "undefined" ? globalThis : this);
