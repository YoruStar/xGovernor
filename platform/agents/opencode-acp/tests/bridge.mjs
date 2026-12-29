import assert from "node:assert/strict";
import { EventEmitter, on, once } from "node:events";
import { createServer } from "node:net";
import bridge from "../plugin/bridge.js";

// Hold individual replies at the plugin socket, including after AbortSignal fires.
const events = new EventEmitter();
const requests = on(events, "request");
let generation = 0;
let toolNumber = 0;
const registrations = new Map();
const server = createServer(stream => {
  stream.setEncoding("utf8");
  let line = "";
  stream.on("data", chunk => {
    line += chunk;
    if (line.endsWith("\n")) {
      const { method, params, pluginId, toolId } = JSON.parse(line);
      const reply = (result, error) => stream.end(result || error ? JSON.stringify({ result, error }) : "");
      if (method === "ready") return reply({ pluginId: String(++generation) });
      assert.equal(pluginId, String(generation));
      if (method === "tool/start") {
        const id = String(++toolNumber);
        registrations.set(id, pluginId);
        return reply({ toolId: id });
      }
      assert.equal(registrations.get(toolId), pluginId);
      if (method === "tool/end") {
        registrations.delete(toolId);
        return reply({});
      }
      events.emit("request", method, params, reply);
    }
  });
});
const timer = setTimeout(() => assert.fail("Bridge stalled"), 10000);
server.listen(process.env.XG_OPENCODE_ACP_SOCKET);
await once(server, "listening");

async function next(expected, result) {
  const { value: [method, params, reply] } = await requests.next();
  assert.equal(method, expected);
  if (result) reply(result);
  return { params, reply };
}

const tools = {};
const ids = ["shell", "edit", "write", "read", "glob", "grep"];
const ctx = {
  location: { directory: "/workspace" },
  session: { hook() {} },
  permission: { hook() {}, assert() {} },
  tool: {
    hook() {},
    transform: transform => transform({
      list: () => ids.map(id => ({ id })),
      update: (id, change) => change(tools[id] = {}),
    }),
  },
};
for (const invalid of ["", "0", "abc", "1.5", "1e2"]) {
  process.env.XGOVERNOR_AGENT_SEARCH_ENTRIES = invalid;
  await assert.rejects(bridge.setup(ctx), /XGOVERNOR_AGENT_SEARCH_ENTRIES/);
}
const run = (id, args, controller) =>
  tools[id].execute(args, { sessionID: "session", signal: controller?.signal });
const edit = { path: "a", oldString: "x", newString: "y" };
const write = { path: "a", content: "new" };
const shell = { command: "echo done" };

function status(exitCode, timedOut) {
  if (timedOut === undefined) return { exitCode };
  return { exitCode, _meta: { "org.openeuler.xgovernor/terminal": {
    timedOut, timeoutMs: 2500, timeoutSource: timedOut ? "sandbox" : null, stopConfirmed: true,
  } } };
}

async function finish(output = "", truncated = false, exitCode = 0, timedOut) {
  const exitStatus = status(exitCode, timedOut);
  await next("terminal/wait_for_exit", exitStatus);
  await next("terminal/output", { output, truncated, exitStatus });
  await next("terminal/release", {});
}

delete process.env.XGOVERNOR_AGENT_SEARCH_ENTRIES;
await bridge.setup(ctx);
const empty = tools.grep.execute({ pattern: "missing", limit: 0 }, { sessionID: "session", id: "grep-1" });
const terminal = await next("terminal/create", { terminalId: "empty" });
assert.equal(terminal.params._meta["org.openeuler.xgovernor/toolCallId"], "grep-1");
await finish("", false, 1);
assert.equal((await empty).content, "");
const full = run("glob", { pattern: "*" });
const unlinked = await next("terminal/create", { terminalId: "full" });
assert.equal(unlinked.params._meta, undefined);
await finish("a\nb  \r\n");
assert.equal((await full).content, "a\nb  ");

process.env.XGOVERNOR_AGENT_SEARCH_ENTRIES = "1";
await bridge.setup(ctx);
// No other mutation may start between an edit's read and its write acknowledgement.
const active = new AbortController();
const editing = assert.rejects(run("edit", edit, active));
const read = await next("fs/read_text_file");
const queued = new AbortController();
const skipped = assert.rejects(run("shell", shell, queued));
const writing = run("write", write);
const searching = [run("glob", { pattern: "*" }), run("grep", { pattern: "x" }), run("read", { path: "." })];
const starts = [];
for (let i = 0; i < 3; ++i) starts.push(await next("terminal/create"));
assert.deepEqual(starts.map(r => r.params.command).sort(), ["bash", "grep", "test"]);
queued.abort();
await skipped;
read.reply({ content: "x" });
const sent = await next("fs/write_text_file");
assert.equal(sent.params.content, "y");
active.abort();
for (const start of starts) {
  start.reply({ terminalId: "search" });
  if (start.params.command === "test") {
    await finish();
    await next("terminal/create", { terminalId: "listing" });
  }
  await finish("a\nb\n", true);
}
for (const { content } of await Promise.all(searching)) {
  assert.match(content, /^a\n\[truncated/);
  assert.doesNotMatch(content, /\nb\n/);
}
sent.reply({});
await editing;
await next("terminal/create", { terminalId: "prepare" });
await finish("1");
const overwrite = await next("fs/write_text_file", {});
assert.equal(overwrite.params.content, "\uFEFFnew");
await writing;

// A cancelled create still owns its eventual ID through stop, exit and release.
const creating = new AbortController();
const cancelled = assert.rejects(run("shell", shell, creating));
const create = await next("terminal/create");
const following = run("edit", edit);
creating.abort();
create.reply({ terminalId: "shell" });
for (const method of ["kill", "wait_for_exit", "release"]) {
  const { params } = await next("terminal/" + method, {});
  assert.equal(params.terminalId, "shell");
}
await cancelled;
const initial = await next("fs/read_text_file");
const command = run("shell", shell);
const conflict = assert.rejects(run("edit", edit));
const afterConflict = run("edit", edit);
initial.reply({ content: "x" });
await next("fs/write_text_file", {});
await following;
await next("terminal/create", { terminalId: "command" });
await finish();
await command;
await next("fs/read_text_file", { content: "y" });
await conflict;
await next("fs/read_text_file", { content: "head\nx\r\nend\r\n" });
const mixed = await next("fs/write_text_file", {});
assert.equal(mixed.params.content, "head\ny\r\nend\r\n");
await afterConflict;

// Failed preparation must stop the write without blocking the queue.
const failed = assert.rejects(run("write", write), /probe failed/);
await next("terminal/create", { terminalId: "prepare" });
await finish("probe failed", false, 1);
await failed;

const timeout = /timed out|timeout/i;
for (const code of [143, 0]) {
  const result = run("shell", shell);
  await next("terminal/create", { terminalId: "timeout" });
  await finish("partial", true, code, true);
  const { content } = await result;
  assert.match(content, timeout);
  assert.ok(content.includes(`exit=${code}`));
  assert.match(content, /partial/);
  assert.match(content, /truncated/);
}

{
  const result = run("shell", shell);
  await next("terminal/create", { terminalId: "idle" });
  const exitStatus = status(0, true);
  exitStatus._meta["org.openeuler.xgovernor/terminal"].timeoutSource = "tool_idle";
  await next("terminal/wait_for_exit", exitStatus);
  await next("terminal/output", { output: "partial", truncated: false, exitStatus });
  await next("terminal/release", {});
  assert.match((await result).content, /2500 ms without progress.*exit=0.*partial/s);
}

// A timed-out probe cannot authorize further filesystem operations.
for (const [id, args] of [["read", { path: "." }], ["write", write],
                          ["grep", { pattern: "x" }], ["glob", { pattern: "*" }]]) {
  const failed = assert.rejects(run(id, args), timeout);
  await next("terminal/create", { terminalId: id });
  await finish("partial", false, 0, true);
  await failed;
}

// Only the structured rejection permits skipping kill and a second wait.
for (const reason of ["permission_denied", "invalid_path", "not_started"]) {
  const denied = assert.rejects(run("shell", { ...shell, workdir: "/outside" }),
    error => error.constructor.name === "TerminalRejected");
  await next("terminal/create", { terminalId: "denied" });
  const wait = await next("terminal/wait_for_exit");
  wait.reply(undefined, { code: -32602, message: "rejected", data: { reason } });
  await next("terminal/release", {});
  await denied;

  const result = run("shell", shell);
  await next("terminal/create", { terminalId: "next" });
  await finish("ordinary", false, 143, false);
  const { content } = await result;
  assert.match(content, /exit=143/);
  assert.doesNotMatch(content, timeout);
}

const unknown = error => error.constructor.name === "UnknownOutcome";

async function expectBlock(operation, stopConfirmed = false, cleanupConfirmed = false) {
  const { params } = await next("blocked", {});
  assert.deepEqual(params, { sessionId: "session", operation, stopConfirmed, cleanupConfirmed });
}

// Lose a concurrent search's release while another tool is awaiting a reply.
for (const [id, args] of [["edit", edit], ["write", write], ["read", { path: "." }], ["shell", shell]]) {
  await bridge.setup(ctx);
  const controller = new AbortController();
  const operation = run(id, args, controller);
  const pending = id === "read" ? operation : assert.rejects(operation, id === "shell" ? { name: "AbortError" } : unknown);
  const held = await next(id === "edit" ? "fs/read_text_file" : "terminal/create");
  const search = assert.rejects(run("grep", { pattern: "x" }), unknown);
  await next("terminal/create", { terminalId: "search" });
  await next("terminal/wait_for_exit", status(0, false));
  await next("terminal/output", { output: "", truncated: false });
  (await next("terminal/release")).reply(null);
  await expectBlock("terminal/release", true);
  await search;

  const forbid = method => assert.ok(!["fs/write_text_file", "terminal/create"].includes(method), method);
  events.on("request", forbid);
  if (id === "edit") {
    held.reply({ content: "x" });
  } else if (id === "shell") {
    controller.abort();
    held.reply({ terminalId: id });
    for (const method of ["kill", "wait_for_exit", "release"]) {
      const { params } = await next("terminal/" + method, {});
      assert.equal(params.terminalId, id);
    }
  } else {
    held.reply({ terminalId: id });
    await finish("", false, id === "read" ? 1 : 0);
    if (id === "read") {
      await next("fs/read_text_file", { content: "still readable" });
      assert.equal((await pending).content, "still readable");
    }
  }
  await pending;
  await assert.rejects(run("grep", { pattern: "x" }), unknown);
  events.off("request", forbid);
}

for (const failure of ["wait", "release", "rejected", "stop", "kill", "unknown"]) {
  await bridge.setup(ctx);
  const reading = failure === "stop";
  const lost = assert.rejects(reading ? run("read", { path: "." }) : run("shell", shell), error =>
    unknown(error) && (failure !== "rejected" || error.primaryFailure.code === "not_started"));
  await next("terminal/create", { terminalId: "lost" });
  const blocked = reading ? undefined : assert.rejects(run("write", write), unknown);
  if (failure === "unknown") {
    (await next("terminal/wait_for_exit")).reply(null, {
      code: -32603, message: "unconfirmed", data: { reason: "operation_result_unknown" },
    });
    await expectBlock("terminal/wait_for_exit");
    await next("terminal/kill", {});
    await next("terminal/wait_for_exit", status(143, false));
    await next("terminal/release", {});
  } else if (failure === "stop") {
    const unconfirmed = status(0, true);
    unconfirmed._meta["org.openeuler.xgovernor/terminal"].stopConfirmed = false;
    await next("terminal/wait_for_exit", unconfirmed);
    await expectBlock("terminal/wait_for_exit");
    await next("terminal/kill", {});
    await next("terminal/wait_for_exit", unconfirmed);
    await next("terminal/release", {});
  } else if (failure === "kill") {
    (await next("terminal/wait_for_exit")).reply(null);
    (await next("terminal/kill")).reply(null);
    await expectBlock("terminal/kill");
    await next("terminal/wait_for_exit", status(143, false));
    await next("terminal/release", {});
  } else if (failure === "wait") {
    const error = { code: -32603, message: "rejected" };
    (await next("terminal/wait_for_exit")).reply(undefined, error);
    await next("terminal/kill", {});
    (await next("terminal/wait_for_exit")).reply(undefined, error);
    await expectBlock("terminal/wait_for_exit");
    await next("terminal/release", {});
  } else {
    if (failure === "rejected") {
      const wait = await next("terminal/wait_for_exit");
      wait.reply(undefined, { code: -32602, message: "rejected", data: { reason: "not_started" } });
    } else {
      await next("terminal/wait_for_exit", status(0, true));
      await next("terminal/output", { output: "", truncated: false });
    }
    (await next("terminal/release")).reply(null);
  }
  if (failure === "release") await expectBlock("terminal/release", true);
  if (failure === "rejected") {
    const { params } = await next("blocked", {});
    assert.equal(params.operation, "terminal/release");
    assert.equal(params.stopConfirmed, true);
    assert.equal(params.cleanupConfirmed, false);
    assert.deepEqual(params.primaryFailure, { operation: "terminal/wait_for_exit", code: "not_started" });
  }
  await Promise.all([lost, blocked]);
  await assert.rejects(run("shell", shell), unknown);
  await assert.rejects(run("edit", edit), unknown);
}

// A held cleanup cannot admit a new mutation or let an in-flight write
// overwrite the first failure. Later stop and release receipts remain local.
await bridge.setup(ctx);
const concurrent = assert.rejects(run("edit", edit), unknown);
await next("fs/read_text_file", { content: "x" });
const inFlight = await next("fs/write_text_file");
const search = assert.rejects(run("grep", { pattern: "x" }), error =>
  unknown(error) && error.operation === "terminal/kill" && error.stopConfirmed && error.cleanupConfirmed);
await next("terminal/create", { terminalId: "search" });
(await next("terminal/wait_for_exit")).reply(null);
(await next("terminal/kill")).reply(null);
await expectBlock("terminal/kill");
const cleanup = await next("terminal/wait_for_exit");
inFlight.reply(null);
await concurrent;
for (const [id, args] of [["edit", edit], ["shell", shell]]) {
  await assert.rejects(run(id, args), error => error.operation === "terminal/kill");
}
cleanup.reply(status(143, false));
await next("terminal/release", {});
await search;

await bridge.setup(ctx);
const denied = assert.rejects(run("edit", edit), /invalid path/);
await next("fs/read_text_file", { content: "x" });
(await next("fs/write_text_file")).reply(null, {
  code: -32602, message: "invalid path", data: { reason: "invalid_path" },
});
await denied;
const interrupted = assert.rejects(run("edit", edit), unknown);
await next("fs/read_text_file", { content: "x" });
(await next("fs/write_text_file")).reply(null, {
  code: -32603, message: "write interrupted", data: { reason: "operation_result_unknown" },
});
await expectBlock("fs/write_text_file");
await interrupted;
await assert.rejects(run("shell", shell), unknown);

await bridge.setup(ctx);
// An unacknowledged write blocks all later mutations on this instance.
const lost = assert.rejects(run("edit", edit));
await next("fs/read_text_file", { content: "x" });
const disconnected = await next("fs/write_text_file");
const blocked = assert.rejects(run("shell", shell));
disconnected.reply(null);
await expectBlock("fs/write_text_file");
await Promise.all([lost, blocked]);
await assert.rejects(run("edit", edit));
await bridge.setup(ctx);
const creatingLost = assert.rejects(run("shell", shell), unknown);
(await next("terminal/create")).reply(null);
const notification = await next("blocked");
assert.equal(notification.params.operation, "terminal/create");
// Block new tools even before the wrapper acknowledges the notification.
for (const id of ids) await assert.rejects(run(id, {}), unknown);
notification.reply({});
await creatingLost;
server.close();
clearTimeout(timer);
