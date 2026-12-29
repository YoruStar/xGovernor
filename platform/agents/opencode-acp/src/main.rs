use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    env,
    ffi::{OsStr, OsString},
    io::{BufRead, Cursor},
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::Path,
    process::Stdio,
};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    process::Command,
    sync::{mpsc, oneshot, watch},
};

const BRIDGE: &[u8] = include_bytes!("../plugin/bridge.js");

fn executable() -> OsString {
    env::var_os("OPENCODE_EXECUTABLE").unwrap_or_else(|| "opencode".into())
}

fn rule(action: &str, resource: &str, effect: &str) -> Value {
    json!({"action": action, "resource": resource, "effect": effect})
}

fn config(plugin: &Path) -> Value {
    json!({
        "update": "disable", "share": "disabled", "snapshots": false,
        "lsp": false, "formatter": false, "warming": false,
        "permissions": [
            rule("*", "*", "deny"),
            rule("read", "*", "ask"),
            rule("edit", "*", "ask"),
            rule("glob", "*", "ask"),
            rule("grep", "*", "ask"),
            rule("shell", "*", "ask"),
            rule("question", "*", "deny"),
        ],
        "policies": [
            rule("plugin.use", "*", "deny"),
            rule("plugin.use", &plugin.to_string_lossy(), "allow"),
            rule("mcp.use", "*", "deny"),
            rule("skill.use", "*", "deny"),
        ],
    })
}

async fn send(writer: &mut (impl AsyncWrite + Unpin), frame: &Value) -> Result<()> {
    let mut line = serde_json::to_vec(frame)?;
    line.push(b'\n');
    writer.write_all(&line).await?;
    writer.flush().await?;
    Ok(())
}

type PluginRequest = (Value, oneshot::Sender<Value>);

async fn plugin_request(
    stream: UnixStream,
    mut closed: watch::Receiver<bool>,
) -> Result<PluginRequest> {
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    let (reply, result) = oneshot::channel();
    tokio::select! {
        biased;
        _ = closed.changed() => {
            // read_until preserves partial bytes on cancellation. Bypass reactor
            // readiness for bytes already on the nonblocking socket.
            line.extend_from_slice(reader.buffer());
            let socket = reader.into_inner().into_std()?;
            std::io::BufReader::new(socket).read_until(b'\n', &mut line)?;
        }
        count = reader.read_until(b'\n', &mut line) => {
            count?;
            let mut stream = reader.into_inner();
            tokio::spawn(async move {
                if let Ok(frame) = result.await {
                    let _ = send(&mut stream, &frame).await;
                }
            });
        }
    }
    if !line.ends_with(b"\n") {
        bail!("incomplete plugin request");
    }
    Ok((serde_json::from_slice(&line)?, reply))
}

async fn child_frame(
    reader: &mut BufReader<tokio::process::ChildStdout>,
    bytes: &mut Vec<u8>,
) -> Result<Value> {
    if reader.read_until(b'\n', bytes).await? == 0 {
        bail!("OpenCode closed stdout");
    }
    if !bytes.ends_with(b"\n") {
        bail!("incomplete OpenCode frame");
    }
    let frame = serde_json::from_slice(bytes).context("invalid OpenCode JSON")?;
    bytes.clear();
    Ok(frame)
}

// The leader can exit while descendants still own stdout. Read only what
// the pipe holds now, retaining complete prompt errors before a partial tail.
fn finish_child_stdout(
    reader: &BufReader<tokio::process::ChildStdout>,
    bytes: &mut Vec<u8>,
    prompts: &HashMap<Value, Value>,
    completed: &mut Vec<Value>,
) -> Result<()> {
    use std::{io::Read, os::fd::AsFd};
    bytes.extend_from_slice(reader.buffer());
    let mut pipe = std::fs::File::from(reader.get_ref().as_fd().try_clone_to_owned()?);
    if let Err(error) = pipe.read_to_end(bytes) {
        if error.kind() != io::ErrorKind::WouldBlock {
            return Err(error.into());
        }
    }
    for line in bytes.split_inclusive(|b| *b == b'\n') {
        if !line.ends_with(b"\n") {
            bail!("incomplete OpenCode frame");
        }
        let frame: Value = serde_json::from_slice(line).context("invalid OpenCode JSON")?;
        if frame.get("method").is_none() && prompts.contains_key(&frame["id"]) {
            completed.push(frame);
        }
    }
    Ok(())
}

fn encode_child_frame(frame: &Value) -> Result<Cursor<Vec<u8>>> {
    let mut line = serde_json::to_vec(frame)?;
    line.push(b'\n');
    Ok(Cursor::new(line))
}

struct Tool {
    session: Value,
    plugin: String,
}

async fn report_blocked(
    writer: &mut io::Stdout,
    params: &Value,
    prompts: &HashMap<Value, Value>,
    completed: &[Value],
) -> Result<()> {
    use platform_agent_acp::AcpAgent;
    let mut params = params.clone();
    // Only the wrapper can attest to a pending prompt reply. Do not relay
    // free-form messages, provider payloads, headers or request identifiers.
    params
        .as_object_mut()
        .context("missing blocked parameters")?
        .remove("promptError");
    if let Some(error) = completed.iter().find_map(|frame| {
        if prompts.get(&frame["id"]) != Some(&params["sessionId"]) {
            return None;
        }
        serde_json::from_value::<platform_agent_acp::schema::Error>(frame.get("error")?.clone())
            .ok()
    }) {
        let model = error
            .data
            .as_ref()
            .map(xg_opencode_acp::OpenCodeAgent::model_error)
            .unwrap_or_default();
        params["promptError"] = json!({
            "rpcCode":i32::from(error.code), "httpStatus":model.status.filter(|s| (100..=599).contains(s)),
            "timedOut":model.timeout, "retryable":model.retryable
        });
    }
    send(
        writer,
        &json!({"jsonrpc":"2.0", "method":platform_agent_acp::ENVIRONMENT_BLOCKED,
        "params":params}),
    )
    .await
}

fn missing_receipt(session: &Value) -> Value {
    json!({"sessionId":session, "operation":"bridge", "stopConfirmed":false, "cleanupConfirmed":false})
}

// Once OpenCode has stopped, the kernel backlog is finite. Check it directly
// because a final socket may be queued before Tokio reports it as readable.
fn accept_remaining(
    listener: UnixListener,
    readers: &mut tokio::task::JoinSet<Result<PluginRequest>>,
    closed: &watch::Receiver<bool>,
) -> Result<()> {
    let backlog = listener.into_std()?;
    loop {
        match backlog.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(true)?;
                readers.spawn(plugin_request(
                    UnixStream::from_std(stream)?,
                    closed.clone(),
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(e) => return Err(e.into()),
        }
    }
}

fn host_supports(capabilities: &Value, method: &str) -> bool {
    match method {
        "fs/read_text_file" => capabilities["fs"]["readTextFile"] == true,
        "fs/write_text_file" => capabilities["fs"]["writeTextFile"] == true,
        "terminal/create"
        | "terminal/wait_for_exit"
        | "terminal/output"
        | "terminal/kill"
        | "terminal/release" => capabilities["terminal"] == true,
        _ => false,
    }
}

fn error(message: &str) -> Value {
    json!({"code": -32602, "message": message})
}

async fn serve() -> Result<()> {
    let root = tempfile::Builder::new()
        .prefix("xg-oc-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let plugins = root.path().join("plugins");
    tokio::fs::create_dir(&plugins).await?;
    let plugin = plugins.join("bridge.js");
    tokio::fs::write(&plugin, BRIDGE).await?;
    let socket = root.path().join("acp.sock");
    let mut listener = Some(UnixListener::bind(&socket)?);
    let mut settings = config(&plugin);
    // Carry only the selected model into the controlled configuration.
    if let Some(model) = env::var("OPENCODE_CONFIG_CONTENT")
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|value| value["model"].as_str().map(str::to_owned))
    {
        settings["model"] = json!(model);
        settings["agents"]["build"]["model"] = json!(model);
    }
    let mut child = Command::new(executable())
        .arg("acp")
        .env("OPENCODE_CONFIG_DIR", root.path())
        .env("OPENCODE_CONFIG_CONTENT", settings.to_string())
        .env("OPENCODE_CONFIG_PROJECT_DISABLE", "1")
        .env("OPENCODE_FILEWATCHER_DISABLE", "1")
        .env("XG_OPENCODE_ACP_SOCKET", socket)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("start OpenCode ACP")?;
    let mut child_in = child.stdin.take().context("missing OpenCode stdin")?;
    let mut child_out = BufReader::new(child.stdout.take().context("missing OpenCode stdout")?);
    let mut child_bytes = Vec::new();
    // A detached reader lets the endpoint exit if the child closes stdout
    // while the ACP client still has stdin open.
    let (input, mut host_in) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            if input.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let mut host_out = io::stdout();
    let mut to_child = VecDeque::new();
    let mut transport_error = None;
    let (disconnect, closed) = watch::channel(false);
    let mut pending = HashMap::<String, oneshot::Sender<Value>>::new();
    let mut readers = tokio::task::JoinSet::<Result<PluginRequest>>::new();
    let mut prompts = HashMap::<Value, Value>::new();
    let mut tools = HashMap::<String, Tool>::new();
    let mut completed = Vec::<Value>::new();
    let mut ready = HashMap::<Value, String>::new();
    let mut setups = HashMap::new();
    let mut sessions = HashMap::new();
    // A remote workspace only exists on the client. Keep native session data local.
    let remote = env::var_os("XG_OPENCODE_REMOTE_ROOT").is_some();
    let mut capabilities = Value::Null;
    loop {
        let disconnected = listener.is_none();
        if disconnected && readers.is_empty() {
            // No more receipts can arrive. An unfinished tool cannot certify
            // the prompt result, even if the child reported success.
            for session in prompts
                .values()
                .filter(|s| tools.values().any(|t| t.session == **s))
            {
                report_blocked(
                    &mut host_out,
                    &missing_receipt(session),
                    &prompts,
                    &completed,
                )
                .await?;
            }
            break;
        }
        tokio::select! {
            biased;
            stream = async { listener.as_ref().unwrap().accept().await }, if !disconnected => {
                let (stream, _) = stream?;
                readers.spawn(plugin_request(stream, closed.clone()));
                continue;
            }
            Some(request) = readers.join_next(), if !readers.is_empty() => {
                // An aborted tool can close its socket before sending a frame.
                let Ok((request, reply)) = request? else { continue };
                let method = request["method"].as_str().unwrap_or_default();
                if disconnected && !matches!(method, "blocked" | "tool/end") { continue; }
                let params = &request["params"];
                let session = &params["sessionId"];
                let plugin = request["pluginId"].as_str().unwrap_or_default();
                let tool_id = request["toolId"].as_str().unwrap_or_default();
                let registered = tools.get(tool_id).is_some_and(|t| t.session == *session && t.plugin == plugin);
                if method == "ready" {
                    let cwd = &params["cwd"];
                    if let Some(previous) = ready.get(cwd) {
                        if let Some(tool) = tools.values().find(|t| &t.plugin == previous) {
                            report_blocked(&mut host_out, &missing_receipt(&tool.session), &prompts, &completed).await?;
                            child.kill().await?;
                            return Ok(());
                        }
                    }
                    let id = uuid::Uuid::new_v4().to_string();
                    ready.insert(cwd.clone(), id.clone());
                    let _ = reply.send(json!({"result": {"pluginId":id}}));
                } else if method == "blocked" && registered {
                    report_blocked(&mut host_out, params, &prompts, &completed).await?;
                    let _ = reply.send(json!({"result": {}}));
                    if !disconnected {
                        child.kill().await?;
                    }
                    return transport_error.map_or(Ok(()), Err);
                } else if method == "tool/start" {
                    if prompts.values().any(|active| active == session)
                        && sessions.get(session).and_then(|cwd| ready.get(cwd)).is_some_and(|id| id == plugin) {
                        let id = uuid::Uuid::new_v4().to_string();
                        tools.insert(id.clone(), Tool { session: session.clone(), plugin: plugin.into() });
                        let _ = reply.send(json!({"result": {"toolId": id}}));
                    } else {
                        let _ = reply.send(json!({"error":error("No active prompt for this plugin")}));
                    }
                } else if method == "tool/end" && registered {
                    tools.remove(tool_id);
                    let _ = reply.send(json!({"result": {}}));
                } else if registered && host_supports(&capabilities, method) {
                    let id = format!("opencode-acp:{}", uuid::Uuid::new_v4());
                    send(&mut host_out, &json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params})).await?;
                    pending.insert(id, reply);
                } else {
                    let _ = reply.send(json!({"error":error("The ACP client does not support this operation")}));
                }
                continue;
            }
            // Only acknowledged registrations can issue operations. Unrelated
            // partial sockets do not participate in the prompt barrier.
            _ = std::future::ready(()), if !disconnected && !completed.is_empty()
                && pending.is_empty() && !completed.iter().any(|frame| {
                    tools.values().any(|tool| prompts.get(&frame["id"]) == Some(&tool.session))
                }) => {
                for frame in completed.drain(..) {
                    prompts.remove(&frame["id"]);
                    send(&mut host_out, &frame).await?;
                }
                continue;
            }
            line = host_in.recv(), if !disconnected && to_child.is_empty() => {
                let Some(line) = line else { break };
                let mut frame: Value = serde_json::from_str(&line?)?;
                if remote && matches!(frame["method"].as_str(), Some("session/new" | "session/load")) {
                    frame["params"]["cwd"] = json!(env::current_dir()?);
                }
                let method = frame["method"].as_str();
                let params = &frame["params"];
                if method.is_none() {
                    if let Some(reply) = frame["id"].as_str().and_then(|id| pending.remove(id)) {
                        let _ = reply.send(frame);
                        continue;
                    }
                }
                match method {
                    Some("initialize") => capabilities = params["clientCapabilities"].clone(),
                    Some("session/new" | "session/load" | "session/resume" | "session/fork") => {
                        setups.insert(frame["id"].clone(), (params["cwd"].clone(), params["sessionId"].clone(), method == Some("session/fork")));
                    }
                    Some("session/prompt") => {
                        if !sessions.get(&params["sessionId"]).is_some_and(|cwd| ready.contains_key(cwd)) {
                            send(&mut host_out, &json!({"jsonrpc":"2.0", "id":frame["id"], "error":error("The OpenCode workspace bridge is not active")})).await?;
                            continue;
                        }
                        prompts.insert(frame["id"].clone(), params["sessionId"].clone());
                    }
                    _ => {}
                }
                to_child.push_back(encode_child_frame(&frame)?);
                continue;
            }
            // A local rejection must queue behind any partially written frame.
            result = async { child_in.write_all_buf(to_child.front_mut().unwrap()).await }, if !disconnected && !to_child.is_empty() => {
                match result {
                    Ok(()) => {
                        to_child.pop_front();
                        continue;
                    }
                    Err(error) => transport_error = Some(error.into()),
                }
            }
            frame = child_frame(&mut child_out, &mut child_bytes), if !disconnected => {
                match frame {
                    Err(error) => transport_error = Some(error),
                    Ok(frame) => {
                        // Only the plugin socket binds a mutation to a registered tool.
                        if matches!(frame["method"].as_str(), Some("fs/write_text_file" | "terminal/create" | "terminal/kill" | "terminal/release")) {
                            if let Some(id) = frame.get("id") {
                                to_child.push_back(encode_child_frame(&json!({"jsonrpc":"2.0", "id":id,
                                    "error":error("Workspace changes require a registered plugin tool")}))?);
                            }
                            continue;
                        }
                        if frame.get("method").is_none() {
                            if prompts.contains_key(&frame["id"]) {
                                completed.push(frame);
                                continue;
                            }
                            if let Some((cwd, original_session, fork)) = setups.remove(&frame["id"]) {
                                if let Some(result) = frame.get("result") {
                                    let inherited = sessions.get(&original_session).cloned().unwrap_or(Value::Null);
                                    let cwd = if cwd.is_null() && fork { inherited } else { cwd };
                                    let session = result.get("sessionId").cloned().unwrap_or(original_session);
                                    sessions.insert(session, cwd);
                                }
                            }
                        }
                        send(&mut host_out, &frame).await?;
                        continue;
                    }
                }
            }
            status = child.wait(), if !disconnected => {
                transport_error = finish_child_stdout(&child_out, &mut child_bytes, &prompts, &mut completed)
                    .err().or_else(|| match status {
                        Err(error) => Some(error.into()),
                        Ok(status) if !status.success() => Some(anyhow::anyhow!("OpenCode ACP exited with {status}")),
                        Ok(_) => None,
                    });
            }
        }
        // Stop the producer before taking the final snapshot of queued sockets.
        if child.id().is_some() {
            if let Err(error) = child.kill().await {
                transport_error.get_or_insert(error.into());
            }
        }
        accept_remaining(listener.take().unwrap(), &mut readers, &closed)?;
        disconnect.send_replace(true);
    }
    // Unblock plugin sockets before waiting for OpenCode to finish its tools.
    drop(listener);
    drop(readers);
    drop(pending);
    drop(child_in);
    if let Some(error) = transport_error {
        return Err(error);
    }
    let status = child.wait().await?;
    if !status.success() {
        bail!("OpenCode ACP exited with {status}");
    }
    Ok(())
}

fn standalone(args: &[&OsStr]) -> std::process::Command {
    let mut command = std::process::Command::new(executable());
    command.arg("session").args(args).arg("--standalone");
    command
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args
        .iter()
        .map(OsString::as_os_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        [] => serve().await,
        [cmd, session] if *cmd == "export" => Err(standalone(&[cmd, session]).exec().into()),
        [cmd, file, cwd] if *cmd == "import" => {
            let directory = if env::var_os("XG_OPENCODE_REMOTE_ROOT").is_some() {
                env::current_dir()?
            } else {
                Path::new(cwd).to_owned()
            };
            let output = standalone(&[cmd, file, OsStr::new("--directory"), directory.as_os_str()])
                .stderr(Stdio::inherit())
                .output()?;
            if !output.status.success() {
                bail!("OpenCode session import exited with {}", output.status);
            }
            let text = std::str::from_utf8(&output.stdout)?;
            let id = text
                .split_whitespace()
                .last()
                .context("missing session ID")?;
            println!("{id}");
            Ok(())
        }
        _ => bail!("usage: xg-opencode-acp [export SESSION | import FILE WORKTREE]"),
    }
}
