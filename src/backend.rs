//! `SessionBackend` impl that drives an ACP-speaking agent CLI as an ACP
//! *client*.
//!
//! Per `agent/run`:
//! 1. Resolve which harness binary to spawn from the request model/extras.
//! 2. Spawn it in ACP/stdio mode with cwd = request.cwd, env from the request
//!    (and `CLAUDECODE` removed), wire its stdin/stdout into an
//!    `agent-client-protocol` client connection.
//! 3. Drive `initialize` → `session/new` → `session/prompt`.
//! 4. Forward `session/update` notifications into the `SessionRun` event
//!    channel; service `session/request_permission` (the approval gate) and
//!    `fs/*` callbacks mid-turn.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;

use agent_client_protocol::schema::v1::{
    ContentBlock, InitializeRequest, NewSessionRequest, PromptRequest, ReadTextFileResponse,
    RequestPermissionRequest, RequestPermissionResponse, SessionNotification, SessionUpdate,
    TextContent, ToolCallUpdateFields, WriteTextFileRequest, WriteTextFileResponse,
};
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::{Agent, ByteStreams, ConnectionTo};
use animus_session_backend::{
    error::{Error as SessionError, Result as SessionResult},
    SessionBackend, SessionBackendInfo, SessionBackendKind, SessionCapabilities, SessionEvent,
    SessionRequest, SessionRun, SessionStability,
};
use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

use crate::config::{resolve_command, AcpCommand, AcpConfig};
use crate::gating::{resolve_permission, GateContext};

const EVENT_CHANNEL_CAPACITY: usize = 256;
const DEFAULT_APPROVAL_TIMEOUT_SECS: u64 = 300;
/// Hard cap on a whole ACP turn when the request omits `timeout_secs`.
const DEFAULT_TURN_TIMEOUT_SECS: u64 = 1800;

/// Cancellation handle for one in-flight run: aborts the driver task (which
/// owns the child, killed on drop via `kill_on_drop`) and also kills the child
/// directly for promptness.
struct RunHandle {
    abort: tokio::task::AbortHandle,
    cancel_tx: tokio::sync::watch::Sender<bool>,
}

type RunRegistry = Arc<std::sync::Mutex<std::collections::HashMap<String, RunHandle>>>;

/// ACP-client session backend.
pub struct AcpSessionBackend {
    config: AcpConfig,
    /// Active runs keyed by the synthetic session id, so `terminate_session`
    /// can actually cancel the in-flight turn (and kill the child).
    runs: RunRegistry,
}

impl AcpSessionBackend {
    pub fn new(config: AcpConfig) -> Self {
        Self {
            config,
            runs: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    pub fn config(&self) -> &AcpConfig {
        &self.config
    }
}

#[async_trait]
impl SessionBackend for AcpSessionBackend {
    fn info(&self) -> SessionBackendInfo {
        SessionBackendInfo {
            kind: SessionBackendKind::Subprocess,
            provider_tool: self.config.provider_tool.clone(),
            stability: SessionStability::Experimental,
            display_name: "ACP client".to_string(),
        }
    }

    fn capabilities(&self) -> SessionCapabilities {
        SessionCapabilities {
            supports_resume: false,
            supports_terminate: true,
            supports_permissions: true,
            supports_mcp: true,
            supports_tool_events: true,
            supports_thinking_events: true,
            supports_artifact_events: false,
            supports_usage_metadata: false,
        }
    }

    async fn start_session(&self, request: SessionRequest) -> SessionResult<SessionRun> {
        let command = resolve_command(&self.config, &request.model, &request.extras)
            .ok_or_else(|| {
                SessionError::ValidationFailed(format!(
                    "no ACP harness command for model `{}`; set extras.acp_command or ACP_AGENT_BIN",
                    request.model
                ))
            })?;

        let (events_tx, events_rx) = mpsc::channel::<SessionEvent>(EVENT_CHANNEL_CAPACITY);
        let gate_ctx = build_gate_context(&request);
        let backend_label = format!("acp:{}", command.bin);

        // Synthetic session id so `terminate_session` has a key to cancel by.
        let session_id = format!("acp-{}", uuid_like());
        let turn_timeout = request
            .timeout_secs
            .filter(|s| *s > 0)
            .unwrap_or(DEFAULT_TURN_TIMEOUT_SECS);
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

        // Drive the whole ACP turn on a spawned task; the runtime drains
        // `events_rx` while it runs.
        let driver_label = backend_label.clone();
        let runs = self.runs.clone();
        let reg_session_id = session_id.clone();
        let join = tokio::spawn(async move {
            let driver = drive_turn(command, request, gate_ctx, events_tx.clone(), cancel_rx);
            let result =
                match tokio::time::timeout(std::time::Duration::from_secs(turn_timeout), driver)
                    .await
                {
                    Ok(inner) => inner,
                    Err(_) => Err(anyhow::anyhow!(
                        "ACP turn exceeded timeout of {turn_timeout}s"
                    )),
                };
            if let Err(err) = result {
                // Emit the error as RECOVERABLE so the runtime keeps draining
                // and consumes the terminal `Finished` below — a non-recoverable
                // error makes the runtime `break` and drop the `Finished`,
                // reporting exit_code 0 (success) for a failed turn.
                let _ = events_tx
                    .send(SessionEvent::Error {
                        message: format!("{driver_label}: {err}"),
                        recoverable: true,
                    })
                    .await;
                let _ = events_tx
                    .send(SessionEvent::Finished { exit_code: Some(1) })
                    .await;
            }
            // De-register on completion.
            if let Ok(mut map) = runs.lock() {
                map.remove(&reg_session_id);
            }
        });

        if let Ok(mut map) = self.runs.lock() {
            map.insert(
                session_id.clone(),
                RunHandle {
                    abort: join.abort_handle(),
                    cancel_tx,
                },
            );
        }

        Ok(SessionRun {
            session_id: Some(session_id),
            events: events_rx,
            selected_backend: backend_label,
            fallback_reason: None,
            pid: None,
        })
    }

    async fn resume_session(
        &self,
        _request: SessionRequest,
        _session_id: &str,
    ) -> SessionResult<SessionRun> {
        Err(SessionError::ValidationFailed(
            "ACP client provider does not support resume yet (one prompt turn per run)".to_string(),
        ))
    }

    async fn terminate_session(&self, session_id: &str) -> SessionResult<()> {
        // Signal cancellation, then abort the driver task. The driver owns the
        // harness child with `kill_on_drop(true)`, so aborting it terminates
        // the subprocess. The watch flag also lets `drive_turn` send a clean
        // `session/cancel` + Finished before teardown when it observes it.
        let handle = self
            .runs
            .lock()
            .ok()
            .and_then(|mut map| map.remove(session_id));
        if let Some(handle) = handle {
            let _ = handle.cancel_tx.send(true);
            // Give the driver a brief window to send session/cancel + Finished.
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            handle.abort.abort();
        }
        Ok(())
    }
}

/// Cheap unique-ish id without pulling in a uuid dependency.
fn uuid_like() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = {
        use std::sync::atomic::{AtomicU64, Ordering};
        static C: AtomicU64 = AtomicU64::new(0);
        C.fetch_add(1, Ordering::Relaxed)
    };
    format!("{nanos:x}-{counter:x}")
}

/// Build the approval-gate context from the request extras / runtime contract.
fn build_gate_context(request: &SessionRequest) -> GateContext {
    let approvals_enabled = approvals_enabled(&request.extras);

    let agent_id = resolve_agent_id(&request.extras).unwrap_or_else(|| "default".to_string());

    let project_root = request
        .project_root
        .clone()
        .unwrap_or_else(|| request.cwd.clone());

    let animus_bin = std::env::var("ANIMUS_BIN")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "animus".to_string());

    let timeout_secs = request
        .timeout_secs
        .unwrap_or(DEFAULT_APPROVAL_TIMEOUT_SECS);

    GateContext {
        approvals_enabled,
        agent_id,
        project_root,
        animus_bin,
        timeout_secs,
    }
}

/// Whether the run opted into human-in-the-loop approvals.
///
/// Gating is enabled ONLY by the precise `extras.approvals == true` signal.
/// The workflow-runner sets that flag exclusively when the phase's agent
/// profile carries an `approval_policy`, so it is the exact signal for whether
/// this phase wants human-in-the-loop approvals.
///
/// The top-level `approvals` param survives the plugin-host path intact:
/// `animus-plugin-runtime` v0.1.16 `AgentRunParams` has no named `approvals`
/// field, so the `#[serde(flatten)] extras` catch-all captures it and
/// `build_session_request` forwards it into `SessionRequest.extras`. There is
/// no allow-list that strips it. So `extras.approvals` reaches us under both
/// the direct (test) path and the plugin-host path.
///
/// We deliberately do NOT fall back to `runtime_contract.mcp.agent_id`. The
/// runner pins `agent_id` on EVERY phase for MCP scoping, so treating its
/// presence as a gate trigger over-gates phases that have no `approval_policy`
/// — `decide_approval` would then escalate (and hang) on phases that should
/// run unattended. The `agent_id` pin remains the scoping identity (resolved
/// via `resolve_agent_id` for the approve-hook `--agent-id` arg); it is not a
/// gate trigger.
fn approvals_enabled(extras: &Value) -> bool {
    extras
        .get("approvals")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Resolve the agent profile id from `runtime_contract.mcp.agent_id`, falling
/// back to a top-level `extras.agent_id`.
fn resolve_agent_id(extras: &Value) -> Option<String> {
    if let Some(id) = extras
        .pointer("/runtime_contract/mcp/agent_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return Some(id.to_string());
    }
    extras
        .get("agent_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(ToString::to_string)
}

/// Spawn the harness, connect as an ACP client, and run one prompt turn.
async fn drive_turn(
    command: AcpCommand,
    request: SessionRequest,
    gate_ctx: GateContext,
    events_tx: mpsc::Sender<SessionEvent>,
    mut cancel_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let cwd = request.cwd.clone();
    let prompt = request.prompt.clone();
    let mcp_servers = request.mcp_servers.clone();

    // Spawn the harness with full control over cwd / env (AcpAgent cannot set
    // these), then wrap its stdio into a ByteStreams transport.
    let mut child = spawn_harness(&command, &cwd, &request.env_vars)?;
    let pid = child.id();
    let child_stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow::anyhow!("failed to capture harness stdin"))?;
    let child_stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow::anyhow!("failed to capture harness stdout"))?;

    let _ = events_tx
        .send(SessionEvent::Started {
            backend: format!("acp:{}", command.bin),
            session_id: None,
            pid,
        })
        .await;

    // ByteStreams wants futures-io AsyncWrite/AsyncRead; convert from tokio.
    let transport = ByteStreams::new(child_stdin.compat_write(), child_stdout.compat());

    let gate_ctx = Arc::new(gate_ctx);
    let cwd = Arc::new(cwd);

    // Clones captured by the permission / fs handlers.
    let perm_ctx = gate_ctx.clone();
    let write_ctx = gate_ctx.clone();
    let read_ctx = gate_ctx.clone();
    let read_cwd = cwd.clone();
    let write_cwd = cwd.clone();
    let notif_tx = events_tx.clone();
    let tool_titles: ToolTitles = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let notif_titles = tool_titles.clone();

    let drive_result = agent_client_protocol::Client
        .builder()
        .name("animus-provider-acp")
        // session/update → SessionEvent (non-blocking forward).
        .on_receive_notification(
            move |notification: SessionNotification, _cx| {
                let tx = notif_tx.clone();
                let titles = notif_titles.clone();
                async move {
                    forward_update(&tx, notification.update, &titles).await;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        // session/request_permission → the approval gate (the keystone).
        .on_receive_request(
            move |request: RequestPermissionRequest,
                  responder: agent_client_protocol::Responder<RequestPermissionResponse>,
                  _conn| {
                let ctx = perm_ctx.clone();
                async move {
                    let (tool_name, raw_input) = describe_tool_call(&request.tool_call.fields);
                    tracing::info!(
                        tool = %tool_name,
                        approvals = ctx.approvals_enabled,
                        agent_id = %ctx.agent_id,
                        "session/request_permission received; routing through approval gate"
                    );
                    let outcome =
                        resolve_permission(&ctx, &tool_name, &raw_input, &request.options).await;
                    tracing::info!(?outcome, tool = %tool_name, "approval gate resolved");
                    responder.respond(RequestPermissionResponse::new(outcome))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        // fs/read_text_file — clamp to the worktree, then read.
        .on_receive_request(
            move |request: agent_client_protocol::schema::v1::ReadTextFileRequest,
                  responder: agent_client_protocol::Responder<ReadTextFileResponse>,
                  _conn| {
                let cwd = read_cwd.clone();
                let ctx = read_ctx.clone();
                async move {
                    // Gate direct fs reads too — a harness can read via
                    // `fs/read_text_file` without sending
                    // `session/request_permission`. The profile's policy
                    // (typically `default: allow` for reads) governs; fail
                    // closed on deny/error.
                    let input = json!({ "path": request.path.to_string_lossy() });
                    if !crate::gating::gate_fs_action(&ctx, "read_text_file", &input).await {
                        return responder
                            .respond_with_internal_error("read denied by approval policy");
                    }
                    match read_text_file_clamped(&cwd, &request.path, request.line, request.limit) {
                        Ok(content) => responder.respond(ReadTextFileResponse::new(content)),
                        Err(err) => responder.respond_with_internal_error(err),
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        // fs/write_text_file — clamp to the worktree, then write.
        .on_receive_request(
            move |request: WriteTextFileRequest,
                  responder: agent_client_protocol::Responder<WriteTextFileResponse>,
                  _conn| {
                let cwd = write_cwd.clone();
                let ctx = write_ctx.clone();
                async move {
                    // Gate direct fs writes through the approval core too — a
                    // harness can write via `fs/write_text_file` without ever
                    // sending `session/request_permission`, so the write itself
                    // must be approved (fail-closed on deny/error).
                    let input = json!({
                        "path": request.path.to_string_lossy(),
                        "content": request.content,
                    });
                    if !crate::gating::gate_fs_action(&ctx, "write_text_file", &input).await {
                        return responder
                            .respond_with_internal_error("write denied by approval policy");
                    }
                    match write_text_file_clamped(&cwd, &request.path, &request.content) {
                        Ok(()) => responder.respond(WriteTextFileResponse::new()),
                        Err(err) => responder.respond_with_internal_error(err),
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(transport, |conn: ConnectionTo<Agent>| async move {
            run_prompt(conn, prompt, cwd_path(&cwd), mcp_servers).await
        });

    // Race the turn against a cancellation signal from `terminate_session`.
    let drive_result = tokio::select! {
        result = drive_result => result,
        _ = cancel_rx.wait_for(|cancelled| *cancelled) => {
            Err(agent_client_protocol::Error::internal_error())
        }
    };

    // Tear the child down regardless of how the turn ended.
    let _ = child.start_kill();

    let exit_code = match drive_result {
        Ok(stop) => stop,
        Err(err) => {
            // RECOVERABLE so the runtime keeps draining to the `Finished`
            // below (see start_session note); a non-recoverable error would
            // drop the exit code and report success for a failed turn.
            let _ = events_tx
                .send(SessionEvent::Error {
                    message: format!("acp turn failed: {err}"),
                    recoverable: true,
                })
                .await;
            1
        }
    };

    let _ = events_tx
        .send(SessionEvent::Finished {
            exit_code: Some(exit_code),
        })
        .await;
    Ok(())
}

/// Drive initialize → session/new → session/prompt and return an exit code
/// derived from the stop reason (0 for a clean turn, nonzero otherwise).
async fn run_prompt(
    conn: ConnectionTo<Agent>,
    prompt: String,
    cwd: PathBuf,
    mcp_servers: Option<Value>,
) -> Result<i32, agent_client_protocol::Error> {
    // Advertise the fs callbacks we implement so capability-honoring agents
    // actually route `fs/read_text_file` / `fs/write_text_file` to us.
    use agent_client_protocol::schema::v1::{ClientCapabilities, FileSystemCapabilities};
    let mut init = InitializeRequest::new(ProtocolVersion::V1);
    let mut caps = ClientCapabilities::default();
    let mut fs = FileSystemCapabilities::default();
    fs.read_text_file = true;
    fs.write_text_file = true;
    caps.fs = fs;
    init.client_capabilities = caps;
    conn.send_request(init).block_task().await?;

    let mut new_session = NewSessionRequest::new(cwd);
    if let Some(servers) = mcp_servers.as_ref().and_then(parse_mcp_servers) {
        new_session.mcp_servers = servers;
    }
    let session = conn.send_request(new_session).block_task().await?;
    let session_id = session.session_id;

    let prompt_response = conn
        .send_request(PromptRequest::new(
            session_id,
            vec![ContentBlock::Text(TextContent::new(prompt))],
        ))
        .block_task()
        .await?;

    use agent_client_protocol::schema::v1::StopReason;
    let exit_code = match prompt_response.stop_reason {
        StopReason::Refusal | StopReason::Cancelled => 1,
        // EndTurn / MaxTokens / MaxTurnRequests and any future clean stop.
        _ => 0,
    };
    Ok(exit_code)
}

/// Spawn the harness subprocess with cwd, env, and `CLAUDECODE` removed.
fn spawn_harness(
    command: &AcpCommand,
    cwd: &std::path::Path,
    env_vars: &[(String, String)],
) -> anyhow::Result<tokio::process::Child> {
    let mut cmd = tokio::process::Command::new(&command.bin);
    cmd.args(&command.args)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    // Apply request env BEFORE removing CLAUDECODE, so a forwarded
    // `CLAUDECODE` in `env_vars` cannot reintroduce the variable we must strip
    // for the harness (e.g. gemini refuses to launch with it set).
    for (k, v) in env_vars {
        cmd.env(k, v);
    }
    cmd.env_remove("CLAUDECODE");
    cmd.spawn()
        .map_err(|e| anyhow::anyhow!("failed to spawn `{}`: {e}", command.bin))
}

/// Maps a `toolCallId` → its human title from the initial `tool_call`, so a
/// later partial `tool_call_update` (which may carry only status + rawOutput)
/// can still report the original tool name.
type ToolTitles = Arc<std::sync::Mutex<std::collections::HashMap<String, String>>>;

/// Forward an ACP `SessionUpdate` into the normalized `SessionEvent` stream.
async fn forward_update(
    tx: &mpsc::Sender<SessionEvent>,
    update: SessionUpdate,
    titles: &ToolTitles,
) {
    match update {
        SessionUpdate::AgentMessageChunk(chunk) => {
            if let Some(text) = content_chunk_text(&chunk) {
                let _ = tx.send(SessionEvent::TextDelta { text }).await;
            }
        }
        SessionUpdate::AgentThoughtChunk(chunk) => {
            if let Some(text) = content_chunk_text(&chunk) {
                let _ = tx.send(SessionEvent::Thinking { text }).await;
            }
        }
        SessionUpdate::ToolCall(call) => {
            // Remember the title so a later partial update can correlate.
            if let Ok(mut map) = titles.lock() {
                map.insert(call.tool_call_id.0.to_string(), call.title.clone());
            }
            let _ = tx
                .send(SessionEvent::ToolCall {
                    tool_name: call.title.clone(),
                    arguments: call.raw_input.clone().unwrap_or(Value::Null),
                    server: None,
                })
                .await;
        }
        SessionUpdate::ToolCallUpdate(update) => {
            use agent_client_protocol::schema::v1::ToolCallStatus;
            // Only surface terminal tool states as ToolResult; pending /
            // in-progress updates are progress, not results.
            match update.fields.status {
                Some(ToolCallStatus::Completed) | Some(ToolCallStatus::Failed) => {
                    let (derived_name, raw_input) = describe_tool_call(&update.fields);
                    // Prefer the remembered title for this tool_call_id whenever
                    // present (a partial terminal update may carry only a `kind`,
                    // which would otherwise lose the original `bash`-style name);
                    // fall back to the derived name.
                    let id = update.tool_call_id.0.to_string();
                    let tool_name = titles
                        .lock()
                        .ok()
                        .and_then(|map| map.get(&id).cloned())
                        .unwrap_or(derived_name);
                    let success = matches!(update.fields.status, Some(ToolCallStatus::Completed));
                    // Output precedence: explicit rawOutput → serialized
                    // `content` (some agents only set content) → raw input.
                    let output = update
                        .fields
                        .raw_output
                        .clone()
                        .or_else(|| {
                            update
                                .fields
                                .content
                                .as_ref()
                                .filter(|c| !c.is_empty())
                                .and_then(|c| serde_json::to_value(c).ok())
                        })
                        .unwrap_or(raw_input);
                    let _ = tx
                        .send(SessionEvent::ToolResult {
                            tool_name,
                            output,
                            success,
                        })
                        .await;
                }
                _ => {
                    // Non-terminal update — record as metadata for visibility.
                    if let Ok(value) = serde_json::to_value(&update) {
                        let _ = tx
                            .send(SessionEvent::Metadata {
                                metadata: json!({ "tool_call_update": value }),
                            })
                            .await;
                    }
                }
            }
        }
        other => {
            // Plans, mode updates, usage, etc. — surface as metadata frames.
            if let Ok(value) = serde_json::to_value(&other) {
                let _ = tx
                    .send(SessionEvent::Metadata {
                        metadata: json!({ "session_update": value }),
                    })
                    .await;
            }
        }
    }
}

/// Extract text from a content chunk (the chunk wraps a `ContentBlock`).
fn content_chunk_text(chunk: &agent_client_protocol::schema::v1::ContentChunk) -> Option<String> {
    match &chunk.content {
        ContentBlock::Text(t) => Some(t.text.clone()),
        _ => None,
    }
}

/// Derive a human/stable tool name + raw input for the approval gate from the
/// `ToolCallUpdateFields`. ACP carries a human title + a kind, not a stable
/// machine tool id, so we prefer the title, fall back to the kind.
fn describe_tool_call(fields: &ToolCallUpdateFields) -> (String, Value) {
    let raw_input = fields.raw_input.clone().unwrap_or(Value::Null);
    let name = fields
        .title
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| fields.kind.map(|k| format!("{k:?}").to_lowercase()))
        .unwrap_or_else(|| "tool".to_string());
    (name, raw_input)
}

fn cwd_path(cwd: &Arc<PathBuf>) -> PathBuf {
    cwd.as_ref().clone()
}

/// Parse the request `mcp_servers` (`.mcp.json`-style object) into ACP
/// `McpServer` entries. Best-effort; unparseable entries are dropped.
fn parse_mcp_servers(raw: &Value) -> Option<Vec<agent_client_protocol::schema::v1::McpServer>> {
    let obj = raw.as_object()?;
    let mut servers = Vec::new();
    for (name, cfg) in obj {
        if let Some(server) = parse_one_mcp_server(name, cfg) {
            servers.push(server);
        }
    }
    if servers.is_empty() {
        None
    } else {
        Some(servers)
    }
}

fn parse_one_mcp_server(
    name: &str,
    cfg: &Value,
) -> Option<agent_client_protocol::schema::v1::McpServer> {
    use agent_client_protocol::schema::v1::{
        EnvVariable, McpServer, McpServerHttp, McpServerSse, McpServerStdio,
    };

    // Remote transports: `.mcp.json` uses `{"type":"http"|"sse","url","headers"}`.
    match cfg.get("type").and_then(Value::as_str) {
        Some("http") => {
            let url = cfg.get("url").and_then(Value::as_str)?;
            let headers = parse_http_headers(cfg);
            return Some(McpServer::Http(
                McpServerHttp::new(name, url).headers(headers),
            ));
        }
        Some("sse") => {
            let url = cfg.get("url").and_then(Value::as_str)?;
            let headers = parse_http_headers(cfg);
            return Some(McpServer::Sse(
                McpServerSse::new(name, url).headers(headers),
            ));
        }
        _ => {}
    }

    let command = cfg.get("command").and_then(Value::as_str)?;
    let args = cfg
        .get("args")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let env = cfg
        .get("env")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|val| EnvVariable::new(k, val)))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    Some(McpServer::Stdio(
        McpServerStdio::new(name, command).args(args).env(env),
    ))
}

/// Parse a remote MCP server's `headers` map into ACP `HttpHeader`s.
fn parse_http_headers(cfg: &Value) -> Vec<agent_client_protocol::schema::v1::HttpHeader> {
    use agent_client_protocol::schema::v1::HttpHeader;
    cfg.get("headers")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|val| HttpHeader::new(k, val)))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

/// Validate an agent-supplied absolute path lies within the phase cwd, then
/// read it. Honors the ACP `line` (1-based start) and `limit` (max lines)
/// window. Fails closed (error) on any path that escapes the worktree.
fn read_text_file_clamped(
    cwd: &std::path::Path,
    path: &std::path::Path,
    line: Option<u32>,
    limit: Option<u32>,
) -> Result<String, String> {
    let resolved = clamp_path(cwd, path)?;
    let full = std::fs::read_to_string(&resolved)
        .map_err(|e| format!("failed to read {}: {e}", resolved.display()))?;
    if line.is_none() && limit.is_none() {
        return Ok(full);
    }
    // 1-based start line; default to the first line.
    let start = line.unwrap_or(1).max(1) as usize - 1;
    let lines: Vec<&str> = full.lines().collect();
    let selected: Vec<&str> = lines
        .into_iter()
        .skip(start)
        .take(limit.map(|l| l as usize).unwrap_or(usize::MAX))
        .collect();
    Ok(selected.join("\n"))
}

fn write_text_file_clamped(
    cwd: &std::path::Path,
    path: &std::path::Path,
    content: &str,
) -> Result<(), String> {
    let resolved = clamp_path(cwd, path)?;
    if let Some(parent) = resolved.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    }
    std::fs::write(&resolved, content)
        .map_err(|e| format!("failed to write {}: {e}", resolved.display()))
}

/// Resolve `path` against `cwd` and reject anything that escapes the worktree.
///
/// Defends against two escape vectors:
///   1. lexical `..` traversal — handled by `lexically_normalize`, and
///   2. symlink traversal (e.g. `repo/out -> /tmp`, then `out/secret`) —
///      handled by canonicalizing the worktree root AND the nearest existing
///      ancestor of the target, so a symlinked ancestor that points outside the
///      tree is rejected before any I/O follows it.
///
/// The target file itself need not exist (writes create it); only its existing
/// ancestors are canonicalized.
fn clamp_path(cwd: &std::path::Path, path: &std::path::Path) -> Result<PathBuf, String> {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    };
    let normalized = lexically_normalize(&joined);

    // Canonical worktree root (resolves any symlinks in the root itself).
    let cwd_real = cwd
        .canonicalize()
        .map_err(|e| format!("cannot resolve worktree root {}: {e}", cwd.display()))?;

    // Canonicalize the nearest existing ancestor of the target, then re-append
    // the not-yet-existing tail. This follows real symlinks where they exist.
    let (existing, tail) = split_existing_ancestor(&normalized);
    let existing_real = existing
        .canonicalize()
        .map_err(|e| format!("cannot resolve {}: {e}", existing.display()))?;
    let real = if tail.as_os_str().is_empty() {
        existing_real
    } else {
        existing_real.join(tail)
    };

    if !real.starts_with(&cwd_real) {
        return Err(format!(
            "path {} escapes the worktree root {}",
            real.display(),
            cwd_real.display()
        ));
    }
    Ok(real)
}

/// Split a lexically-normalized path into (nearest existing ancestor, remaining
/// tail). The ancestor always exists (falls back to the filesystem root).
fn split_existing_ancestor(path: &std::path::Path) -> (PathBuf, PathBuf) {
    let mut ancestor = path.to_path_buf();
    let mut tail_components: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if ancestor.exists() {
            let mut tail = PathBuf::new();
            for c in tail_components.iter().rev() {
                tail.push(c);
            }
            return (ancestor, tail);
        }
        match ancestor.file_name() {
            Some(name) => {
                tail_components.push(name.to_os_string());
                ancestor.pop();
            }
            None => {
                // Reached the root with nothing existing — return root + full path.
                let mut tail = PathBuf::new();
                for c in tail_components.iter().rev() {
                    tail.push(c);
                }
                return (ancestor, tail);
            }
        }
    }
}

/// Lexically normalize a path (resolve `.` and `..` without touching the
/// filesystem). Used for the worktree boundary check.
fn lexically_normalize(path: &std::path::Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn read_window_honors_line_and_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.txt");
        std::fs::write(&path, "l1\nl2\nl3\nl4\nl5\n").unwrap();
        // whole file
        assert_eq!(
            read_text_file_clamped(dir.path(), &path, None, None).unwrap(),
            "l1\nl2\nl3\nl4\nl5\n"
        );
        // from line 2, limit 2 → l2, l3
        assert_eq!(
            read_text_file_clamped(dir.path(), &path, Some(2), Some(2)).unwrap(),
            "l2\nl3"
        );
        // limit only
        assert_eq!(
            read_text_file_clamped(dir.path(), &path, None, Some(1)).unwrap(),
            "l1"
        );
    }

    #[test]
    fn parse_remote_http_and_sse_mcp_servers() {
        use agent_client_protocol::schema::v1::McpServer;
        let http = parse_one_mcp_server(
            "linear",
            &json!({"type": "http", "url": "https://mcp.example/x", "headers": {"Authorization": "Bearer t"}}),
        )
        .unwrap();
        assert!(matches!(http, McpServer::Http(_)));
        let sse = parse_one_mcp_server(
            "live",
            &json!({"type": "sse", "url": "https://mcp.example/sse"}),
        )
        .unwrap();
        assert!(matches!(sse, McpServer::Sse(_)));
        let stdio =
            parse_one_mcp_server("local", &json!({"command": "srv", "args": ["--x"]})).unwrap();
        assert!(matches!(stdio, McpServer::Stdio(_)));
    }

    #[test]
    fn resolve_agent_id_prefers_runtime_contract() {
        let extras = json!({
            "runtime_contract": { "mcp": { "agent_id": "swe" } },
            "agent_id": "other"
        });
        assert_eq!(resolve_agent_id(&extras), Some("swe".to_string()));
    }

    #[test]
    fn resolve_agent_id_falls_back_to_extras() {
        let extras = json!({ "agent_id": "po" });
        assert_eq!(resolve_agent_id(&extras), Some("po".to_string()));
    }

    #[test]
    fn resolve_agent_id_none_when_absent() {
        assert_eq!(resolve_agent_id(&json!({})), None);
    }

    #[test]
    fn gate_context_reads_approvals_and_root() {
        let mut req = sample_request();
        req.extras = json!({
            "approvals": true,
            "runtime_contract": { "mcp": { "agent_id": "swe" } }
        });
        req.project_root = Some(PathBuf::from("/proj"));
        let ctx = build_gate_context(&req);
        assert!(ctx.approvals_enabled);
        assert_eq!(ctx.agent_id, "swe");
        assert_eq!(ctx.project_root, PathBuf::from("/proj"));
    }

    #[test]
    fn approvals_enabled_via_top_level_flag() {
        assert!(approvals_enabled(&json!({ "approvals": true })));
    }

    #[test]
    fn approvals_disabled_when_only_agent_id_pinned() {
        // The runner pins `agent_id` on every phase for MCP scoping. Its
        // presence must NOT turn the gate ON, or no-policy phases over-gate
        // and decide_approval hangs. Without `approvals: true` the gate is OFF.
        assert!(!approvals_enabled(&json!({
            "runtime_contract": { "mcp": { "agent_id": "swe" } }
        })));
    }

    #[test]
    fn approvals_enabled_when_pinned_agent_id_and_flag_both_present() {
        // The plugin-host path forwards the top-level `approvals` param into
        // extras via `animus-plugin-runtime`'s `#[serde(flatten)] extras`
        // catch-all (no allow-list strips it), so an approval-enabled phase
        // arrives with BOTH the pinned scoping agent_id AND `approvals: true`.
        // That combination must gate ON — driven by the precise flag, not the
        // agent_id pin.
        assert!(approvals_enabled(&json!({
            "approvals": true,
            "runtime_contract": { "mcp": { "agent_id": "swe" } }
        })));
    }

    #[test]
    fn approvals_disabled_when_no_signal() {
        assert!(!approvals_enabled(&json!({})));
        assert!(!approvals_enabled(&json!({ "approvals": false })));
        assert!(!approvals_enabled(
            &json!({ "runtime_contract": { "mcp": {} } })
        ));
    }

    #[test]
    fn gate_context_defaults_when_no_approvals() {
        let req = sample_request();
        let ctx = build_gate_context(&req);
        assert!(!ctx.approvals_enabled);
        assert_eq!(ctx.agent_id, "default");
        // project_root falls back to cwd
        assert_eq!(ctx.project_root, req.cwd);
    }

    #[test]
    fn clamp_rejects_parent_escape() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        assert!(clamp_path(cwd, std::path::Path::new("../etc/passwd")).is_err());
        assert!(clamp_path(cwd, std::path::Path::new("/etc/passwd")).is_err());
    }

    #[test]
    fn clamp_allows_in_tree_paths() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        std::fs::create_dir_all(cwd.join("sub")).unwrap();
        let ok = clamp_path(cwd, std::path::Path::new("src/main.rs")).unwrap();
        // canonicalize the expected root to match clamp's canonicalization.
        let root = cwd.canonicalize().unwrap();
        assert_eq!(ok, root.join("src/main.rs"));
        let abs = clamp_path(cwd, &cwd.join("sub/file.txt")).unwrap();
        assert_eq!(abs, root.join("sub/file.txt"));
    }

    #[test]
    fn clamp_rejects_symlink_escape() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret"), "top secret").unwrap();
        // repo/out -> <outside>
        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.path(), cwd.join("out")).unwrap();
        #[cfg(unix)]
        {
            // `out/secret` is lexically inside cwd but the symlink points out.
            let result = clamp_path(cwd, std::path::Path::new("out/secret"));
            assert!(
                result.is_err(),
                "symlinked path escaping the worktree must be rejected, got {result:?}"
            );
        }
    }

    fn sample_request() -> SessionRequest {
        SessionRequest {
            tool: "acp".to_string(),
            model: "gemini-2.5-flash".to_string(),
            prompt: "hi".to_string(),
            cwd: PathBuf::from("/work/proj"),
            project_root: None,
            mcp_endpoint: None,
            mcp_servers: None,
            permission_mode: None,
            timeout_secs: None,
            env_vars: Vec::new(),
            extras: json!({}),
        }
    }
}
