//! Live harness: drive a real `gemini --acp` session through the
//! `AcpSessionBackend` and print every normalized `SessionEvent`.
//!
//! Usage:
//!   ANIMUS_BIN=/path/to/animus \
//!   cargo run --example drive_gemini -- <cwd> <agent_id> <approvals:true|false> "<prompt>"
//!
//! Run under `env -u CLAUDECODE` so the gemini CLI can launch.

use std::path::PathBuf;

use animus_provider_acp::backend::AcpSessionBackend;
use animus_provider_acp::config::AcpConfig;
use animus_session_backend::{SessionBackend, SessionEvent, SessionRequest};
use serde_json::json;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let mut args = std::env::args().skip(1);
    let cwd = args.next().expect("arg1: cwd");
    let agent_id = args.next().expect("arg2: agent_id");
    let approvals: bool = args.next().expect("arg3: approvals").parse().unwrap();
    let prompt = args.next().unwrap_or_else(|| {
        "Use a tool to read the file notes.txt and tell me its contents.".to_string()
    });
    let model = std::env::var("ACP_MODEL").unwrap_or_else(|_| "gemini-2.5-flash".to_string());

    let backend = AcpSessionBackend::new(AcpConfig::from_env()?);

    let request = SessionRequest {
        tool: "acp".to_string(),
        model,
        prompt,
        cwd: PathBuf::from(&cwd),
        project_root: Some(PathBuf::from(&cwd)),
        mcp_endpoint: None,
        mcp_servers: None,
        permission_mode: None,
        timeout_secs: Some(120),
        env_vars: Vec::new(),
        extras: json!({
            "approvals": approvals,
            "agent_id": agent_id,
        }),
    };

    eprintln!("[harness] starting gemini ACP session (approvals={approvals}, agent_id given)");
    let mut run = backend.start_session(request).await?;
    eprintln!("[harness] selected_backend={}", run.selected_backend);

    let mut saw_tool = false;
    let mut saw_text = String::new();
    while let Some(event) = run.events.recv().await {
        match &event {
            SessionEvent::Started { pid, .. } => eprintln!("[event] Started pid={pid:?}"),
            SessionEvent::TextDelta { text } => saw_text.push_str(text),
            SessionEvent::FinalText { text } => saw_text.push_str(text),
            SessionEvent::ToolCall {
                tool_name,
                arguments,
                ..
            } => {
                saw_tool = true;
                eprintln!("[event] ToolCall name={tool_name:?} args={arguments}");
            }
            SessionEvent::ToolResult {
                tool_name, success, ..
            } => {
                eprintln!("[event] ToolResult name={tool_name:?} success={success}");
            }
            SessionEvent::Thinking { .. } => eprintln!("[event] Thinking ..."),
            SessionEvent::Metadata { .. } => {}
            SessionEvent::Error {
                message,
                recoverable,
            } => {
                eprintln!("[event] Error recoverable={recoverable}: {message}");
            }
            SessionEvent::Finished { exit_code } => {
                eprintln!("[event] Finished exit_code={exit_code:?}");
                break;
            }
            other => eprintln!("[event] {other:?}"),
        }
    }

    eprintln!("\n[harness] === SUMMARY ===");
    eprintln!("[harness] saw_tool_call={saw_tool}");
    eprintln!("[harness] final_text:\n{saw_text}");
    Ok(())
}
