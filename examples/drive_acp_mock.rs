//! Drive the `AcpSessionBackend` against an arbitrary ACP agent command,
//! configured entirely through an `extras` JSON blob (so the mock agent +
//! approvals + agent_id are all supplied on the CLI). Used to prove the
//! `session/request_permission` → approve-hook gate end-to-end over real stdio.
//!
//! Usage:
//!   ANIMUS_BIN=/path/to/animus \
//!   cargo run --example drive_acp_mock -- <cwd> '<extras-json>'
//!
//! where extras-json carries e.g.
//!   {"acp_command":{"bin":"python3","args":["tests/mock_agent.py"]},
//!    "approvals":true,"agent_id":"swe"}

use std::path::PathBuf;

use animus_provider_acp::backend::AcpSessionBackend;
use animus_provider_acp::config::AcpConfig;
use animus_session_backend::{SessionBackend, SessionEvent, SessionRequest};
use serde_json::Value;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let mut args = std::env::args().skip(1);
    let cwd = args.next().expect("arg1: cwd");
    let extras: Value = serde_json::from_str(&args.next().expect("arg2: extras json"))?;

    let backend = AcpSessionBackend::new(AcpConfig::for_testing("mock-model"));

    let request = SessionRequest {
        tool: "acp".to_string(),
        model: "mock-model".to_string(),
        prompt: "run the bash tool".to_string(),
        cwd: PathBuf::from(&cwd),
        project_root: Some(PathBuf::from(&cwd)),
        mcp_endpoint: None,
        mcp_servers: None,
        permission_mode: None,
        timeout_secs: Some(30),
        env_vars: Vec::new(),
        extras,
    };

    let mut run = backend.start_session(request).await?;
    let mut text = String::new();
    while let Some(event) = run.events.recv().await {
        match &event {
            SessionEvent::TextDelta { text: t } | SessionEvent::FinalText { text: t } => {
                text.push_str(t)
            }
            SessionEvent::Error { message, .. } => eprintln!("[event] Error: {message}"),
            SessionEvent::Finished { exit_code } => {
                eprintln!("[event] Finished exit_code={exit_code:?}");
                break;
            }
            _ => {}
        }
    }
    println!("AGENT_TEXT::{text}");
    Ok(())
}
