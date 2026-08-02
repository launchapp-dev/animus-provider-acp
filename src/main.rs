//! `animus-provider-acp` — Animus as an ACP *client*.
//!
//! Spawns an ACP-speaking agent CLI (gemini / opencode / ...) over stdio,
//! drives `initialize` → `session/new` → `session/prompt`, and gates every
//! `session/request_permission` through `animus agent approve-hook`.

use std::sync::Arc;

use animus_plugin_runtime::{run_provider, ProviderInfo, SessionBackendProvider};
use animus_provider_acp::backend::AcpSessionBackend;
use animus_provider_acp::config::AcpConfig;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    emit_manifest_if_requested();

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let config = AcpConfig::from_env()?;

    // The runtime fills `SessionRequest.model` from `ProviderInfo.default_model`
    // when a caller omits one — BEFORE the backend sees it. Honor
    // `ACP_DEFAULT_MODEL` here so the documented env var actually changes the
    // default under normal plugin operation. `ProviderInfo.default_model` is
    // `&'static str`, so leak the (process-lifetime) config string.
    let default_model: &'static str = Box::leak(config.default_model.clone().into_boxed_str());

    let backend = Arc::new(AcpSessionBackend::new(config));

    let info = ProviderInfo {
        plugin_name: env!("CARGO_PKG_NAME"),
        plugin_version: env!("CARGO_PKG_VERSION"),
        description: env!("CARGO_PKG_DESCRIPTION"),
        default_tool: "acp",
        default_model,
    };

    run_provider(info, SessionBackendProvider::new(backend)).await
}

fn emit_manifest_if_requested() {
    if !std::env::args()
        .skip(1)
        .any(|arg| arg == "--manifest" || arg == "-m")
    {
        return;
    }

    let manifest = serde_json::json!({
        "name": env!("CARGO_PKG_NAME"),
        "version": env!("CARGO_PKG_VERSION"),
        "plugin_kind": "provider",
        "description": env!("CARGO_PKG_DESCRIPTION"),
        "protocol_version": animus_plugin_protocol::PROTOCOL_VERSION,
        "capabilities": [
            "agent/run",
            "agent/resume",
            "agent/cancel",
            "health/check"
        ],
        "env_required": [
            {
                "name": "ACP_AGENT_BIN",
                "description": "Global override for the ACP harness binary (e.g. `gemini`, `opencode`). Wins over the model->command table.",
                "required": false
            },
            {
                "name": "ACP_AGENT_ARGS",
                "description": "Space-separated args to put the harness in ACP mode (e.g. `--acp`). Used with ACP_AGENT_BIN.",
                "required": false
            },
            {
                "name": "ACP_DEFAULT_MODEL",
                "description": "Fallback model id when an agent/run request omits a model.",
                "required": false
            },
            {
                "name": "ANIMUS_BIN",
                "description": "Path to the `animus` binary used for the approve-hook approval gate (default: resolved on PATH).",
                "required": false
            },
            {
                "name": "GEMINI_API_KEY",
                "description": "API key for the gemini harness when using API-key auth.",
                "sensitive": true,
                "required": false
            },
            {
                "name": "GOOGLE_API_KEY",
                "description": "Google API key alternative for the gemini harness.",
                "sensitive": true,
                "required": false
            },
            {
                "name": "GEMINI_API_BASE_URL",
                "description": "Override the Gemini API base URL.",
                "required": false
            },
            {
                "name": "OPENAI_API_KEY",
                "description": "API key for OpenAI-compatible harnesses (e.g. opencode/oai).",
                "sensitive": true,
                "required": false
            },
            {
                "name": "OPENROUTER_API_KEY",
                "description": "OpenRouter API key used by some opencode providers.",
                "sensitive": true,
                "required": false
            },
            {
                "name": "ANTHROPIC_API_KEY",
                "description": "Anthropic API key for harnesses that route to Claude models.",
                "sensitive": true,
                "required": false
            }
        ]
    });
    println!(
        "{}",
        serde_json::to_string(&manifest).expect("serialize manifest")
    );
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    #[test]
    fn plugin_descriptor_version_matches_package() {
        let descriptor_version = include_str!("../plugin.toml")
            .lines()
            .find_map(|line| {
                line.strip_prefix("version = \"")
                    .and_then(|value| value.strip_suffix('"'))
            })
            .expect("plugin.toml version");

        assert_eq!(descriptor_version, env!("CARGO_PKG_VERSION"));
    }
}
