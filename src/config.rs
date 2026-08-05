//! Runtime configuration for the generic ACP-client provider.
//!
//! The provider drives any ACP-speaking agent CLI over stdio. The mapping from
//! a requested `model` to the concrete `(binary, args)` to spawn lives in a
//! small built-in table, overridable per-request via
//! `extras.acp_command` and process-wide via env.

use anyhow::Result;

/// The binary + args to spawn for one ACP agent harness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpCommand {
    /// Executable to spawn (resolved on PATH by the OS).
    pub bin: String,
    /// Arguments that put the harness into ACP/stdio mode.
    pub args: Vec<String>,
}

impl AcpCommand {
    pub fn new(bin: impl Into<String>, args: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            bin: bin.into(),
            args: args.into_iter().map(Into::into).collect(),
        }
    }
}

/// Process-wide config sourced from the environment.
/// The default `provider_tool` this plugin reports when none is configured.
pub const DEFAULT_PROVIDER_TOOL: &str = "acp";

#[derive(Debug, Clone)]
pub struct AcpConfig {
    /// The `provider_tool` this plugin advertises to the kernel. Defaults to
    /// `"acp"` (the generic ACP client). A per-harness wrapper binary (e.g.
    /// `animus-provider-gemini`) sets this to its harness id (`"gemini"`) so the
    /// kernel routes that harness's models to it while the ACP transport stays
    /// an internal detail. Sourced from `ACP_PROVIDER_TOOL` in `from_env`.
    pub provider_tool: String,
    /// Fallback model id used when an `agent/run` request omits one.
    pub default_model: String,
    /// Optional global harness binary override (`ACP_AGENT_BIN`). When set it
    /// wins over the model→command table for every request that does not carry
    /// a per-request `extras.acp_command` override.
    pub agent_bin_override: Option<String>,
    /// Optional global harness args override (`ACP_AGENT_ARGS`, space-split).
    pub agent_args_override: Option<Vec<String>>,
}

impl AcpConfig {
    /// Load config from the process environment.
    ///
    /// - `ACP_PROVIDER_TOOL` — advertised provider_tool (default `"acp"`).
    /// - `ACP_DEFAULT_MODEL` — fallback model (default `"gemini-2.5-flash"`).
    /// - `ACP_AGENT_BIN` — global harness binary override.
    /// - `ACP_AGENT_ARGS` — global harness args override (space-separated).
    pub fn from_env() -> Result<Self> {
        let provider_tool = std::env::var("ACP_PROVIDER_TOOL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_PROVIDER_TOOL.to_string());
        let default_model = std::env::var("ACP_DEFAULT_MODEL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "gemini-2.5-flash".to_string());
        let agent_bin_override = std::env::var("ACP_AGENT_BIN")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let agent_args_override = std::env::var("ACP_AGENT_ARGS").ok().map(|raw| {
            raw.split_whitespace()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        });
        Ok(Self {
            provider_tool,
            default_model,
            agent_bin_override,
            agent_args_override,
        })
    }

    /// Construct config for a per-harness wrapper: a fixed `provider_tool`
    /// driving a fixed harness command over ACP. This is how
    /// `animus-provider-gemini` (and other per-harness binaries) reuse the ACP
    /// client without exposing a generic `acp` tool.
    pub fn for_harness(
        provider_tool: impl Into<String>,
        bin: impl Into<String>,
        args: impl IntoIterator<Item = impl Into<String>>,
        default_model: impl Into<String>,
    ) -> Self {
        Self {
            provider_tool: provider_tool.into(),
            default_model: default_model.into(),
            agent_bin_override: Some(bin.into()),
            agent_args_override: Some(args.into_iter().map(Into::into).collect()),
        }
    }

    /// Test helper — construct config with explicit values.
    pub fn for_testing(default_model: impl Into<String>) -> Self {
        Self {
            provider_tool: DEFAULT_PROVIDER_TOOL.to_string(),
            default_model: default_model.into(),
            agent_bin_override: None,
            agent_args_override: None,
        }
    }
}

impl Default for AcpConfig {
    fn default() -> Self {
        Self {
            provider_tool: DEFAULT_PROVIDER_TOOL.to_string(),
            default_model: "gemini-2.5-flash".to_string(),
            agent_bin_override: None,
            agent_args_override: None,
        }
    }
}

/// Built-in mapping from a model id prefix to the ACP harness command.
///
/// Order matters: the first matching prefix wins. Gemini's `--acp`,
/// Kimi Code's `acp`, and OpenCode's `acp` subcommands are the v1 validated
/// harnesses.
fn builtin_command_table() -> Vec<(&'static str, AcpCommand)> {
    vec![
        ("gemini", AcpCommand::new("gemini", ["--acp"])),
        // Kimi Code CLI (@moonshot-ai/kimi-code) serves ACP via `kimi acp`.
        ("kimi", AcpCommand::new("kimi", ["acp"])),
        ("opencode", AcpCommand::new("opencode", ["acp"])),
        // Common OpenAI-style model ids routed through opencode by default.
        ("gpt", AcpCommand::new("opencode", ["acp"])),
        ("o1", AcpCommand::new("opencode", ["acp"])),
        ("o3", AcpCommand::new("opencode", ["acp"])),
    ]
}

/// Resolve the harness command for a request.
///
/// Resolution order (most specific first):
/// 1. A per-request `extras.acp_command` override — either a string
///    (`"gemini --acp"`) or an object (`{"bin": "...", "args": [...]}`).
/// 2. The process-wide `ACP_AGENT_BIN` (+ optional `ACP_AGENT_ARGS`) override.
/// 3. The built-in model→command table, matched by case-insensitive prefix.
///
/// Returns `None` when no rule matches, so the caller can fail the run with an
/// actionable error rather than spawning an unknown binary.
pub fn resolve_command(
    config: &AcpConfig,
    model: &str,
    extras: &serde_json::Value,
) -> Option<AcpCommand> {
    if let Some(cmd) = command_from_extras(extras) {
        return Some(cmd);
    }
    if let Some(bin) = &config.agent_bin_override {
        let args = config
            .agent_args_override
            .clone()
            .unwrap_or_else(|| infer_args_for_bin(bin));
        return Some(AcpCommand {
            bin: bin.clone(),
            args,
        });
    }
    let lowered = model.to_ascii_lowercase();
    builtin_command_table()
        .into_iter()
        .find(|(prefix, _)| lowered.starts_with(prefix))
        .map(|(_, cmd)| cmd)
}

/// Parse `extras.acp_command` (or `runtime_contract.acp_command`, since the
/// v0.1.16 runtime only forwards `runtime_contract` to the backend) into an
/// [`AcpCommand`].
fn command_from_extras(extras: &serde_json::Value) -> Option<AcpCommand> {
    let raw = extras
        .get("acp_command")
        .or_else(|| extras.pointer("/runtime_contract/acp_command"))?;
    match raw {
        serde_json::Value::String(s) => parse_command_string(s),
        serde_json::Value::Object(map) => {
            let bin = map.get("bin").and_then(|v| v.as_str())?.trim();
            if bin.is_empty() {
                return None;
            }
            let args = map
                .get("args")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            Some(AcpCommand {
                bin: bin.to_string(),
                args,
            })
        }
        _ => None,
    }
}

/// Split a `"bin arg1 arg2"` string into an [`AcpCommand`] (whitespace-split,
/// no shell quoting — overrides should be simple invocations).
fn parse_command_string(s: &str) -> Option<AcpCommand> {
    let mut parts = s.split_whitespace();
    let bin = parts.next()?.to_string();
    let args = parts.map(ToString::to_string).collect();
    Some(AcpCommand { bin, args })
}

/// Best-effort ACP-mode args for a globally-overridden binary whose args were
/// not specified.
fn infer_args_for_bin(bin: &str) -> Vec<String> {
    let stem = std::path::Path::new(bin)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(bin)
        .to_ascii_lowercase();
    match stem.as_str() {
        "gemini" => vec!["--acp".to_string()],
        "kimi" => vec!["acp".to_string()],
        "opencode" => vec!["acp".to_string()],
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn gemini_model_maps_to_gemini_acp() {
        let cfg = AcpConfig::for_testing("gemini-2.5-flash");
        let cmd = resolve_command(&cfg, "gemini-2.5-flash", &json!({})).unwrap();
        assert_eq!(cmd.bin, "gemini");
        assert_eq!(cmd.args, vec!["--acp".to_string()]);
    }

    #[test]
    fn kimi_model_maps_to_kimi_acp() {
        let cfg = AcpConfig::for_testing("kimi-k2");
        for model in ["kimi-k2", "kimi-k2-instruct", "KIMI-K2"] {
            let cmd = resolve_command(&cfg, model, &json!({})).unwrap();
            assert_eq!(cmd.bin, "kimi", "model {model}");
            assert_eq!(cmd.args, vec!["acp".to_string()], "model {model}");
        }
    }

    #[test]
    fn opencode_and_gpt_map_to_opencode_acp() {
        let cfg = AcpConfig::for_testing("x");
        for model in ["opencode/anthropic", "gpt-4o", "o3-mini"] {
            let cmd = resolve_command(&cfg, model, &json!({})).unwrap();
            assert_eq!(cmd.bin, "opencode", "model {model}");
            assert_eq!(cmd.args, vec!["acp".to_string()], "model {model}");
        }
    }

    #[test]
    fn extras_string_override_wins() {
        let cfg = AcpConfig::for_testing("gemini-2.5-flash");
        let extras = json!({ "acp_command": "my-agent --serve acp" });
        let cmd = resolve_command(&cfg, "gemini-2.5-flash", &extras).unwrap();
        assert_eq!(cmd.bin, "my-agent");
        assert_eq!(cmd.args, vec!["--serve".to_string(), "acp".to_string()]);
    }

    #[test]
    fn extras_object_override_wins() {
        let cfg = AcpConfig::for_testing("gemini-2.5-flash");
        let extras = json!({ "acp_command": { "bin": "goose", "args": ["acp"] } });
        let cmd = resolve_command(&cfg, "gemini-2.5-flash", &extras).unwrap();
        assert_eq!(cmd.bin, "goose");
        assert_eq!(cmd.args, vec!["acp".to_string()]);
    }

    #[test]
    fn for_harness_pins_provider_tool_and_command() {
        let cfg = AcpConfig::for_harness("gemini", "gemini", ["--acp"], "gemini-2.5-flash");
        assert_eq!(cfg.provider_tool, "gemini");
        // The pinned harness command wins regardless of the requested model.
        let cmd = resolve_command(&cfg, "some-unknown-model", &json!({})).unwrap();
        assert_eq!(cmd.bin, "gemini");
        assert_eq!(cmd.args, vec!["--acp".to_string()]);
    }

    #[test]
    fn env_override_wins_over_table() {
        let cfg = AcpConfig {
            provider_tool: DEFAULT_PROVIDER_TOOL.to_string(),
            default_model: "gemini-2.5-flash".to_string(),
            agent_bin_override: Some("gemini".to_string()),
            agent_args_override: Some(vec!["--acp".to_string(), "--debug".to_string()]),
        };
        let cmd = resolve_command(&cfg, "unknown-model", &json!({})).unwrap();
        assert_eq!(cmd.bin, "gemini");
        assert_eq!(cmd.args, vec!["--acp".to_string(), "--debug".to_string()]);
    }

    #[test]
    fn unknown_model_without_override_is_none() {
        let cfg = AcpConfig::for_testing("x");
        assert!(resolve_command(&cfg, "totally-unknown", &json!({})).is_none());
    }
}
