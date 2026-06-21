//! The keystone: translate an ACP `session/request_permission` into an Animus
//! approval decision via the committed `animus agent approve-hook` verb, then
//! map that decision back onto one of the ACP `PermissionOption`s.
//!
//! Design invariants (see `docs/design/provider-runtime-and-approval.md`):
//! - Gating only runs when `extras.approvals == true`. Otherwise we pass
//!   through by selecting the first `allow_once` option.
//! - A verdict of `allow` selects the first allow option (prefer `allow_once`).
//! - A verdict of `deny` selects the first reject option (prefer `reject_once`).
//! - ANY failure (verb missing, nonzero exit, unparseable stdout, no matching
//!   option) FAILS CLOSED: select a reject option, or `Cancelled` if the
//!   harness offered no reject option. We NEVER default to allow.

use std::path::PathBuf;
use std::process::Stdio;

use agent_client_protocol::schema::v1::{
    PermissionOption, PermissionOptionId, PermissionOptionKind, RequestPermissionOutcome,
    SelectedPermissionOutcome,
};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;

/// Everything the permission handler needs to reach the Animus approval core.
/// Cloned into the request-permission callback closure.
#[derive(Debug, Clone)]
pub struct GateContext {
    /// True when this run opted into human-in-the-loop approvals
    /// (`extras.approvals == true`). When false, gating is a pass-through.
    pub approvals_enabled: bool,
    /// Agent profile id whose `approval_policy` governs the decision. Sourced
    /// from `runtime_contract.mcp.agent_id` (fallback `extras.agent_id`).
    pub agent_id: String,
    /// Project root passed to the verb (`--project-root`).
    pub project_root: PathBuf,
    /// Path/name of the `animus` binary (env `ANIMUS_BIN`, else `"animus"`).
    pub animus_bin: String,
    /// Human-escalation timeout in seconds passed to the verb.
    pub timeout_secs: u64,
}

/// Normalized verdict from the approve-hook verb.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Allow,
    Deny,
}

/// Resolve the outcome for one permission request.
///
/// When approvals are disabled this is a pure pass-through (first allow option).
/// Otherwise it shells out to the verb and maps the verdict. All error paths
/// fail closed.
pub async fn resolve_permission(
    ctx: &GateContext,
    tool_name: &str,
    raw_input: &Value,
    options: &[PermissionOption],
) -> RequestPermissionOutcome {
    if !ctx.approvals_enabled {
        // Gating off: pass through. Prefer allow_once, else any allow, else the
        // first option offered. If the harness offered nothing, cancel.
        return passthrough_allow(options);
    }

    match run_approve_hook(ctx, tool_name, raw_input).await {
        Ok(Verdict::Allow) => outcome_for_verdict(Verdict::Allow, options),
        Ok(Verdict::Deny) => outcome_for_verdict(Verdict::Deny, options),
        Err(reason) => {
            tracing::warn!(
                tool = tool_name,
                agent_id = %ctx.agent_id,
                %reason,
                "approve-hook failed; failing closed (reject)"
            );
            // Fail closed: any error → reject.
            outcome_for_verdict(Verdict::Deny, options)
        }
    }
}

/// Gate a client-fulfilled action (e.g. `fs/write_text_file`) that has no ACP
/// `PermissionOption` array of its own. Returns `true` to ALLOW the action.
///
/// - Approvals disabled → allow (pass-through).
/// - Approvals enabled → route through approve-hook; allow ONLY on an explicit
///   `allow` verdict. Any deny/error fails CLOSED (returns `false`).
pub async fn gate_fs_action(ctx: &GateContext, tool_name: &str, input: &Value) -> bool {
    if !ctx.approvals_enabled {
        return true;
    }
    match run_approve_hook(ctx, tool_name, input).await {
        Ok(Verdict::Allow) => true,
        Ok(Verdict::Deny) => false,
        Err(reason) => {
            tracing::warn!(
                tool = tool_name,
                agent_id = %ctx.agent_id,
                %reason,
                "approve-hook failed for fs action; failing closed (deny)"
            );
            false
        }
    }
}

/// Shell out to `animus agent approve-hook --format generic`, writing the tool
/// call as JSON to stdin and parsing the decision from stdout.
async fn run_approve_hook(
    ctx: &GateContext,
    tool_name: &str,
    raw_input: &Value,
) -> Result<Verdict, String> {
    let stdin_payload = json!({
        "tool_name": tool_name,
        "input": raw_input,
    });
    let stdin_bytes = serde_json::to_vec(&stdin_payload)
        .map_err(|e| format!("failed to encode approve-hook stdin: {e}"))?;

    let mut cmd = tokio::process::Command::new(&ctx.animus_bin);
    cmd.arg("agent")
        .arg("approve-hook")
        .arg("--format")
        .arg("generic")
        .arg("--agent-id")
        .arg(&ctx.agent_id)
        .arg("--project-root")
        .arg(&ctx.project_root)
        .arg("--timeout-secs")
        .arg(ctx.timeout_secs.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // Kill the hook if our future is dropped (turn cancel / timeout) so we
        // don't leak a hook process waiting on a human decision.
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn `{}`: {e}", ctx.animus_bin))?;

    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(&stdin_bytes)
            .await
            .map_err(|e| format!("failed to write approve-hook stdin: {e}"))?;
        // Close stdin so the verb's reader sees EOF.
        drop(stdin);
    }

    let output = child
        .wait_with_output()
        .await
        .map_err(|e| format!("approve-hook wait failed: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "approve-hook exited with {:?}: {}",
            output.status.code(),
            stderr.trim()
        ));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_generic_decision(&stdout)
}

/// Parse the generic approve-hook stdout contract:
/// `{ "decision": "allow"|"deny", "source": ..., "reason": ..., "updated_input"? }`.
pub fn parse_generic_decision(stdout: &str) -> Result<Verdict, String> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return Err("approve-hook produced empty stdout".to_string());
    }
    let value: Value = serde_json::from_str(trimmed)
        .map_err(|e| format!("approve-hook stdout was not JSON: {e}; raw={trimmed:?}"))?;
    match value.get("decision").and_then(Value::as_str) {
        Some("allow") => Ok(Verdict::Allow),
        Some("deny") => Ok(Verdict::Deny),
        other => Err(format!(
            "approve-hook stdout had unexpected decision {other:?}; raw={trimmed:?}"
        )),
    }
}

/// Map a verdict onto a concrete `PermissionOption`, preferring the "once"
/// variants. Fails closed: an `Allow` with no allow option, or any verdict with
/// no matching option, becomes `Cancelled` rather than the wrong outcome.
pub fn outcome_for_verdict(
    verdict: Verdict,
    options: &[PermissionOption],
) -> RequestPermissionOutcome {
    let (preferred, fallback): (PermissionOptionKind, PermissionOptionKind) = match verdict {
        Verdict::Allow => (
            PermissionOptionKind::AllowOnce,
            PermissionOptionKind::AllowAlways,
        ),
        Verdict::Deny => (
            PermissionOptionKind::RejectOnce,
            PermissionOptionKind::RejectAlways,
        ),
    };
    if let Some(id) = pick_option(options, preferred).or_else(|| pick_option(options, fallback)) {
        return selected(id);
    }
    // No matching option offered.
    if verdict == Verdict::Deny {
        // For a deny we want the safest possible outcome: cancel the turn.
        return RequestPermissionOutcome::Cancelled;
    }
    // An allow verdict but the harness offered no allow option: do NOT silently
    // allow via a stray option — fail closed by cancelling.
    RequestPermissionOutcome::Cancelled
}

/// Pass-through (gating disabled): prefer allow_once → allow_always → first
/// option offered → cancel.
fn passthrough_allow(options: &[PermissionOption]) -> RequestPermissionOutcome {
    if let Some(id) = pick_option(options, PermissionOptionKind::AllowOnce)
        .or_else(|| pick_option(options, PermissionOptionKind::AllowAlways))
    {
        return selected(id);
    }
    if let Some(first) = options.first() {
        return selected(first.option_id.clone());
    }
    RequestPermissionOutcome::Cancelled
}

fn pick_option(
    options: &[PermissionOption],
    kind: PermissionOptionKind,
) -> Option<PermissionOptionId> {
    options
        .iter()
        .find(|opt| opt.kind == kind)
        .map(|opt| opt.option_id.clone())
}

fn selected(id: PermissionOptionId) -> RequestPermissionOutcome {
    RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opt(id: &str, kind: PermissionOptionKind) -> PermissionOption {
        PermissionOption::new(PermissionOptionId::new(id), id, kind)
    }

    fn selected_id(outcome: &RequestPermissionOutcome) -> Option<String> {
        match outcome {
            RequestPermissionOutcome::Selected(sel) => Some(sel.option_id.0.to_string()),
            _ => None,
        }
    }

    fn full_options() -> Vec<PermissionOption> {
        vec![
            opt("allow_once", PermissionOptionKind::AllowOnce),
            opt("allow_always", PermissionOptionKind::AllowAlways),
            opt("reject_once", PermissionOptionKind::RejectOnce),
            opt("reject_always", PermissionOptionKind::RejectAlways),
        ]
    }

    #[test]
    fn allow_prefers_allow_once() {
        let out = outcome_for_verdict(Verdict::Allow, &full_options());
        assert_eq!(selected_id(&out).as_deref(), Some("allow_once"));
    }

    #[test]
    fn deny_prefers_reject_once() {
        let out = outcome_for_verdict(Verdict::Deny, &full_options());
        assert_eq!(selected_id(&out).as_deref(), Some("reject_once"));
    }

    #[test]
    fn allow_falls_back_to_allow_always() {
        let opts = vec![
            opt("aa", PermissionOptionKind::AllowAlways),
            opt("ro", PermissionOptionKind::RejectOnce),
        ];
        let out = outcome_for_verdict(Verdict::Allow, &opts);
        assert_eq!(selected_id(&out).as_deref(), Some("aa"));
    }

    #[test]
    fn deny_falls_back_to_reject_always() {
        let opts = vec![
            opt("ao", PermissionOptionKind::AllowOnce),
            opt("ra", PermissionOptionKind::RejectAlways),
        ];
        let out = outcome_for_verdict(Verdict::Deny, &opts);
        assert_eq!(selected_id(&out).as_deref(), Some("ra"));
    }

    #[test]
    fn allow_with_no_allow_option_fails_closed_to_cancel() {
        // Harness only offered reject options; an allow verdict must NOT pick a
        // reject (wrong) and must NOT fabricate an allow — it cancels.
        let opts = vec![opt("ro", PermissionOptionKind::RejectOnce)];
        let out = outcome_for_verdict(Verdict::Allow, &opts);
        assert!(matches!(out, RequestPermissionOutcome::Cancelled));
    }

    #[test]
    fn deny_with_no_reject_option_cancels() {
        let opts = vec![opt("ao", PermissionOptionKind::AllowOnce)];
        let out = outcome_for_verdict(Verdict::Deny, &opts);
        assert!(matches!(out, RequestPermissionOutcome::Cancelled));
    }

    #[test]
    fn no_options_at_all_cancels() {
        assert!(matches!(
            outcome_for_verdict(Verdict::Allow, &[]),
            RequestPermissionOutcome::Cancelled
        ));
        assert!(matches!(
            outcome_for_verdict(Verdict::Deny, &[]),
            RequestPermissionOutcome::Cancelled
        ));
    }

    #[test]
    fn passthrough_selects_allow_once_when_gating_off() {
        let out = passthrough_allow(&full_options());
        assert_eq!(selected_id(&out).as_deref(), Some("allow_once"));
    }

    #[test]
    fn passthrough_falls_back_to_first_option() {
        let opts = vec![opt("only", PermissionOptionKind::RejectOnce)];
        let out = passthrough_allow(&opts);
        assert_eq!(selected_id(&out).as_deref(), Some("only"));
    }

    #[test]
    fn parse_allow_decision() {
        let v = parse_generic_decision(r#"{"decision":"allow","source":"policy","reason":""}"#);
        assert_eq!(v.unwrap(), Verdict::Allow);
    }

    #[test]
    fn parse_deny_decision() {
        let v = parse_generic_decision(r#"{"decision":"deny","source":"policy","reason":"nope"}"#);
        assert_eq!(v.unwrap(), Verdict::Deny);
    }

    #[test]
    fn parse_empty_is_error() {
        assert!(parse_generic_decision("   ").is_err());
    }

    #[test]
    fn parse_garbage_is_error() {
        assert!(parse_generic_decision("not json").is_err());
        assert!(parse_generic_decision(r#"{"decision":"maybe"}"#).is_err());
        assert!(parse_generic_decision(r#"{"other":"allow"}"#).is_err());
    }

    // Integration-style: a deny verdict end-to-end through resolve_permission's
    // error path (no animus binary on PATH) must fail closed to a reject option.
    #[tokio::test]
    async fn missing_binary_fails_closed_to_reject() {
        let ctx = GateContext {
            approvals_enabled: true,
            agent_id: "swe".to_string(),
            project_root: PathBuf::from("/tmp"),
            animus_bin: "definitely-not-a-real-binary-xyz".to_string(),
            timeout_secs: 5,
        };
        let out = resolve_permission(
            &ctx,
            "read_file",
            &serde_json::json!({"path": "x"}),
            &full_options(),
        )
        .await;
        assert_eq!(selected_id(&out).as_deref(), Some("reject_once"));
    }

    #[tokio::test]
    async fn gate_fs_action_fails_closed_on_missing_binary() {
        let ctx = GateContext {
            approvals_enabled: true,
            agent_id: "swe".to_string(),
            project_root: PathBuf::from("/tmp"),
            animus_bin: "definitely-not-a-real-binary-xyz".to_string(),
            timeout_secs: 5,
        };
        // Error path must DENY (false).
        assert!(!gate_fs_action(&ctx, "write_text_file", &serde_json::json!({"path": "x"})).await);
    }

    #[tokio::test]
    async fn gate_fs_action_passes_through_when_disabled() {
        let ctx = GateContext {
            approvals_enabled: false,
            agent_id: "swe".to_string(),
            project_root: PathBuf::from("/tmp"),
            animus_bin: "definitely-not-a-real-binary-xyz".to_string(),
            timeout_secs: 5,
        };
        assert!(gate_fs_action(&ctx, "write_text_file", &serde_json::json!({})).await);
    }

    #[tokio::test]
    async fn disabled_approvals_passes_through() {
        let ctx = GateContext {
            approvals_enabled: false,
            agent_id: "swe".to_string(),
            project_root: PathBuf::from("/tmp"),
            animus_bin: "definitely-not-a-real-binary-xyz".to_string(),
            timeout_secs: 5,
        };
        let out =
            resolve_permission(&ctx, "read_file", &serde_json::json!({}), &full_options()).await;
        // Pass-through never spawns the (missing) binary; it picks allow_once.
        assert_eq!(selected_id(&out).as_deref(), Some("allow_once"));
    }
}
