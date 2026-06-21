//! Library surface for the `animus-provider-acp` plugin.
//!
//! `animus-provider-acp` is a generic ACP (Agent Client Protocol) *client*
//! provider: it drives any ACP-speaking agent CLI (Gemini, OpenCode, future
//! harnesses) over stdio and gates every tool call through Animus's approval
//! decision via the `animus agent approve-hook` verb.
//!
//! The binary entrypoint lives in `src/main.rs`. The modules below are exposed
//! so integration tests can reach the gating logic and the `SessionBackend`
//! directly.

pub mod backend;
pub mod config;
pub mod gating;
