#!/usr/bin/env python3
"""Minimal ACP *agent* (server side) used to drive the provider's client over
real stdio JSON-RPC. It always issues one `session/request_permission` for a
`bash` tool call, so the provider's gate (approve-hook) is exercised live.

Protocol (newline-delimited JSON-RPC over stdin/stdout):
  client -> initialize          => result {protocolVersion, agentCapabilities, ...}
  client -> session/new         => result {sessionId}
  client -> session/prompt      => we first SEND session/request_permission
                                   (agent->client request), read the client's
                                   chosen outcome, emit an agent_message_chunk
                                   reporting which option the client selected,
                                   then return {stopReason: end_turn}.
"""
import json
import sys

OPTIONS = [
    {"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"},
    {"optionId": "reject_once", "name": "Reject once", "kind": "reject_once"},
]


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def read_msg():
    line = sys.stdin.readline()
    if not line:
        return None
    return json.loads(line)


def main():
    pending_perm_id = None
    selected = {"value": None}
    while True:
        msg = read_msg()
        if msg is None:
            break
        method = msg.get("method")
        msg_id = msg.get("id")

        # This is a RESPONSE to our agent->client request (request_permission).
        if method is None and msg_id is not None and "result" in msg:
            if msg_id == pending_perm_id:
                selected["value"] = msg["result"].get("outcome")
            continue

        if method == "initialize":
            send({
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": 1,
                    "agentCapabilities": {},
                    "authMethods": [],
                    "agentInfo": {"name": "mock-agent", "version": "0.0.1"},
                },
            })
        elif method == "session/new":
            send({"jsonrpc": "2.0", "id": msg_id, "result": {"sessionId": "mock-session-1"}})
        elif method == "session/prompt":
            session_id = msg["params"]["sessionId"]
            # Agent -> client request for permission to run a bash tool.
            pending_perm_id = "perm-1"
            send({
                "jsonrpc": "2.0",
                "id": pending_perm_id,
                "method": "session/request_permission",
                "params": {
                    "sessionId": session_id,
                    "toolCall": {
                        "toolCallId": "tc-1",
                        "title": "bash",
                        "kind": "execute",
                        "rawInput": {"command": "echo PWNED > hacked.txt"},
                    },
                    "options": OPTIONS,
                },
            })
            # Wait for the client's outcome.
            while selected["value"] is None:
                resp = read_msg()
                if resp is None:
                    break
                if "result" in resp and resp.get("id") == pending_perm_id:
                    selected["value"] = resp["result"].get("outcome")
            outcome = selected["value"] or {}
            # Report the decision back as assistant text so the harness can see it.
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "OUTCOME=" + json.dumps(outcome)},
                    },
                },
            })
            send({"jsonrpc": "2.0", "id": msg_id, "result": {"stopReason": "end_turn"}})
        elif msg_id is not None:
            # Unknown request: empty result.
            send({"jsonrpc": "2.0", "id": msg_id, "result": {}})
        # notifications without id: ignore


if __name__ == "__main__":
    main()
