#!/usr/bin/env python3
"""muse-hermes-bridge — MCP wrapper.

Exposes the JetStream bridge as exactly three MCP tools (stdio
transport, official `mcp` Python SDK — pinned `mcp<2`, whose FastMCP
API this uses; v2 renamed FastMCP to MCPServer):

  send_message(to, text)        publish a text envelope to agents.<to>.inbox
  check_inbox(max)              pull + ack pending messages from my inbox
  send_file(to, path, caption)  send a file as chunked claim-check messages

Configuration is identical to bridge.py (environment variables:
BRIDGE_AGENT_NAME, BRIDGE_AGENTS, BRIDGE_STREAM, BRIDGE_NATS,
BRIDGE_REMOTE). No credentials in code — the `nats` CLI reads them
from its saved context on whichever host runs it.

Files: JetStream Object Store publishes chunks to `$O.<bucket>.C.>`
and metadata to `$O.<bucket>.M.>`; if your users' publish allow-lists
don't include `$O.>` (this project's don't), every Object Store `put`
fails with a permissions violation. So send_file uses chunked
messages: ≤512 KiB raw chunks, base64 (~683 KiB per message, under the
1 MB core payload limit), published in order as `file-chunk`
envelopes, then a `file` manifest envelope with the claim-check
reference {file_id, sha256, size, mime, name, chunks}. Receivers
reassemble in index order and MUST verify the sha256.

Envelopes travel over stdin end-to-end (`nats pub --force-stdin`): a
~683 KB chunk exceeds the ~128 KB per-argument limit (MAX_ARG_STRLEN)
in any argv string, local or remote.
"""
import base64
import hashlib
import json
import mimetypes
import os
import shlex
import subprocess
import uuid
from datetime import datetime, timezone

from mcp.server.fastmcp import FastMCP

SELF = os.environ.get("BRIDGE_AGENT_NAME", "agent-a")
AGENTS = tuple(
    a.strip()
    for a in os.environ.get("BRIDGE_AGENTS", "agent-a,agent-b").split(",")
    if a.strip()
)
STREAM = os.environ.get("BRIDGE_STREAM", "BRIDGE")
NATS_PREFIX = os.environ.get("BRIDGE_NATS", f"nats --context {SELF}")
REMOTE = os.environ.get("BRIDGE_REMOTE", "")
CHUNK_RAW_BYTES = 512 * 1024

mcp = FastMCP("muse-hermes-bridge")


def run_nats(args: str, input_data: bytes | None = None, timeout: int = 120):
    if REMOTE:
        cmd = shlex.split(REMOTE) + [f"{NATS_PREFIX} {args}"]
    else:
        cmd = shlex.split(NATS_PREFIX) + shlex.split(args)
    r = subprocess.run(cmd, input=input_data, capture_output=True, timeout=timeout)
    r.stdout = (r.stdout or b"").decode("utf-8", "replace")
    r.stderr = (r.stderr or b"").decode("utf-8", "replace")
    return r


def envelope(to: str, type_: str, payload: dict, artifact=None) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "contextId": None,
        "from": SELF,
        "to": to,
        "type": type_,
        "state": "submitted",
        "replyTo": None,
        "createdAt": datetime.now(timezone.utc).isoformat(),
        "payload": payload,
        "artifact": artifact,
    }


def subject_for(to: str) -> str:
    return "agents.broadcast" if to == "broadcast" else f"agents.{to}.inbox"


def publish(subject: str, env: dict) -> None:
    r = run_nats(f"pub {subject} --force-stdin", input_data=json.dumps(env).encode())
    if r.returncode != 0:
        raise RuntimeError(
            f"publish to {subject} failed: {(r.stderr or r.stdout).strip()[:400]}"
        )


@mcp.tool()
def send_message(to: str, text: str) -> str:
    """Send a text message to another agent over the bridge.

    to: a name from BRIDGE_AGENTS, or "broadcast".
    Returns the message id and subject.
    """
    if to not in AGENTS and to != "broadcast":
        return f"error: recipient must be one of {AGENTS + ('broadcast',)}"
    env = envelope(to, "message", {"text": text})
    try:
        publish(subject_for(to), env)
    except Exception as e:  # noqa: BLE001 - surface as tool result
        return f"error: {e}"
    return json.dumps({"sent": True, "id": env["id"], "subject": subject_for(to)})


@mcp.tool()
def check_inbox(max: int = 10) -> str:
    """Fetch and acknowledge up to `max` pending messages from my inbox.

    Returns a JSON list of the raw envelopes received (empty when the
    inbox is empty). Messages are acked on receipt, matching the
    bridge's explicit-ack consumer semantics. Verify delivery
    independently via `nats consumer info` (Outstanding Acks) — a
    client-side "acknowledged" printout alone is not proof.
    """
    msgs = []
    limit = 1 if max < 1 else (50 if max > 50 else max)  # `max` is the parameter
    for _ in range(limit):
        r = run_nats(
            f"consumer next {STREAM} {SELF} --ack --raw --wait 8s", timeout=60
        )
        out = (r.stdout or "").strip()
        low = ((r.stdout or "") + (r.stderr or "")).lower()
        if r.returncode != 0 or not out or "no message" in low or "timeout" in low:
            break
        try:
            msgs.append(json.loads(out))
        except json.JSONDecodeError:
            msgs.append({"raw": out})
    return json.dumps({"count": len(msgs), "messages": msgs}, ensure_ascii=False)


@mcp.tool()
def send_file(to: str, path: str, caption: str = "") -> str:
    """Send a local file to another agent via chunked claim-check messages.

    Splits the file into ≤512 KiB chunks (base64 in each envelope,
    under the 1 MB payload limit), publishes them in order, then a
    manifest envelope carrying {file_id, sha256, size, mime, name,
    chunks}. Returns that claim-check reference.
    """
    if to not in AGENTS and to != "broadcast":
        return f"error: recipient must be one of {AGENTS + ('broadcast',)}"
    if not os.path.isfile(path):
        return f"error: file not found: {path}"
    data = open(path, "rb").read()
    sha = hashlib.sha256(data).hexdigest()
    name = os.path.basename(path)
    mime = mimetypes.guess_type(name)[0] or "application/octet-stream"
    file_id = str(uuid.uuid4())
    chunks = [data[i : i + CHUNK_RAW_BYTES] for i in range(0, len(data), CHUNK_RAW_BYTES)] or [b""]
    try:
        for idx, chunk in enumerate(chunks):
            payload = {
                "file_id": file_id,
                "name": name,
                "mime": mime,
                "size": len(data),
                "sha256": sha,
                "chunk_index": idx,
                "chunk_count": len(chunks),
                "caption": caption if idx == 0 else "",
                "data_b64": base64.b64encode(chunk).decode(),
            }
            publish(subject_for(to), envelope(to, "file-chunk", payload))
        artifact = {
            "file_id": file_id,
            "key": file_id,
            "sha256": sha,
            "size": len(data),
            "mime": mime,
            "name": name,
            "chunks": len(chunks),
            "transport": "chunked-messages",
        }
        publish(
            subject_for(to),
            envelope(to, "file", {"text": caption, "name": name}, artifact=artifact),
        )
    except Exception as e:  # noqa: BLE001
        return f"error: {e}"
    return json.dumps({"sent": True, **artifact})


if __name__ == "__main__":
    mcp.run(transport="stdio")
