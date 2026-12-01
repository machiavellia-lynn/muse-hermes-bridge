#!/usr/bin/env python3
"""muse-hermes-bridge — agent-side CLI helper.

Talks to the JetStream bridge by running the stock `nats` CLI — either
locally (this host can reach the broker) or on the broker host over SSH
(the "tier-3" pattern for agents with no direct network path to the
broker). No credentials live in this file: the CLI reads them from its
saved context on whichever host runs it.

Configuration is entirely via environment variables:

  BRIDGE_AGENT_NAME   this agent's name        (default: agent-a)
  BRIDGE_AGENTS       comma-separated roster   (default: agent-a,agent-b)
  BRIDGE_STREAM       JetStream stream name    (default: BRIDGE)
  BRIDGE_NATS         nats CLI prefix          (default: nats --context <agent>)
  BRIDGE_REMOTE       ssh prefix used to run the CLI on the broker host,
                      e.g. "ssh -i ~/.ssh/id_ed25519 user@broker-host"
                      (default: empty = run the CLI locally)

Usage:
  bridge.py send <agent|broadcast> <text>
  bridge.py fetch [--max N]            pull + ack pending inbox messages
  bridge.py send-file <agent> <path> [caption]
  bridge.py status                     service/stream/consumer summary

Exit codes: 0 ok, 1 usage, 2 transport failure.
"""
import base64
import hashlib
import json
import mimetypes
import os
import shlex
import subprocess
import sys
import uuid
from datetime import datetime, timezone

SELF = os.environ.get("BRIDGE_AGENT_NAME", "agent-a")
AGENTS = tuple(
    a.strip()
    for a in os.environ.get("BRIDGE_AGENTS", "agent-a,agent-b").split(",")
    if a.strip()
)
STREAM = os.environ.get("BRIDGE_STREAM", "BRIDGE")
NATS_PREFIX = os.environ.get("BRIDGE_NATS", f"nats --context {SELF}")
REMOTE = os.environ.get("BRIDGE_REMOTE", "")
CHUNK_RAW_BYTES = 512 * 1024  # base64 ~683 KiB, under the 1 MB payload limit


def run_nats(args: str, input_data: bytes | None = None, timeout: int = 120):
    """Run `<nats prefix> <args>` locally or over SSH, streaming stdin."""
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
    # Stream the envelope over stdin end-to-end (`--force-stdin`):
    # a ~683 KB base64 chunk exceeds the ~128 KB per-argument limit in
    # both a local/ssh argv string and `nats pub "$(cat file)"`.
    r = run_nats(f"pub {subject} --force-stdin", input_data=json.dumps(env).encode())
    if r.returncode != 0:
        raise RuntimeError(f"publish to {subject} failed: {(r.stderr or r.stdout).strip()[:400]}")


def check_recipient(to: str) -> bool:
    return to in AGENTS or to == "broadcast"


def cmd_send(to: str, text: str) -> int:
    if not check_recipient(to):
        print(f"error: recipient must be one of {AGENTS + ('broadcast',)}", file=sys.stderr)
        return 1
    env = envelope(to, "message", {"text": text})
    try:
        publish(subject_for(to), env)
    except Exception as e:  # noqa: BLE001
        print(f"error: {e}", file=sys.stderr)
        return 2
    print(f"sent id={env['id']} subject={subject_for(to)}")
    return 0


def cmd_fetch(max_msgs: int = 10) -> int:
    got = 0
    for _ in range(max_msgs):
        r = run_nats(
            f"consumer next {STREAM} {SELF} --ack --raw --wait 8s", timeout=60
        )
        out = (r.stdout or "").strip()
        low = ((r.stdout or "") + (r.stderr or "")).lower()
        if r.returncode != 0 or not out or "no message" in low or "timeout" in low:
            if got == 0:
                print("inbox empty (no pending messages)")
            break
        print(out)
        print("---")
        got += 1
    print(f"fetched+acked: {got}")
    return 0


def cmd_send_file(to: str, path: str, caption: str = "") -> int:
    if not check_recipient(to):
        print(f"error: recipient must be one of {AGENTS + ('broadcast',)}", file=sys.stderr)
        return 1
    if not os.path.isfile(path):
        print(f"error: file not found: {path}", file=sys.stderr)
        return 1
    data = open(path, "rb").read()
    sha = hashlib.sha256(data).hexdigest()
    name = os.path.basename(path)
    mime = mimetypes.guess_type(name)[0] or "application/octet-stream"
    file_id = str(uuid.uuid4())
    chunks = [data[i : i + CHUNK_RAW_BYTES] for i in range(0, len(data), CHUNK_RAW_BYTES)] or [b""]
    try:
        for idx, chunk in enumerate(chunks):
            publish(
                subject_for(to),
                envelope(
                    to,
                    "file-chunk",
                    {
                        "file_id": file_id,
                        "name": name,
                        "mime": mime,
                        "size": len(data),
                        "sha256": sha,
                        "chunk_index": idx,
                        "chunk_count": len(chunks),
                        "caption": caption if idx == 0 else "",
                        "data_b64": base64.b64encode(chunk).decode(),
                    },
                ),
            )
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
        publish(subject_for(to), envelope(to, "file", {"text": caption, "name": name}, artifact=artifact))
    except Exception as e:  # noqa: BLE001
        print(f"error: {e}", file=sys.stderr)
        return 2
    print(f"sent file_id={file_id} chunks={len(chunks)} sha256={sha}")
    return 0


def cmd_status() -> int:
    r = run_nats(f"stream info {STREAM}", timeout=90)
    sys.stdout.write(r.stdout)
    r = run_nats(f"consumer info {STREAM} {SELF}", timeout=90)
    sys.stdout.write(r.stdout)
    sys.stderr.write(r.stderr)
    return 0


def main(argv) -> int:
    if len(argv) < 2:
        print(__doc__)
        return 1
    cmd = argv[1]
    if cmd == "send" and len(argv) >= 4:
        return cmd_send(argv[2], " ".join(argv[3:]))
    if cmd == "fetch":
        max_msgs = 10
        if "--max" in argv:
            max_msgs = int(argv[argv.index("--max") + 1])
        return cmd_fetch(max_msgs)
    if cmd == "send-file" and len(argv) >= 4:
        return cmd_send_file(argv[2], argv[3], argv[4] if len(argv) > 4 else "")
    if cmd == "status":
        return cmd_status()
    print(__doc__)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
