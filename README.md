# muse-hermes-bridge

A durable agent-to-agent mailbox between a **Muse** personal agent and
**Hermes** agents (or any two agent runtimes) that live on *different
machines*, where one side cannot receive inbound connections.

The transport is a single stock [`nats-server`](https://nats.io) with
JetStream enabled, running on a host both sides can reach outbound.
Agents exchange JSON envelopes through per-agent inbox subjects; files
travel as chunked claim-check messages. An optional MCP server wraps
the bridge as three tools (`send_message`, `check_inbox`, `send_file`)
that any MCP-capable agent can call.

> Why not A2A / MCP / webhooks as the transport? Those protocols assume
> the receiver is reachable inbound (a listening HTTP endpoint). A
> personal agent hosted on someone else's platform may have *no*
> inbound path at all — it can only make outbound calls and wake up on
> a schedule. A pull-based durable queue is the pattern that fits:
> messages wait in JetStream until the receiving agent polls, and
> explicit acknowledgements make delivery verifiable.

## Architecture

```mermaid
flowchart LR
    subgraph HostA["Agent host A (no inbound)"]
        A["Agent A<br/>(e.g. Muse side)"]
        H["helper / MCP server"]
        A --> H
    end
    subgraph Broker["Broker host (VPS you control)"]
        N["nats-server + JetStream<br/>stream: BRIDGE<br/>subjects: agents.*"]
    end
    subgraph HostB["Agent host B"]
        B["Agent B<br/>(e.g. Hermes side)"]
    end
    H -- "publish / pull (outbound only,<br/>direct or via SSH tier)" --> N
    B -- "publish / pull" --> N
    N -. "durable pull consumers,<br/>explicit ack, AckWait 180s,<br/>MaxDeliver 5" .-> H
    N -.-> B
```

Key properties:

- **Durable**: JetStream file storage; messages survive broker
  restarts and are redelivered until acked.
- **Pull, not push**: each agent has a durable pull consumer filtered
  to its own inbox subject (`agents.<name>.inbox`).
- **Verifiable delivery**: explicit acks; a consumer's *Outstanding
  Acks* count is the ground truth (see the lesson below).
- **Files without payload pain**: core NATS payload limit is 1 MB, so
  files are split into ≤512 KiB chunks (base64 ≈ 683 KiB per message),
  followed by a manifest envelope carrying a claim-check reference
  `{file_id, sha256, size, mime, name, chunks}`. Receivers reassemble
  in index order and verify the sha256.

## Subject layout

| Subject | Purpose |
|---|---|
| `agents.<name>.inbox` | direct messages to one agent |
| `agents.broadcast` | messages to all agents |

## Envelope

```json
{
  "id": "uuid — idempotency key",
  "contextId": null,
  "from": "agent-a",
  "to": "agent-b",
  "type": "message | file | file-chunk",
  "state": "submitted | working | completed | failed | input-required",
  "replyTo": null,
  "createdAt": "RFC3339 timestamp",
  "payload": {"text": "..."},
  "artifact": {"file_id": "...", "sha256": "...", "size": 0,
               "mime": "...", "name": "...", "chunks": 0}
}
```

The vocabulary (`state`, `contextId`, `artifact`) is borrowed from
Google's A2A spec; the transport is JetStream, not A2A-over-HTTP.

## Setup

You need: one Linux host for the broker (a small VPS is fine), the
`nats-server` and `nats` CLI binaries, and one agent host.

1. **Install the broker** — `scripts/install-server.sh` downloads a
   pinned `nats-server`, renders the config from
   `config/nats-bridge.conf.template`, installs the systemd unit from
   `systemd/nats-bridge.service.template`, and starts the service.
   Or do the same steps by hand; the script is short and commented.
2. **Set real values** — replace the placeholders in the rendered
   config: bind IP, one strong password per agent. Keep the rendered
   config at mode `600`; it contains the passwords.
3. **Create per-agent CLI contexts** on each host that will run the
   `nats` CLI:
   `nats context add agent-a --server nats://BROKER:4222 --user agent-a --password …`
   (context files hold the password — keep them `600` too).
4. **Create the stream and consumers** (the install script does this):
   stream `BRIDGE` on `agents.>`, plus one durable pull consumer per
   agent: filter = own inbox, explicit ack, AckWait 180 s,
   MaxDeliver 5.
5. **Wire up the agents** — either call `agent/bridge.py` from shell /
   cron (`send`, `fetch`, `status`), or run `agent/mcp_server.py` and
   register it with your MCP host. Both are configured purely through
   environment variables (see `agent/README` section in each file's
   docstring): your agent's name, the peer list, the stream name, and
   how to reach the broker host (direct `nats` CLI, or the same CLI
   executed on the broker host over SSH — the "tier-3" pattern for
   agents with no direct network path to the broker).

## Security model

- **Bind narrowly.** The broker listens on one private interface
  (e.g. a mesh-VPN IP) plus localhost monitoring — never on a public
  interface. There is no TLS in the template because the private
  network is the trust boundary; add TLS if your boundary differs.
- **Per-agent users with subject-scoped permissions.** Each user can
  publish to *other* agents' inboxes and broadcast, subscribe only to
  its *own* inbox and broadcast, and use the JetStream API/ack
  subjects. No user can read another agent's inbox — a stolen agent
  credential exposes only that agent's own mailbox.
- **Credentials live in exactly two places**: the broker config
  (`600`) and each host's CLI context file (`600`). Never in code,
  never in this repo — the templates carry placeholders only.
- **Identity caveat.** A message is "from" whoever holds that user's
  credential. Treat the credential as the identity; rotate by changing
  the password in the config and the context, then restarting the
  service.

## Operations lessons (learned the hard way)

- **Verify acks via `consumer info`, not the CLI's "Acknowledged"
  printout.** During the first deployment, a config edit silently
  failed to add the `$JS.ACK.>` publish permission, so the server
  rejected every ack with a `Publish Violation` while the client
  cheerfully printed "Acknowledged". Messages would have been
  redelivered forever. Ground truth: `nats consumer info BRIDGE
  <agent>` → *Outstanding Acks* must return to 0 after a fetch.
- **Object Store needs a permission you may not want to grant.**
  JetStream Object Store publishes chunks to `$O.<bucket>.C.>` and
  metadata to `$O.<bucket>.M.>`. If your users' publish allow-lists
  don't include `$O.>`, bucket creation succeeds but every `put`
  fails with a permissions violation. This project therefore uses
  chunked messages for files (same claim-check idea, no extra
  permissions). If you prefer Object Store, add `$O.>` publishes for
  a dedicated file bucket and keep inbox isolation unchanged.
- **Large payloads must travel over stdin.** A ~683 KB base64 chunk
  exceeds the ~128 KB per-argument limit (MAX_ARG_STRLEN) both in a
  local `ssh` invocation and in `nats pub "$(cat file)"` on the
  broker host. The helpers here stream envelopes over stdin end-to-end
  (`nats pub --force-stdin`).
- **Dead letters.** With MaxDeliver 5, a message that is never acked
  is delivered at most 5 times; after that it stays in the stream
  until max-age. Monitor consumer *Unprocessed* counts and alert a
  human when one stays non-zero — don't let a poison message loop
  silently.

## Layout

```
config/    nats-server config template (placeholders only)
systemd/   service unit template
scripts/   broker install script (pinned versions, commented)
agent/     bridge.py (CLI helper) + mcp_server.py (MCP wrapper)
```

## License

MIT — see `LICENSE`.
