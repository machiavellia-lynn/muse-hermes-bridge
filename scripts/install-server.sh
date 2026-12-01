#!/usr/bin/env bash
# muse-hermes-bridge — broker install script (template).
#
# Run on the broker host as the user that will own the service.
# Review before running: it downloads a pinned nats-server release,
# renders the config from the template using the variables below,
# creates the JetStream stream + durable pull consumers, and enables
# the systemd service (sudo required for the unit only).
set -euo pipefail

# ---- edit these -------------------------------------------------------------
NATS_VERSION="2.15.3"                 # pinned; verify against release SHA256SUMS
BASE_DIR="$HOME/muse-hermes-bridge"   # install root on the broker host
BIND_IP="__BIND_IP__"                 # private interface, e.g. mesh-VPN IP
AGENT_A_PASSWORD="__AGENT_A_PASSWORD__"
AGENT_B_PASSWORD="__AGENT_B_PASSWORD__"
STREAM="BRIDGE"
AGENTS=("agent-a" "agent-b")
# -----------------------------------------------------------------------------

mkdir -p "$BASE_DIR/bin" "$BASE_DIR/conf" "$BASE_DIR/nats-data"
cd "$BASE_DIR"

# 1. Binaries (verify checksums against the official release SHA256SUMS).
if [ ! -x bin/nats-server ]; then
  curl -fsSL -o /tmp/nats-server.tar.gz \
    "https://github.com/nats-io/nats-server/releases/download/v${NATS_VERSION}/nats-server-v${NATS_VERSION}-linux-amd64.tar.gz"
  tar -xzf /tmp/nats-server.tar.gz -C /tmp
  install -m 755 "/tmp/nats-server-v${NATS_VERSION}-linux-amd64/nats-server" bin/nats-server
fi
if [ ! -x bin/nats ]; then
  curl -fsSL -o /tmp/nats-cli.zip \
    "https://github.com/nats-io/natscli/releases/download/v0.5.2/nats-0.5.2-linux-amd64.zip"
  (cd /tmp && unzip -o -q nats-cli.zip)
  install -m 755 /tmp/nats-0.5.2-linux-amd64/nats bin/nats
fi

# 2. Render config (mode 600 — it contains the passwords).
sed -e "s|__BIND_IP__|$BIND_IP|g" \
    -e "s|__STORE_DIR__|$BASE_DIR/nats-data|g" \
    -e "s|__AGENT_A_PASSWORD__|$AGENT_A_PASSWORD|g" \
    -e "s|__AGENT_B_PASSWORD__|$AGENT_B_PASSWORD|g" \
    config/nats-bridge.conf.template > conf/nats-bridge.conf
chmod 600 conf/nats-bridge.conf

# 3. systemd unit.
sed -e "s|__USER__|$USER|g" -e "s|__BASE_DIR__|$BASE_DIR|g" \
    systemd/nats-bridge.service.template | sudo tee /etc/systemd/system/nats-bridge.service >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable --now nats-bridge.service

# 4. CLI contexts (one per agent; files hold passwords — kept 600 by the CLI).
"$BASE_DIR/bin/nats" context add agent-a --server "nats://$BIND_IP:4222" \
  --user agent-a --password "$AGENT_A_PASSWORD" --description "bridge agent-a" || true
"$BASE_DIR/bin/nats" context add agent-b --server "nats://$BIND_IP:4222" \
  --user agent-b --password "$AGENT_B_PASSWORD" --description "bridge agent-b" || true

# 5. Stream + one durable pull consumer per agent (own inbox, explicit
#    ack, AckWait 180s, MaxDeliver 5). Run as agent-a (any user with
#    $JS.API.> publish permission can do this).
N="$BASE_DIR/bin/nats --context agent-a"
$N stream add "$STREAM" --subjects "agents.>" --storage file \
  --retention limits --max-age 7d --dupe-window 2m --replicas 1 || true
for a in "${AGENTS[@]}"; do
  $N consumer add "$STREAM" "$a" --filter "agents.$a.inbox" \
    --deliver all --ack explicit --wait 180s --max-deliver 5 \
    --pull || true
done

echo "Done. Check: systemctl status nats-bridge; $N stream info $STREAM"
