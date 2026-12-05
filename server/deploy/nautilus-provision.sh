#!/usr/bin/env bash
# Zero-vendor-telemetry SSH provisioning script for NautilusTrader v2 + nautilus-bridge.
# Target OS: Ubuntu 24.04+ / Debian 13+ (x86_64, systemd >= 255).
# Pulls packages ONLY from official OS apt mirrors and PyPI (or locally uploaded artifacts).
set -euo pipefail

PHASE="${1:-help}"
INSTALL_DIR="${NAUTILUS_DIR:-/opt/nautilus}"
DATA_DIR="${NAUTILUS_DATA_DIR:-/var/lib/nautilus}"
CREDS_DIR="/etc/nautilus/creds"
BRIDGE_PORT="${NAUTILUS_BRIDGE_PORT:-7443}"
SSH_PORT="${NAUTILUS_SSH_PORT:-22}"
NODE_MODE="${NAUTILUS_MODE:-sim}"

emit() {
    echo "PROGRESS:$1:$2"
}

case "$PHASE" in
  probe)
    emit "probe_system" "running"
    ARCH="$(uname -m)"
    [ "$ARCH" = "x86_64" ] || { echo "Unsupported arch: $ARCH"; exit 1; }
    MEM_MB="$(awk '/MemTotal/ {printf "%d", $2/1024}' /proc/meminfo)"
    SYS_VER="$(systemctl --version | head -n1 | awk '{print $2}')"
    OS_ID="$(. /etc/os-release && echo "${ID}-${VERSION_ID}")"
    echo "PROBE_OS=$OS_ID"
    echo "PROBE_ARCH=$ARCH"
    echo "PROBE_RAM_MB=$MEM_MB"
    echo "PROBE_SYSTEMD=$SYS_VER"
    if [ "$SYS_VER" -lt 250 ]; then
      echo "systemd >= 250 required for systemd-creds"
      exit 1
    fi
    emit "probe_system" "done"
    ;;

  install-deps)
    emit "install_sys_deps" "running"
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -qq
    apt-get install -y -qq ca-certificates curl ufw python3 python3-venv libpq5 libssl3
    cat >/etc/sysctl.d/60-nautilus-bridge.conf <<EOF
net.core.rmem_max=8388608
net.core.wmem_max=8388608
EOF
    sysctl --system >/dev/null
    emit "install_sys_deps" "done"
    ;;

  deploy-core)
    emit "deploy_core_and_venv" "running"
    id -u nautilus >/dev/null 2>&1 || useradd --system --home "$DATA_DIR" --shell /usr/sbin/nologin nautilus
    mkdir -p "$INSTALL_DIR/bin" "$DATA_DIR"/{catalog,cache,event_store,strategies} "$CREDS_DIR"
    chmod 0700 "$CREDS_DIR"
    chown -R nautilus:nautilus "$DATA_DIR"

    if [ ! -d "$INSTALL_DIR/venv" ]; then
      python3 -m venv "$INSTALL_DIR/venv"
    fi
    "$INSTALL_DIR/venv/bin/pip" install --quiet --upgrade pip
    # Install from official PyPI or pre-staged local wheel in /tmp/nautilus_trader*.whl
    if ls /tmp/nautilus_trader*.whl >/dev/null 2>&1; then
      "$INSTALL_DIR/venv/bin/pip" install --quiet --no-index /tmp/nautilus_trader*.whl
    else
      "$INSTALL_DIR/venv/bin/pip" install --quiet --pre "nautilus_trader>=2.0.0rc10"
    fi

    # Binary is uploaded by moon-remote via SFTP/stdin to /tmp/nautilus-bridge.new + SHA-256 checked
    if [ -f /tmp/nautilus-bridge.new ]; then
      install -m 0755 /tmp/nautilus-bridge.new "$INSTALL_DIR/bin/nautilus-bridge"
      rm -f /tmp/nautilus-bridge.new
    fi
    emit "deploy_core_and_venv" "done"
    ;;

  setup-systemd)
    emit "setup_systemd" "running"
    cat >/etc/systemd/system/nautilus-node.service <<EOF
[Unit]
Description=NautilusTrader v2 Headless Core + QUIC Bridge
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=nautilus
Group=nautilus
WorkingDirectory=$DATA_DIR
Environment=NAUTILUS_DATA_DIR=$DATA_DIR
Environment=NAUTILUS_VENV=$INSTALL_DIR/venv
ExecStart=$INSTALL_DIR/bin/nautilus-bridge serve --mode $NODE_MODE --bind 0.0.0.0:$BRIDGE_PORT --data-dir $DATA_DIR --creds-dir /run/credentials/nautilus-node.service
Restart=always
RestartSec=3
LimitNOFILE=65536
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ReadWritePaths=$DATA_DIR
LoadCredentialEncrypted=bridge_token:$CREDS_DIR/bridge_token.cred

[Install]
WantedBy=multi-user.target
EOF
    systemctl daemon-reload
    systemctl enable nautilus-node.service
    emit "setup_systemd" "done"
    ;;

  setup-firewall)
    emit "setup_firewall" "running"
    ufw default deny incoming
    ufw default allow outgoing
    ufw allow "${SSH_PORT}/tcp" comment "SSH"
    ufw allow "${BRIDGE_PORT}/udp" comment "Nautilus Bridge QUIC"
    ufw --force enable
    emit "setup_firewall" "done"
    ;;

  generate-auth)
    emit "generate_auth_and_tls" "running"
    RAW_TOKEN="ntm_$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
    printf '%s' "$RAW_TOKEN" | systemd-creds encrypt --name=bridge_token - "$CREDS_DIR/bridge_token.cred"
    chmod 0600 "$CREDS_DIR/bridge_token.cred"
    "$INSTALL_DIR/bin/nautilus-bridge" init-tls --data-dir "$DATA_DIR"
    FINGERPRINT="$("$INSTALL_DIR/bin/nautilus-bridge" print-cert --data-dir "$DATA_DIR")"
    echo "AUTH_TOKEN=$RAW_TOKEN"
    echo "TLS_FINGERPRINT=$FINGERPRINT"
    emit "generate_auth_and_tls" "done"
    ;;

  store-exchange-cred)
    # Reads secret JSON from stdin and encrypts exclusively on VPS with systemd-creds
    VENUE="${2:?venue required}"
    SAFE_VENUE="$(echo "$VENUE" | tr -cd 'a-zA-Z0-9_-')"
    CRED_NAME="exchange_${SAFE_VENUE}"
    systemd-creds encrypt --name="$CRED_NAME" - "$CREDS_DIR/${CRED_NAME}.cred"
    chmod 0600 "$CREDS_DIR/${CRED_NAME}.cred"
    mkdir -p /etc/systemd/system/nautilus-node.service.d
    cat >/etc/systemd/system/nautilus-node.service.d/exchange-${SAFE_VENUE}.conf <<EOF
[Service]
LoadCredentialEncrypted=${CRED_NAME}:$CREDS_DIR/${CRED_NAME}.cred
EOF
    systemctl daemon-reload
    systemctl restart nautilus-node.service
    echo "CRED_SAVED=$CRED_NAME"
    ;;

  start-and-verify)
    emit "health_check_and_handshake" "running"
    systemctl restart nautilus-node.service
    sleep 1
    systemctl is-active --quiet nautilus-node.service
    emit "health_check_and_handshake" "done"
    ;;

  *)
    echo "Usage: $0 {probe|install-deps|deploy-core|setup-systemd|setup-firewall|generate-auth|store-exchange-cred <venue>|start-and-verify}"
    exit 2
    ;;
esac
