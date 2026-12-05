#!/usr/bin/env bash
set -euo pipefail
umask 022

repo_url=${1:-https://github.com/hungrymenq/TermusGOI.git}
bridge_port=${2:-7443}
ssh_port=${3:-22}
base=/opt/termusgoi
checkout=$base/repo
build_user=termusgoi-build
build_home=$base/build
config_dir=/etc/termusgoi

fail() { printf '%s\n' "$*" >&2; exit 1; }

[[ $EUID == 0 ]] || fail "Запустите установку через sudo."
[[ -d /run/systemd/system ]] || fail "Требуется запущенный systemd."
[[ $# -le 3 ]] || fail "Использование: install-server.sh [URL] [порт_QUIC] [порт_SSH]"
for port in "$bridge_port" "$ssh_port"; do
    if [[ ! $port =~ ^[1-9][0-9]{0,4}$ ]] || (( port > 65535 )); then
        fail "Недопустимый порт: $port"
    fi
done
case "$repo_url" in
    https://github.com/*) ;;
    *) fail "Укажите HTTPS-адрес репозитория GitHub." ;;
esac

if [[ -f $config_dir/bridge.env ]] &&
    ! grep -Fxq "NAUTILUS_BIND=0.0.0.0:$bridge_port" "$config_dir/bridge.env"; then
    fail "Порт QUIC отличается от текущей конфигурации $config_dir/bridge.env."
fi

printf '%s\n' "Устанавливаю системные зависимости."
apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y \
    build-essential ca-certificates clang cmake curl git iproute2 \
    libclang-dev libssl-dev pkg-config python3 python3-venv ufw util-linux
python3 -c 'import sys; sys.exit(not ((3, 13) <= sys.version_info[:2] < (3, 16)))' \
    || fail "Для стратегий требуется Python 3.13–3.15. Подходит Debian 13."

install -d -m 0755 "$base" "$base/releases"
install -d -m 0700 "$config_dir"
if ! id "$build_user" >/dev/null 2>&1; then
    useradd --system --user-group --home-dir "$build_home" --shell /usr/sbin/nologin "$build_user"
fi
if ! id termusgoi >/dev/null 2>&1; then
    useradd --system --user-group --no-create-home --home-dir /var/lib/nautilus-bridge \
        --shell /usr/sbin/nologin termusgoi
fi
install -d -o "$build_user" -g "$build_user" -m 0700 "$build_home"

as_builder() {
    runuser -u "$build_user" -- env HOME="$build_home" \
        PATH="$build_home/.cargo/bin:/usr/bin:/bin" CARGO_NET_GIT_FETCH_WITH_CLI=true "$@"
}

if [[ ! -d $checkout/.git ]]; then
    install -d -o "$build_user" -g "$build_user" -m 0755 "$checkout"
    as_builder git clone --filter=blob:none --no-checkout --single-branch --branch main \
        "$repo_url" "$checkout"
    as_builder git -C "$checkout" sparse-checkout set server proto deploy
    as_builder git -C "$checkout" checkout main
else
    as_builder git -C "$checkout" sparse-checkout set server proto deploy
    [[ $(as_builder git -C "$checkout" remote get-url origin) == "$repo_url" ]] \
        || fail "Адрес origin существующего клона отличается."
    as_builder git -C "$checkout" switch main
    as_builder git -C "$checkout" pull --ff-only origin main
fi

if [[ ! -x $build_home/.cargo/bin/rustup ]]; then
    installer=$(mktemp)
    trap 'rm -f -- "$installer"' EXIT
    curl --fail --silent --show-error --location --proto '=https' https://sh.rustup.rs \
        --output "$installer"
    chmod 0644 "$installer"
    as_builder sh "$installer" -y --no-modify-path --profile minimal --default-toolchain none
    rm -f -- "$installer"
    trap - EXIT
fi

if [[ ! -f $config_dir/bridge.env ]]; then
    (umask 077; printf 'NAUTILUS_BIND=0.0.0.0:%s\nNAUTILUS_MODE=sim\n' "$bridge_port" \
        > "$config_dir/bridge.env")
fi
install -m 0644 "$checkout/deploy/systemd/nautilus-bridge.service" \
    /etc/systemd/system/nautilus-bridge.service
install -m 0755 "$checkout/deploy/update-server.sh" /usr/local/sbin/termusgoi-update
systemctl daemon-reload
systemctl enable nautilus-bridge.service

ufw allow "$ssh_port/tcp" comment 'SSH'
ufw allow "$bridge_port/udp" comment 'TermusGOI QUIC'
ufw default deny incoming
ufw default allow outgoing
ufw --force enable

/usr/local/sbin/termusgoi-update --install
printf '%s\n' \
    "Токен клиента доступен через sudo cat $config_dir/client-token." \
    "Отпечаток TLS: sudo -u termusgoi /opt/termusgoi/current/nautilus-bridge print-cert --data-dir /var/lib/nautilus-bridge" \
    "Журнал: sudo journalctl -u nautilus-bridge.service -f"
