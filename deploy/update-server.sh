#!/usr/bin/env bash
set -euo pipefail
umask 022

base=/opt/termusgoi
checkout=$base/repo
build_user=termusgoi-build
build_home=$base/build
target=$build_home/target
config_dir=/etc/termusgoi
unit=nautilus-bridge.service
current=$base/current

log() { printf '%s\n' "$*"; logger -t termusgoi-update -- "$*"; }
fail() { log "$*" >&2; exit 1; }

[[ $EUID == 0 ]] || fail "Запустите обновление через sudo."
trap 'log "Обновление прервалось на строке $LINENO."' ERR
exec 9>"$base/update.lock"
flock -n 9 || fail "Уже выполняется обновление TermusGOI."

mode=${1:-}
case "$mode" in
    '') [[ $# == 0 ]] || fail "Неожиданные аргументы." ;;
    --install) [[ $# == 1 ]] || fail "Неожиданные аргументы." ;;
    --revision|--verified-main)
        [[ $# == 2 && $2 =~ ^[0-9a-f]{40}$ ]] || fail "Укажите полный SHA коммита."
        ;;
    *) fail "Использование: termusgoi-update [--revision SHA | --verified-main SHA]" ;;
esac

as_builder() {
    runuser -u "$build_user" -- env HOME="$build_home" CARGO_TARGET_DIR="$target" \
        PATH="$build_home/.cargo/bin:/usr/bin:/bin" CARGO_NET_GIT_FETCH_WITH_CLI=true "$@"
}

source_git() { as_builder git -C "$checkout" "$@"; }

if [[ -n $(source_git status --porcelain --untracked-files=no) ]]; then
    fail "В рабочей копии есть изменённые отслеживаемые файлы."
fi
source_git fetch --prune origin main
remote_sha=$(source_git rev-parse refs/remotes/origin/main)
if [[ $mode == --verified-main && $2 != "$remote_sha" ]]; then
    log "Коммит $2 уже уступил место $remote_sha в origin/main."
    exit 0
fi

if [[ $mode == --revision ]]; then
    source_git merge-base --is-ancestor "$2" "$remote_sha" \
        || fail "Запрошенный коммит отсутствует в истории origin/main."
    source_git switch --detach "$2"
else
    source_git switch main
    source_git pull --ff-only origin main
    if [[ $mode == --verified-main && $(source_git rev-parse HEAD) != "$2" ]]; then
        log "Во время обновления появился более новый коммит main."
        exit 0
    fi
fi
revision=$(source_git rev-parse HEAD)
if [[ $mode != --revision && $revision != $(source_git rev-parse refs/remotes/origin/main) ]]; then
    fail "Локальная main разошлась с origin/main."
fi

old=$(readlink "$current" || true)
release=$base/releases/$revision
if [[ $mode != --install && $old == "$release" ]] && systemctl is-active --quiet "$unit"; then
    log "Коммит $revision уже запущен."
    exit 0
fi

log "Собираю $revision в release."
(
    cd "$checkout/server"
    channel=$(python3 -c 'import tomllib; print(tomllib.load(open("rust-toolchain.toml", "rb"))["toolchain"]["channel"])')
    as_builder rustup toolchain install "$channel" --profile minimal
    as_builder cargo build --locked --release -p nautilus-bridge
)
install -d -m 0755 "$release"
install -m 0755 "$target/release/nautilus-bridge" "$release/nautilus-bridge.new"
mv -Tf "$release/nautilus-bridge.new" "$release/nautilus-bridge"
runuser -u termusgoi -- "$release/nautilus-bridge" --help >/dev/null

if [[ $mode == --install && ! -s $config_dir/auth.env ]]; then
    auth=$(runuser -u termusgoi -- "$release/nautilus-bridge" gen-token)
    (umask 077
        sed -n 's/^AUTH_TOKEN=//p' <<<"$auth" > "$config_dir/client-token.tmp"
        sed -n 's/^TOKEN_DIGEST=/NAUTILUS_BRIDGE_TOKEN_DIGEST=/p' <<<"$auth" \
            > "$config_dir/auth.env.tmp"
    )
    [[ -s $config_dir/client-token.tmp && -s $config_dir/auth.env.tmp ]] \
        || fail "Мост не выдал токен подключения."
    mv -f "$config_dir/client-token.tmp" "$config_dir/client-token"
    mv -f "$config_dir/auth.env.tmp" "$config_dir/auth.env"
    unset auth
fi
[[ -s $config_dir/auth.env ]] || fail "Сначала выполните первичную установку сервера."

requirements=$checkout/server/strategies/requirements.txt
requirements_hash=$(sha256sum "$requirements" | cut -d ' ' -f1)
venv=$build_home/venv
if [[ ! -x $venv/bin/python || ! -f $venv/requirements.sha256 ]] ||
    [[ $(cat "$venv/requirements.sha256") != "$requirements_hash" ]]; then
    as_builder python3 -m venv "$venv"
    as_builder "$venv/bin/python" -m pip install --only-binary=:all: -r "$requirements"
    as_builder tee "$venv/requirements.sha256" <<<"$requirements_hash" >/dev/null
fi

activate() {
    ln -sfn -- "$1" "$base/current.next"
    mv -Tf -- "$base/current.next" "$current"
}

healthy() {
    local bind pid port
    bind=$(sed -n 's/^NAUTILUS_BIND=//p' "$config_dir/bridge.env")
    port=${bind##*:}
    [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || return 1
    for (( attempt = 0; attempt < 30; attempt++ )); do
        if systemctl is-active --quiet "$unit"; then
            pid=$(systemctl show -p MainPID --value "$unit")
            if [[ $pid =~ ^[1-9][0-9]*$ ]] &&
                ss -H -l -u -n -p "sport = :$port" | grep -F "pid=$pid," >/dev/null; then
                return 0
            fi
        fi
        sleep 1
    done
    return 1
}

activate "$release"
if systemctl restart "$unit" && healthy; then
    log "Служба запущена на коммите $revision."
    exit 0
fi

if [[ -n $old && $old != "$release" ]]; then
    log "Новая версия не открыла UDP-сокет. Возвращаю $(basename "$old")."
    activate "$old"
    if ! systemctl restart "$unit" || ! healthy; then
        fail "Предыдущая версия не запустилась. Проверьте journalctl."
    fi
else
    systemctl stop "$unit"
fi
fail "Развёртывание $revision завершилось ошибкой. Журнал: journalctl -u $unit."
