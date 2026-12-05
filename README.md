# TermusGOI

Торговый терминал MoonTerminal и серверный мост к NautilusTrader. Клиент на Rust/GPUI работает под Windows. Сервер `nautilus-bridge` работает под Linux и обменивается с клиентом по QUIC.

- [Архитектура](docs/architecture.md)
- [Карта кода и сообщений](docs/code-index.md)
- [Установка, обслуживание и настройка GitHub Actions](docs/deployment.md)

## Сборка и проверка

Установите [Rustup](https://rustup.rs/) и Git LFS. Для клиента под Windows нужны Visual Studio Build Tools с компонентом разработки классических приложений на C++ и Windows SDK. Команды выполняются из корня проекта. Для ручной сборки через `--manifest-path` Rust указан явно, поскольку Rustup ищет `rust-toolchain.toml` от текущего каталога.

```powershell
git lfs install
git lfs pull
rustup toolchain install 1.100.0
cargo +1.100.0 check --locked --manifest-path client/Cargo.toml --workspace
cargo +1.100.0 test --locked --manifest-path server/Cargo.toml -p nautilus-bridge --test e2e_sim_quic
```

Для тестов `moon-remote` потребуются OpenSSL, `sh` из Git for Windows и одноразовые ключи. Укажите каталог Git в команде, если он отличается от стандартного.

```powershell
python -m pip install cryptography bcrypt
python client/tools/generate-ssh-test-keys.py
$env:Path += ';C:\Program Files\Git\usr\bin'
cargo +1.100.0 test --locked --manifest-path client/Cargo.toml -p moon-remote --lib
```

## Развёртывание (Deployment)

Первичная установка на VPS с Debian 13, SSH и настроенным `sudo -n`. Выполните из клона проекта в Git Bash или Linux. Замените `admin@vps.example` и укажите фактический SSH-порт в обоих местах. Команда запускает мост в симуляции.

```bash
ssh -p 22 admin@vps.example 'sudo -n bash -s -- https://github.com/hungrymenq/TermusGOI.git 7443 22' < deploy/install-server.sh
```

Обновление из `main` выполняется одной командой. Сценарий подтянет изменения, соберёт сервер с текущим кэшем Cargo и перезапустит службу.

```bash
ssh -p 22 admin@vps.example 'sudo -n /usr/local/sbin/termusgoi-update'
```

Для отката укажите полный SHA предыдущего рабочего коммита из истории `main`. Сценарий переключит исходники на него, соберёт бинарник и проверит запуск.

```bash
ssh -p 22 admin@vps.example 'sudo -n /usr/local/sbin/termusgoi-update --revision ВСТАВЬТЕ_ПОЛНЫЙ_SHA'
```

После установки получите токен и отпечаток TLS командами из [инструкции развёртывания](docs/deployment.md#подключение-клиента). Журнал службы доступен через `sudo journalctl -u nautilus-bridge.service -f`.

## Исходные проекты

Клиент основан на [MoonTerminal](https://github.com/Moonbot-Tech/MoonTerminal). Cargo получает [MoonUI](https://github.com/Moonbot-Tech/MoonUI) и [MoonProtoBeta](https://github.com/Moonbot-Tech/MoonProtoBeta) по ревизиям из `client/Cargo.lock`. Rust-крейты NautilusTrader загружаются из [закреплённой ревизии](https://github.com/nautechsystems/nautilus_trader/tree/f6a4b0647e10c973e11ca21c2938199518232b75) под лицензией [LGPL-3.0-only](https://github.com/nautechsystems/nautilus_trader/blob/f6a4b0647e10c973e11ca21c2938199518232b75/LICENSE). Условия использования шрифтов находятся рядом с ними в [каталоге ресурсов](client/crates/moon-tg/assets/fonts/).

Демо-архив MoonBot содержит настройки и стратегии. Если отдельному узлу MoonBot нужна лицензия, установите свой ключ на самом узле.
