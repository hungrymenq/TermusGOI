# Развёртывание ядра на VPS

## Первичная установка

Понадобится VPS с Debian 13 и systemd, SSH-доступ администратора с `sudo -n`, исходящий HTTPS для GitHub, Rustup и PyPI. Для Python-стратегий предусмотрен Python 3.13–3.15. На свежем VPS UFW разрешает входящий SSH по указанному TCP-порту и QUIC по указанному UDP-порту. Если уже есть правила UFW, они сохраняются. При наличии сетевого экрана у провайдера разрешите те же порты на нём.

В Git Bash или Linux выполните команду из корня клона.

```bash
ssh -p 22 admin@vps.example 'sudo -n bash -s -- https://github.com/hungrymenq/TermusGOI.git 7443 22' < deploy/install-server.sh
```

Для PowerShell используйте конвейер.

```powershell
Get-Content -Raw deploy/install-server.sh | ssh -p 22 admin@vps.example 'tr -d "\r" | sudo -n bash -s -- https://github.com/hungrymenq/TermusGOI.git 7443 22'
```

Укажите фактический SSH-порт в обоих местах. Если `sudo` требует пароль, сперва скопируйте скрипт на VPS, затем запустите его с `sudo` в обычной SSH-сессии.

| Путь | Назначение |
|---|---|
| `/opt/termusgoi/repo` | Клон `main` с каталогами `server/`, `proto/` и `deploy/` |
| `/opt/termusgoi/build` | Rustup, кэш Cargo и окружение Python пользователя `termusgoi-build` |
| `/opt/termusgoi/releases` | Собранные бинарники по SHA коммита |
| `/opt/termusgoi/current` | Указатель на активную сборку |
| `/etc/termusgoi/bridge.env` | Режим и адрес прослушивания |
| `/etc/termusgoi/auth.env` | Контрольное значение токена для systemd |
| `/etc/termusgoi/client-token` | Токен для клиента, доступный администратору VPS |
| `/var/lib/nautilus-bridge` | Данные и TLS-материалы процесса |

## Подключение клиента

Получите параметры подключения в SSH-сессии.

```bash
sudo cat /etc/termusgoi/client-token
sudo -u termusgoi /opt/termusgoi/current/nautilus-bridge print-cert --data-dir /var/lib/nautilus-bridge
sudo systemctl status nautilus-bridge.service
```

Передайте MoonTerminal адрес VPS, порт UDP, токен и показанный отпечаток `CERT-B3:`. Проверьте, что настройки клиента используют режим Nautilus. При первом запуске режим `sim` предоставляет синтетические рынки и Rust-стратегию EMA. Python-окружение находится в `/opt/termusgoi/build/venv` и используется для отдельных сценариев NautilusTrader.

## Обновление и откат

```bash
sudo /usr/local/sbin/termusgoi-update
sudo journalctl -t termusgoi-update -n 40
sudo journalctl -u nautilus-bridge.service -n 60
```

Сценарий выполняет `git pull --ff-only origin main`, использует `cargo build --locked --release` и переключает бинарник только после сборки. Python-зависимости обновляются при изменении `requirements.txt`. Успех означает, что systemd запустил процесс и тот открыл настроенный UDP-порт. Если новая версия не открыла сокет, сценарий возвращает предыдущую сборку и завершает работу с ошибкой.

Для ручного отката выберите предыдущий рабочий SHA в журнале или истории `main`.

```bash
git -C /opt/termusgoi/repo log -10 --oneline origin/main
sudo /usr/local/sbin/termusgoi-update --revision ВСТАВЬТЕ_ПОЛНЫЙ_SHA
```

Обычный вызов без аргументов снова обновит сервер до текущей `main`. Изменения установщика и unit-файла применяются повторной установкой. Конфигурация и TLS-материалы сохраняются.

## GitHub Actions

Сборка запускается на каждый push и сохраняет бинарники на семь дней. Развёртывание запускается после успешной сборки `main`. При ручном запуске оно также проверяет успешную сборку указанного коммита. Если к моменту входа по SSH в `main` уже появился более новый коммит, VPS пропускает устаревшее развёртывание.

Для включения автоматического развёртывания администратор:

1. Устанавливает мост на VPS и создаёт отдельного пользователя SSH для Actions.
2. Добавляет его публичный ключ в `authorized_keys` и через `visudo -f /etc/sudoers.d/termusgoi-ci` разрешает одну команду. Пример для пользователя `termusgoi-ci`.

   ```sudoers
   termusgoi-ci ALL=(root) NOPASSWD: /usr/local/sbin/termusgoi-update ^--verified-main [0-9a-f]{40}$
   ```

3. Создаёт в GitHub среду `vps` и добавляет в её секреты `VPS_SSH_PRIVATE_KEY` и `VPS_SSH_KNOWN_HOSTS`. Запись `known_hosts` сверяется с отпечатком ключа VPS по доверенному каналу. Для нестандартного порта используется запись вида `[vps.example]:2222`.
4. Добавляет переменные репозитория `VPS_HOST`, `VPS_USER`, при необходимости `VPS_PORT` и устанавливает `VPS_DEPLOY_ENABLED=true`.

Хост, порт, запуск и журнал проверяются на VPS после успешного выполнения workflow `Развёртывание на VPS`.
