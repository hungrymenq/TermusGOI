# Тестовые ключи SSH

Из корня проекта выполните `python client/tools/generate-ssh-test-keys.py`.
Скрипт требует Python с пакетами `cryptography` и `bcrypt`, а также OpenSSL. Он создаёт одноразовые
ключи в игнорируемом каталоге `client/.test-keys/` и сохраняет покрытие форматов
PKCS#1, PKCS#8, OpenSSH и PuTTY v2, а также отказа на DSA.
