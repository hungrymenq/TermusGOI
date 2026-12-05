"""Генерация одноразовых ключей для тестов импорта SSH."""

import base64
import hashlib
import hmac
import os
from pathlib import Path
import shutil
import subprocess
import sys
import textwrap

from cryptography.hazmat.primitives import serialization as ser
from cryptography.hazmat.primitives.asymmetric import dsa, rsa
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

PASSWORD = b"fixture-passphrase"
DESTINATION = Path(__file__).resolve().parents[1] / ".test-keys"


def ssh_string(value):
    return len(value).to_bytes(4, "big") + value


def ssh_integer(value):
    return ssh_string(value.to_bytes((value.bit_length() + 8) // 8, "big"))


def putty_v2(numbers, public, password):
    """Записывает тестовый контейнер PPK v2 по формату PuTTY."""
    comment = b"TermusGOI fixture"
    encryption = b"aes256-cbc" if password else b"none"
    private = b"".join(
        ssh_integer(part)
        for part in (numbers.d, numbers.p, numbers.q, numbers.iqmp)
    )
    ciphertext = private
    if password:
        private += os.urandom((-len(private)) % 16)
        key = b"".join(
            hashlib.sha1(i.to_bytes(4, "big") + password).digest()
            for i in range(2)
        )[:32]
        cipher = Cipher(algorithms.AES(key), modes.CBC(bytes(16))).encryptor()
        ciphertext = cipher.update(private) + cipher.finalize()
    mac_key = hashlib.sha1(b"putty-private-key-file-mac-key" + password).digest()
    mac_data = b"".join(
        ssh_string(part)
        for part in (b"ssh-rsa", encryption, comment, public, private)
    )
    mac = hmac.new(mac_key, mac_data, hashlib.sha1).hexdigest()
    pub_lines = textwrap.wrap(base64.b64encode(public).decode("ascii"), 64)
    private_lines = textwrap.wrap(base64.b64encode(ciphertext).decode("ascii"), 64)
    return "\n".join([
        "PuTTY-User-Key-File-2: ssh-rsa",
        f"Encryption: {encryption.decode()}",
        f"Comment: {comment.decode()}",
        f"Public-Lines: {len(pub_lines)}",
        *pub_lines,
        f"Private-Lines: {len(private_lines)}",
        *private_lines,
        f"Private-MAC: {mac}",
        "",
    ]).encode("ascii")


def find_openssl():
    command = shutil.which("openssl")
    if command:
        return command
    if os.name == "nt":
        git = shutil.which("git")
        if git:
            candidate = Path(git).resolve().parents[1] / "usr/bin/openssl.exe"
            if candidate.is_file():
                return str(candidate)
    raise SystemExit("Для тестовых контейнеров PKCS#1 нужен OpenSSL в PATH.")


def main():
    openssl = find_openssl()
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public = key.public_key().public_bytes(ser.Encoding.OpenSSH, ser.PublicFormat.OpenSSH)
    files = {"rsa.pub": public + b"\n"}
    for name, encoding, fmt in (
        ("pkcs1", ser.Encoding.PEM, ser.PrivateFormat.TraditionalOpenSSL),
        ("pkcs8", ser.Encoding.PEM, ser.PrivateFormat.PKCS8),
        ("openssh", ser.Encoding.PEM, ser.PrivateFormat.OpenSSH),
    ):
        files[f"rsa-{name}.pem"] = key.private_bytes(encoding, fmt, ser.NoEncryption())
        files[f"rsa-{name}-encrypted.pem"] = key.private_bytes(
            encoding, fmt, ser.BestAvailableEncryption(PASSWORD)
        )
    for bits in (128, 192):
        files[f"rsa-pkcs1-aes{bits}.pem"] = subprocess.run(
            [openssl, "rsa", "-traditional", f"-aes{bits}", "-passout",
             "env:TERMUSGOI_TEST_PASSPHRASE"],
            input=files["rsa-pkcs1.pem"],
            env={**os.environ, "TERMUSGOI_TEST_PASSPHRASE": PASSWORD.decode("ascii")},
            stdout=subprocess.PIPE,
            check=True,
        ).stdout
    public_blob = base64.b64decode(public.split()[1])
    files["rsa-putty.ppk"] = putty_v2(key.private_numbers(), public_blob, b"")
    files["rsa-putty-encrypted.ppk"] = putty_v2(key.private_numbers(), public_blob, PASSWORD)
    files["dsa.pem"] = dsa.generate_private_key(key_size=1024).private_bytes(
        ser.Encoding.PEM, ser.PrivateFormat.TraditionalOpenSSL, ser.NoEncryption()
    )
    DESTINATION.mkdir(mode=0o700, exist_ok=True)
    for name, contents in files.items():
        with open(DESTINATION / name, "wb", opener=private_file) as output:
            output.write(contents)
    print("Одноразовые ключи SSH подготовлены для тестов.")


def private_file(path, flags):
    return os.open(path, flags, 0o600)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    main()
