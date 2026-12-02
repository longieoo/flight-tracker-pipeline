"""Sinh cặp khóa RSA 2048-bit PKCS#8 ngoài thư mục Git (~/.ssh) cho Snowflake Key-Pair Auth.

Tuyệt đối KHÔNG ghi hoặc in private key ra stdout. Chỉ in đường dẫn và public key 1 dòng.
"""

from __future__ import annotations

import os
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

DEFAULT_KEY_PATH = Path.home() / ".ssh" / "flight_tracker_snowflake_rsa.p8"
DEFAULT_PUB_PATH = Path.home() / ".ssh" / "flight_tracker_snowflake_rsa.pub"


def ensure_rsa_keypair(private_path: Path = DEFAULT_KEY_PATH, public_path: Path = DEFAULT_PUB_PATH) -> tuple[Path, str]:
    private_path.parent.mkdir(parents=True, exist_ok=True)
    if private_path.is_file() and public_path.is_file():
        pub_pem = public_path.read_text(encoding="utf-8")
    else:
        private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        priv_pem = private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        pub_pem_bytes = private_key.public_key().public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        private_path.write_bytes(priv_pem)
        try:
            os.chmod(private_path, 0o600)
        except OSError:
            pass
        public_path.write_bytes(pub_pem_bytes)
        pub_pem = pub_pem_bytes.decode("utf-8")

    # Chuẩn hóa RSA_PUBLIC_KEY 1 dòng sạch (bỏ header/footer PEM) theo chuẩn Snowflake
    lines = [ln.strip() for ln in pub_pem.splitlines() if ln.strip() and not ln.strip().startswith("-----")]
    pub_single_line = "".join(lines)
    return private_path, pub_single_line


if __name__ == "__main__":
    priv_path, pub_one_line = ensure_rsa_keypair()
    print(f"PRIVATE_KEY_PATH={priv_path}")
    print(f"RSA_PUBLIC_KEY={pub_one_line}")
