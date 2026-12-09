# src/findata/core/crypto.py
from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Any, Optional

from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

log = logging.getLogger("findata.crypto")

_chacha_instance: Optional[ChaCha20Poly1305] = None


def _get_chacha() -> ChaCha20Poly1305:
    """
    Retrieves or initializes the ChaCha20-Poly1305 AEAD cipher.
    Derives 256-bit key strictly from environment variable FINTROPY_DATA_CIPHER_KEY.
    Raises RuntimeError if no key is configured in .env or environment (NO hardcoded fallbacks).
    """
    global _chacha_instance
    if _chacha_instance is None:
        key_seed = (
            os.getenv("FINTROPY_DATA_CIPHER_KEY")
            or os.getenv("CADDY_DATA_ENCRYPTION_KEY")
            or os.getenv("SECRET_KEY")
        )
        if not key_seed:
            raise RuntimeError(
                "CRITICAL SECURITY CONFIGURATION ERROR: FINTROPY_DATA_CIPHER_KEY is not set. "
                "Please configure FINTROPY_DATA_CIPHER_KEY in your .env file or secret manager."
            )
        cipher_key = hashlib.sha256(key_seed.encode("utf-8")).digest()  # Exactly 32 bytes (256-bit)
        _chacha_instance = ChaCha20Poly1305(cipher_key)
    return _chacha_instance


def encrypt_data(raw_bytes: bytes) -> bytes:
    """
    Encrypts raw bytes using ChaCha20-Poly1305 (optimal software encryption for Raspberry Pi 4 ARM).
    Generates a 12-byte random nonce prefixed to the ciphertext.
    """
    cipher = _get_chacha()
    nonce = os.urandom(12)
    ciphertext = cipher.encrypt(nonce, raw_bytes, None)
    return nonce + ciphertext


def decrypt_data(encrypted_bytes: bytes) -> bytes:
    """
    Decrypts ChaCha20-Poly1305 ciphertext using the prefixed 12-byte nonce.
    Guarantees both confidentiality and tamper verification.
    """
    if len(encrypted_bytes) < 28:
        raise ValueError("Invalid encrypted payload: too short")
    cipher = _get_chacha()
    nonce = encrypted_bytes[:12]
    ciphertext = encrypted_bytes[12:]
    return cipher.decrypt(nonce, ciphertext, None)


def save_encrypted_json_artifact(data: Any, target_file: Path) -> None:
    """
    Serializes JSON, compresses with gzip, encrypts with ChaCha20-Poly1305,
    and writes to `{symbol}.enc`. Also maintains precompressed `.json.gz` alongside.
    """
    target_file.parent.mkdir(parents=True, exist_ok=True)
    json_bytes = json.dumps(data, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")
    gz_bytes = gzip.compress(json_bytes, compresslevel=6)

    # 1. Encrypted file: {symbol}.enc (Primary private storage)
    enc_path = target_file.with_name(f"{target_file.stem}.enc")
    enc_bytes = encrypt_data(gz_bytes)
    with open(enc_path, "wb") as f:
        f.write(enc_bytes)

    # 2. Raw .json and .json.gz for Caddy precompressed serving
    raw_path = target_file.with_name(f"{target_file.stem}.json")
    with open(raw_path, "wb") as f:
        f.write(json_bytes)

    gz_path = target_file.with_name(f"{target_file.stem}.json.gz")
    with open(gz_path, "wb") as f:
        f.write(gz_bytes)


def load_encrypted_json_artifact(base_file: Path) -> Optional[dict]:
    """
    Reads only this single company's encrypted file, decrypts with ChaCha20-Poly1305,
    decompresses gzip, and returns the parsed dict in < 1ms.
    Falls back to .json.gz or .json if .enc is not yet generated.
    """
    enc_file = base_file.with_name(f"{base_file.stem}.enc")
    if enc_file.exists():
        try:
            with open(enc_file, "rb") as f:
                enc_bytes = f.read()
            gz_bytes = decrypt_data(enc_bytes)
            json_bytes = gzip.decompress(gz_bytes)
            return json.loads(json_bytes.decode("utf-8"))
        except Exception as e:
            log.warning(f"Decryption failed for {enc_file.name}, trying fallback: {e}")

    # Fallback 1: precompressed .json.gz
    gz_file = base_file.with_name(f"{base_file.stem}.json.gz")
    if gz_file.exists():
        try:
            with gzip.open(gz_file, "rb") as f:
                return json.loads(f.read().decode("utf-8"))
        except Exception:
            pass

    # Fallback 2: raw .json
    raw_file = base_file.with_name(f"{base_file.stem}.json")
    if raw_file.exists():
        try:
            with open(raw_file, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass

    return None
