from __future__ import annotations

import base64
import hashlib
from typing import Optional

from cryptography.fernet import Fernet, InvalidToken

from app.settings import settings


_SECRET_PREFIX = "fernet1:"
_LEGACY_SECRET_PREFIX = "xor1:"


def _fernet() -> Fernet:
    secret = (settings.SECRET_KEY or "").encode("utf-8")
    key = base64.urlsafe_b64encode(hashlib.sha256(b"running-data-plan-secrets:" + secret).digest())
    return Fernet(key)


def encrypt_secret(value: Optional[str]) -> Optional[str]:
    if value in (None, ""):
        return value

    encrypted = _fernet().encrypt(value.encode("utf-8"))
    return _SECRET_PREFIX + encrypted.decode("ascii")


def decrypt_secret(value: Optional[str]) -> Optional[str]:
    if value in (None, ""):
        return value
    if not isinstance(value, str):
        return value
    if value.startswith(_SECRET_PREFIX):
        try:
            return _fernet().decrypt(value[len(_SECRET_PREFIX):].encode("ascii")).decode("utf-8")
        except (InvalidToken, UnicodeDecodeError, ValueError) as exc:
            raise ValueError("Le secret chiffré est invalide ou la clé a changé.") from exc

    if not value.startswith(_LEGACY_SECRET_PREFIX):
        return value

    encoded = value[len(_LEGACY_SECRET_PREFIX):]
    try:
        encrypted = base64.urlsafe_b64decode(encoded.encode("ascii"))
    except (UnicodeEncodeError, ValueError) as exc:
        raise ValueError("Le secret chiffré historique est invalide.") from exc
    key = hashlib.sha256((settings.SECRET_KEY or "").encode("utf-8")).digest()
    payload = bytes(b ^ key[i % len(key)] for i, b in enumerate(encrypted))
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("Le secret chiffré historique est invalide.") from exc
