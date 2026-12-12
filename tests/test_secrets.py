import base64
import hashlib
import unittest
from unittest.mock import patch

import tests.test_env  # noqa: F401

from app.secrets import decrypt_secret, encrypt_secret
from app.settings import settings


class SecretEncryptionTests(unittest.TestCase):
    def test_new_secrets_use_authenticated_encryption(self):
        plaintext = "credential-that-must-not-be-stored"

        encrypted = encrypt_secret(plaintext)

        self.assertTrue(encrypted.startswith("fernet1:"))
        self.assertNotIn(plaintext, encrypted)
        self.assertEqual(decrypt_secret(encrypted), plaintext)

    def test_legacy_xor_values_remain_readable(self):
        plaintext = "legacy-secret"
        key = hashlib.sha256(settings.SECRET_KEY.encode("utf-8")).digest()
        ciphertext = bytes(value ^ key[index % len(key)] for index, value in enumerate(plaintext.encode("utf-8")))
        stored_value = "xor1:" + base64.urlsafe_b64encode(ciphertext).decode("ascii")

        self.assertEqual(decrypt_secret(stored_value), plaintext)

    def test_wrong_key_fails_closed_for_new_secrets(self):
        encrypted = encrypt_secret("private-value")

        with patch.object(settings, "SECRET_KEY", "a-different-key"):
            with self.assertRaises(ValueError):
                decrypt_secret(encrypted)


if __name__ == "__main__":
    unittest.main()
