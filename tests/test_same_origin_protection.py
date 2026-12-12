import unittest

import tests.test_env  # noqa: F401

from fastapi.testclient import TestClient

from app.main import app


class SameOriginProtectionTests(unittest.TestCase):
    def test_public_organizer_quote_rejects_cross_origin(self):
        with TestClient(app) as client:
            response = client.post(
                "/ui/gps-3d-studio-organizer/quote",
                data={"name": "Organizer", "email": "orga@example.test", "race": "Trail", "message": "Informations"},
                headers={"origin": "https://attacker.example"},
            )
        self.assertEqual(response.status_code, 403)
        self.assertIn("cross-origin", response.text)

    def test_cross_origin_browser_mutation_is_rejected(self):
        client = TestClient(app)
        try:
            response = client.post(
                "/ui/forgot-password",
                data={"email": "runner@example.test"},
                headers={"origin": "https://attacker.example"},
            )
        finally:
            client.close()

        self.assertEqual(response.status_code, 403)
        self.assertIn("cross-origin", response.text)


if __name__ == "__main__":
    unittest.main()
