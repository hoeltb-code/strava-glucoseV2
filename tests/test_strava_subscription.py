import os
import unittest
from unittest.mock import MagicMock, patch

from scripts import subscribe_webhook


class StravaSubscriptionTests(unittest.TestCase):
    def test_existing_different_subscription_is_never_deleted_or_replaced(self):
        response = MagicMock()
        response.json.return_value = [{"id": 7, "callback_url": "https://old.example/webhooks/strava"}]
        client = MagicMock()
        client.get.return_value = response
        client_context = MagicMock()
        client_context.__enter__.return_value = client
        client_context.__exit__.return_value = None

        with patch.dict(
            os.environ,
            {
                "STRAVA_CLIENT_ID": "id",
                "STRAVA_CLIENT_SECRET": "secret",
                "STRAVA_VERIFY_TOKEN": "verify",
                "CALLBACK_URL": "https://new.example/webhooks/strava",
            },
            clear=True,
        ), patch("scripts.subscribe_webhook.httpx.Client", return_value=client_context):
            result = subscribe_webhook.main()

        self.assertEqual(result, 3)
        client.post.assert_not_called()
        client.delete.assert_not_called()


if __name__ == "__main__":
    unittest.main()
