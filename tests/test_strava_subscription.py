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

    def test_listing_only_never_creates_a_subscription_even_when_none_exists(self):
        for subscriptions in ([], [{"id": 7, "callback_url": "https://old.example/webhooks/strava"}]):
            client = MagicMock()
            client.get.return_value.json.return_value = subscriptions
            context = MagicMock()
            context.__enter__.return_value = client
            with patch.dict(os.environ, {"STRAVA_CLIENT_ID": "synthetic-id", "STRAVA_CLIENT_SECRET": "synthetic-secret"}, clear=True), patch.object(
                subscribe_webhook, "load_dotenv"
            ), patch.object(subscribe_webhook.httpx, "Client", return_value=context), patch("builtins.print") as output:
                result = subscribe_webhook.main(list_only=True)
            self.assertEqual(result, 0)
            client.get.assert_called_once()
            client.post.assert_not_called()
            client.delete.assert_not_called()
            self.assertNotIn("synthetic-secret", str(output.call_args_list))
            if subscriptions:
                output.assert_any_call("STRAVA_WEBHOOK_SUBSCRIPTION_ID=7")

    def test_subscription_error_does_not_print_a_url_containing_the_client_secret(self):
        import io
        import httpx
        client = MagicMock()
        request = httpx.Request("GET", "https://www.strava.com/api/v3/push_subscriptions?client_secret=do-not-print")
        response = httpx.Response(401, request=request)
        client.get.side_effect = httpx.HTTPStatusError(str(request.url), request=request, response=response)
        context = MagicMock()
        context.__enter__.return_value = client
        error = io.StringIO()
        with patch.dict(os.environ, {"STRAVA_CLIENT_ID": "synthetic-id", "STRAVA_CLIENT_SECRET": "do-not-print"}, clear=True), patch.object(
            subscribe_webhook, "load_dotenv"
        ), patch.object(subscribe_webhook.httpx, "Client", return_value=context), patch("sys.stderr", error):
            result = subscribe_webhook.main(list_only=True)
        self.assertEqual(result, 1)
        self.assertNotIn("do-not-print", error.getvalue())
        client.post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
