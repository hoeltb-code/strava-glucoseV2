from __future__ import annotations

import asyncio
import unittest
from unittest.mock import MagicMock, patch

from fastapi import HTTPException
from sqlalchemy.exc import IntegrityError

import tests.test_env  # noqa: F401

from app.routers import webhooks
from app.settings import settings


def _payload(**overrides):
    values = {
        "aspect_type": "create",
        "object_id": 123456,
        "object_type": "activity",
        "owner_id": 789,
        "subscription_id": 1,
        "event_time": 1700000000,
        "updates": {},
    }
    values.update(overrides)
    return webhooks.StravaWebhookPayload(**values)


class WebhookTests(unittest.TestCase):
    def test_verification_requires_subscribe_mode_and_matching_token(self):
        challenge = asyncio.run(
            webhooks.strava_webhook_verify(
                "subscribe",
                "challenge",
                "test",
            )
        )
        self.assertEqual(challenge.body, b'{"hub.challenge":"challenge"}')
        with self.assertRaises(HTTPException) as error:
            asyncio.run(webhooks.strava_webhook_verify("unsubscribe", "challenge", "test"))
        self.assertEqual(error.exception.status_code, 400)

    def test_webhook_stores_valid_event_without_inline_processing(self):
        db = MagicMock()
        with patch.object(settings, "STRAVA_WEBHOOKS_ENABLED", True), patch.object(
            settings, "STRAVA_WEBHOOK_SUBSCRIPTION_ID", 1
        ), patch("app.routers.webhooks.SessionLocal", return_value=db), patch(
            "app.main.request_activity_enrichment"
        ) as request_enrichment:
            result = asyncio.run(webhooks.webhook_event(_payload()))

        self.assertEqual(result, {"status": "queued"})
        db.add.assert_called_once()
        event = db.add.call_args.args[0]
        self.assertEqual(event.status, "pending")
        self.assertEqual(event.object_id, 123456)
        self.assertEqual(len(event.event_key), 64)
        request_enrichment.assert_not_called()
        db.commit.assert_called_once_with()
        db.close.assert_called_once_with()

    def test_webhook_rejects_unconfigured_subscription(self):
        with patch.object(settings, "STRAVA_WEBHOOKS_ENABLED", True), patch.object(
            settings, "STRAVA_WEBHOOK_SUBSCRIPTION_ID", 22
        ):
            with self.assertRaises(HTTPException) as error:
                asyncio.run(webhooks.webhook_event(_payload()))
        self.assertEqual(error.exception.status_code, 403)

    def test_duplicate_webhook_is_acknowledged_idempotently(self):
        db = MagicMock()
        db.commit.side_effect = IntegrityError("insert", {}, Exception("duplicate"))
        db.query.return_value.filter.return_value.first.return_value = object()
        with patch.object(settings, "STRAVA_WEBHOOKS_ENABLED", True), patch.object(
            settings, "STRAVA_WEBHOOK_SUBSCRIPTION_ID", 1
        ), patch("app.routers.webhooks.SessionLocal", return_value=db):
            result = asyncio.run(webhooks.webhook_event(_payload()))

        self.assertEqual(result, {"status": "duplicate"})
        db.rollback.assert_called_once_with()
        db.close.assert_called_once_with()

    def test_disabled_webhooks_fail_explicitly(self):
        with patch.object(settings, "STRAVA_WEBHOOKS_ENABLED", False):
            with self.assertRaises(HTTPException) as error:
                asyncio.run(webhooks.webhook_event(_payload()))
        self.assertEqual(error.exception.status_code, 503)


if __name__ == "__main__":
    unittest.main()
