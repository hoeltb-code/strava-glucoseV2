from __future__ import annotations

import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import tests.test_env  # noqa: F401

from app.database import Base
from app.models import StravaToken, User
from app.secrets import decrypt_secret
from app.strava_client import (
    STRAVA_OAUTH_REVOKE_URL,
    StravaClient,
    StravaRateLimitError,
)


class StravaClientTests(unittest.TestCase):
    def test_revoke_authorization_calls_strava_before_deleting_tokens(self):
        import httpx
        from app.settings import settings
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        Base.metadata.create_all(engine)
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        with factory.begin() as db:
            db.add(User(id=42, email="test@example.test", password_hash="unused"))
            db.add(StravaToken(user_id=42, athlete_id=4242, access_token="access", refresh_token="refresh-token", expires_at=1))
        fake = AsyncMock()
        fake.__aenter__.return_value = fake
        async def provider(*args, **kwargs):
            with factory() as db:
                self.assertEqual(db.query(StravaToken).count(), 1)
            return httpx.Response(200)
        fake.post = AsyncMock(side_effect=provider)
        with patch("app.strava_client.SessionLocal", factory), patch("app.strava_revocations.httpx.AsyncClient", return_value=fake):
            self.assertTrue(asyncio.run(StravaClient(user_id=42).revoke_authorization()))
        fake.post.assert_awaited_once_with(STRAVA_OAUTH_REVOKE_URL,
            auth=(str(settings.STRAVA_CLIENT_ID), str(settings.STRAVA_CLIENT_SECRET)),
            data={"token": "refresh-token", "token_type_hint": "refresh_token"}, timeout=15.0)
        with factory() as db:
            self.assertEqual(db.query(StravaToken).count(), 0)

    def test_rate_limit_error_parses_retry_after_seconds(self):
        response = SimpleNamespace(
            headers={"Retry-After": "45"},
            request=MagicMock(),
        )
        error = StravaRateLimitError(response)
        self.assertEqual(error.retry_after_seconds, 45.0)

    def test_rate_limit_error_parses_http_date(self):
        retry_at = datetime.now(timezone.utc) + timedelta(seconds=60)
        response = SimpleNamespace(
            headers={"Retry-After": retry_at.strftime("%a, %d %b %Y %H:%M:%S GMT")},
            request=MagicMock(),
        )
        error = StravaRateLimitError(response)
        self.assertGreaterEqual(error.retry_after_seconds, 0)
        self.assertLessEqual(error.retry_after_seconds, 61)

    def test_refresh_lease_is_exclusive_across_database_sessions(self):
        engine = create_engine("sqlite://")
        try:
            Base.metadata.create_all(engine)
            session_factory = sessionmaker(bind=engine, expire_on_commit=False)
            db = session_factory()
            db.add(User(id=42, email="refresh@example.test", password_hash="unused"))
            db.flush()
            db.add(
                StravaToken(
                    user_id=42,
                    athlete_id=4242,
                    access_token="access",
                    refresh_token="refresh",
                    expires_at=0,
                )
            )
            db.commit()
            db.close()

            client = StravaClient(user_id=42)
            with patch("app.strava_client.SessionLocal", session_factory), patch(
                "app.strava_client.TOKEN_REFRESH_WAIT_SECONDS", 0
            ):
                asyncio.run(client._acquire_refresh_lease("owner-one"))
                with self.assertRaises(TimeoutError):
                    asyncio.run(client._acquire_refresh_lease("owner-two"))
                client._release_refresh_lease("owner-one")

            db = session_factory()
            token = db.query(StravaToken).filter_by(user_id=42).one()
            self.assertIsNone(token.refresh_lock_owner)
            self.assertIsNone(token.refresh_lock_until)
            db.close()
        finally:
            engine.dispose()

    def test_strava_tokens_are_encrypted_at_rest_and_decrypted_for_requests(self):
        engine = create_engine("sqlite://")
        try:
            Base.metadata.create_all(engine)
            session_factory = sessionmaker(bind=engine, expire_on_commit=False)
            db = session_factory()
            db.add(User(id=43, email="encrypted@example.test", password_hash="unused"))
            db.commit()
            client = StravaClient(user_id=43)
            client._save_tokens(db, "access-secret", "refresh-secret", int(datetime.now().timestamp()) + 3600)
            db.commit()
            stored_token = db.query(StravaToken).filter_by(user_id=43).one()

            self.assertTrue(stored_token.access_token.startswith("fernet1:"))
            self.assertTrue(stored_token.refresh_token.startswith("fernet1:"))
            self.assertEqual(decrypt_secret(stored_token.access_token), "access-secret")
            self.assertEqual(decrypt_secret(stored_token.refresh_token), "refresh-secret")
            db.close()

            with patch("app.strava_client.SessionLocal", session_factory):
                self.assertEqual(asyncio.run(client.ensure_token()), "access-secret")
        finally:
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
