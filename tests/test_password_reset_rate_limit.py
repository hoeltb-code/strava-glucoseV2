import datetime as dt
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.requests import Request

import tests.test_env  # noqa: F401

from app import main
from app.auth_security import (
    password_reset_rate_limit_retry_after,
    record_password_reset_attempt,
)
from app.database import Base
from app.models import AuthRateLimitBucket


class PasswordResetRateLimitTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine(
            "sqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.database_patch = patch.object(main, "SessionLocal", self.factory)
        self.database_patch.start()
        self.client = TestClient(main.app)

    def tearDown(self):
        self.client.close()
        self.database_patch.stop()
        self.engine.dispose()

    def test_password_reset_requests_are_rate_limited_without_email_enumeration(self):
        statuses = [
            self.client.post(
                "/ui/forgot-password",
                data={"email": "unknown@example.test"},
            ).status_code
            for _ in range(4)
        ]

        self.assertEqual(statuses, [200, 200, 200, 429])

    def test_expired_rate_limit_buckets_are_purged(self):
        request = Request({
            "type": "http",
            "method": "POST",
            "path": "/ui/forgot-password",
            "headers": [],
            "client": ("127.0.0.1", 12345),
        })
        now = dt.datetime(2026, 1, 1)

        with self.factory() as db:
            record_password_reset_attempt(
                db,
                request,
                "runner@example.test",
                now=now,
            )

            retry_after = password_reset_rate_limit_retry_after(
                db,
                request,
                "runner@example.test",
                now=now + dt.timedelta(days=2),
            )

            self.assertIsNone(retry_after)
            self.assertEqual(db.query(AuthRateLimitBucket).count(), 0)


if __name__ == "__main__":
    unittest.main()
