import datetime as dt
import json
import unittest
from unittest.mock import patch

from fastapi import HTTPException
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

import tests.test_env  # noqa: F401

from app import main, models
from app.database import Base


class PersonalDataExportTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)

    def tearDown(self):
        self.engine.dispose()

    def test_export_contains_personal_data_but_not_authentication_secrets(self):
        with self.factory() as db:
            user = models.User(id=1, email="runner@example.test", password_hash="password-hash-secret")
            db.add(user)
            db.add(models.User(id=2, email="another@example.test", password_hash="unused"))
            db.flush()
            db.add(models.StravaToken(
                user_id=user.id,
                access_token="strava-access-secret",
                refresh_token="strava-refresh-secret",
                expires_at=1,
            ))
            db.add(models.NightscoutCredential(
                user_id=user.id,
                base_url="https://nightscout.example.test",
                read_token_encrypted="nightscout-token-secret",
            ))
            db.add(models.GlucosePoint(
                user_id=user.id,
                ts=dt.datetime(2026, 1, 1),
                mgdl=123,
                source="nightscout",
            ))
            db.commit()

        request = Request({
            "type": "http",
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "server": ("testserver", 80),
            "client": ("testclient", 50000),
            "root_path": "",
            "path": "/ui/user/1/export",
            "raw_path": b"/ui/user/1/export",
            "query_string": b"",
            "headers": [],
            "session": {"user_id": 1},
        })
        with patch.object(main, "SessionLocal", self.factory):
            response = main.ui_user_export_data(request, user_id=1)
            admin_request = Request({
                "type": "http",
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "server": ("testserver", 80),
                "client": ("testclient", 50000),
                "root_path": "",
                "path": "/ui/user/2/export",
                "raw_path": b"/ui/user/2/export",
                "query_string": b"",
                "headers": [],
                "session": {"user_id": 1},
            })
            with self.assertRaises(HTTPException) as denied:
                main.ui_user_export_data(admin_request, user_id=2)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(denied.exception.status_code, 403)
        self.assertIn("attachment;", response.headers["content-disposition"])
        payload = json.loads(response.body)
        self.assertEqual(payload["profile"]["email"], "runner@example.test")
        self.assertEqual(payload["glucose_points"][0]["mgdl"], 123)
        serialized = json.dumps(payload)
        for secret in (
            "password-hash-secret",
            "strava-access-secret",
            "strava-refresh-secret",
            "nightscout-token-secret",
        ):
            self.assertNotIn(secret, serialized)


if __name__ == "__main__":
    unittest.main()
