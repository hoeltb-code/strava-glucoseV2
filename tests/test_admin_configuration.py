import unittest
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

import tests.test_env  # noqa: F401

from app import main, models
from app.database import Base


def make_request(session):
    return Request({
        "type": "http",
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "server": ("testserver", 80),
        "client": ("testclient", 50000),
        "root_path": "",
        "path": "/admin/settings/administrator",
        "raw_path": b"/admin/settings/administrator",
        "query_string": b"",
        "headers": [],
        "session": session,
    })


class AdminConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)

    def tearDown(self):
        self.engine.dispose()

    def test_admin_transfer_persists_and_ends_old_admin_session(self):
        with self.factory() as db:
            db.add_all([
                models.User(id=1, email="first@example.test", password_hash="unused"),
                models.User(id=2, email="second@example.test", password_hash="unused"),
            ])
            db.commit()

        old_session = {"user_id": 1, "admin_settings_csrf": "csrf-token"}
        request = make_request(old_session)
        with patch.object(main, "SessionLocal", self.factory):
            response = main.admin_update_administrator(request, admin_user_id=2, csrf_token="csrf-token")
            self.assertEqual(main._get_admin_user_id(), 2)
            with self.factory() as db:
                configured_admin_id = main._get_admin_user_id(db)

        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers["location"], "/ui/login?admin_transfer=1")
        self.assertEqual(old_session, {})
        self.assertEqual(configured_admin_id, 2)

    def test_default_administrator_remains_user_one_without_setting(self):
        with patch.object(main, "SessionLocal", self.factory):
            self.assertEqual(main._get_admin_user_id(), 1)


if __name__ == "__main__":
    unittest.main()
