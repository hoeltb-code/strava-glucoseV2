import unittest
from datetime import datetime
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

import tests.test_env  # noqa: F401

from app import main, models
from app.database import Base


def make_request(session, *, path="/admin/settings/administrator", query=b"", method="POST"):
    return Request({
        "type": "http",
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "server": ("testserver", 80),
        "client": ("testclient", 50000),
        "root_path": "",
        "path": path,
        "raw_path": path.encode(),
        "query_string": query,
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
            organizers = main.ui_home(make_request(
                {"user_id": 2}, path="/ui", query=b"view=organizers", method="GET",
            ))
            self.assertEqual(organizers.status_code, 200)
            self.assertIn(b"Aucune inscription", organizers.body)

        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers["location"], "/ui/login?admin_transfer=1")
        self.assertEqual(old_session, {})
        self.assertEqual(configured_admin_id, 2)

    def test_default_administrator_remains_user_one_without_setting(self):
        with patch.object(main, "SessionLocal", self.factory):
            self.assertEqual(main._get_admin_user_id(), 1)

    def test_organizer_tab_filters_and_paginates_without_exposing_credentials(self):
        with self.factory.begin() as db:
            db.add_all([
                models.OrganizerAccount(
                    name="Test Organizer", email=f"organizer{i:02}@example.test",
                    password_hash="not-for-display", accepted_at=datetime(2026, 12, 12),
                    verified_at=datetime(2026, 12, 13) if i == 26 else None,
                )
                for i in range(27)
            ])

        def view(session, query=b"view=organizers"):
            return main.ui_home(make_request(session, path="/ui", query=query, method="GET"))

        with patch.object(main, "SessionLocal", self.factory):
            first = view({"user_id": 1})
            self.assertEqual(first.status_code, 200)
            self.assertEqual(first.headers["cache-control"], "private, no-store")
            self.assertIn(b"organizer26@example.test", first.body)
            self.assertIn("Validée le".encode(), first.body)
            self.assertNotIn(b"organizer00@example.test", first.body)
            self.assertNotIn(b"not-for-display", first.body)
            self.assertEqual(first.context["organizer_total"], 27)
            self.assertEqual(first.context["organizer_verified"], 1)
            last = view({"user_id": 1}, b"view=organizers&organizer_status=pending&organizer_page=2")
            self.assertIn(b"organizer00@example.test", last.body)
            self.assertNotIn(b"organizer26@example.test", last.body)
            self.assertIsNone(last.context["organizer_next_url"])
            self.assertEqual(view({}).status_code, 302)
            self.assertEqual(view({"user_id": 2}).status_code, 302)


if __name__ == "__main__":
    unittest.main()
