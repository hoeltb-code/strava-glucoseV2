import unittest
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

import tests.test_env  # noqa: F401

from app import main, models
from app.database import Base


def make_profile_request(user_id):
    return Request({
        "type": "http",
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "server": ("testserver", 80),
        "client": ("testclient", 50000),
        "root_path": "",
        "path": f"/ui/user/{user_id}/profile",
        "raw_path": f"/ui/user/{user_id}/profile".encode(),
        "query_string": b"",
        "headers": [],
        "session": {"user_id": user_id},
    })


class GlucoseReportConsentTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        with self.factory() as db:
            db.add(models.User(id=1, email="runner@example.test", password_hash="unused"))
            db.commit()

    def tearDown(self):
        self.engine.dispose()

    def _save_glucose_preference(self, value):
        return main.ui_user_profile_update(
            make_profile_request(1),
            user_id=1,
            profile_section="enrich",
            glucose_provider="",
            desc_settings_present=None,
            desc_include_energy=None,
            desc_format="compact",
            desc_enable_auto_block="1",
            report_include_glucose=value,
            report_include_terrain=None,
            report_include_pace=None,
            report_include_cadence=None,
            report_settings_present="1",
            share_show_club_logo=None,
        )

    def test_publication_requires_and_records_an_explicit_opt_in(self):
        with patch.object(main, "SessionLocal", self.factory):
            self._save_glucose_preference("1")
            with self.factory() as db:
                setting = db.query(models.UserSettings).one()
                self.assertTrue(setting.report_include_glucose)
                self.assertIsNotNone(setting.glucose_report_consent_at)

            self._save_glucose_preference("0")
            with self.factory() as db:
                setting = db.query(models.UserSettings).one()
                self.assertFalse(setting.report_include_glucose)
                self.assertIsNone(setting.glucose_report_consent_at)

    def test_new_user_settings_default_to_no_glucose_publication(self):
        with self.factory() as db:
            db.add(models.UserSettings(user_id=1))
            db.commit()
            setting = db.query(models.UserSettings).one()

        self.assertFalse(setting.report_include_glucose)
        self.assertIsNone(setting.glucose_report_consent_at)


if __name__ == "__main__":
    unittest.main()
