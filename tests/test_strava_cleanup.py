import datetime as dt
import unittest
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import tests.test_env  # noqa: F401

from app.database import Base
from app import models
from app.settings import settings
from scripts.strava_cleanup import _candidate_report, _execute_cleanup, run_cleanup


class StravaCleanupTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        Base.metadata.create_all(self.engine)
        self.db = sessionmaker(bind=self.engine, expire_on_commit=False)()
        self.user = models.User(
            id=1,
            email="cleanup@example.test",
            password_hash="unused",
        )
        self.state = models.StravaConnectionState(
            user_id=1,
            athlete_id=99,
            connection_status="deauthorized",
        )
        self.db.add_all([self.user, self.state])
        self.db.flush()
        self.activity = models.Activity(
            user_id=1,
            athlete_id=99,
            strava_activity_id=500,
            start_date=dt.datetime(2025, 1, 1),
            name="Strava activity",
        )
        self.db.add(self.activity)
        self.db.flush()
        self.db.add(
            models.ActivityStreamPoint(
                activity_id=self.activity.id,
                idx=0,
                glucose_mgdl=110,
            )
        )
        self.db.add(
            models.GlucosePoint(
                user_id=1,
                ts=dt.datetime(2025, 1, 1),
                mgdl=110,
                source="dexcom",
            )
        )
        self.db.commit()

    def tearDown(self):
        self.db.close()
        self.engine.dispose()

    def test_dry_run_counts_data_without_deleting_it(self):
        report = _candidate_report(self.db, self.state)

        self.assertEqual(report["activity_count"], 1)
        self.assertEqual(report["derived_count"], 1)
        self.assertEqual(self.db.query(models.Activity).count(), 1)
        self.assertEqual(self.db.query(models.GlucosePoint).count(), 1)

    def test_authorized_execution_removes_activity_data_but_keeps_independent_cgm(self):
        report = _candidate_report(self.db, self.state)

        _execute_cleanup(self.db, self.state, report)

        self.assertEqual(self.db.query(models.Activity).count(), 0)
        self.assertEqual(self.db.query(models.ActivityStreamPoint).count(), 0)
        self.assertEqual(self.db.query(models.GlucosePoint).count(), 1)
        self.assertEqual(self.state.connection_status, "data_deleted")

    def test_execution_requires_the_explicit_environment_gate(self):
        with patch.object(settings, "STRAVA_CLEANUP_EXECUTE", False):
            with self.assertRaises(RuntimeError):
                run_cleanup(execute=True)


if __name__ == "__main__":
    unittest.main()
