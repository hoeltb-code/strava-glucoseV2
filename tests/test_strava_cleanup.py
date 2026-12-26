import datetime as dt
import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import tests.test_env  # noqa: F401

from app.database import Base
from app import models
from app.settings import settings
from scripts.strava_cleanup import CONFIRMATION_PHRASE, _candidate_report, _execute_cleanup, run_cleanup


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

    def test_dry_run_writes_nothing_and_outputs_only_aggregates(self):
        from sqlalchemy import event
        queries=[]
        def capture(conn,cursor,statement,parameters,context,executemany):
            queries.append(statement.lstrip().split()[0].upper())
        event.listen(self.engine,"before_cursor_execute",capture)
        factory=sessionmaker(bind=self.engine,expire_on_commit=False)
        try:
            with patch("scripts.strava_cleanup.SessionLocal",factory),redirect_stdout(io.StringIO()) as output:
                self.assertEqual(run_cleanup(),0)
        finally:
            event.remove(self.engine,"before_cursor_execute",capture)
        self.assertFalse(set(queries)&{"INSERT","UPDATE","DELETE","CREATE","ALTER","DROP"})
        result=json.loads(output.getvalue())
        self.assertEqual(result["mode"],"dry_run")
        self.assertEqual(result["athletes_examined"],1)
        self.assertNotIn("athlete_id",output.getvalue())
        self.assertNotIn("glucose_mgdl",output.getvalue())

    def test_local_cleanup_captures_orphan_before_erasing_live_credentials(self):
        from app.secrets import decrypt_secret
        self.db.add(models.StravaToken(user_id=1,athlete_id=99,access_token="private-access",refresh_token="private-refresh",expires_at=1))
        self.db.commit()
        _execute_cleanup(self.db,self.state,_candidate_report(self.db,self.state))
        self.assertEqual(self.db.query(models.StravaToken).count(),0)
        job=self.db.query(models.StravaRevocationJob).one()
        self.assertTrue(job.potentially_orphaned)
        self.assertEqual(decrypt_secret(job.credential_encrypted),"private-refresh")

    def test_execution_needs_separate_approval_after_the_reviewed_preview(self):
        factory=sessionmaker(bind=self.engine,expire_on_commit=False)
        with patch.object(settings,"STRAVA_CLEANUP_EXECUTE",True),patch("scripts.strava_cleanup.SessionLocal",factory),redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                run_cleanup(execute=True,confirmation_phrase=CONFIRMATION_PHRASE)
        self.assertEqual(self.db.query(models.StravaCleanupRun).count(),0)
        self.assertEqual(self.db.query(models.Activity).count(),1)

    def test_same_count_with_a_different_selection_invalidates_approval(self):
        factory=sessionmaker(bind=self.engine,expire_on_commit=False)
        with patch("scripts.strava_cleanup.SessionLocal",factory),redirect_stdout(io.StringIO()) as output:
            run_cleanup()
        preview=json.loads(output.getvalue())
        self.state.athlete_id=100
        self.db.commit()
        with patch.object(settings,"STRAVA_CLEANUP_EXECUTE",True),patch("scripts.strava_cleanup.SessionLocal",factory),redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                run_cleanup(execute=True,confirmation_phrase=CONFIRMATION_PHRASE,approve_existing_authorizations=True,
                            expected_athletes=preview["athletes_examined"],expected_requests=preview["authorization_requests"],
                            review_digest=preview["review_digest"])
        self.assertEqual(self.db.query(models.Activity).count(),1)
        self.assertEqual(self.db.query(models.StravaCleanupRun).count(),0)


if __name__ == "__main__":
    unittest.main()
