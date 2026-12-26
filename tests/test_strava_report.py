import datetime as dt
import unittest
from unittest.mock import AsyncMock, patch

from app import main
from app.models import Activity, ActivityEnrichmentJob, UserSettings
from app.strava_client import StravaClient
from app.strava_report import glucose_report
from app.main import _compute_best_gain_windows, _compute_best_pace_windows
from tests.test_data_pages import make_fixture


class StravaReportTests(unittest.TestCase):
    def test_reconstructed_glucose_crossings_are_time_weighted_and_identified(self):
        start = dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc)
        end = start + dt.timedelta(seconds=1200)
        samples = [{"ts": start + dt.timedelta(seconds=t), "mgdl": value}
                   for t, value in [(0, 100), (300, 160), (600, 160), (900, 120), (1200, 120)]]
        times = list(range(0, 1201, 10))
        heart_rates = [120 if t < 600 else 160 for t in times]
        grades = [6 if t < 600 else -6 for t in times]
        report = glucose_report(samples, start, end, times, heart_rates, grades, 200)
        self.assertTrue(report.startswith("🔬 Glycémie · moyenne 139 mg/dL\n"))
        self.assertNotIn("Glycémie estimée", report)
        self.assertIn("moyenne 139 mg/dL", report)
        self.assertIn("Z2 149 mg/dL", report)
        self.assertIn("Z4 130 mg/dL", report)
        self.assertIn("montée 149 mg/dL", report)
        self.assertIn("descente 130 mg/dL", report)
        self.assertNotIn("Valeurs intermédiaires estimées", report)
        self.assertNotIn("courbe reconstituée", report)
        self.assertNotIn("Capteur", report)
        self.assertEqual(glucose_report(samples[:2], start, end, times, heart_rates, grades, 200), "")

    def test_pace_uses_exact_window_and_rejects_bad_segments(self):
        result = _compute_best_pace_windows([0, 10, 20, 30], [0, 70, 140, 210], [15], 12)
        self.assertAlmostEqual(result[15]["pace_sec_per_km"], 1000 / 7)
        self.assertEqual(result[15]["duration"], 15)
        self.assertEqual(_compute_best_pace_windows([0, 100], [0, 300], [15], 12), {})
        self.assertEqual(_compute_best_pace_windows([0, 10], [0, 1000], [10], 12), {})

    def test_elevation_uses_exact_window_and_does_not_cross_gaps(self):
        result = _compute_best_gain_windows([0, 10, 20], [100, 110, 120], [15])
        self.assertEqual(result[15]["gain_m"], 15)
        self.assertEqual(result[15]["duration"], 15)
        self.assertEqual(_compute_best_gain_windows([0, 100], [100, 200], [15]), {})

    def test_client_rejects_overlong_descriptions_without_request(self):
        with patch("app.strava_client.STRAVA_CLIENT_ID", "test"), patch("app.strava_client.STRAVA_CLIENT_SECRET", "test"):
            client = StravaClient(user_id=1)
        client._put = AsyncMock()
        import asyncio
        with self.assertRaises(ValueError):
            asyncio.run(client.update_activity_description(1, "x" * 1801))
        client._put.assert_not_awaited()


class ReportPublicationTests(unittest.IsolatedAsyncioTestCase):
    async def test_superseded_import_does_not_replace_stream_or_clear_new_marker(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory

        from app import logic, models

        with TemporaryDirectory() as directory:
            _, engine, factory = make_fixture(f"sqlite:///{Path(directory) / 'archive.sqlite'}")
            try:
                with factory() as db:
                    old_points = db.query(models.ActivityStreamPoint).filter_by(activity_id=100).count()
                    start = db.get(Activity, 100).start_date.isoformat()
                act = {"id": 9900100, "athlete": {"id": 10}, "name": "Premier import", "type": "Run",
                       "start_date": start, "elapsed_time": 3600, "distance": 10000}

                def interleave_import(**kwargs):
                    first = logic.upsert_activity_record(**kwargs)
                    with factory() as other_db:
                        logic.upsert_activity_record(
                            db=other_db, user_id=10, athlete_id=10,
                            strava_activity={**act, "name": "Import suivant"},
                            glucose_stats=None, mark_archive_pending=True, archive_attempt="next-attempt",
                        )
                    return first

                with patch.object(main, "SessionLocal", factory), \
                     patch.object(main, "upsert_activity_record", side_effect=interleave_import):
                    with self.assertRaisesRegex(ValueError, "import a été remplacé"):
                        await main.process_activity_core(
                            act, {"time": {"data": [0, 10]}, "distance": {"data": [0, 20]}},
                            user_id=10, fetch_glucose=False,
                        )
                with factory() as db:
                    self.assertEqual(db.get(Activity, 100).name, "Import suivant")
                    self.assertEqual(db.query(models.ActivityStreamPoint).filter_by(activity_id=100).count(), old_points)
                    marker = db.query(models.RunnerProfileActivityContribution).filter_by(
                        user_id=10, strava_activity_id=9900100, metric_scope="archive_pending",
                    ).one()
                    self.assertEqual(marker.extra, {"attempt": "next-attempt"})
            finally:
                engine.dispose()

    async def test_vam_failure_rolls_back_replacement_stream(self):
        from app import models
        _, engine, factory = make_fixture()
        try:
            with factory() as db:
                activity = db.get(Activity, 100)
                start = activity.start_date.isoformat()
                old_points = db.query(models.ActivityStreamPoint).filter_by(activity_id=100).count()
            act = {"id": 9900100, "athlete": {"id": 10}, "name": "Test",
                   "start_date": start, "elapsed_time": 3600, "distance": 10000, "type": "Run"}
            with patch.object(main, "SessionLocal", factory), \
                 patch.object(main, "compute_and_store_vam_peaks", side_effect=RuntimeError("VAM failure")):
                with self.assertRaisesRegex(RuntimeError, "VAM failure"):
                    await main.process_activity_core(
                        act, {"time": {"data": [0, 10]}, "distance": {"data": [0, 20]}},
                        user_id=10, fetch_glucose=False,
                    )
            with factory() as db:
                self.assertEqual(db.query(models.ActivityStreamPoint).filter_by(activity_id=100).count(), old_points)
                self.assertEqual(db.query(models.RunnerProfileActivityContribution).filter_by(
                    user_id=10, strava_activity_id=9900100, metric_scope="archive_pending",
                ).count(), 1)
        finally:
            engine.dispose()

    async def test_failure_after_upsert_keeps_archive_pending(self):
        from app import logic, models
        _, engine, factory = make_fixture()
        try:
            start = dt.datetime.utcnow() - dt.timedelta(days=30)
            act = {"id": 9900100, "athlete": {"id": 10}, "name": "Test",
                   "start_date": start.isoformat(), "elapsed_time": 3600,
                   "distance": 10000, "type": "Run"}
            with patch.object(main, "SessionLocal", factory), \
                 patch.object(main, "compute_difficulty_and_level", side_effect=RuntimeError("post-upsert failure")):
                with self.assertRaisesRegex(RuntimeError, "post-upsert failure"):
                    await main.process_activity_core(act, {"time": {"data": [0, 1]}}, user_id=10, fetch_glucose=False)
            with factory() as db:
                self.assertEqual(db.query(models.RunnerProfileActivityContribution).filter_by(
                    user_id=10, strava_activity_id=9900100, metric_scope="archive_pending").count(), 1)
                self.assertEqual(logic.purge_old_user_activities(db, user_id=10), 0)
        finally:
            engine.dispose()

    async def test_failed_import_leaves_activity_protected_from_retention(self):
        from app import logic, models
        _, engine, factory = make_fixture()
        try:
            start = dt.datetime.utcnow() - dt.timedelta(days=30)
            act = {"id": 9900100, "athlete": {"id": 10}, "name": "Test",
                   "start_date": start.isoformat(), "elapsed_time": 3600,
                   "distance": 10000, "type": "Run"}
            with patch.object(main, "SessionLocal", factory), \
                 patch.object(main, "save_activity_stream_points", side_effect=RuntimeError("stream failure")):
                with self.assertRaisesRegex(RuntimeError, "stream failure"):
                    await main.process_activity_core(act, {"time": {"data": [0, 1]}}, user_id=10, fetch_glucose=False)
            with factory() as db:
                self.assertEqual(db.query(models.RunnerProfileActivityContribution).filter_by(
                    user_id=10, strava_activity_id=9900100, metric_scope="archive_pending").count(), 1)
                self.assertEqual(logic.purge_old_user_activities(db, user_id=10), 0)
                self.assertIsNotNone(db.query(Activity).filter_by(strava_activity_id=9900100).first())
        finally:
            engine.dispose()

    async def test_missing_stream_does_not_replace_existing_activity_data(self):
        from app import models
        _, engine, factory = make_fixture()
        try:
            with factory() as db:
                activity = db.get(Activity, 100)
                start = activity.start_date.isoformat()
                old_points = db.query(models.ActivityStreamPoint).filter_by(activity_id=100).count()
            act = {"id": 9900100, "athlete": {"id": 10}, "name": "Test",
                   "start_date": start, "elapsed_time": 3600, "distance": 10000, "type": "Run"}
            with patch.object(main, "SessionLocal", factory):
                with self.assertRaisesRegex(ValueError, "Flux temporel absent"):
                    await main.process_activity_core(act, {}, user_id=10, fetch_glucose=False)
            with factory() as db:
                self.assertEqual(db.query(models.ActivityStreamPoint).filter_by(activity_id=100).count(), old_points)
                self.assertEqual(db.query(models.RunnerProfileActivityContribution).filter_by(
                    user_id=10, strava_activity_id=9900100, metric_scope="archive_pending").count(), 1)
        finally:
            engine.dispose()

    async def test_report_and_glucose_preference_with_simulated_strava(self):
        _, engine, factory = make_fixture()
        try:
            with factory() as db:
                activity = db.get(Activity, 100)
                start = activity.start_date.replace(tzinfo=dt.timezone.utc)
                db.add(UserSettings(
                    user_id=10,
                    desc_enable_auto_block=True,
                    report_include_glucose=True,
                    glucose_report_consent_at=dt.datetime(2026, 1, 1),
                ))
                db.commit()
            act = {
                "id": 9900100, "athlete": {"id": 10}, "name": "Test",
                "start_date": start.isoformat(), "elapsed_time": 3600,
                "moving_time": 3600, "distance": 10800, "total_elevation_gain": 400, "type": "Run",
                "description": "Mon texte",
            }
            times = list(range(0, 3601, 10))
            streams = {
                "time": {"data": times},
                "distance": {"data": [t * 3 for t in times]},
                "altitude": {"data": [t / 10 for t in times]},
                "heartrate": {"data": [145 for _ in times]},
                "grade_smooth": {"data": [6 for _ in times]},
            }
            client = AsyncMock()
            with patch.object(main, "SessionLocal", factory), \
                 patch.object(main, "purge_old_user_activities", return_value=0), \
                 patch.object(main, "get_cgm_graph_for_user", return_value=([], None, {"reason": "no_data"})):
                await main.process_activity_core(act, streams, user_id=10, activity_id=9900100, cli=client, update_strava_description=True)
                published = client.update_activity_description.await_args.args[1]
                with factory() as db:
                    from app.models import RunnerProfileActivityContribution
                    self.assertEqual(db.query(RunnerProfileActivityContribution).filter_by(
                        user_id=10, strava_activity_id=9900100, metric_scope="archive_pending").count(), 0)
                self.assertTrue(published.startswith("Mon texte\n\n━━ DATA REPORT ━━\n🔬"))
                self.assertNotIn("Capteur :", published)
                self.assertIn("↔ Cardio × glycémie", published)
                self.assertIn("🏁 Activité : 10.80 km", published)
                with factory() as db:
                    db.query(UserSettings).filter_by(user_id=10).one().report_include_glucose = False
                    db.commit()
                act["description"] = published + "\n\nAutre service"
                await main.process_activity_core(act, streams, user_id=10, activity_id=9900100, cli=client, update_strava_description=True)
                updated = client.update_activity_description.await_args.args[1]
                self.assertNotIn("🔬", updated)
                self.assertNotIn("× glycémie", updated)
                self.assertIn("Autre service", updated)
                self.assertEqual(updated.count("━━ DATA REPORT ━━"), 1)
                self.assertNotIn("RUNNING DATA REPORT", updated)
                with factory() as db:
                    db.add(ActivityEnrichmentJob(user_id=10, strava_activity_id=9900100, status="succeeded", strava_report_suppressed=True))
                    db.commit()
                client.update_activity_description.reset_mock()
                await main.process_activity_core(act, streams, user_id=10, activity_id=9900100, cli=client, update_strava_description=True)
                client.update_activity_description.assert_not_awaited()
        finally:
            engine.dispose()
