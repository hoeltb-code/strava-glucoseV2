import datetime as dt
import unittest

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import RunnerProfileActivityContribution, RunnerProfileMonthly, User
from app.runner_map import community_pace, training_map


class RunnerMapTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        Base.metadata.create_all(self.engine)
        self.db = sessionmaker(bind=self.engine)()
        self.now = dt.datetime(2026, 4, 15, 12)

    def tearDown(self):
        self.db.close()
        self.engine.dispose()

    def add_runner(self, user_id, pace, opted=True, max_hr=190):
        user = User(id=user_id, email=f"runner{user_id}@example.test", password_hash="unused",
                    runner_comparison_opt_in=opted, max_heartrate=max_hr)
        self.db.add(user)
        for i in range(2):
            self.db.add(RunnerProfileActivityContribution(
                user_id=user_id, sport="run", strava_activity_id=user_id * 10 + i,
                activity_start_date=dt.datetime(2026, 3, 10 + i),
                metric_scope="slope_zone", hr_zone="Zone 2", slope_band="S0_5",
                total_duration_sec=600, pace_duration_sec=600,
                sum_pace_x_duration=pace * 600,
            ))
        return user

    def test_comparison_requires_consent_and_large_eligible_cohort(self):
        user = self.add_runner(1, 400, opted=False)
        for uid in range(2, 52):
            self.add_runner(uid, 500 if uid < 27 else 300)
        self.db.flush()
        self.assertEqual(community_pace(self.db, user, "run", self.now)["status"], "opt_out")
        user.runner_comparison_opt_in = True
        self.db.flush()
        comparison = community_pace(self.db, user, "run", self.now)
        self.assertEqual(comparison["status"], "available")
        self.assertEqual(comparison["percent"], 50)
        self.assertEqual(comparison["pace"], 400)
        peer = self.db.get(User, 2)
        peer.runner_comparison_opt_in = False
        self.db.flush()
        self.assertEqual(community_pace(self.db, user, "run", self.now)["status"], "insufficient_group")
        user.max_heartrate = None
        self.assertEqual(community_pace(self.db, user, "run", self.now)["status"], "missing_hr")

    def test_comparison_does_not_count_equal_paces_as_slower(self):
        user = self.add_runner(1, 400)
        for uid in range(2, 52):
            self.add_runner(uid, 400)
        self.db.flush()
        comparison = community_pace(self.db, user, "run", self.now)
        self.assertEqual(comparison["status"], "available")
        self.assertEqual(comparison["percent"], 0)

    def test_28_day_zone_time_and_previous_period(self):
        user = User(id=1, email="runner@example.test", password_hash="unused")
        self.db.add(user)
        for idx, (days, zone, seconds) in enumerate([(2, "Zone 2", 900), (8, "Zone 3", 300), (30, "Zone 2", 600)]):
            self.db.add(RunnerProfileActivityContribution(
                user_id=user.id, sport="run", strava_activity_id=100 + idx,
                activity_start_date=self.now - dt.timedelta(days=days), metric_scope="slope_zone",
                hr_zone=zone, slope_band="S0_5", total_duration_sec=seconds,
            ))
        self.db.add(RunnerProfileActivityContribution(
            user_id=user.id, sport="run", strava_activity_id=100,
            activity_start_date=self.now - dt.timedelta(days=2), metric_scope="activity_meta",
            total_duration_sec=1800,
        ))
        self.db.flush()
        result = training_map(self.db, user.id, "run", self.now)
        self.assertEqual(result["z2"], 900)
        self.assertEqual(result["percent"], 75)
        self.assertEqual(result["change_minutes"], 5)
        self.assertEqual(result["active_weeks"], 1)
        self.assertEqual(result["longest_seconds"], 1800)

    def test_recent_pace_needs_two_activities_in_each_period(self):
        user = self.add_runner(1, 400)
        self.db.query(RunnerProfileActivityContribution).filter_by(user_id=1).delete()
        for idx, (days, pace) in enumerate(((3, 380), (9, 380), (32, 400), (40, 400))):
            self.db.add(RunnerProfileActivityContribution(
                user_id=1, sport="run", strava_activity_id=idx + 100,
                activity_start_date=self.now-dt.timedelta(days=days), metric_scope="slope_zone",
                hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=600,
                pace_duration_sec=600, sum_pace_x_duration=pace*600,
            ))
        self.db.flush()
        result = training_map(self.db, user.id, "run", self.now)
        self.assertEqual(result["recent_pace"], 380)
        self.assertEqual(result["pace_change_seconds"], -20)
        self.db.query(RunnerProfileActivityContribution).filter_by(strava_activity_id=100).delete()
        self.db.flush()
        self.assertIsNone(training_map(self.db, user.id, "run", self.now)["recent_pace"])

    def test_sport_breakdown_does_not_invent_missing_or_gpx_sports(self):
        for idx, extra in enumerate((
            {"activity_type": "TrailRun", "activity_type_source": "sport_type"},
            {"activity_type": "Walk", "activity_type_source": "sport_type"},
            {"activity_type": "Run", "activity_type_source": "gpx_default"},
            {"activity_type": "Run"},
        )):
            self.db.add(RunnerProfileActivityContribution(
                user_id=1, sport="run", strava_activity_id=200 + idx,
                activity_start_date=self.now-dt.timedelta(days=2),
                metric_scope="activity_meta", extra=extra,
                total_distance_m=1000 * (idx + 1), total_duration_sec=600,
            ))
        self.db.flush()
        self.assertEqual(dict(training_map(self.db, 1, "run", self.now)["sport_counts"]),
                         {"Trail": 1, "Marche": 1, "Sport non précisé": 2})
        totals = dict(training_map(self.db, 1, "run", self.now)["sport_totals"])
        self.assertEqual(totals["Trail"]["distance_m"], 1000)
        self.assertEqual(totals["Marche"]["seconds"], 600)
        self.assertEqual(totals["Sport non précisé"]["distance_m"], 7000)
        self.db.query(RunnerProfileActivityContribution).filter_by(strava_activity_id=203).one().total_distance_m = 0
        self.db.flush()
        totals = dict(training_map(self.db, 1, "run", self.now)["sport_totals"])
        self.assertTrue(totals["Sport non précisé"]["missing_distance"])
        self.assertFalse(totals["Sport non précisé"]["missing_seconds"])

    def test_sport_endurance_uses_confirmed_type_and_compares_same_sport(self):
        samples = [
            (100, 2, "TrailRun", "sport_type", 380),
            (101, 9, "TrailRun", "sport_type", 380),
            (102, 32, "TrailRun", "sport_type", 400),
            (103, 40, "TrailRun", "sport_type", 400),
            (104, 3, "Walk", "sport_type", 600),
            (105, 10, "Walk", "sport_type", 600),
            (106, 35, "Run", "gpx_default", 200),
            (107, 4, "Run", "gpx_default", 200),
        ]
        for activity_id, days, kind, source, pace in samples:
            when = self.now - dt.timedelta(days=days)
            self.db.add(RunnerProfileActivityContribution(
                user_id=1, sport="run", strava_activity_id=activity_id,
                activity_start_date=when, metric_scope="activity_meta",
                total_duration_sec=1800, total_distance_m=3000,
                extra={"activity_type": kind, "activity_type_source": source},
            ))
            self.db.add(RunnerProfileActivityContribution(
                user_id=1, sport="run", strava_activity_id=activity_id,
                activity_start_date=when, metric_scope="slope_zone",
                hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=600,
                pace_duration_sec=600, sum_pace_x_duration=pace * 600,
            ))
        self.db.add(RunnerProfileActivityContribution(
            user_id=2, sport="run", strava_activity_id=100,
            activity_start_date=self.now - dt.timedelta(days=2), metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=600,
            pace_duration_sec=600, sum_pace_x_duration=120 * 600,
        ))
        self.db.flush()
        totals = dict(training_map(self.db, 1, "run", self.now)["sport_totals"])
        self.assertEqual(totals["Trail"]["zone2_seconds"], 1200)
        self.assertEqual(totals["Trail"]["recent_pace"], 380)
        self.assertEqual(totals["Trail"]["pace_change_seconds"], -20)
        self.assertEqual(totals["Marche"]["recent_pace"], 600)
        self.assertIsNone(totals["Marche"]["pace_change_seconds"])
        self.assertEqual(totals["Sport non précisé"]["zone_seconds"], 0)
        self.assertIsNone(totals["Sport non précisé"]["recent_pace"])
        self.db.query(RunnerProfileActivityContribution).filter_by(
            user_id=1, strava_activity_id=101, metric_scope="slope_zone"
        ).delete()
        self.db.flush()
        totals = dict(training_map(self.db, 1, "run", self.now)["sport_totals"])
        self.assertIsNone(totals["Trail"]["recent_pace"])
        self.assertIsNone(totals["Trail"]["pace_change_seconds"])

    def test_existing_collective_reference_excludes_nonparticipants(self):
        from app.main import _build_anonymized_pace_benchmarks
        for uid in range(1, 52):
            self.db.add(User(id=uid, email=f"ref{uid}@example.test", password_hash="unused",
                             runner_comparison_opt_in=uid <= 50))
            self.db.add(RunnerProfileMonthly(
                user_id=uid, sport="run", year_month=dt.date(2026, 3, 1),
                metric_scope="slope_zone", hr_zone="Zone 2", slope_band="S0_5",
                pace_duration_sec=600, sum_pace_x_duration=240000 if uid <= 50 else 120000,
            ))
        self.db.flush()
        group = _build_anonymized_pace_benchmarks(self.db)
        cell = group["zones"]["Zone 2"]["S0_5"]
        self.assertEqual(cell["count"], 50)
        self.assertEqual(cell["p50"], 400)
        self.db.get(User, 1).runner_comparison_opt_in = False
        self.db.flush()
        self.assertFalse(_build_anonymized_pace_benchmarks(self.db)["zones"])


if __name__ == "__main__":
    unittest.main()
