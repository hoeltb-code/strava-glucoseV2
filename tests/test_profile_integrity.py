"""In-memory regressions for correcting Strava performance archives."""
import asyncio
import datetime as dt
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import tests.test_env  # noqa: F401
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import sessionmaker
from app.database import Base
from app import logic, models
from app.routers import webhooks


class ProfileIntegrityTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite://')
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.db = self.factory()
        self.month = dt.date(2026, 1, 1)
        for user_id in (10, 20):
            self.db.add(models.User(id=user_id,email=f'{user_id}@example.test',password_hash='unused'))
        self.db.add(models.StravaToken(user_id=10,athlete_id=789,access_token='test',refresh_token='test',expires_at=0))
        self.db.commit()

    def tearDown(self):
        self.db.close()
        self.engine.dispose()

    def test_additive_migration_keeps_legacy_vam_record(self):
        from app import database
        engine = create_engine("sqlite://")
        try:
            with engine.begin() as conn:
                conn.execute(text("CREATE TABLE user_vam_prs (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, sport VARCHAR(32) NOT NULL, window_min INTEGER NOT NULL, vam_m_per_h FLOAT NOT NULL, activity_id INTEGER, start_ts DATETIME, updated_at DATETIME)"))
                conn.execute(text("INSERT INTO user_vam_prs (id,user_id,sport,window_min,vam_m_per_h) VALUES (1,10,'run',5,850)"))
                conn.execute(text("CREATE TABLE activities (id INTEGER PRIMARY KEY, activity_type VARCHAR(50))"))
                conn.execute(text("INSERT INTO activities (id,activity_type) VALUES (1,'Run')"))
                conn.execute(text(
                    "CREATE TABLE strava_tokens (id INTEGER PRIMARY KEY, user_id INTEGER, "
                    "athlete_id BIGINT, access_token TEXT, refresh_token TEXT, expires_at BIGINT, "
                    "created_at DATETIME, updated_at DATETIME)"
                ))
                conn.execute(text(
                    "CREATE TABLE strava_cleanup_runs (id INTEGER PRIMARY KEY, mode VARCHAR(16), "
                    "athletes_examined INTEGER, inactive_athletes INTEGER, invalid_tokens INTEGER, "
                    "accounts_cleaned INTEGER, errors INTEGER, started_at DATETIME, completed_at DATETIME)"
                ))
                conn.execute(text("CREATE TABLE activity_zone_slope_aggs (id INTEGER PRIMARY KEY)"))
                conn.execute(text("INSERT INTO activity_zone_slope_aggs (id) VALUES (1)"))
            Base.metadata.create_all(engine)
            with patch.object(database, "engine", engine):
                database._run_local_schema_fixes()
            self.assertIn("source_strava_activity_id", {col["name"] for col in inspect(engine).get_columns("user_vam_prs")})
            self.assertIn("activity_type_source", {col["name"] for col in inspect(engine).get_columns("activities")})
            self.assertTrue(
                {"refresh_lock_owner", "refresh_lock_until"}
                <= {col["name"] for col in inspect(engine).get_columns("strava_tokens")}
            )
            self.assertTrue(
                {
                    "user_id",
                    "athlete_id",
                    "reason",
                    "expired_access_tokens",
                    "activities_examined",
                    "derived_records_examined",
                    "last_error",
                }
                <= {col["name"] for col in inspect(engine).get_columns("strava_cleanup_runs")}
            )
            self.assertTrue({"vam_observed_seconds", "cadence_observed_seconds", "velocity_observed_seconds"} <= {
                col["name"] for col in inspect(engine).get_columns("activity_zone_slope_aggs")
            })
            with engine.connect() as conn:
                row = conn.execute(text("SELECT vam_m_per_h,source_strava_activity_id FROM user_vam_prs")).one()
                self.assertEqual((row[0], row[1]), (850, None))
                self.assertEqual(conn.execute(text("SELECT activity_type,activity_type_source FROM activities")).one(), ("Run", None))
                self.assertEqual(conn.execute(text(
                    "SELECT cadence_observed_seconds FROM activity_zone_slope_aggs"
                )).one()[0], None)
        finally:
            engine.dispose()

    def contribute(self, user_id, activity_id, pace=300):
        if not self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=user_id, sport="run", year_month=self.month
        ).first():
            self.db.add(models.RunnerProfileArchiveMonth(
                user_id=user_id, sport="run", year_month=self.month, reconstructible=True,
            ))
        self.db.add(models.RunnerProfileActivityContribution(
            user_id=user_id,strava_activity_id=activity_id,sport='run',
            activity_start_date=dt.datetime(2026,1,10),metric_scope='slope_zone',
            slope_band='S0_5',hr_zone='Zone 2',total_duration_sec=600,
            total_distance_m=2000,total_points=120,pace_duration_sec=600,
            sum_pace_x_duration=pace*600,
        ))
        self.db.flush()
        logic.rebuild_runner_profile_month_from_contributions(
            self.db,user_id=user_id,sport='run',month=self.month,
        )
        self.db.commit()

    def test_strava_deletion_after_retention_rebuilds_only_affected_profile(self):
        self.contribute(10, 100, 300)
        self.contribute(10, 101, 500)
        self.contribute(20, 100, 700)
        # No Activity rows: the detailed data was already purged.
        body = webhooks.StravaWebhookPayload(
            object_type="activity",
            aspect_type="delete",
            owner_id=789,
            object_id=100,
            subscription_id=1,
            event_time=1700000000,
        )
        with patch.object(webhooks.settings, "STRAVA_WEBHOOKS_ENABLED", True), patch.object(
            webhooks.settings, "STRAVA_WEBHOOK_SUBSCRIPTION_ID", 1
        ), patch.object(webhooks, "SessionLocal", self.factory):
            self.assertEqual(asyncio.run(webhooks.webhook_event(body)), {"status": "queued"})
            self.assertEqual(asyncio.run(webhooks.webhook_event(body)), {"status": "duplicate"})
            self.assertEqual(asyncio.run(webhooks.process_pending_strava_webhooks_once()), 1)
        self.db.expire_all()
        self.assertEqual(self.db.query(models.RunnerProfileActivityContribution).filter_by(user_id=10).count(),1)
        own=self.db.query(models.RunnerProfileMonthly).filter_by(user_id=10,metric_scope='slope_zone').one()
        peer=self.db.query(models.RunnerProfileMonthly).filter_by(user_id=20,metric_scope='slope_zone').one()
        self.assertEqual(own.avg_pace_s_per_km,500)
        self.assertEqual(peer.avg_pace_s_per_km,700)
        logic.remove_archived_activity_contributions(self.db,user_id=10,strava_activity_id=101)
        self.assertEqual(self.db.query(models.RunnerProfileMonthly).filter_by(user_id=10).count(),0)

    def test_deauthorization_removes_tokens_and_queues_cleanup(self):
        body = webhooks.StravaWebhookPayload(
            object_type="athlete",
            aspect_type="update",
            owner_id=789,
            object_id=789,
            subscription_id=1,
            event_time=1700000000,
            updates={"authorized": "false"},
        )

        with patch.object(webhooks.settings, "STRAVA_WEBHOOKS_ENABLED", True), patch.object(
            webhooks.settings, "STRAVA_WEBHOOK_SUBSCRIPTION_ID", 1
        ), patch.object(webhooks, "SessionLocal", self.factory):
            self.assertEqual(asyncio.run(webhooks.webhook_event(body)), {"status": "queued"})
            self.assertEqual(asyncio.run(webhooks.process_pending_strava_webhooks_once()), 1)

        self.db.expire_all()
        self.assertEqual(self.db.query(models.StravaToken).filter_by(user_id=10).count(), 0)
        state = self.db.query(models.StravaConnectionState).filter_by(user_id=10).one()
        self.assertEqual(state.connection_status, "deauthorized")
        cleanup_run = self.db.query(models.StravaCleanupRun).one()
        self.assertEqual(cleanup_run.mode, "pending")
        self.assertEqual(cleanup_run.user_id, 10)

    def test_corrected_sport_and_month_remove_old_cache(self):
        self.contribute(10,100)
        activity=models.Activity(user_id=10,athlete_id=789,strava_activity_id=100,
                                 name='Corrected ride',sport='ride',activity_type='Ride',
                                 start_date=dt.datetime(2026,2,10),distance=2000,elapsed_time=600)
        self.db.add(activity)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db,activity=activity)
        self.assertEqual(self.db.query(models.RunnerProfileMonthly).filter_by(user_id=10,sport='run',year_month=self.month).count(),0)
        contribution=self.db.query(models.RunnerProfileActivityContribution).filter_by(user_id=10,metric_scope='activity_meta').one()
        self.assertEqual(contribution.sport,'ride')
        self.assertEqual(contribution.activity_start_date.month,2)

    def test_legacy_month_is_frozen_after_import_and_archived_deletion(self):
        month_row = models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=7200,
            total_points=999, extra={"legacy": "preserve"},
        )
        self.db.add(month_row)
        self.db.add(models.RunnerProfileActivityContribution(
            user_id=10, strava_activity_id=500, sport="run",
            activity_start_date=dt.datetime(2026, 1, 10), metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=600,
        ))
        self.db.commit()
        logic.remove_archived_activity_contributions(self.db, user_id=10, strava_activity_id=500)
        self.db.commit()
        self.db.expire_all()
        preserved = self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=self.month, metric_scope="slope_zone"
        ).one()
        self.assertEqual((preserved.total_duration_sec, preserved.total_points, preserved.extra),
                         (7200, 999, {"legacy": "preserve"}))
        state = self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=10, sport="run", year_month=self.month
        ).one()
        self.assertFalse(state.reconstructible)
        self.assertTrue(state.stale)
        activity = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=501,
            sport="run", start_date=dt.datetime(2026, 1, 15), elapsed_time=1200,
        )
        self.db.add(activity)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        self.assertEqual(preserved.total_duration_sec, 7200)
        self.assertEqual(self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, strava_activity_id=501, metric_scope="activity_meta"
        ).count(), 1)

    def test_delete_redacts_identifiable_details_from_frozen_month(self):
        start = dt.datetime(2026, 1, 10)
        target = {"activity_id": 41, "start_ts": start.isoformat(), "name": "Target", "avg_mgdl": 140}
        peer = {"activity_id": 41, "start_ts": "2026-01-11T00:00:00", "name": "Other", "avg_mgdl": 130}
        totals = {"endurance": {"count": 2, "sum_avg_mgdl": 270}}
        glucose = models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="glucose_activity",
            extra={"activities": [target, peer], "profile_stats": totals},
        )
        series = models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="series_splits",
            extra={"samples": [{"activity_id": 41, "date": start.isoformat()}],
                   "best_series": {"activity_id": 41, "date": start.isoformat()}, "series_count": 3},
        )
        vertical = models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="ascent_window",
            dplus_total_m=300, extra={"activity_id": 41, "activity_name": "Target", "label": "15 min"},
        )
        self.db.add_all([glucose, series, vertical, models.RunnerProfileActivityContribution(
            user_id=10, sport="run", strava_activity_id=500, activity_start_date=start,
            metric_scope="activity_meta", extra={"activity_id": 41},
        )])
        self.db.commit()

        for _ in range(2):
            logic.remove_archived_activity_contributions(self.db, user_id=10, strava_activity_id=500)
            self.db.commit()
        self.db.expire_all()
        self.assertEqual(glucose.extra, {"activities": [peer], "profile_stats": totals})
        self.assertEqual(series.extra, {"samples": [], "series_count": 3})
        self.assertEqual((vertical.extra, vertical.dplus_total_m), ({"label": "15 min"}, 300))

    def test_live_deletion_redacts_legacy_details_without_contributions(self):
        activity = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=500, sport="run",
            start_date=dt.datetime(2026, 1, 10),
        )
        self.db.add(activity)
        self.db.flush()
        cache = models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="glucose_activity",
            extra={"activities": [{"activity_id": activity.id, "avg_mgdl": 150}]},
        )
        self.db.add(cache)
        self.db.commit()
        logic.delete_activity_live_data(self.db, activity=activity, rebuild_month_cache=True)
        self.db.commit()
        self.db.expire_all()
        self.assertEqual(cache.extra, {"activities": []})

    def test_new_month_tracks_and_rebuilds_complete_contributions(self):
        for source in (601, 602):
            activity = models.Activity(
                user_id=10, athlete_id=789, strava_activity_id=source, sport="run",
                start_date=dt.datetime(2026, 2, 10), elapsed_time=1200, distance=3000,
            )
            self.db.add(activity)
            self.db.flush()
            logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        state = self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1)
        ).one()
        self.assertTrue(state.reconstructible)
        self.assertFalse(state.stale)
        volume = self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1), metric_scope="volume_weekly"
        ).one()
        self.assertEqual(volume.total_points, 2)

    def test_new_month_does_not_publish_volume_from_unverified_previous_month(self):
        self.db.add(models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=7200,
        ))
        activity = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=670, sport="run",
            start_date=dt.datetime(2026, 2, 3), elapsed_time=1200, distance=4000,
        )
        self.db.add(activity)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        self.assertEqual(self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1),
            metric_scope="volume_weekly",
        ).count(), 0)
        state = self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1),
        ).one()
        self.assertTrue(state.stale)

    def test_late_month_volume_does_not_depend_on_previous_month(self):
        self.db.add(models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1), metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=7200,
        ))
        activity = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=671, sport="run",
            start_date=dt.datetime(2026, 3, 31, 12), elapsed_time=1200, distance=4000,
        )
        self.db.add(activity)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        volume = self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 3, 1),
            metric_scope="volume_weekly",
        ).one()
        self.assertEqual(volume.total_distance_m, 1000)
        self.assertFalse(self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 3, 1)
        ).one().stale)

    def test_previous_month_of_another_user_does_not_block_volume(self):
        self.db.add(models.RunnerProfileMonthly(
            user_id=20, sport="run", year_month=self.month, metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=7200,
        ))
        activity = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=674, sport="run",
            start_date=dt.datetime(2026, 2, 3), elapsed_time=1200, distance=4000,
        )
        self.db.add(activity)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        self.assertEqual(self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1),
            metric_scope="volume_weekly",
        ).one().total_distance_m, 1000)
        self.assertFalse(self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1)
        ).one().stale)

    def test_existing_volume_is_preserved_if_previous_month_becomes_unverifiable(self):
        previous = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=672, sport="run",
            start_date=dt.datetime(2026, 1, 25), elapsed_time=1200, distance=4000,
        )
        current = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=673, sport="run",
            start_date=dt.datetime(2026, 2, 3), elapsed_time=1200, distance=4000,
        )
        self.db.add(previous)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=previous)
        self.db.add(current)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=current)
        volume = self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1),
            metric_scope="volume_weekly",
        ).one()
        self.assertEqual(volume.total_distance_m, 2000)
        self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=10, sport="run", year_month=self.month
        ).one().stale = True
        current.distance = 8000
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=current)
        self.db.expire_all()
        self.assertEqual(self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1),
            metric_scope="volume_weekly",
        ).one().total_distance_m, 2000)
        self.assertTrue(self.db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1)
        ).one().stale)
        self.assertEqual(self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, strava_activity_id=673, metric_scope="activity_meta"
        ).one().total_distance_m, 8000)

    def test_partial_sensor_data_uses_observed_duration_across_activities(self):
        for source, cadence in ((680, 160), (681, 180)):
            activity = models.Activity(
                user_id=10, athlete_id=789, strava_activity_id=source, sport="run",
                start_date=dt.datetime(2026, 2, 10), elapsed_time=20, distance=40,
            )
            self.db.add(activity)
            self.db.flush()
            for idx in range(3):
                has_sensor = source == 681 or idx == 0
                self.db.add(models.ActivityStreamPoint(
                    activity_id=activity.id, idx=idx, elapsed_time=idx * 10,
                    distance=idx * 20, altitude=100, slope_percent=2, hr_zone="Zone 2",
                    moving=True, cadence=cadence if has_sensor else float("inf"),
                    velocity=2 if has_sensor else None,
                    vertical_speed_m_per_h=600 if has_sensor else float("inf"),
                ))
            self.db.flush()
            logic.compute_and_store_zone_slope_aggs(self.db, activity=activity, user_id=10)
            logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        contributions = self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, sport="run", metric_scope="slope_zone",
        ).order_by(models.RunnerProfileActivityContribution.strava_activity_id).all()
        self.assertEqual([row.cadence_duration_sec for row in contributions], [10, 20])
        self.assertEqual([row.vam_duration_sec for row in contributions], [10, 20])
        self.assertEqual([row.velocity_duration_sec for row in contributions], [10, 20])
        monthly = self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1),
            metric_scope="slope_zone", hr_zone="Zone 2", slope_band="S0_5",
        ).one()
        self.assertAlmostEqual(monthly.avg_cadence_spm, (160 * 10 + 180 * 20) / 30)
        live = logic.build_runner_profile(self.db, user_id=10, sport="run")
        self.assertAlmostEqual(
            live["zones"]["Zone 2"]["S0_5"]["avg_cadence_spm"], monthly.avg_cadence_spm
        )

    def test_sport_exclusion_is_reversible_and_keeps_glucose(self):
        from app.athlete_summary import load_summary
        activities = []
        for source, pace, vam in ((701, 300, 900), (702, 500, 800)):
            activity = models.Activity(
                user_id=10, athlete_id=789, strava_activity_id=source, sport="run",
                start_date=dt.datetime(2026, 2, 10), elapsed_time=1200, distance=3000,
                analytics_summary={"glycemia": {"version": "duration-v2", "observed_seconds": 600,
                                                 "pct_in_range": 80}},
            )
            self.db.add(activity)
            self.db.flush()
            self.db.add(models.ActivityZoneSlopeAgg(
                user_id=10, activity_id=activity.id, sport="run", hr_zone="Zone 2",
                slope_band="S0_5", duration_sec=600, num_points=100, avg_pace_s_per_km=pace,
            ))
            self.db.add(models.ActivityVamPeak(
                user_id=10, activity_id=activity.id, sport="run", window_min=5,
                max_vam_m_per_h=vam, start_idx=0, end_idx=1, gain_m=100, loss_m=0, loss_pct_vs_gain=0,
            ))
            self.db.flush()
            logic.update_runner_profile_monthly_from_activity(
                self.db, activity=activity,
                stats={"avg": 120, "version": "duration-v2", "observed_seconds": 600, "pct_in_range": 80},
            )
            logic.archive_activity_vam_peaks(self.db, activity, replace=True)
            logic.rebuild_user_vam_records(self.db, 10)
            self.db.commit()
            activities.append(activity)
        end = dt.datetime(2026, 3, 1)
        before = load_summary(self.db, 10, end=end)
        logic.set_activity_sport_exclusion(self.db, user_id=10, strava_activity_id=701, excluded=True)
        self.db.commit()
        profile = logic.get_cached_runner_profile(self.db, user_id=10, sport="run")
        self.assertEqual(profile["zones"]["Zone 2"]["S0_5"]["avg_pace_s_per_km"], 500)
        self.assertEqual(logic.get_archived_training_summary(self.db, user_id=10, sport="run")["activities_count"], 1)
        self.assertEqual(self.db.query(models.UserVamPR).filter_by(user_id=10, window_min=5).one().vam_m_per_h, 800)
        after = load_summary(self.db, 10, end=end)
        self.assertEqual(after["count"], 1)
        self.assertEqual((after["tir"], after["coverage"], after["observed_seconds"]),
                         (before["tir"], before["coverage"], before["observed_seconds"]))
        self.assertEqual(self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, strava_activity_id=701, metric_scope="glucose_activity"
        ).count(), 1)
        with self.assertRaisesRegex(ValueError, "Réintègre"):
            logic.upsert_activity_record(
                self.db, user_id=10, athlete_id=789, glucose_stats=None,
                strava_activity={"id": 701, "name": "Changed", "type": "Ride",
                                 "start_date": "2026-03-10T00:00:00Z"},
            )
        self.db.expire_all()
        self.assertEqual(self.db.query(models.Activity).filter_by(
            user_id=10, strava_activity_id=701
        ).one().sport, "run")
        self.assertEqual(self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, strava_activity_id=701, metric_scope="archive_pending"
        ).count(), 0)
        logic.update_runner_profile_monthly_from_activity(self.db, activity=activities[0],
            stats={"avg": 120, "version": "duration-v2", "observed_seconds": 600, "pct_in_range": 80})
        self.assertEqual(logic.get_archived_training_summary(self.db, user_id=10, sport="run")["activities_count"], 1)
        self.assertEqual(logic.purge_old_user_activities(
            self.db, user_id=10, now=dt.datetime(2026, 4, 1)
        ), 2)
        self.assertEqual(self.db.query(models.RunnerProfileActivityExclusion).filter_by(
            user_id=10, strava_activity_id=701
        ).count(), 1)
        logic.set_activity_sport_exclusion(self.db, user_id=10, strava_activity_id=701, excluded=False)
        self.db.commit()
        self.assertEqual(logic.get_archived_training_summary(self.db, user_id=10, sport="run")["activities_count"], 2)
        self.assertEqual(self.db.query(models.UserVamPR).filter_by(user_id=10, window_min=5).one().vam_m_per_h, 900)

    def test_exclusion_refuses_untrusted_month_without_changes(self):
        self.db.add(models.RunnerProfileActivityContribution(
            user_id=10, strava_activity_id=710, sport="run",
            activity_start_date=dt.datetime(2026, 1, 10), metric_scope="activity_meta",
        ))
        self.db.add(models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=7200,
        ))
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "mois concerné"):
            logic.set_activity_sport_exclusion(self.db, user_id=10, strava_activity_id=710, excluded=True)
        self.assertEqual(self.db.query(models.RunnerProfileActivityExclusion).count(), 0)
        self.assertEqual(self.db.query(models.RunnerProfileMonthly).one().total_duration_sec, 7200)
        self.assertEqual(self.db.query(models.RunnerProfileActivityContribution).count(), 1)

    def test_exclusion_rejects_unverifiable_following_volume_or_vam(self):
        activity = models.Activity(
            user_id=10, athlete_id=789, strava_activity_id=711, sport="run",
            start_date=dt.datetime(2026, 1, 25), elapsed_time=1200, distance=3000,
        )
        self.db.add(activity)
        self.db.flush()
        logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        self.db.add(models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=dt.date(2026, 2, 1),
            metric_scope="volume_weekly", total_distance_m=9000,
        ))
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "mois concerné"):
            logic.set_activity_sport_exclusion(self.db, user_id=10, strava_activity_id=711, excluded=True)
        self.assertEqual(self.db.query(models.RunnerProfileActivityExclusion).count(), 0)
        self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, year_month=dt.date(2026, 2, 1)
        ).delete()
        self.db.add(models.UserVamPR(user_id=10, sport="run", window_min=5, vam_m_per_h=850))
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "record VAM"):
            logic.set_activity_sport_exclusion(self.db, user_id=10, strava_activity_id=711, excluded=True)
        self.assertEqual(self.db.query(models.UserVamPR).one().vam_m_per_h, 850)
        self.assertEqual(self.db.query(models.RunnerProfileActivityExclusion).count(), 0)

    def test_sport_type_is_archived_without_reclassifying_the_legacy_family(self):
        activity = logic.upsert_activity_record(
            self.db, user_id=10, athlete_id=789,
            strava_activity={"id": 110, "type": "Run", "sport_type": "TrailRun",
                             "start_date": "2026-01-10T00:00:00Z"},
            glucose_stats=None,
        )
        self.assertEqual((activity.activity_type, activity.activity_type_source, activity.sport),
                         ("TrailRun", "sport_type", "run"))
        logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        meta = self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, strava_activity_id=110, metric_scope="activity_meta").one()
        self.assertEqual(meta.extra["activity_type"], "TrailRun")
        self.assertEqual(meta.extra["activity_type_source"], "sport_type")
        self.assertEqual(logic.normalize_activity_type("running"), "run")
        self.assertEqual(logic.normalize_activity_type("cycling"), "ride")

    def test_nonfinite_points_and_inconsistent_recorded_speed_are_excluded(self):
        previous=SimpleNamespace(elapsed_time=0,distance=0,altitude=100,velocity=2,moving=True)
        for field,value in [('elapsed_time',float('nan')),('distance',float('inf')),
                            ('altitude',float('nan')),('velocity',float('inf')),
                            ('velocity',50),('velocity',-2),('distance','invalid')]:
            current=SimpleNamespace(elapsed_time=5,distance=10,altitude=101,velocity=2,moving=True)
            setattr(current,field,value)
            with self.subTest(field=field,value=value):
                self.assertFalse(logic.is_valid_activity_stream_interval(previous,current))
        self.assertTrue(logic.is_valid_activity_stream_interval(previous,SimpleNamespace(
            elapsed_time=5,distance=10,altitude=101,velocity=2,moving=True)))

    def test_retention_preserves_pending_and_legacy_partial_archives(self):
        now = dt.datetime(2026, 3, 1)
        for index, scope in enumerate(("archive_pending", "slope_zone"), start=1):
            activity = models.Activity(
                user_id=10, athlete_id=789, strava_activity_id=200 + index,
                name="Old", sport="run", start_date=now-dt.timedelta(days=30),
                elapsed_time=1200,
            )
            self.db.add(activity)
            self.db.add(models.RunnerProfileActivityContribution(
                user_id=10, strava_activity_id=200 + index, sport="run",
                activity_start_date=activity.start_date, metric_scope=scope,
            ))
        self.db.commit()
        self.assertEqual(logic.purge_old_user_activities(self.db, user_id=10, now=now), 0)
        self.assertEqual(self.db.query(models.Activity).count(), 2)

    def test_retention_does_not_rebuild_incomplete_historical_month(self):
        when = dt.datetime(2026, 1, 10)
        for source in (210, 211):
            self.db.add(models.Activity(
                user_id=10, athlete_id=789, strava_activity_id=source,
                sport="run", start_date=when, elapsed_time=1200,
            ))
        self.db.add(models.RunnerProfileActivityContribution(
            user_id=10, strava_activity_id=210, sport="run",
            activity_start_date=when, metric_scope="activity_meta", total_duration_sec=1200,
        ))
        self.db.add(models.RunnerProfileMonthly(
            user_id=10, sport="run", year_month=self.month, metric_scope="slope_zone",
            hr_zone="Zone 2", slope_band="S0_5", total_duration_sec=7650,
            total_points=999, extra={"legacy": "preserve"},
        ))
        self.db.commit()
        self.assertEqual(logic.purge_old_user_activities(
            self.db, user_id=10, now=dt.datetime(2026, 3, 1)
        ), 1)
        self.db.expire_all()
        remaining = self.db.query(models.Activity).filter_by(user_id=10).one()
        self.assertEqual(remaining.strava_activity_id, 211)
        self.assertEqual(self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, strava_activity_id=211
        ).count(), 0)
        cached = self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, year_month=self.month, metric_scope="slope_zone"
        ).one()
        self.assertEqual((cached.total_duration_sec, cached.total_points, cached.extra),
                         (7650, 999, {"legacy": "preserve"}))

    def test_retention_creates_missing_month_without_losing_other_live_activity(self):
        for source, day in ((212, 10), (213, 25)):
            self.db.add(models.Activity(
                user_id=10, athlete_id=789, strava_activity_id=source, sport="run",
                start_date=dt.datetime(2026, 1, day), elapsed_time=1200, distance=3000,
            ))
        self.db.commit()
        self.assertEqual(logic.purge_old_user_activities(
            self.db, user_id=10, now=dt.datetime(2026, 2, 1), retention_days=15
        ), 1)
        contributions = self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, metric_scope="activity_meta"
        ).all()
        self.assertEqual({row.strava_activity_id for row in contributions}, {212, 213})
        volume = self.db.query(models.RunnerProfileMonthly).filter_by(
            user_id=10, sport="run", year_month=self.month, metric_scope="volume_weekly"
        ).one()
        self.assertEqual(volume.total_points, 2)

    def test_dplus_requires_a_complete_continuous_window(self):
        activity = models.Activity(user_id=10, athlete_id=789, strava_activity_id=300,
                                   sport="run", start_date=dt.datetime(2026, 1, 10), elapsed_time=120)
        self.db.add(activity)
        self.db.flush()
        for idx, seconds in enumerate((0, 20, 40, 60, 120)):
            self.db.add(models.ActivityStreamPoint(
                activity_id=activity.id, idx=idx, elapsed_time=seconds,
                distance=seconds*2, altitude=seconds/10, moving=True,
            ))
        self.db.flush()
        windows = {row["window_id"]: row for row in logic.compute_best_dplus_windows(
            self.db, user_id=10, sport="run", activity_ids=[activity.id])}
        self.assertEqual(windows["1m"]["duration_sec"], 60)
        self.assertAlmostEqual(windows["1m"]["gain_m"], 6)
        self.assertEqual(windows["5m"]["gain_m"], 0)
        self.db.query(models.ActivityStreamPoint).filter_by(activity_id=activity.id, idx=2).one().moving = False
        self.db.flush()
        windows = {row["window_id"]: row for row in logic.compute_best_dplus_windows(
            self.db, user_id=10, sport="run", activity_ids=[activity.id])}
        self.assertEqual(windows["1m"]["gain_m"], 0)

    def test_recent_series_uses_exact_activity_dates_not_full_month(self):
        cutoff = dt.datetime(2026, 1, 15)
        for activity_id, day, pace in ((1, 10, 250), (2, 20, 300)):
            self.db.add(models.RunnerProfileActivityContribution(
                user_id=10, strava_activity_id=activity_id, sport="run",
                activity_start_date=dt.datetime(2026, 1, day), metric_scope="series_splits",
                slope_band="D1000", hr_zone="R5", avg_pace_s_per_km=pace,
                total_points=5, extra={"sample": {"avg_pace_s_per_km": pace}},
            ))
        self.db.flush()
        matrix = logic.get_series_splits_matrix(self.db, user_id=10, date_from=cutoff,
                                               date_to=dt.datetime(2026, 2, 1), exact_dates=True)
        cell = next(row for row in matrix["rows"] if row["distance_m"] == 1000)["cells"][4]
        self.assertEqual(cell["avg_pace_s_per_km"], 300)
        self.assertEqual(cell["best_activity_date"], dt.datetime(2026, 1, 20))
        projection = logic.compute_distance_projections(matrix)[0]
        self.assertEqual(projection["source_date"], dt.datetime(2026, 1, 20))

    def test_drift_summary_survives_retention(self):
        activity = models.Activity(user_id=10, athlete_id=789, strava_activity_id=400,
                                   sport="run", activity_type="TrailRun", average_heartrate=140,
                                   start_date=dt.datetime(2026, 1, 10), elapsed_time=3600)
        self.db.add(activity)
        self.db.flush()
        with patch.object(logic, "compute_terrain_adjusted_cardiac_drift",
                          return_value={"available": True, "percent": 3.2}):
            logic.update_runner_profile_monthly_from_activity(self.db, activity=activity)
        self.assertEqual(logic.purge_old_user_activities(self.db, user_id=10, now=dt.datetime(2026, 3, 1)), 1)
        meta = self.db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=10, strava_activity_id=400, metric_scope="activity_meta").one()
        self.assertEqual(meta.extra["cardiac_drift"]["percent"], 3.2)
        self.assertEqual(meta.extra["activity_type"], "TrailRun")
        self.assertEqual(meta.extra["average_heartrate"], 140)

    def test_vam_records_rebuild_after_correction_retention_and_deletion(self):
        activities = []
        for source, value in ((501, 900), (502, 800)):
            activity = models.Activity(user_id=10, athlete_id=789, strava_activity_id=source,
                                       sport="run", start_date=dt.datetime(2026, 1, 10), elapsed_time=1200)
            self.db.add(activity)
            self.db.flush()
            self.db.add(models.ActivityVamPeak(user_id=10, activity_id=activity.id, sport="run",
                window_min=5, max_vam_m_per_h=value, start_idx=0, end_idx=1, gain_m=100, loss_m=0, loss_pct_vs_gain=0))
            self.db.flush()
            logic.archive_activity_vam_peaks(self.db, activity, replace=True)
            activities.append(activity)
        logic.rebuild_user_vam_records(self.db, 10)
        pr = self.db.query(models.UserVamPR).filter_by(user_id=10, sport="run", window_min=5).one()
        self.assertEqual((pr.vam_m_per_h, pr.source_strava_activity_id), (900, 501))
        peak = self.db.query(models.ActivityVamPeak).filter_by(activity_id=activities[0].id).one()
        peak.max_vam_m_per_h = 700
        self.db.flush()
        logic.archive_activity_vam_peaks(self.db, activities[0], replace=True)
        logic.rebuild_user_vam_records(self.db, 10)
        self.assertEqual((pr.vam_m_per_h, pr.source_strava_activity_id), (800, 502))
        self.db.commit()
        self.assertEqual(logic.purge_old_user_activities(self.db, user_id=10, now=dt.datetime(2026, 3, 1)), 2)
        self.db.expire_all()
        pr = self.db.query(models.UserVamPR).filter_by(user_id=10, sport="run", window_min=5).one()
        self.assertIsNone(pr.activity_id)
        self.assertEqual(pr.source_strava_activity_id, 502)
        logic.remove_archived_activity_contributions(self.db, user_id=10, strava_activity_id=502)
        self.assertEqual((pr.vam_m_per_h, pr.source_strava_activity_id), (700, 501))

    def test_unknown_legacy_vam_record_is_preserved_when_new_peak_is_removed(self):
        self.db.add(models.UserVamPR(user_id=10, sport="run", window_min=5, vam_m_per_h=850))
        activity = models.Activity(user_id=10, athlete_id=789, strava_activity_id=503,
                                   sport="run", start_date=dt.datetime(2026, 1, 10), elapsed_time=1200)
        self.db.add(activity)
        self.db.flush()
        self.db.add(models.ActivityVamPeak(user_id=10, activity_id=activity.id, sport="run",
            window_min=5, max_vam_m_per_h=900, start_idx=0, end_idx=1, gain_m=100, loss_m=0, loss_pct_vs_gain=0))
        self.db.flush()
        logic.archive_activity_vam_peaks(self.db, activity, replace=True)
        logic.rebuild_user_vam_records(self.db, 10)
        self.assertEqual(self.db.query(models.UserVamPR).filter_by(user_id=10).one().vam_m_per_h, 900)
        logic.delete_activity_live_data(self.db, activity=activity, rebuild_month_cache=True)
        pr = self.db.query(models.UserVamPR).filter_by(user_id=10).one()
        self.assertEqual(pr.vam_m_per_h, 850)
        self.assertIsNone(pr.source_strava_activity_id)

    def test_vam_peak_uses_exact_duration_and_clears_obsolete_windows(self):
        from app.main import compute_and_store_vam_peaks
        activity = models.Activity(user_id=10, athlete_id=789, strava_activity_id=504,
                                   sport="run", start_date=dt.datetime(2026, 1, 10), elapsed_time=306)
        self.db.add(activity)
        self.db.flush()
        for idx in range(19):
            seconds = idx * 17
            self.db.add(models.ActivityStreamPoint(
                activity_id=activity.id, idx=idx, elapsed_time=seconds,
                altitude=seconds / 10, distance=seconds * 2, moving=True,
            ))
        self.db.flush()
        compute_and_store_vam_peaks(self.db, activity, 10)
        peak = self.db.query(models.ActivityVamPeak).filter_by(activity_id=activity.id, window_min=5).one()
        self.assertAlmostEqual(peak.max_vam_m_per_h, 360)
        self.assertEqual((peak.end_ts - peak.start_ts).total_seconds(), 300)
        self.assertEqual(peak.method, "window_exact_v2")
        for point in self.db.query(models.ActivityStreamPoint).filter_by(activity_id=activity.id):
            point.altitude = 0
        self.db.flush()
        compute_and_store_vam_peaks(self.db, activity, 10)
        self.assertIsNone(activity.max_vam_5m)
        self.assertEqual(self.db.query(models.ActivityVamPeak).filter_by(activity_id=activity.id).count(), 0)


if __name__ == '__main__':
    unittest.main()
