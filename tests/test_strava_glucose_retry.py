"""Glucose arriving after the first Strava report must not be lost permanently."""
import copy
import datetime as dt
import unittest
from unittest.mock import AsyncMock, patch

import tests.test_env  # noqa: F401
from app import main
from app.models import Activity, ActivityEnrichmentJob, GlucosePoint, UserSettings
from tests.test_data_pages import make_fixture


class GlucoseRetryDecisionTests(unittest.IsolatedAsyncioTestCase):
    async def test_activity_too_short_is_not_retried_for_more_glucose(self):
        for reason in (None, 'libre_no_points'):
            result = {'full_block_built': True, 'strava_description_updated': True,
                      'glucose_report_enabled': True, 'glucose_report_included': False,
                      'glucose_report_reason': 'glucose_activity_too_short',
                      'has_glucose_coverage': False, 'live_fetch_reason': reason}
            with patch.object(main, 'StravaClient', return_value=AsyncMock()), \
                 patch.object(main, 'process_activity_core', new=AsyncMock(return_value=result)):
                outcome = await main._perform_strava_activity_enrichment(
                    9900100, user_id=10, trigger_source='webhook')
            self.assertEqual(outcome['status'], 'succeeded')
            self.assertFalse(outcome['retryable'])

    async def test_sports_report_is_not_final_when_glucose_is_still_missing(self):
        for reason in (None, 'libre_no_points', 'dexcom_no_points',
                       'carelink_no_points', 'nightscout_no_points'):
            with self.subTest(reason=reason):
                result = {'full_block_built': True, 'strava_description_updated': True,
                          'glucose_report_enabled': True, 'has_glucose_coverage': False,
                          'live_fetch_reason': reason}
                client = AsyncMock()
                with patch.object(main, 'StravaClient', return_value=client), \
                     patch.object(main, 'process_activity_core', new=AsyncMock(return_value=result)):
                    outcome = await main._perform_strava_activity_enrichment(
                        9900100, user_id=10, trigger_source='webhook')
                self.assertEqual(outcome['status'], 'deferred')
                self.assertTrue(outcome['retryable'])

    async def test_missing_credentials_or_opt_out_do_not_schedule_glucose_retries(self):
        for enabled, reason in [(False, 'libre_no_points'), (True, 'no_active_source'),
                                (True, 'libre_missing_credentials')]:
            with self.subTest(enabled=enabled, reason=reason):
                result = {'full_block_built': True, 'strava_description_updated': True,
                          'glucose_report_enabled': enabled, 'has_glucose_coverage': False,
                          'live_fetch_reason': reason}
                with patch.object(main, 'StravaClient', return_value=AsyncMock()), \
                     patch.object(main, 'process_activity_core', new=AsyncMock(return_value=result)):
                    outcome = await main._perform_strava_activity_enrichment(
                        9900100, user_id=10, trigger_source='webhook')
                self.assertFalse(outcome['retryable'])


class GlucoseArrivalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        _, self.engine, self.factory = make_fixture()
        with self.factory() as db:
            self.start = db.get(Activity, 100).start_date
            db.query(GlucosePoint).delete()
            db.add(UserSettings(user_id=10, desc_enable_auto_block=True,
                                report_include_glucose=True,
                                glucose_report_consent_at=dt.datetime(2026, 1, 1)))
            db.commit()
        self.act = {'id': 9900100, 'athlete': {'id': 10}, 'name': 'Test',
                    'start_date': self.start.replace(tzinfo=dt.timezone.utc).isoformat(),
                    'elapsed_time': 3600, 'moving_time': 3600, 'distance': 10800,
                    'total_elevation_gain': 400, 'type': 'Run', 'description': 'Mon texte'}
        times = list(range(0, 3601, 10))
        self.streams = {'time': {'data': times}, 'distance': {'data': [t * 3 for t in times]},
                        'heartrate': {'data': [145] * len(times)}}
        self.client = AsyncMock()
        self.client.get_activity.side_effect = lambda _: copy.deepcopy(self.act)
        self.client.get_streams.side_effect = lambda _: copy.deepcopy(self.streams)

        async def update_description(_, description):
            self.act['description'] = description
        self.client.update_activity_description.side_effect = update_description
        for name, value in [('SessionLocal', self.factory), ('StravaClient', lambda **_: self.client),
                            ('purge_old_user_activities', lambda *a, **kw: 0)]:
            patcher = patch.object(main, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    async def asyncTearDown(self):
        self.engine.dispose()

    async def test_later_glucose_completes_existing_report_without_duplicates(self):
        with patch.object(main, 'get_cgm_graph_for_user', return_value=([], 'libre', {'reason': 'libre_no_points'})):
            first = await main.request_activity_enrichment(9900100, user_id=10, trigger_source='webhook')
        self.assertEqual(first['status'], 'deferred')
        self.assertNotIn('🔬', self.act['description'])
        self.assertIn('🏁 Activité', self.act['description'])
        with self.factory() as db:
            job = db.query(ActivityEnrichmentJob).one()
            self.assertEqual(job.status, 'retry')
            job.next_retry_at = dt.datetime.utcnow() - dt.timedelta(seconds=1)
            for minute in range(0, 61, 5):
                db.add(GlucosePoint(user_id=10, ts=self.start + dt.timedelta(minutes=minute),
                                    mgdl=120, source='test'))
            db.commit()
        with patch.object(main, 'get_cgm_graph_for_user') as fetch:
            self.assertEqual(await main.process_pending_enrichment_jobs_once(), 1)
            fetch.assert_not_called()
        with self.factory() as db:
            self.assertEqual(db.query(ActivityEnrichmentJob).one().status, 'succeeded')
        self.assertIn('🔬 Glycémie', self.act['description'])
        self.assertTrue(self.act['description'].startswith('Mon texte\n\n'))
        self.assertEqual(self.act['description'].count('━━ DATA REPORT ━━'), 1)

    async def test_all_sports_publish_data_report_and_replace_legacy_wording(self):
        with self.factory() as db:
            for minute in (0, 60):
                db.add(GlucosePoint(user_id=10, ts=self.start + dt.timedelta(minutes=minute),
                                    mgdl=120, source='test'))
            db.commit()
        legacy = ("━━ RUNNING DATA REPORT ━━\n"
                  "80 % entre 70–180 mg/dL (courbe reconstituée)\n"
                  "Valeurs intermédiaires estimées entre les mesures du capteur.\n"
                  "Pour tous les fans de data —> Join us : https://example.test/\n"
                  "━━ FIN DATA REPORT ━━")
        for sport in ('Run', 'TrailRun', 'Walk', 'Hike', 'Ride', 'VirtualRide',
                      'Swim', 'Workout', 'WeightTraining'):
            with self.subTest(sport=sport):
                self.act.update(type=sport, sport_type=sport,
                                description='Mon texte\n\n' + legacy + '\n\nAutre service')
                with self.factory() as db:
                    db.get(Activity, 100).glucose_summary_block = legacy
                    db.commit()
                with patch.object(main, 'get_cgm_graph_for_user', return_value=([], None, {'reason': 'no_data'})):
                    await main.process_activity_core(self.act, self.streams, user_id=10,
                                                     activity_id=9900100, cli=self.client,
                                                     update_strava_description=True)
                description = self.act['description']
                self.assertTrue(description.startswith('Mon texte\n\nAutre service\n\n━━ DATA REPORT ━━\n'))
                self.assertEqual(description.count('━━ DATA REPORT ━━'), 1)
                self.assertIn('🔬 Glycémie · moyenne 120 mg/dL', description)
                self.assertNotIn('Glycémie estimée', description)
                self.assertNotIn('RUNNING DATA REPORT', description)
                self.assertNotIn('courbe reconstituée', description)
                self.assertNotIn('Valeurs intermédiaires estimées', description)
                with self.factory() as db:
                    self.assertTrue(db.get(Activity, 100).glucose_summary_block.startswith('━━ DATA REPORT ━━\n'))

    async def test_withdrawing_consent_stops_a_pending_glucose_export(self):
        with patch.object(main, 'get_cgm_graph_for_user', return_value=([], 'libre', {'reason': 'libre_no_points'})):
            first = await main.request_activity_enrichment(9900100, user_id=10, trigger_source='webhook')
            self.assertEqual(first['job_status'], 'retry')
            with self.factory() as db:
                preferences = db.query(UserSettings).filter_by(user_id=10).one()
                preferences.report_include_glucose = False
                preferences.glucose_report_consent_at = None
                db.query(ActivityEnrichmentJob).one().next_retry_at = dt.datetime.utcnow() - dt.timedelta(seconds=1)
                db.commit()
            await main.process_pending_enrichment_jobs_once()
        with self.factory() as db:
            job = db.query(ActivityEnrichmentJob).one()
            self.assertEqual(job.status, 'succeeded')
            self.assertEqual(job.last_reason, 'glucose_consent_missing')
            self.assertIsNone(job.next_retry_at)
        self.assertNotIn('🔬', self.act['description'])

    async def test_unavailable_data_stops_at_the_existing_attempt_limit(self):
        with self.factory() as db:
            db.add(ActivityEnrichmentJob(user_id=10, strava_activity_id=9900100,
                                        status='pending', attempts=main.ENRICHMENT_MAX_ATTEMPTS - 1))
            db.commit()
        with patch.object(main, 'get_cgm_graph_for_user', return_value=([], 'libre', {'reason': 'libre_no_points'})):
            result = await main.request_activity_enrichment(9900100, user_id=10, trigger_source='webhook')
        self.assertEqual(result['job_status'], 'failed')
        with self.factory() as db:
            job = db.query(ActivityEnrichmentJob).one()
            self.assertEqual(job.attempts, main.ENRICHMENT_MAX_ATTEMPTS)
            self.assertEqual(job.last_reason, 'libre_no_points')
            self.assertIsNone(job.next_retry_at)

    async def test_two_edge_points_keep_internal_estimate_flag_without_display_qualifier(self):
        with self.factory() as db:
            for minute in (0, 60):
                db.add(GlucosePoint(user_id=10, ts=self.start + dt.timedelta(minutes=minute),
                                    mgdl=120, source='test'))
            db.commit()
        with patch.object(main, 'get_cgm_graph_for_user', return_value=([], 'libre', {'reason': 'libre_no_points'})) as fetch:
            result = await main._perform_strava_activity_enrichment(9900100, user_id=10, trigger_source='webhook')
        fetch.assert_called_once()
        self.assertEqual(result['status'], 'succeeded')
        self.assertTrue(result['glucose_report_estimated'])
        self.assertIn('🔬 Glycémie · moyenne 120 mg/dL', self.act['description'])
        self.assertNotIn('Glycémie estimée', self.act['description'])
        self.assertNotIn('Valeurs intermédiaires estimées', self.act['description'])
        with self.factory() as db:
            self.assertEqual(db.query(GlucosePoint).filter_by(user_id=10).count(), 2)

    async def test_native_points_around_a_short_activity_are_not_discarded(self):
        self.act.update(elapsed_time=600, moving_time=600, distance=1800)
        self.streams = {'time': {'data': list(range(0, 601, 10))}}
        # One point lies inside the activity; its two neighbors belong to the
        # separate CGM timeline and bracket the start/end of the activity.
        with self.factory() as db:
            for seconds in (-600, 300, 1200):
                db.add(GlucosePoint(user_id=10, ts=self.start + dt.timedelta(seconds=seconds),
                                    mgdl=120, source='libre'))
            db.commit()
        with patch.object(main, 'get_cgm_graph_for_user', return_value=([], 'libre', {'reason': 'libre_no_points'})) as fetch:
            result = await main._perform_strava_activity_enrichment(9900100, user_id=10, trigger_source='webhook')
        fetch.assert_not_called()
        self.assertEqual(result['status'], 'succeeded')
        self.assertTrue(result['glucose_report_included'])
        self.assertIn('moyenne 120 mg/dL', self.act['description'])
