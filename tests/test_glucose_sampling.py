"""Native CGM cadence is independent of the density of Strava measurements."""
import datetime as dt
import unittest

from app.glucose_metrics import chart_series, summarize
from app.strava_report import glucose_report


class GlucoseSamplingTests(unittest.TestCase):
    def test_fifteen_and_three_minute_samples_cover_time_without_strava_points(self):
        start = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        end = start + dt.timedelta(hours=1)
        for cadence in (900, 180):
            with self.subTest(cadence=cadence):
                samples = [{'ts': start + dt.timedelta(seconds=t), 'mgdl': 120}
                           for t in range(0, 3601, cadence)]
                metrics = summarize(samples, start, end)
                self.assertEqual(metrics['observed_seconds'], 3600)
                self.assertEqual(metrics['coverage_percent'], 100)
                # The glucose section works without any Strava HR/GPS stream.
                self.assertIn('moyenne 120 mg/dL', glucose_report(samples, start, end, [], [], [], None))

    def test_fifteen_minute_cadence_tolerates_small_timestamp_jitter(self):
        samples = [{'ts': t, 'mgdl': 120} for t in (0, 902, 1801, 2704, 3603)]
        metrics = summarize(samples, 0, 3603)
        self.assertEqual(metrics['observed_seconds'], 3603)
        self.assertEqual(metrics['coverage_percent'], 100)
        self.assertFalse(any(point['y'] is None for point in chart_series(samples)))

    def test_measured_coverage_remains_separate_from_the_continuous_curve(self):
        for samples, end, observed in [
            ([{'ts': t, 'mgdl': 120} for t in (0, 900, 2700, 3600, 4500)], 4500, 2700),
            ([{'ts': t, 'mgdl': 120} for t in (0, 180, 360, 720, 900, 1080)], 1080, 720),
        ]:
            with self.subTest(end=end):
                self.assertEqual(summarize(samples, 0, end)['observed_seconds'], observed)
                self.assertTrue(any(point['y'] is None for point in chart_series(samples, reconstruct=False)))
                self.assertFalse(any(point['y'] is None for point in chart_series(samples)))

    def test_one_isolated_point_does_not_create_observed_time(self):
        self.assertFalse(summarize([{'ts': 300, 'mgdl': 120}], 0, 900)['available'])
