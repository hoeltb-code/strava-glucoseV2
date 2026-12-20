"""Continuous estimates never replace or masquerade as sensor measurements."""
import copy
import math
import unittest

from app.glucose_metrics import chart_series, reconstructed_curve, reconstructed_summary, summarize


class GlucoseReconstructionTests(unittest.TestCase):
    def test_two_points_create_a_curved_transition_with_exact_endpoints(self):
        samples = [{'ts': 0, 'mgdl': 100}, {'ts': 900, 'mgdl': 160}]
        original = copy.deepcopy(samples)
        curve = reconstructed_curve(samples, step_seconds=225)
        self.assertEqual([p['x'] for p in curve], [0, 225, 450, 675, 900])
        self.assertEqual([p['y'] for p in curve], [100, 109.375, 130, 150.625, 160])
        self.assertEqual([p['estimated'] for p in curve], [False, True, True, True, False])
        self.assertEqual(samples, original)
        metrics = reconstructed_summary(samples, 0, 900)
        self.assertAlmostEqual(metrics['avg'], 130)
        self.assertEqual((metrics['min'], metrics['max']), (100, 160))

    def test_neighboring_measurements_shape_the_curve_without_overshoot(self):
        samples = [{'ts': t, 'mgdl': v} for t, v in [(0, 100), (900, 150), (1800, 120), (2700, 180)]]
        curve = reconstructed_curve(samples)
        actual = {p['x']: p['y'] for p in curve if not p['estimated']}
        self.assertEqual(actual, {p['ts']: p['mgdl'] for p in samples})
        for a, b in zip(samples, samples[1:]):
            values = [p['y'] for p in curve if a['ts'] <= p['x'] <= b['ts']]
            self.assertTrue(all(min(a['mgdl'], b['mgdl']) <= v <= max(a['mgdl'], b['mgdl']) for v in values))
        quarter = next(p['y'] for p in curve if p['x'] == 1140)
        self.assertNotAlmostEqual(quarter, 150 + (120 - 150) * 240 / 900)

    def test_long_gaps_are_continuous_and_tagged_as_estimated(self):
        samples = [{'ts': t, 'mgdl': v} for t, v in [(0, 110), (900, 120), (6300, 140), (7200, 130)]]
        curve = chart_series(samples)
        self.assertTrue(any(p['gap_filled'] for p in curve))
        self.assertTrue(all(p['y'] is not None and math.isfinite(p['y']) for p in curve))
        self.assertTrue(all(b['x'] - a['x'] <= 60 for a, b in zip(curve, curve[1:])))
        measured = summarize(samples, 0, 7200)
        modelled = reconstructed_summary(samples, 0, 7200)
        self.assertEqual(measured['coverage_percent'], 25)
        self.assertEqual(modelled['coverage_percent'], 100)
        self.assertEqual(modelled['measured_coverage_percent'], 25)
        self.assertEqual(modelled['reconstructed_seconds'], 5400)
        self.assertTrue(modelled['estimated'])

    def test_estimates_stay_between_first_and_last_measurements(self):
        curve = reconstructed_curve([{'ts': 0, 'mgdl': 100}, {'ts': 900, 'mgdl': 160}], -300, 1200)
        self.assertEqual((curve[0]['x'], curve[-1]['x']), (0, 900))
        clipped = reconstructed_curve([{'ts': 0, 'mgdl': 100}, {'ts': 900, 'mgdl': 160}], 225, 675)
        self.assertEqual((clipped[0]['y'], clipped[-1]['y']), (109.375, 150.625))
        self.assertTrue(all(p['estimated'] for p in clipped))

    def test_single_invalid_and_duplicate_measurements(self):
        self.assertEqual(reconstructed_curve([]), [])
        self.assertEqual(reconstructed_curve([{'ts': 0, 'mgdl': math.nan}]), [])
        self.assertFalse(reconstructed_summary([{'ts': 300, 'mgdl': 120}], 0, 600)['available'])
        curve = reconstructed_curve([{'ts': 0, 'mgdl': 100}, {'ts': 0, 'mgdl': 120}, {'ts': 900, 'mgdl': 120}])
        self.assertTrue(all(p['y'] == 120 for p in curve))
        self.assertEqual(reconstructed_curve([{'ts': 0, 'mgdl': 100}], 1, 2), [])

    def test_extreme_duration_has_bounded_output(self):
        curve = reconstructed_curve([{'ts': 0, 'mgdl': 100}, {'ts': 1e9, 'mgdl': 150}], max_points=100)
        self.assertLessEqual(len(curve), 101)
        self.assertEqual((curve[0]['y'], curve[-1]['y']), (100, 150))

    def test_previously_derived_values_are_not_relabelled_as_sensor_measurements(self):
        curve = reconstructed_curve([{'ts': 0, 'mgdl': 100, 'estimated': True},
                                     {'ts': 900, 'mgdl': 150, 'estimated': True}])
        self.assertTrue(all(p['estimated'] for p in curve))
