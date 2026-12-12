import test from 'node:test';
import assert from 'node:assert/strict';
import '../static/js/pace-curve.js';

const { planReference, targetAdjustment } = globalThis.PaceCurve;

const centers = { flat: 0, middle: 5, hill: 10, steep: 35 };
const lookup = id => ({ pace: { flat: 360, hill: 540 }[id], source: 'cohort' });

test('a short gap between measured slopes does not block the estimate', () => {
  const plan = planReference({ flat: 10, middle: .2, hill: 2 }, centers, lookup, false);
  assert.deepEqual(plan.references.middle, { pace: 450, source: 'interpolated' });
  assert.equal(plan.references.hill.source, 'cohort');
  assert.equal(planReference({ flat: 2, middle: 2 }, centers, lookup, false), null);
  assert.equal(planReference({ flat: 10, steep: .01 }, centers, lookup, false), null);
});

test('a generic distribution needs an objective and refuses extreme terrain', () => {
  const absent = () => ({ pace: null });
  assert.equal(planReference({ flat: 3, hill: 1 }, centers, absent, false), null);
  const model = planReference({ flat: 3, hill: 1 }, centers, absent, true);
  assert.equal(model.generic, true);
  assert.ok(model.references.hill.pace > model.references.flat.pace);
  assert.equal(planReference({ flat: 3, steep: .1 }, centers, absent, true), null);
  const base = 3 * model.references.flat.pace + model.references.hill.pace;
  assert.ok(Math.abs(base * targetAdjustment(base, 300, 2400).factor + 300 - 2400) < .001);
  assert.equal(targetAdjustment(base, 300, 300).invalid, true);
});
