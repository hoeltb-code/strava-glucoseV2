import test from 'node:test';
import assert from 'node:assert/strict';
import {timelineTickStep, formatRulerTime, snapTime, stackIntervals} from '../static/js/gps-3d-timeline.js';
import {matchesSearch} from '../static/js/gps-3d-studio-layout.js';

test('timeline ruler step keeps labels readable at every zoom', () => {
  assert.equal(timelineTickStep(120, 800, 80), 15);
  assert.equal(timelineTickStep(120, 48000, 80), 0.2);
  assert.equal(timelineTickStep(100000, 100, 80), 3600);
  assert.equal(formatRulerTime(75, 5), '01:15');
  assert.equal(formatRulerTime(3.4, 0.2), '00:03.4');
});

test('timeline snapping magnetizes the playhead and bounds, otherwise rounds to 0.1 s', () => {
  assert.deepEqual(snapTime(10.2, {durationSec: 60, pxPerSec: 20, targets: [10]}), {time: 10, snapped: true});
  assert.deepEqual(snapTime(59.8, {durationSec: 60, pxPerSec: 20}), {time: 60, snapped: true});
  const free = snapTime(12.34, {durationSec: 60, pxPerSec: 20, targets: [10]});
  assert.equal(free.snapped, false);
  assert.ok(Math.abs(free.time - 12.3) < 1e-9);
  assert.equal(snapTime(-4, {durationSec: 60, pxPerSec: 0.1}).time, 0);
});

test('overlapping POI intervals are stacked on separate rows', () => {
  const {rows, count} = stackIntervals([
    {id: 'a', start: 0, end: 5},
    {id: 'b', start: 2, end: 6},
    {id: 'c', start: 5, end: 8},
  ]);
  assert.equal(count, 2);
  assert.deepEqual([rows.get('a'), rows.get('b'), rows.get('c')], [0, 1, 0]);
  assert.equal(stackIntervals([]).count, 1);
});

test('settings search ignores accents, case and word order', () => {
  assert.ok(matchesSearch('Profil altimétrique · Hauteur', 'ALTIMETRIQUE profil'));
  assert.ok(matchesSearch('Caméra', 'camera'));
  assert.ok(!matchesSearch('Météo historique', 'kilométrage'));
  assert.ok(matchesSearch('Tout', '   '));
});
