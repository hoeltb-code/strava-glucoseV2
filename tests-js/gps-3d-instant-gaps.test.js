import test from 'node:test';
import assert from 'node:assert/strict';
import {normalizeRoute} from '../static/js/gps-3d-core.js';
import {raceStatesAtTime} from '../static/js/gps-3d-race-core.js';
import {normalizeCheckpointSettings} from '../static/js/gps-3d-checkpoints-core.js';
import {createInstantGapMatcher, instantRaceLeader, interpolateInstantGap} from '../static/js/gps-3d-instant-gaps.js';

const metersPerDegree = Math.PI / 180 * 6371008.8;
function runner(id, xs = [0, 1000, 2000, 3000], times = [0, 100, 200, 300], ys = 0) {
  const coordinates = normalizeRoute(xs.map((x, i) => ({lat: (Array.isArray(ys) ? ys[i] : ys) / metersPerDegree, lng: x / metersPerDegree}))).points;
  return {id, coordinates, samples: coordinates.map((p, i) => ({elapsedSec: times[i], routeDistanceM: p.distanceM, sourceDistanceM: p.distanceM, paceSecPerKm: 300 + i * 10}))};
}
// Reference's duration maps onto the video: use race elapsed seconds directly.
const at = (runners, t, camera = runners[0].id) => raceStatesAtTime(runners, runners[0].id, t, 0, runners[0].samples.at(-1).elapsedSec, camera);
const close = (actual, expected, tolerance = .05) => assert.ok(actual !== null && Math.abs(actual - expected) < tolerance, `${actual} != ${expected}`);

test('instant mode is optional, defaults to checkpoints and survives project JSON', () => {
  assert.equal(normalizeCheckpointSettings().mode, 'checkpoints');
  assert.equal(normalizeCheckpointSettings({mode: 'unknown'}).mode, 'checkpoints');
  const config = normalizeCheckpointSettings({mode: 'instant', toleranceM: 75, backgroundTransparencyPercent: 60});
  assert.deepEqual(normalizeCheckpointSettings(JSON.parse(JSON.stringify(config))), config);
});

test('GPS gaps compare passage times at the same place and include each current pace', () => {
  const ref = runner('ref'), slow = runner('slow', undefined, [0, 120, 240, 360], 20), fast = runner('fast', undefined, [0, 80, 160, 240], -20);
  const matcher = createInstantGapMatcher(), rows = matcher.rowsAt(at([ref, slow, fast], 150), 30);
  assert.equal(rows.length, 3); assert.equal(rows[0].isReference, true); close(rows[0].gapSec, 0);
  close(rows[1].gapSec, 30); close(rows[2].gapSec, -30);
  assert.equal(rows[1].paceSecPerKm, 312.5);
  for (const row of matcher.rowsAt(at([ref, slow, fast], 0), 30)) assert.equal(row.gapSec, null);
  const reversed = matcher.rowsAt(at([ref, slow], 120, 'slow'), 30);
  close(reversed[0].gapSec, -20); assert.equal(reversed[1].isReference, true);
});

test('sparse segments are projected between samples, with no dependency on identical watch distance', () => {
  const ref = runner('ref'), sparse = runner('sparse', [0, 3000], [0, 360], 30);
  const matcher = createInstantGapMatcher();
  close(matcher.rowsAt(at([ref, sparse], 123), 50)[1].gapSec, 24.6);
  const missing = matcher.rowsAt(at([ref, sparse], 123), 20)[1];
  assert.equal(missing.gapSec, null); assert.equal(missing.status, 'missing');
});

test('local watch deviations are interpolated between reliable values and recover without a blank', () => {
  const ref = runner('ref', [0, 500, 1000, 1500, 2000, 2500, 3000], [0, 50, 100, 150, 200, 250, 300]);
  const watch = runner('watch', [0, 500, 1000, 1500, 2000, 2500, 3000], [0, 55, 110, 165, 220, 275, 330], [0, 0, 200, 200, 200, 0, 0]);
  const matcher = createInstantGapMatcher();
  close(matcher.rowsAt(at([ref, watch], 25), 50)[1].gapSec, 2.5);
  const interpolated = matcher.rowsAt(at([ref, watch], 150), 50)[1];
  close(interpolated.gapSec, 15); assert.equal(interpolated.status, 'interpolated');
  for (let t = 1; t <= 300; t += .5) assert.ok(Number.isFinite(matcher.rowsAt(at([ref, watch], t), 50)[1].gapSec), `No blank at ${t}`);
  for (const t of [150, 120, 275, 50, 150]) close(matcher.rowsAt(at([ref, watch], t), 50)[1].gapSec, createInstantGapMatcher().rowsAt(at([ref, watch], t), 50)[1].gapSec);
  close(matcher.rowsAt(at([ref, watch], 275), 50)[1].gapSec, 27.5);
  const reversed = matcher.rowsAt(at([ref, watch], 150, 'watch'), 50)[0];
  assert.equal(reversed.status, 'interpolated'); assert.ok(reversed.gapSec < 0, 'The runner ahead keeps a negative gap with the camera behind');
});

test('out-and-back visits follow course progress and direction instead of jumping to the return leg', () => {
  const xs = [0, 1000, 2000, 1000, 0];
  const ref = runner('ref', xs, [0, 100, 200, 300, 400]), other = runner('other', xs, [0, 120, 240, 360, 480], 10);
  const matcher = createInstantGapMatcher();
  for (const t of [50, 150, 250, 350, 50]) close(matcher.rowsAt(at([ref, other], t), 30)[1].gapSec, t * .2);
});

test('multiple laps at identical geographic positions retain their own visit and deterministic seeks', () => {
  const xs = [0, 1000, 1000, 0, 0, 1000, 1000, 0, 0], ys = [0, 0, 1000, 1000, 0, 0, 1000, 1000, 0];
  const times = xs.map((_, i) => i * 100), ref = runner('ref', xs, times, ys), other = runner('other', xs, times.map(t => t * 1.1), ys);
  const matcher = createInstantGapMatcher();
  for (const t of [50, 450, 750, 50]) close(matcher.rowsAt(at([ref, other], t), 40)[1].gapSec, t * .1);
});

test('stops count as elapsed race time, and a finished reference does not keep growing its time', () => {
  const ref = runner('ref', [0, 1000, 1000, 2000], [0, 100, 160, 260]), other = runner('other', [0, 1000, 2000], [0, 100, 200]);
  const matcher = createInstantGapMatcher();
  close(matcher.rowsAt(at([ref, other], 130), 50)[1].gapSec, -30);
  const finished = at([ref, other], 500);
  close(matcher.rowsAt(finished, 50)[1].gapSec, -60);
});

test('correspondence builds once, invalidates on data or tolerance changes and clears on request', () => {
  const ref = runner('ref'), other = runner('other', undefined, [0, 120, 240, 360]);
  let reads = 0;
  other.coordinates = new Proxy(other.coordinates, {get(target, key) {if (/^\d+$/.test(String(key))) reads++; return target[key];}});
  const matcher = createInstantGapMatcher(); matcher.rowsAt(at([ref, other], 100));
  const built = reads; matcher.rowsAt(at([ref, other], 110));
  assert.ok(reads - built < 60, 'Playback queries interpolate cached geometry');
  const beforeTolerance = reads; matcher.rowsAt(at([ref, other], 110), 70);
  assert.ok(reads - beforeTolerance > 100, 'Tolerance change rebuilds matching');
  const beforeClear = reads; matcher.clear(); matcher.rowsAt(at([ref, other], 110), 70);
  assert.ok(reads - beforeClear > 100);
  other.samples = other.samples.map(s => ({...s, elapsedSec: s.elapsedSec * 2}));
  close(matcher.rowsAt(at([ref, other], 100), 70)[1].gapSec, 140);
});

test('different recorded route lengths use geographic passages rather than equal distance or finish percentages', () => {
  const ref = runner('ref');
  const detour = runner('detour', [0, 500, 1000, 2000, 3000], [0, 60, 120, 240, 360], [0, 300, 0, 0, 0]);
  assert.ok(detour.coordinates.at(-1).distanceM > ref.coordinates.at(-1).distanceM + 100);
  const matcher = createInstantGapMatcher();
  close(matcher.rowsAt(at([ref, detour], 150), 50)[1].gapSec, 30);
  close(matcher.rowsAt(at([ref, detour], 250), 50)[1].gapSec, 50);
});


test('header leader follows current course progress through an overtake, rather than historic gaps or raw watch distance', () => {
  const ref = runner('ref'), early = runner('early', [0, 1000, 1100, 1100, 3000], [0, 80, 90, 200, 400]);
  const overtaker = runner('overtaker', [0, 1000, 2000, 3000], [0, 90, 120, 200]);
  // At t=100, early passed the camera position first, but has stopped and
  // overtaker is now physically ahead of both runners.
  const rows = createInstantGapMatcher().rowsAt(at([ref, early, overtaker], 100));
  assert.ok(rows[1].gapSec < rows[2].gapSec);
  assert.ok(rows[2].progressM > rows[1].progressM);
  assert.equal(instantRaceLeader(rows).runnerId, 'overtaker');
  const misleadingDistances = rows.map((row, i) => ({...row, distanceM: i === 0 ? 999999 : row.distanceM}));
  assert.equal(instantRaceLeader(misleadingDistances).runnerId, 'overtaker');
});


test('gap interpolation uses race seconds, crosses zero and holds known boundary values', () => {
  const curve = [{elapsedSec: 100, gapSec: -20}, {elapsedSec: 200, gapSec: 20}, {elapsedSec: 400, gapSec: 40}];
  close(interpolateInstantGap(curve, 125), -10);
  close(interpolateInstantGap(curve, 150), 0);
  close(interpolateInstantGap(curve, 175), 10);
  close(interpolateInstantGap(curve, 300), 30);
  assert.equal(interpolateInstantGap(curve, 0), -20);
  assert.equal(interpolateInstantGap(curve, 500), 40);
  assert.equal(interpolateInstantGap([{elapsedSec: 100, gapSec: 12}], 500), 12);
  assert.equal(interpolateInstantGap([], 50), null);
  assert.equal(interpolateInstantGap(curve, NaN), null);
});

test('initial and final GPS dropouts hold the nearest reliable value while race start stays empty', () => {
  const ref = runner('ref', [0, 500, 1000, 1500, 2000, 2500, 3000], [0, 50, 100, 150, 200, 250, 300]);
  const watch = runner('watch', [0, 500, 1000, 1500, 2000, 2500, 3000], [0, 60, 120, 180, 240, 300, 360], [200, 200, 0, 0, 0, 200, 200]);
  const matcher = createInstantGapMatcher();
  const gap = t => matcher.rowsAt(at([ref, watch], t), 50)[1];
  assert.equal(gap(0).gapSec, null);
  assert.equal(gap(10).status, 'interpolated'); assert.ok(Number.isFinite(gap(10).gapSec));
  close(gap(10).gapSec, gap(20).gapSec);
  close(gap(150).gapSec, 30); assert.equal(gap(150).status, 'matched');
  assert.equal(gap(280).status, 'interpolated'); assert.ok(Number.isFinite(gap(280).gapSec));
  close(gap(280).gapSec, gap(290).gapSec);
});

test('an interpolated gap keeps advancing during a stop and is independent of video compression', () => {
  const ref = runner('ref', [0, 1000, 1000, 2000, 3000], [0, 100, 160, 260, 360]);
  const watch = runner('watch', [0, 500, 1000, 1500, 2000, 2500, 3000], [0, 60, 120, 180, 240, 300, 360], [0, 0, 200, 200, 200, 0, 0]);
  const matcher = createInstantGapMatcher(), runners = [ref, watch];
  const early = matcher.rowsAt(at(runners, 110))[1], late = matcher.rowsAt(at(runners, 150))[1];
  assert.equal(early.status, 'interpolated'); assert.equal(late.status, 'interpolated');
  assert.ok(late.gapSec < early.gapSec, 'Interpolation uses elapsed time, not the stationary GPS position');
  const compressed = raceStatesAtTime(runners, 'ref', 150 / 360 * 100, 0, 100, 'ref');
  close(matcher.rowsAt(compressed)[1].gapSec, late.gapSec);
  close(matcher.rowsAt(at(runners, 110))[1].gapSec, early.gapSec);
});
