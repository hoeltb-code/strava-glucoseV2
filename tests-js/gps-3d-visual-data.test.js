import assert from 'node:assert/strict';
import test from 'node:test';
import { buildVisualRoute, unknownSlopeBin, visualCourseSplits, visualPresentedGain, visualPresentedLoss, visualProfileBands, visualRouteHighlights, visualRouteKml, visualSection, visualTerrainBins } from '../static/js/gps-3d-visual-data.js';
import { topoLayout } from '../static/js/gps-3d-visual-topo.js';
import { googleOverview, googlePaths } from '../static/js/gps-3d-visual-google.js';
import { analyzeVisualPhysio, visualPassageEffort, visualPhysioCourseSplits } from '../static/js/gps-3d-visual-physio.js';

const point = (lng, altitude) => ({ lat: 0, lng, altitude });

test('course splits use four rounded equal legs and a fifth remainder only when needed', () => {
  const route = highlightRoute([[1000, 100]]);
  for (const [distance, step, remainder] of [
    [42000, 10000, 2000], [40000, 10000, 0],
    [83000, 20000, 3000], [163000, 40000, 3000],
    [4200, 1000, 200], [7000, 1700, 200], [10, 2.5, 0],
    [40000 + 1e-8, 10000, 0],
  ]) {
    const splits = visualCourseSplits(route, distance);
    assert.equal(splits.length, remainder ? 5 : 4);
    assert.deepEqual(splits.slice(0, 3).map(p => p.distance), [step, step, step]);
    assert.ok(Math.abs(splits[3].distance - step) < 1e-6);
    if (remainder) assert.ok(Math.abs(splits[4].distance - remainder) < 1e-6);
    assert.equal(splits[0].from, 0);
    assert.equal(splits.at(-1).to, distance);
    assert.equal(splits.reduce((sum, p) => sum + p.distance, 0), distance);
    assert.ok(splits.every(p => p.distance > 0));
    for (let i = 1; i < splits.length; i++) assert.equal(splits[i].from, splits[i - 1].to);
  }
  for (const distance of [0, -1, NaN, Infinity]) assert.throws(() => visualCourseSplits(route, distance), /positive/);
});

test('course splits clip gain and loss at exact official kilometre boundaries', () => {
  const route = highlightRoute([[2100, 210], [2100, -210]]);
  const splits = visualCourseSplits(route, 42000, 420);
  assert.deepEqual(splits.map(p => [p.from, p.to]), [
    [0, 10000], [10000, 20000], [20000, 30000], [30000, 40000], [40000, 42000],
  ]);
  const close = (values, expected) => values.forEach((value, i) => assert.ok(Math.abs(value - expected[i]) < 1e-7));
  close(splits.map(p => p.gain), [200, 200, 20, 0, 0]);
  close(splits.map(p => p.loss), [0, 0, 180, 200, 40]);
  const allBins = visualTerrainBins(route, 0, route.length, 10);
  close(allBins.map((_, bin) => splits.reduce((sum, p) => sum + p.bins[bin], 0)), allBins);
  for (const split of splits) assert.ok(Math.abs(split.bins.reduce((sum, d) => sum + d, 0) - split.distance) < 1e-7);
  assert.equal(visualCourseSplits(route).reduce((sum, p) => sum + p.gain, 0), 210);
  assert.equal(visualCourseSplits(route).reduce((sum, p) => sum + p.loss, 0), 210);
  assert.ok(visualCourseSplits(route, 42000, 0).every(p => p.gain === 0 && p.loss === 0));
});

test('course splits reuse the continuous 50 m terrain classification with rounded altitudes', () => {
  const route = buildVisualRoute([Array.from({ length: 51 }, (_, i) => point(i * .000036, 100 + Math.round(i * .24)))]);
  const splits = visualCourseSplits(route, 42000);
  for (const split of splits) {
    assert.ok(Math.abs(split.bins[3] - split.distance) < 1e-7);
    assert.equal(split.bins.filter((_, i) => i !== 3).reduce((sum, d) => sum + d, 0), 0);
  }
});

test('course splits preserve unknown terrain and never invent missing elevation or official gain allocation', () => {
  const route = highlightRoute([[1000, 100], [1000, NaN]]);
  const splits = visualCourseSplits(route);
  assert.deepEqual(splits.map(p => p.gain), [50, 50, null, null]);
  assert.deepEqual(splits.map(p => p.loss), [0, 0, null, null]);
  assert.deepEqual(splits.map(p => p.bins[unknownSlopeBin]), [0, 0, 500, 500]);
  assert.ok(visualCourseSplits(route, route.length, 200).every(p => p.gain === null && p.loss === null));
  const flat = highlightRoute([[1000, 0]]);
  assert.ok(visualCourseSplits(flat).every(p => p.gain === 0 && p.loss === 0));
  assert.ok(visualCourseSplits(flat, flat.length, 100).every(p => p.gain === null && p.loss === null));
});

test('official gain is exact for the whole course and allocated by measured gain to selections', () => {
  const route = buildVisualRoute([[point(0, 100), point(.01, 200), point(.02, 500)]]);
  const full = visualSection(route);
  const first = visualSection(route, 0, route.edges[0].end);
  const second = visualSection(route, route.edges[0].end, route.length);
  assert.equal(visualPresentedGain(full, full, 260), 260);
  assert.equal(visualPresentedGain(first, full, 260), 65);
  assert.equal(visualPresentedGain(second, full, 260), 195);
  assert.equal(visualPresentedGain(first, full), 100);
  assert.equal(visualPresentedGain(full, full, 0), 0);
  assert.equal(visualPresentedGain(first, full, 0), 0);
  assert.equal(full.gain, 400);
});

test('official course gain does not invent a distribution for unknown or flat altitude', () => {
  for (const altitude of [NaN, 100]) {
    const route = buildVisualRoute([[point(0, 100), point(.01, altitude), point(.02, altitude)]]);
    const full = visualSection(route);
    const section = visualSection(route, 0, route.edges[0].end);
    assert.equal(visualPresentedGain(full, full, 260), 260);
    assert.equal(visualPresentedGain(section, full, 260), null);
  }
});

test('official gain scales presented loss by the same global ratio for the full course and selections', () => {
  const route = highlightRoute([[1000, 2700], [1000, -2735]]);
  const full = visualSection(route), first = visualSection(route, 1000, 1500, 2), second = visualSection(route, 1500, 2000, 2);
  const expected = 2735 * 2250 / 2700;
  assert.ok(Math.abs(visualPresentedLoss(full, full, 2250) - expected) < 1e-8);
  assert.ok(Math.abs(visualPresentedLoss(first, full, 2250) - expected / 2) < 1e-8);
  assert.ok(Math.abs(visualPresentedLoss(first, full, 2250) + visualPresentedLoss(second, full, 2250) - expected) < 1e-8);
  assert.equal(visualPresentedLoss(full, full), full.loss);
  assert.equal(visualPresentedLoss(first, full), first.loss);
  assert.equal(visualPresentedLoss(full, full, 0), 0);
  assert.equal(visualPresentedLoss(first, full, 0), 0);
  assert.equal(full.gain, 2700);
  assert.equal(full.loss, 2735);
});

test('presented loss never invents a scaling ratio for zero gain or incomplete elevation', () => {
  for (const legs of [[[1000, 0]], [[1000, -100]], [[1000, 100], [1000, NaN]]]) {
    const full = visualSection(highlightRoute(legs));
    assert.equal(visualPresentedLoss(full, full, 100), null);
    assert.equal(visualPresentedLoss(full, full, 0), null);
    assert.equal(visualPresentedLoss(full, full), full.complete ? full.loss : null);
  }
  const route = highlightRoute([[1000, 100], [1000, -100], [1000, NaN]]);
  const full = visualSection(route), known = visualSection(route, 1000, 2000), unknown = visualSection(route, 2000, 3000);
  assert.equal(visualPresentedLoss(known, full), 100);
  assert.equal(visualPresentedLoss(known, full, 200), null);
  assert.equal(visualPresentedLoss(unknown, full), null);
  assert.equal(visualPresentedLoss(unknown, full, 200), null);
});

test('terrain recovers moderate slopes from rounded elevations and clips the displayed distance', () => {
  const route = buildVisualRoute([Array.from({ length: 51 }, (_, i) => point(i * .000036, 100 + Math.round(i * .24)))]);
  const bins = visualTerrainBins(route, 25, 175, 2);
  assert.deepEqual(bins, [0, 0, 0, 300, 0, 0, 0]);
});

test('terrain preserves unknown altitude and does not smooth across a GPX segment break', () => {
  const route = buildVisualRoute([
    [point(0, 100), point(.0001, 100), point(.0002, NaN)],
    [point(.0003, 200), point(.0004, 200)],
  ]);
  const bins = visualTerrainBins(route, 0, route.length, 1);
  assert.equal(bins[unknownSlopeBin], route.edges[1].end - route.edges[1].start);
  assert.ok(Math.abs(bins[2] + bins[unknownSlopeBin] - route.length) < 1e-8);
});

function physioSample(elapsed, distance, altitude, cadence = 166, moving = true) {
  return { ...point(distance / 100000, altitude), geo: distance * 1.1, elapsed, distance, cadence, moving };
}

function highlightRoute(legs, step = 10, rounded = false) {
  const edges = [];
  let distance = 0, altitude = 1000, previous = point(0, altitude);
  for (const [length, dz] of legs) {
    const count = Math.ceil(length / step);
    for (let i = 1; i <= count; i++) {
      const end = distance + length * i / count;
      const z = altitude + dz * i / count;
      const next = point(end / 111195, rounded ? Math.round(z) : z);
      edges.push({ a: previous, b: next, start: edges.at(-1)?.end ?? 0, end });
      previous = next;
    }
    distance += length;
    altitude += dz;
  }
  return { length: distance, edges, samples: [] };
}

test('physio course splits reuse rounded boundaries, include pauses and weight available sensors by time', () => {
  const samples = [
    { ...physioSample(0, 0, 100), heartRate: NaN, power: NaN },
    { ...physioSample(10, 1000, 200, 160), heartRate: 100, power: 100 },
    { ...physioSample(30, 2000, 100, 180), heartRate: 140, power: 300 },
    { ...physioSample(40, 2000, 100, 0, false), heartRate: 160, power: 0 },
    { ...physioSample(60, 4000, 300, 200), heartRate: 180, power: 400 },
    { ...physioSample(70, 4200, 250, 150), heartRate: NaN, power: NaN },
  ];
  const route = buildVisualRoute([samples], true), analysis = analyzeVisualPhysio(route.samples);
  const splits = visualPhysioCourseSplits(route, analysis);
  const close = (values, expected) => values.forEach((value, i) => assert.ok(Math.abs(value - expected[i]) < 1e-7, `${i}: ${value}`));
  assert.deepEqual(splits.map(split => [split.from, split.to]), [[0, 1000], [1000, 2000], [2000, 3000], [3000, 4000], [4000, 4200]]);
  close(splits.map(split => split.seconds), [10, 20, 20, 10, 10]);
  close(splits.map(split => split.cadence), [160, 180, 200, 200, 150]);
  close(splits.slice(0, 4).map(split => split.heartRate), [100, 140, 170, 180]);
  close(splits.slice(0, 4).map(split => split.power), [100, 300, 200, 400]);
  assert.equal(splits[4].heartRate, null);
  assert.equal(splits[4].power, null);
  assert.ok(Math.abs(splits.reduce((sum, split) => sum + split.seconds, 0) - analysis.duration) < 1e-7);
  const corrected = visualPhysioCourseSplits(route, analysis, 42000, 600, 140);
  close(corrected.map(split => split.seconds), [20, 40, 40, 20, 20]);
  close(corrected.map(split => split.pace), [2, 4, 4, 2, 10]);
  close(corrected.map(split => split.cadence), splits.map(split => split.cadence));
  assert.equal(corrected.reduce((sum, split) => sum + split.gain, 0), 600);
  assert.ok(Math.abs(corrected.reduce((sum, split) => sum + split.loss, 0) - 300) < 1e-7);
  assert.equal(analysis.duration, 70);
});

test('physio split times work without altitude or cadence and preserve actual zero watts', () => {
  const samples = Array.from({ length: 5 }, (_, i) => ({
    ...physioSample(i * 10, i * 1000, NaN, NaN), power: 0, heartRate: NaN,
    elapsed: NaN, clock: 100 + i * 10,
  }));
  samples.splice(2, 0, { ...samples[1] });
  const route = buildVisualRoute([samples], true), analysis = analyzeVisualPhysio(route.samples);
  const splits = visualPhysioCourseSplits(route, analysis);
  assert.equal(analysis.timeField, 'clock');
  assert.equal(splits.length, 4);
  for (const split of splits) {
    assert.ok(Math.abs(split.seconds - 10) < 1e-7);
    assert.equal(split.gain, null);
    assert.equal(split.loss, null);
    assert.equal(split.cadence, null);
    assert.equal(split.heartRate, null);
    assert.equal(split.power, 0);
  }
});

test('physio splits leave times unknown across recording gaps, missing clocks and GPX segment breaks', () => {
  const samples = [0, 10, 80, 90, 100, 110].map((time, i) => physioSample(time, Math.min(i * 1000, 4200), 100));
  const route = buildVisualRoute([samples], true), analysis = analyzeVisualPhysio(route.samples);
  const splits = visualPhysioCourseSplits(route, analysis);
  assert.equal(splits[1].seconds, null);
  assert.equal(splits[1].pace, null);
  assert.ok(splits[0].seconds > 0 && splits[2].seconds > 0);
  samples[1].elapsed = NaN;
  const missing = buildVisualRoute([samples], true);
  assert.equal(visualPhysioCourseSplits(missing, analyzeVisualPhysio(missing.samples))[0].seconds, null);
  const outside = buildVisualRoute([[0, 20, 40, 60, 30].map((time, i) => physioSample(time, i * 1000, 100))], true);
  assert.equal(visualPhysioCourseSplits(outside, analyzeVisualPhysio(outside.samples))[1].seconds, null);
  const groups = [
    [physioSample(0, 0, 100), physioSample(10, 1000, 100), physioSample(20, 2000, 100)],
    [physioSample(100, 2000, 100), physioSample(110, 3000, 100), physioSample(120, 4000, 100), physioSample(130, 4200, 100)],
  ];
  const broken = buildVisualRoute(groups, true), brokenSplits = visualPhysioCourseSplits(broken, analyzeVisualPhysio(broken.samples));
  assert.equal(brokenSplits[2].seconds, null);
  assert.ok(brokenSplits[1].seconds > 0 && brokenSplits[3].seconds > 0);
});

test('ranks whole climbs by gain, independent of timing, distance, speed and point count', () => {
  const route = highlightRoute([[1000, 150], [100, -100], [500, 200]]);
  const { climbs } = visualRouteHighlights(route);
  assert.deepEqual(climbs.map(({ from, to, gain }) => [from, to, gain]), [
    [1100, 1600, 200], [0, 1000, 150],
  ]);
  assert.ok(climbs[0].distance < climbs[1].distance);
  assert.deepEqual(visualRouteHighlights(highlightRoute([[500, 100]])).climbs, []);
  assert.equal(visualRouteHighlights(highlightRoute([[500, 100.01]])).climbs.length, 1);
  assert.deepEqual(visualRouteHighlights(highlightRoute([[1000, 20], [1000, 0]])).climbs, []);
});

test('selects the whole descent by its steepest exact 100 m, not total loss', () => {
  const route = highlightRoute([[200, -80], [200, 110], [1000, -300]]);
  const { descent } = visualRouteHighlights(route);
  assert.equal(descent.from, 0);
  assert.equal(descent.to, 200);
  assert.equal(descent.loss, 80);
  assert.equal(descent.steep.to - descent.steep.from, 100);
  assert.ok(Math.abs(descent.steep.grade + 40) < 1e-8);
  const interpolated = visualRouteHighlights(highlightRoute([[260, -78]], 260)).descent;
  assert.equal(interpolated.steep.to - interpolated.steep.from, 100);
  assert.ok(Math.abs(interpolated.steep.grade + 30) < 1e-8);
});

test('descent thresholds require 70 m loss, 100 m of distance and strictly below −20%', () => {
  for (const legs of [[[200, -69.99]], [[99, -80]], [[400, -80]]]) {
    assert.equal(visualRouteHighlights(highlightRoute(legs)).descent, null);
  }
  assert.equal(visualRouteHighlights(highlightRoute([[200, -70]])).descent.loss, 70);
  assert.ok(visualRouteHighlights(highlightRoute([[400, -80.01]])).descent);
  assert.equal(visualRouteHighlights(highlightRoute([[30, -10], [970, -70]])).descent, null);
});

test('hardest climb requires 100 m gain in one continuous smoothed passage strictly above 20%', () => {
  assert.equal(visualRouteHighlights(highlightRoute([[500, 100]])).hardest, null);
  assert.equal(visualRouteHighlights(highlightRoute([[400, 99.99]])).hardest, null);
  assert.ok(visualRouteHighlights(highlightRoute([[200, 100]])).hardest);
  const separated = visualRouteHighlights(highlightRoute([[200, 70], [200, 0], [200, 70]]));
  assert.equal(separated.climbs[0].gain, 140);
  assert.equal(separated.hardest, null);
  const whole = visualRouteHighlights(highlightRoute([[200, 10], [500, 150], [200, 10]])).hardest;
  assert.equal(whole.from, 0);
  assert.equal(whole.to, 900);
  assert.ok(whole.steep.from > whole.from && whole.steep.to < whole.to);
});

test('ranks difficult climbs by qualifying passage mean slope, not its gain or whole climb grade', () => {
  const { hardest } = visualRouteHighlights(highlightRoute([
    [200, 120], [1000, 20], [200, -150], [1000, 400],
  ]));
  assert.equal(hardest.from, 0);
  assert.equal(hardest.to, 1200);
  assert.ok(hardest.steep.grade > 50);
  assert.ok(hardest.grade < 20);
});

test('50 m smoothing keeps rounded altitude continuous and tolerates a small counter-slope', () => {
  const rounded = visualRouteHighlights(highlightRoute([[500, 125]], 2, true));
  assert.ok(rounded.hardest);
  assert.equal(rounded.hardest.steep.gain, 125);
  const slightDrop = visualRouteHighlights(highlightRoute([[300, 100], [20, -4], [300, 100]]));
  assert.equal(slightDrop.climbs.length, 1);
  assert.equal(slightDrop.climbs[0].gain, 200);
  assert.equal(slightDrop.climbs[0].loss, 4);
});

test('highlights never join GPX segments or bridge missing altitude', () => {
  for (const missing of [true, false]) {
    const route = highlightRoute([[400, 120]]);
    if (missing) route.edges[19].b.altitude = NaN;
    else route.edges[20].a = { ...route.edges[20].a };
    const highlights = visualRouteHighlights(route);
    assert.deepEqual(highlights, { climbs: [], hardest: null, descent: null });
  }
  const flat = highlightRoute([[400, 0]]);
  for (const edge of flat.edges) edge.a.altitude = edge.b.altitude = NaN;
  assert.deepEqual(visualRouteHighlights(flat), { climbs: [], hardest: null, descent: null });
});

test('stationary duplicate positions do not split a climb, but an explicit segment break does', () => {
  const points = Array.from({ length: 61 }, (_, i) => point(i * .00009, 100 + i * 2));
  const paused = points.flatMap(p => [p, { ...p }]);
  assert.equal(visualRouteHighlights(buildVisualRoute([paused])).climbs[0]?.gain, 120);
  const separate = buildVisualRoute([points.slice(0, 31), points.slice(30)]);
  assert.deepEqual(visualRouteHighlights(separate).climbs, []);
});

test('passage efforts interpolate geometric boundaries and include recorded pauses', () => {
  const analysis = analyzeVisualPhysio([[
    physioSample(0, 0, 100), physioSample(10, 20, 120),
    physioSample(20, 20, 120), physioSample(30, 40, 140),
  ]]);
  const effort = visualPassageEffort(analysis, { from: 11, to: 33, gain: 20, loss: 0 });
  assert.equal(effort.seconds, 20);
  assert.equal(effort.pace, 1000);
  assert.equal(effort.vam, 3600);
});

test('passage efforts are unavailable across missing time, long gaps or GPX segments', () => {
  const points = [physioSample(0, 0, 100), physioSample(10, 20, 110),
    physioSample(80, 40, 120), physioSample(90, 60, 130)];
  for (const groups of [[points], [points.slice(0, 2), points.slice(2)]]) {
    assert.equal(visualPassageEffort(analyzeVisualPhysio(groups), { from: 0, to: 66, gain: 30, loss: 0 }), null);
  }
});

test('uses continuous 300 s with interpolation, excluding a pause from the flat average', () => {
  const samples = Array.from({ length: 45 }, (_, i) => physioSample(i * 7, i * 21, 100));
  samples.push(physioSample(315, 924, 100, NaN, false));
  for (let i = 1; i <= 43; i++) samples.push(physioSample(315 + i * 7, 924 + i * 28, 100));
  const result = analyzeVisualPhysio([samples]);
  const flat = result.rows[2];
  assert.equal(flat.bestPace, 250);
  assert.equal(flat.bestVam, null);
  assert.equal(flat.seconds, 609);
  assert.equal(result.duration, 616);
  assert.ok(result.pace > flat.pace);
  assert.equal(analyzeVisualPhysio([samples.slice(0, 43), samples.slice(43, 82)]).rows[2].bestPace, null);
});

test('counts a recorded stop in elapsed pace and VAM but never crosses a data gap', () => {
  const samples = Array.from({ length: 21 }, (_, i) => {
    const movingSteps = i >= 10 ? i - 1 : i;
    return physioSample(i * 15, movingSteps * 45, 100 + movingSteps * 6, 166, i !== 10);
  });
  const row = analyzeVisualPhysio([samples]).rows[4];
  assert.equal(row.pace, 285 * 1000 / 855);
  assert.equal(row.bestPace, 300 * 1000 / 855);
  assert.equal(row.bestVam, 1368);
  for (const groups of [
    [samples.filter((_, i) => i <= 8 || i >= 13)],
    [samples.slice(0, 10), samples.slice(10)],
  ]) {
    const broken = analyzeVisualPhysio(groups).rows[4];
    assert.equal(broken.bestPace, null);
    assert.equal(broken.bestVam, null);
  }
});

test('weights cadence by time and splits an interval across kilometre bins', () => {
  const samples = [
    physioSample(0, 0, 100), physioSample(10, 30, 100, 172),
    physioSample(30, 130, 100, 110), physioSample(50, 250, 100, NaN),
  ];
  const result = analyzeVisualPhysio([samples]);
  const cells = result.rows[2].cells;
  assert.deepEqual(cells.map(cell => cell.distance), [50, 50, 30, 0, 0]);
  assert.ok(Math.abs(cells[0].cadence - (1720 + 440) / 14) < 1e-8);
  assert.equal(cells[0].mode, 'jog');
  assert.equal(cells[1].mode, 'walk');
  assert.equal(cells[2].pace, 200);
  assert.equal(cells[3].cadence, null);
  assert.equal(cells[3].mode, null);
  assert.equal(cells[3].pace, null);
  assert.equal(analyzeVisualPhysio([]), null);
});

test('preserves moderate slopes in mean pace and cadence despite rounded altitudes', () => {
  const samples = Array.from({ length: 51 }, (_, i) => physioSample(i, i * 4, 100 + Math.round(i * .24)));
  const { rows } = analyzeVisualPhysio([samples]);
  assert.deepEqual(rows[3].cells.map(cell => cell.pace), Array(5).fill(250));
  assert.ok(rows[3].cells.every(cell => cell.cadence === 166));
  assert.ok(rows[5].cells.every(cell => cell.cadence === null));
  assert.equal(rows[3].pace, 250);
  assert.equal(rows[5].pace, null);
});

test('cadence slopes do not blend altitudes across a data gap or GPX segment boundary', () => {
  const a = [physioSample(0, 0, 100), physioSample(1, 10, 100)];
  const b = [physioSample(62, 20, 200), physioSample(63, 30, 200)];
  const sameTime = b.map(point => ({ ...point, elapsed: point.elapsed - 60 }));
  for (const groups of [[a.concat(b)], [a, sameTime]]) {
    const { rows } = analyzeVisualPhysio(groups);
    assert.equal(rows[2].cells.reduce((sum, cell) => sum + cell.distance, 0), 20);
    assert.ok(rows[5].cells.every(cell => cell.cadence === null));
  }
});

test('colors the displayed cadence even on short passages and rounds consistently at thresholds', () => {
  const samples = [physioSample(0, 0, 100), ...[124.4, 124.5, 154.4, 154.5, 160].map(
    (cadence, i) => physioSample(i + 1, i + 1, 100, cadence),
  )];
  assert.deepEqual(analyzeVisualPhysio([samples]).rows[2].cells.map(cell => cell.mode),
    ['walk', 'jog', 'jog', 'run', 'run']);
});

test('changes color at slope-category boundaries even with uneven lengths and official distance', () => {
  const route = buildVisualRoute([[point(0, 100), point(.004, 185), point(.007, 269), point(.016, 169)]]);
  const section = visualSection(route, 0, route.length, 1.5);
  const bands = visualProfileBands(section);
  assert.equal(bands.length, 3);
  assert.deepEqual(bands.map(band => Math.round(band.slope)), [19, 25, -10]);
  assert.deepEqual(bands.map(band => band.bin), [4, 5, 1]);
  assert.equal(bands[0].to, route.edges[0].end);
  assert.equal(bands[1].to, route.edges[1].end);
  assert.ok(section.bins[5] > 0);
  assert.equal(bands[0].to, bands[1].from);
  assert.deepEqual(bands[0].runs[0].at(-1), bands[1].runs[0][0]);
  assert.equal(bands.at(-1).to, route.length);
});

test('only descents strictly steeper than −12% get a separate band and distance total', () => {
  const route = { length: 1500, edges: [
    { start: 0, end: 500, a: point(0, 1000), b: point(.005, 945) },
    { start: 500, end: 1000, a: point(.005, 945), b: point(.01, 885) },
    { start: 1000, end: 1500, a: point(.01, 885), b: point(.015, 820) },
  ] };
  const section = visualSection(route);
  const bands = visualProfileBands(section);
  assert.equal(section.bins[0], 500);
  assert.equal(section.bins[1], 1000);
  assert.equal(section.loss, 180);
  assert.deepEqual(bands.map(({ from, to, slope, colored }) => [from, to, slope, colored]), [
    [0, 1000, -11.5, true], [1000, 1500, -13, true],
  ]);
});

test('merges short interior and final bands while keeping a sustained slope change', () => {
  const route = buildVisualRoute([[point(0, 100), point(.005, 130), point(.006, 145),
    point(.010, 245), point(.015, 275), point(.016, 275)]]);
  const section = visualSection(route);
  const bands = visualProfileBands(section);
  assert.deepEqual(bands.map(band => band.bin), [3, 5, 3]);
  assert.equal(bands[0].to, route.edges[1].end);
  assert.equal(bands[1].to, route.edges[2].end);
  assert.equal(bands[2].to, section.to);
  assert.ok(bands.every(band => band.colored && band.to - band.from >= 400));
  assert.ok(Math.abs(bands[0].slope - 100 * 45 / bands[0].to) < 1e-8);
  assert.deepEqual(bands.map(band => band.runs.length), [1, 1, 1]);
  assert.equal(bands[0].runs[0][1][0], route.edges[0].end);
});

test('a merged band does not join traces across an altitude discontinuity', () => {
  const route = buildVisualRoute([
    [point(0, 100), point(.005, 130)],
    [point(1, 200), point(1.001, 215)],
  ]);
  const [band] = visualProfileBands(visualSection(route));
  assert.ok(band.colored);
  assert.equal(band.runs.length, 2);
  assert.equal(band.runs[0].at(-1)[1], 130);
  assert.equal(band.runs[1][0][1], 200);
});

test('a selection below 400 displayed metres retains its trace without a slope color', () => {
  const route = buildVisualRoute([[point(0, 100), point(.005, 240)]]);
  const [short] = visualProfileBands(visualSection(route, 0, route.length, .5));
  const [long] = visualProfileBands(visualSection(route));
  assert.equal(short.colored, false);
  assert.equal(short.runs.length, 1);
  assert.equal(long.colored, true);
});

test('does not fill altitude gaps or report a gradient for an unknown band', () => {
  const route = buildVisualRoute([[point(0, 100), point(.0001, 103), point(.0002, undefined),
    point(.0003, 130), point(.0004, 127)]]);
  const [before, band, after] = visualProfileBands(visualSection(route));
  assert.equal(band.slope, null);
  assert.equal(band.bin, unknownSlopeBin);
  assert.equal(band.runs.length, 0);
  assert.equal(before.colored, false);
  assert.equal(after.colored, false);
  assert.ok(before.runs[0].at(-1)[0] < after.runs[0][0][0]);
});

test('clips a tronçon across sample edges and recalibrates km without rescaling gain or slope', () => {
  const route = buildVisualRoute([[point(0, 100), point(.001, 124), point(.002, 112)]]);
  const section = visualSection(route, route.length / 4, route.length * .75, 2);
  assert.ok(Math.abs(section.length - route.length) < 1e-8);
  assert.ok(Math.abs(section.bins[1] - route.length / 2) < 1e-8);
  assert.ok(Math.abs(section.bins[5] - route.length / 2) < 1e-8);
  assert.ok(Math.abs(section.gain - 12) < 1e-8);
  assert.ok(Math.abs(section.loss - 6) < 1e-8);
  assert.equal(section.complete, true);
});

test('measures separate GPX segments without bridging them or treating missing altitude as zero', () => {
  const route = buildVisualRoute([
    [point(0, 100), point(.001, 110)],
    [point(1, undefined), point(1.001, 900)],
  ]);
  const full = visualSection(route);
  assert.ok(full.length > 200 && full.length < 230);
  assert.ok(full.bins[unknownSlopeBin] > 100);
  assert.equal(full.gain, 10);
  assert.equal(full.complete, false);
  assert.equal(visualSection(route, 0, route.edges[0].end).complete, true);
});

test('exports a KML with escaped names and no straight line across trace gaps', () => {
  const route = buildVisualRoute([
    [point(6, 100), point(6.01, 110), point(6.02, 117)],
    [point(7, 900), point(7.01, 850)],
  ]);
  const kml = visualRouteKml(route, 'Crêtes & cols <été>');
  assert.match(kml, /<name>Crêtes &amp; cols &lt;été&gt;<\/name>/);
  const lines = [...kml.matchAll(/<coordinates>(.*?)<\/coordinates>/g)].map(match => match[1]);
  assert.deepEqual(lines, ['6,0 6.01,0 6.02,0', '7,0 7.01,0']);
});

test('frames a route crossing the antimeridian without stretching it across the world', () => {
  const route = buildVisualRoute([[point(179.9, 100), point(-179.9, 110)]]);
  const layout = topoLayout(route.edges, 936, 535);
  const [a, b] = [layout.point(route.edges[0].a), layout.point(route.edges[0].b)];
  assert.ok(a[0] >= 49 && b[0] <= 887 && b[0] - a[0] > 820);
  assert.deepEqual([a[1], b[1]], [238.5, 238.5]);
  const { a: start, b: end } = visualSection(route, route.length / 4, route.length * .75).edges[0];
  assert.ok(Math.abs(layout.point(start)[0] - 259) < 1e-8);
  assert.ok(Math.abs(layout.point(end)[0] - 677) < 1e-8);
  const xs = layout.tiles.map(tile => Number(tile.url.split('/')[4]));
  assert.ok(xs.includes(0) && Math.max(...xs) > 100);
});

test('Google overview preserves disconnected tracks and centers a dateline crossing locally', () => {
  const route = buildVisualRoute([
    [point(179.9, 100), point(-179.9, 110)],
    [point(-179.8, 120), point(-179.7, 130)],
  ]);
  const paths = googlePaths(visualSection(route).edges);
  assert.deepEqual(paths.map(path => path.length), [2, 2]);
  const view = googleOverview(paths);
  assert.ok(Math.abs(view.center.lng + 179.9) < 1e-8);
  assert.ok(view.range > 90_000 && view.range < 120_000);
});
