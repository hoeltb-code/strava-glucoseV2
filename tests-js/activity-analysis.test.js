import { test } from 'node:test';
import assert from 'node:assert/strict';
import { analyzeActivity, gradeIndex } from '../static/js/activity-analysis-data.js';
import { compareSections, glucoseBySlope, quartiles } from '../static/js/activity-comparisons.js';
import { timeBands, trendDatasets } from '../static/js/activity-trends.js';
import { densityPixels } from '../static/js/activity-density.js';

test('density transitions from blue gaps to green and red observations on reversed axes', () => {
  const points = Array(100).fill({ x: 0, y: 0 }).concat({ x: 1, y: 1 });
  const pixels = densityPixels(points, x => 1 - x, y => 1 - y);
  assert.ok(pixels[1] > pixels[0] && pixels[3] > 0);
  assert.ok(pixels.at(-4) > pixels.at(-3) && pixels.at(-1) > 0);
  const gap = pixels.length / 2;
  assert.ok(pixels[gap + 2] > pixels[gap + 1] && pixels[gap + 1] > pixels[gap]);
  assert.equal(pixels[gap + 3], 210);
  const empty = densityPixels([], x => x, y => y);
  assert.deepEqual([...empty.slice(0, 4)], [...pixels.slice(gap, gap + 4)]);
});

test('time bands keep extrema, split gaps within a minute and preserve raw readings', () => {
  const data = [10, 2, 6, 8, null, 22].map((y, i) => ({ x: i / 10, y }));
  data.push({ x: 1, y: 30 });
  const bands = timeBands(data, 1);
  assert.deepEqual(bands[0].stats, [2, 5, 7, 8.5, 10]);
  assert.equal(bands[1].stats, null);
  assert.equal(bands[2].count, 1);
  assert.equal(bands[3].x, 1);
  assert.deepEqual(trendDatasets(data, 1, '#123456').map(d => d.data[0].y), [2, 10, 7]);
  assert.deepEqual(trendDatasets(data, 0, '#123456')[0].data, data);
});

test('compares net ascent rate at matched heart and grade, including tolerance limits', () => {
  const points = Array.from({ length: 21 }, (_, i) => ({
    time: i <= 10 ? 5 * i : 50 + (i - 10) * 10, distance: i * 20,
    heart: i <= 10 ? 140 : 145, cadence: i <= 10 ? 85 : 80, altitude: i,
  }));
  const data = { points, sport: 'run' };
  const result = compareSections(data);
  assert.equal(result.pairs[0].vam, -50);
  assert.equal(result.pairs[0].cadence, -10);
  assert.equal(result.km[0].to, 400);
  points.slice(11).forEach(p => { p.heart = 146; });
  assert.equal(compareSections(data).pairs.length, 0);
  points.slice(11).forEach(p => { p.heart = 140; p.altitude += 4; });
  assert.equal(compareSections(data).pairs.length, 0);
  assert.deepEqual(quartiles([170, 160, null, 150, 180]), [150, 157.5, 165, 172.5, 180]);
});

test('separates glucose changes on climbs and descents and rejects sensor gaps', () => {
  const points = Array.from({ length: 61 }, (_, i) => ({
    time: i * 10, distance: i * 25, altitude: Math.min(i, 60 - i),
  }));
  const glucose_intervals = [110, 120, 130, 125].map((mgdl, i) => ({ start: 2.5 * i, end: 2.5 * (i + 1), mgdl }));
  assert.deepEqual(glucoseBySlope({ points, glucose_intervals }), [[-4, [-5]], [4, [10]]]);
  glucose_intervals[1].start += .1;
  assert.deepEqual(glucoseBySlope({ points, glucose_intervals }), [[-4, [-5]]]);
});

test('clips distance, altitude and sensor coverage at both selection edges', () => {
  const data = { points: [
    { time: 0, distance: 30, altitude: 100 },
    { time: 20, distance: 130, altitude: 120 },
    { time: 25, distance: 130, altitude: 120 },
    { time: 35, distance: 230, altitude: 110 },
  ], glucose_intervals: [{ start: 0, end: 10 / 60, mgdl: 120 }] };
  const part = (from, to) => analyzeActivity(data, 1, { from, to }).splits[0];
  const p = part(25, 75);
  assert.equal(p.seconds, 10);
  assert.equal(p.distance, 50);
  assert.equal(p.altitude, 110);
  assert.equal(p.gain, 10);
  assert.equal(p.glucoseTime, 5);
  assert.equal(part(0, 100).seconds, 20);
  assert.equal(part(100, 200).seconds, 15);
  assert.equal(part(100, 200).loss, 10);
});

function activity({ speedLate = 3, sport = 'run' } = {}) {
  let distance = 0;
  const points = [];
  for (let time = 0; time <= 3600; time += 10) {
    if (time) distance += 10 * (time > 1800 ? speedLate : 3);
    points.push({ time, distance, altitude: 100, grade: 0, heart: time > 1800 ? 145 : 130, cadence: 80, power: 0, moving: true });
  }
  return { sport, points, glucose_intervals: [{ start: 0, end: 30, mgdl: 100 }, { start: 30, end: 60, mgdl: 140 }] };
}

test('compares heart rate only at similar slope and speed, weighted by duration', () => {
  const result = analyzeActivity(activity());
  assert.ok(result.drift);
  assert.equal(result.drift.change, 15);
  assert.equal(result.drift.rows.length, 1);
  assert.equal(result.drift.rows[0].band, 10);
  assert.equal(result.splits[0].cadence, 160);
  assert.equal(result.splits[0].glucose, 100);
  assert.equal(result.splits.at(-1).glucose, 140);
  assert.equal(result.splits[0].power, 0);
  assert.equal(analyzeActivity(activity({ speedLate: 5 })).drift, null);
});

test('converts cadence only for running, not cycling or skiing', () => {
  assert.equal(analyzeActivity(activity({ sport: 'ride' })).splits[0].cadence, 80);
  const ski = analyzeActivity(activity({ sport: 'ski_alpine' }));
  assert.equal(ski.splits[0].cadence, null);
  assert.equal(ski.scatterCadence.length, 0);
});

test('terrain excludes pauses and missing slopes while splitting glucose intervals by time', () => {
  const points = [
    { time: 0, distance: 0, grade: 8, altitude: 0 },
    { time: 10, distance: 100, grade: 8, altitude: 8, heart: 150 },
    { time: 20, distance: 100, grade: -8, altitude: 8, moving: false },
    { time: 30, distance: 200, grade: -8, altitude: 0, heart: 130 },
    { time: 40, distance: 300, grade: null },
  ];
  for (const count of [5, 10, 20]) {
    const { splits, terrain } = analyzeActivity({ points, glucose_intervals: [
      { start: 0, end: 1 / 12, mgdl: 110 }, { start: 1 / 12, end: 1 / 6, mgdl: 130 },
    ] }, count);
    assert.equal(splits.length, count);
    assert.ok(Math.abs(splits.reduce((sum, p) => sum + p.seconds, 0) - 40) < 1e-8);
    assert.deepEqual(terrain.map(p => p.index), [1, 3]);
    const [down, up] = terrain;
    assert.ok(Math.abs(up.glucose - 120) < 1e-8);
    assert.equal(down.glucose, null);
    assert.ok(Math.abs(down.loss - 8) < 1e-8);
    assert.ok(Math.abs(up.gain - 8) < 1e-8);
    assert.equal(Math.round(down.heart), 130);
  }
});

test('splits intervals and glucose coverage at distance boundaries', () => {
  const points = [
    { time: 0, distance: 0, altitude: 0, grade: 0, heart: 100, cadence: 80, moving: true },
    { time: 20, distance: 1000, altitude: 10, grade: 0, heart: 100, cadence: 80, moving: true },
  ];
  const result = analyzeActivity({ points, sport: 'run', glucose_intervals: [{ start: 0, end: 1 / 6, mgdl: 120 }] });
  assert.equal(result.splits.length, 5);
  assert.equal(result.splits[0].seconds, 4);
  assert.equal(result.splits[0].gain, 2);
  assert.equal(result.splits[2].glucoseTime, 2);
  assert.equal(result.splits[3].glucose, null);
  assert.equal(result.cadence[2][0].value, null);
});

test('does not bridge missing timestamps, long gaps or backwards distance', () => {
  const points = [
    { time: 0, distance: 0 },
    { time: null, distance: 100 },
    { time: 20, distance: 200 },
    { time: 60, distance: 300 },
    { time: 70, distance: 250 },
    { time: 80, distance: 500 },
  ];
  const result = analyzeActivity({ points });
  assert.equal(result.splits.reduce((sum, split) => sum + split.seconds, 0), 10);
  assert.equal(result.drift, null);
  assert.equal(gradeIndex(null), null);
  assert.equal(gradeIndex(-12), 1);
  assert.equal(gradeIndex(3), 2);
});

test('empty streams and pauses do not fabricate cadence or glucose', () => {
  assert.deepEqual(analyzeActivity({ points: [] }).splits, []);
  const points = [
    { time: 0, distance: 0, altitude: 0, grade: 0 },
    { time: 10, distance: 100, altitude: 10, grade: 0, cadence: 80, moving: true },
    { time: 20, distance: 100, altitude: null, grade: 0, cadence: 0, moving: false },
    { time: 30, distance: 200, altitude: 20, grade: 0, cadence: 80, moving: true },
  ];
  const result = analyzeActivity({ points, sport: 'run' });
  assert.equal(result.splits.reduce((sum, split) => sum + split.seconds, 0), 30);
  assert.equal(result.splits.reduce((sum, split) => sum + split.altitudeTime, 0), 10);
  assert.equal(result.splits.every(split => split.glucose === null), true);
  assert.equal(result.cadence.flat().every(cell => cell.value === null), true);
});
