import test from 'node:test';
import assert from 'node:assert/strict';
import {
  buildTimeline,
  combineSegments,
  displayedStatsAt,
  distanceAtTime,
  stageCameraRanges,
  timeAtDistance,
} from '../app/organizer_assets/gps-3d-organizer-tri.js';

const route = (lengthM, gainM = 0) => ({
  points: [{lat: 0, lng: 0, distanceM: 0}, {lat: 0, lng: 1, distanceM: lengthM}],
  totalDistanceM: lengthM,
  gainM,
});

test('combineSegments chains distances and keeps segment offsets', () => {
  const combined = combineSegments([route(1000, 0), route(4000, 50), route(2000, 20)]);
  assert.equal(combined.totalDistanceM, 7000);
  assert.equal(combined.gainM, 70);
  assert.deepEqual(combined.segments.map(segment => [segment.startDistanceM, segment.endDistanceM]), [[0, 1000], [1000, 5000], [5000, 7000]]);
  assert.equal(combined.points[2].distanceM, 1000);
  assert.equal(combined.points[3].segmentIndex, 1);
});

test('timeline holds the distance during each transition', () => {
  const {segments} = combineSegments([route(1000), route(4000), route(2000)]);
  const timeline = buildTimeline(segments, 44, [10, 55, 35]);
  assert.equal(timeline.transitions.length, 2);
  const [first] = timeline.transitions;
  assert.equal(first.endAtSec - first.startAtSec, 2);
  assert.equal(first.startAtSec, 4);
  const during = distanceAtTime(timeline, 5);
  assert.equal(during.distanceM, 1000);
  assert.equal(during.transition.index, 0);
  assert.equal(distanceAtTime(timeline, 44).distanceM, 7000);
  assert.equal(distanceAtTime(timeline, 2).distanceM, 500);
  assert.equal(timeAtDistance(timeline, 3000), 6 + 11);
});

test('single segment timeline has no transition', () => {
  const {segments} = combineSegments([route(5000)]);
  const timeline = buildTimeline(segments, 50, [1]);
  assert.equal(timeline.transitions.length, 0);
  assert.equal(distanceAtTime(timeline, 25).distanceM, 2500);
});

test('default camera heights follow on-screen speed of each stage', () => {
  const {segments} = combineSegments([route(3800), route(180000), route(42000)]);
  const ranges = stageCameraRanges(buildTimeline(segments, 45, [10, 55, 35]));
  assert.ok(ranges[0] < ranges[2] && ranges[2] < ranges[1]);
  assert.ok(Math.abs(ranges[1] - 180000 / ((45 - 4) * 0.55) * 3) < 1e-6);
  const short = stageCameraRanges(buildTimeline(combineSegments([route(100)]).segments, 45));
  assert.equal(short[0], 400);
});

test('displayed stats use official figures per segment', () => {
  const layout = [
    {startDistanceM: 0, endDistanceM: 1000, distanceKm: 1.5, gainM: 0, totalGainM: 0, gainAtLocal: () => 0},
    {startDistanceM: 1000, endDistanceM: 3000, distanceKm: 40, gainM: 400, totalGainM: 200, gainAtLocal: local => local / 20},
  ];
  const stats = displayedStatsAt(layout, 2000);
  assert.equal(stats.distanceKm, 21.5);
  assert.equal(stats.gainM, 100);
});
