import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {cameraPlanAt, evaluateCameraKeyframes, smoothCameraPose, clamp} from '../static/js/gps-3d-core.js';
import {applyCameraMotion, composeCameraPose, planFollowingCamera} from '../static/js/gps-3d-camera-motion.js';
import {trailTrainCameraPlan} from '../static/js/gps-3d-trail-train.js';

const points = [0, 100, 200, 300].map(distanceM => ({lat: 45, lng: 6 + distanceM / 80000, altitude: 1000, distanceM}));
const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');
const template = readFileSync(new URL('../templates/gps_3d_studio.html', import.meta.url), 'utf8');

test('following cameras retain angles above the horizon through 180 degrees', () => {
  for (const tilt of [68, 90, 95, 120, 160, 180]) {
    for (const auto of [false, true]) {
      const options = {auto, tilt, range: 1800, floatDeg: 0};
      for (const distance of [0, 50, 150, 300, 75]) {
        assert.ok(Math.abs(cameraPlanAt(points, distance, 10, options).tilt - tilt) < 1e-8);
        assert.ok(Math.abs(planFollowingCamera(points, distance, distance + 20, 10, options).tilt - tilt) < 1e-8);
      }
    }
  }
  assert.equal(cameraPlanAt(points, 150, 10, {tilt: 250}).tilt, 180);
});

test('saved keyframes cross the horizon smoothly and override automatic tilt motion', () => {
  const project = JSON.parse(JSON.stringify({
    base: {tilt: 80, heading: 20, range: 1800, target: points[0]},
    frames: [{timeSec: 0, tilt: 80}, {timeSec: 10, tilt: 120}, {timeSec: 20, tilt: 180}],
    settings: {motion: {enabled: true, tilt: {enabled: true, min: 95, max: 160, periodSec: 20}}},
  }));
  for (const [time, tilt] of [[0, 80], [5, 100], [10, 120], [15, 150], [20, 180], [30, 180]]) {
    assert.equal(evaluateCameraKeyframes(project.base, project.frames, time).tilt, tilt);
    assert.equal(composeCameraPose(project.base, project.settings, time, project.frames).tilt, tilt);
  }
  const before = {...project.base, tilt: 89};
  const desired = {...project.base, tilt: 120};
  const moved = smoothCameraPose(before, desired, 1 / 30);
  assert.ok(moved.tilt > 89 && moved.tilt < 120);
});

test('automatic tilt oscillation accepts bounds up to 180 and remains seek deterministic', () => {
  const base = {tilt: 120, heading: 20, range: 1800};
  const settings = {motion: {tilt: {enabled: true, min: 95, max: 180, periodSec: 20}}};
  let minimum = Infinity, maximum = -Infinity;
  for (let time = 0; time <= 40; time += .25) {
    const pose = applyCameraMotion(base, settings, time);
    assert.ok(pose.tilt >= 95 - 1e-8 && pose.tilt <= 180 + 1e-8);
    assert.deepEqual(applyCameraMotion(base, settings, time), pose);
    minimum = Math.min(minimum, pose.tilt); maximum = Math.max(maximum, pose.tilt);
  }
  assert.ok(minimum < 96 && maximum > 179);
});

test('discipline normalization and trail-train plans preserve upward camera angles', () => {
  const line = source.split('\n').find(value => value.startsWith('function ensureTriathlonSegments('));
  const context = vm.createContext({clamp, project: {cameraSettings: {tilt: 120}, route: {segments: [{cameraTilt: 95}, {cameraTilt: 150}, {cameraTilt: 180}]}},
    isTrailTrain: () => false, markerUnitKilometers: () => 1, kilometerSettings: () => ({unit: 'km'}),
    CAMERA_RANGE_MIN_M: 200, CAMERA_RANGE_MAX_M: 3000000,
    TRIATHLON_DEFAULTS: ['swim', 'bike', 'run'].map(sport => ({sport, kilometerIntervalKm: 1}))});
  vm.runInContext(line, context);
  assert.deepEqual(Array.from(context.ensureTriathlonSegments(), segment => segment.cameraTilt), [95, 150, 180]);
  context.project.route.segments = [];
  assert.ok(context.ensureTriathlonSegments().every(segment => segment.cameraTilt === 120));
  for (const tilt of [95, 120, 180]) {
    const segments = [{index: 0, sport: 'trail', totalDistanceM: 300, coordinates: points, cameraTilt: tilt, cameraRangeM: 1800}];
    const timing = {stages: [{segmentIndex: 0, startAtSec: 0, endAtSec: 10, startDistanceM: 0, endDistanceM: 300}], transitions: []};
    assert.ok(Math.abs(trailTrainCameraPlan(segments, timing, 5, {tilt: 68, range: 1800, floatDeg: 0}).tilt - tilt) < 1e-8);
  }
});

test('actual controls restore and persist high inclinations without HTML slider clamping', () => {
  const nodes = new Map();
  const $ = id => {
    if (!nodes.has(id)) {
      const tag = template.match(new RegExp(`<input[^>]*id="${id}"[^>]*>`))?.[0] || '';
      const min = Number(tag.match(/min="([^"]+)"/)?.[1] ?? -Infinity);
      const max = Number(tag.match(/max="([^"]+)"/)?.[1] ?? Infinity);
      let value = '';
      nodes.set(id, {nextElementSibling: {}, setAttribute() {},
        get value() {return value;}, set value(next) {value = String(tag.includes('type="range"') ? clamp(Number(next), min, max) : next);}});
    }
    return nodes.get(id);
  };
  const declaration = name => {
    const start = source.indexOf(`function ${name}(`);
    return source.slice(start, source.indexOf('\nfunction ', start + 1));
  };
  const context = vm.createContext({$, clamp, selectedCameraKeyframeId: null,
    CAMERA_RANGE_MIN_M: 200, CAMERA_RANGE_MAX_M: 3000000, cameraHeadingOffset: () => 0,
    cameraRangeControlValue: () => 1800, cameraRangeToSlider: value => value,
    setCameraRangeControl: (id, value) => {$(id).value = value;}});
  vm.runInContext(['persistCameraSettings', 'restoreCameraSettings', 'defaultCameraMotion', 'setCameraMotionControl', 'restoreCameraMotion', 'setCameraControls'].map(declaration).join('\n'), context);
  for (const tilt of [95, 120, 180]) {
    context.project = JSON.parse(JSON.stringify({cameraSettings: {tilt, motion: {tilt: {enabled: true, min: 95, max: 180, periodSec: 30}}}}));
    context.restoreCameraSettings();
    assert.equal(Number($('camera-default-tilt').value), tilt);
    assert.equal(context.project.cameraSettings.tilt, tilt);
    assert.equal(Number($('camera-motion-tilt-max').value), 180);
    context.setCameraControls({tilt, altitudeM: 1800, heading: 20});
    assert.equal(Number($('camera-tilt').value), tilt);
    assert.equal($('camera-tilt').nextElementSibling.value, `${tilt}°`);
  }
  const disciplineControls = template.match(/<input[^>]*class="tri-camera-tilt"[^>]*>/g);
  assert.equal(disciplineControls.length, 3);
  assert.ok(disciplineControls.every(tag => tag.includes('max="180"')));
});
