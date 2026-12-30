import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {clamp, positionAtDistance, routeSliceAtDistance, routeLowerBound, routeUpperBound, smoothCameraPose, rollForTurn} from '../static/js/gps-3d-core.js';
import {createRoutePathCache} from '../static/js/gps-3d-render-cache.js';
import {traceAltitudeOptions, traceMapPosition} from '../static/js/gps-3d-altitude.js';
import {beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame} from '../static/js/gps-3d-progressive-line.js';
import {CAMERA_FOLLOW_LEAD_SEC} from '../static/js/gps-3d-camera-motion.js';
import {hidePostproductionPois} from '../static/js/gps-3d-postproduction.js';

const route = Array.from({length: 2001}, (_, i) => ({lat: 45 + Math.sin(i / 80) / 100, lng: 6 + i / 100000, altitude: i % 17 ? i % 400 : undefined, distanceM: Math.floor(i / 2) * 5}));
const legacySlice = (points, distance) => {
  const head = positionAtDistance(points, distance);
  return head ? [...points.filter(point => point.distanceM <= distance), head] : [];
};
const mapPoint = (point, altitude) => altitude === undefined ? {lat: point.lat, lng: point.lng} : {lat: point.lat, lng: point.lng, altitude};

test('new camera points retain the visible heading without adding the global offset again', () => {
  const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');
  const line = name => source.split('\n').find(value => value.startsWith(`function ${name}(`));
  const inputs = new Map([
    ['camera-mode', {value: 'follow'}],
    ['camera-heading', {value: '0'}],
    ['camera-tilt', {value: '60'}],
  ]);
  const context = vm.createContext({
    clamp, project: {cameraKeyframes: [], cameraSettings: {}}, currentTime: 15,
    currentCameraState: {range: 1000, tilt: 60, heading: 350}, currentTraceHead: null,
    selectedCameraKeyframeId: null, inspectorSelection: null, crypto: {randomUUID: () => 'test'},
    $: id => inputs.get(id), setCameraControls() {}, markDirty() {}, renderAll() {},
  });
  vm.runInContext(['cameraFrames', 'cameraHeadingOffset', 'offsetCameraHeading', 'addCameraKeyframe'].map(line).join('\n'), context);
  assert.equal(context.cameraHeadingOffset(), 0);
  assert.equal(context.offsetCameraHeading(350, 20), 10);
  assert.equal(context.offsetCameraHeading(10, -20), 350);
  context.project.cameraSettings.headingOffsetDeg = 30;
  context.addCameraKeyframe();
  assert.equal(context.project.cameraKeyframes[0].heading, 350);
  context.project = JSON.parse(JSON.stringify(context.project));
  assert.equal(context.cameraHeadingOffset(), 30);
  for (const tilt of [95, 120, 180]) {
    context.currentCameraState.tilt = tilt;
    context.addCameraKeyframe();
    context.project = JSON.parse(JSON.stringify(context.project));
    assert.equal(context.project.cameraKeyframes[0].tilt, tilt);
  }
});

test('camera motion sliders restore saved values and keep bounds ordered', () => {
  const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');
  const section = (start, end) => source.slice(source.indexOf(start), source.indexOf(end, source.indexOf(start)));
  const nodes = new Map();
  const $ = id => {
    if (!nodes.has(id)) nodes.set(id, {value: '', nextElementSibling: {value: ''}, setAttribute() {}});
    return nodes.get(id);
  };
  const motion = {
    altitude: {enabled: true, min: 1447, max: 2170, periodSec: 30, configured: true},
    tilt: {enabled: true, min: 50, max: 70, periodSec: 90, configured: true},
    heading: {enabled: true, periodSec: 180},
  };
  const context = vm.createContext({
    $, clamp, project: {cameraSettings: {motion}}, currentTime: 0,
    markDirty() {}, renderAt() {}, cameraFrames: () => context.project.cameraKeyframes || [],
  });
  vm.runInContext([
    section('const CAMERA_RANGE_MIN_M=', '\nfunction formatCameraRange('),
    section('function defaultCameraMotion(', '\nfunction drawFallback('),
  ].join('\n'), context);
  context.restoreCameraMotion();
  context.bindCameraMotion();
  assert.equal($('camera-motion-altitude-min').nextElementSibling.value, '1 447 m');
  assert.equal(motion.altitude.min, 1447);
  assert.equal(motion.altitude.periodSec, 30);
  const min = $('camera-motion-altitude-min');
  min.value = '1000';
  min.oninput();
  assert.equal(motion.altitude.min, 2170);
  assert.equal(min.nextElementSibling.value, '2 170 m');
  const maxTilt = $('camera-motion-tilt-max');
  maxTilt.value = '20';
  maxTilt.oninput();
  assert.equal(motion.tilt.max, 50);
  const period = $('camera-motion-heading-period');
  period.value = '0';
  period.oninput();
  assert.equal(motion.heading.periodSec, 5);
  period.onkeydown({key: 'ArrowRight', preventDefault() {}});
  assert.equal(motion.heading.periodSec, 6);
  period.value = '1000';
  period.oninput();
  assert.equal(motion.heading.periodSec, 3600);

  assert.equal(context.project.cameraSettings.motion.enabled, false);
  $('camera-motion-enabled').onchange({target: {checked: true}});
  assert.equal(context.project.cameraSettings.motion.enabled, true);
  assert.equal($('camera-motion-controls').hidden, false);
  context.project.cameraKeyframes = [{timeSec: 20}];
  context.renderCameraMotionAvailability();
  assert.equal($('camera-motion-enabled').disabled, true);
  assert.equal($('camera-motion-controls').disabled, true);
  assert.equal($('camera-motion-keyframes-hint').hidden, false);
  assert.equal(context.project.cameraSettings.motion.enabled, true);
  context.project.cameraKeyframes = [];
  context.renderCameraMotionAvailability();
  assert.equal($('camera-motion-enabled').disabled, false);
  assert.equal($('camera-motion-controls').disabled, false);
  assert.equal($('camera-motion-keyframes-hint').hidden, true);
  assert.equal(context.project.cameraSettings.motion.enabled, true);
  context.project.cameraSettings = {};
  context.cameraRangeControlValue = () => 1800;
  $('camera-default-tilt').value = '68';
  context.restoreCameraMotion();
  for (const key of ['altitude', 'tilt', 'heading']) {
    assert.equal(context.project.cameraSettings.motion[key].enabled, false);
    assert.equal($(`camera-motion-${key}`).checked, false);
  }
});

test('Studio elevation HUD shows live altitude and independently toggles the graph and counters', () => {
  const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');
  const section = (start, end) => source.slice(source.indexOf(start), source.indexOf(end, source.indexOf(start)));
  const nodes = new Map();
  const $ = id => {
    if (!nodes.has(id)) nodes.set(id, {
      style: {setProperty() {}}, classList: {contains: () => true, toggle() {}},
      setAttribute() {}, clientWidth: 360,
    });
    return nodes.get(id);
  };
  const settings = {enabled: true, countersOnly: false, showDistance: true, showGain: true, showAltitude: true};
  let points = [{distanceM: 0, altitude: 0}, {distanceM: 1000, altitude: 400}];
  const context = vm.createContext({
    $, settings, clamp, routeLowerBound, project: {route: {mode: 'single', style: {}}},
    elevationProfileCache: new WeakMap(), elevationProfileSettings: () => settings,
    routePoints: () => points, kilometerSettings: () => ({}), displayedRouteGainAtDistance: (_, d) => d * .4,
    currentTime: 0, renderElevationProfileSparkle() {},
  });
  const render = vm.runInContext([
    section('const ELEVATION_PROFILE_COUNTERS=', '\n'),
    section('function elevationProfileAltitudeAtDistance(', '\nfunction routeGainAtDistance('),
    section('function elevationProfileSource(', '\nfunction renderTimeline('),
    'renderElevationProfileHud',
  ].join('\n'), context);
  const item = name => $(`elevation-profile-${name}`);
  render(250);
  assert.equal(item('altitude').textContent, '100');
  assert.equal(item('chart').hidden, false);
  settings.countersOnly = true;
  settings.showDistance = settings.showGain = false;
  render(750);
  assert.equal(item('altitude').textContent, '300');
  assert.equal(item('chart').hidden, true);
  assert.equal(item('altitude-counter').hidden, false);
  assert.equal(item('distance-counter').hidden, true);
  assert.equal(item('gain-counter').hidden, true);
  settings.showAltitude = false;
  render(750);
  assert.equal(item('hud').hidden, true);
  settings.countersOnly = false;
  render(750);
  assert.equal(item('chart').hidden, false);
  assert.equal(item('counters').hidden, true);
  settings.showAltitude = true;
  points = [{distanceM: 0, altitude: 0}, {distanceM: 1000}];
  render(500);
  assert.equal(item('altitude').textContent, '—');
  assert.equal(item('chart').hidden, true);
  render(0);
  assert.equal(item('altitude').textContent, '0');
});

test('binary slicing preserves every original vertex and interpolated endpoint, including duplicates and seeks', () => {
  for (const points of [[], route, route.slice(0, 1), route.slice(0, 2)]) {
    for (const distance of [-10, 0, .1, 1, 5, 7.9, 4999, 5000, 6000, 2450.7, 0, 4999]) {
      assert.deepEqual(routeSliceAtDistance(points, distance), legacySlice(points, distance));
      assert.equal(routeLowerBound(points, distance), points.filter(point => point.distanceM < distance).length);
      assert.equal(routeUpperBound(points, distance), points.filter(point => point.distanceM <= distance).length);
    }
  }
});

test('mapped cache matches legacy geometry exactly for single, comparison, triathlon and runner altitudes', () => {
  const cache = createRoutePathCache(), saved = structuredClone(route);
  for (const altitude of [undefined, 0, .12, 2, 2.4, 7]) {
    for (const distance of [null, -1, 0, 9, 1321.2, 5000, 6000, 10, null, 0]) {
      const points = distance === null ? route : legacySlice(route, distance);
      assert.deepEqual(cache.get(route, distance, altitude), points.map(point => mapPoint(point, altitude)));
    }
  }
  assert.deepEqual(route, saved);
});

test('full and stopped routes reuse geometry while independent runners, seeks and replacements invalidate correctly', () => {
  const cache = createRoutePathCache();
  const partial = cache.get(route, 1000, 2);
  assert.strictEqual(cache.get(route, 1000, 2), partial);
  const whole = cache.get(route, null, 2);
  assert.strictEqual(cache.get(route, null, 2), whole);
  assert.strictEqual(cache.get(route, 1000, 2), partial);
  const advanced = cache.get(route, 2000, 2);
  assert.notStrictEqual(advanced, partial);
  assert.strictEqual(advanced[0], partial[0]);
  assert.notStrictEqual(cache.get(route, 2000, 2.4), advanced);
  const replaced = route.map(point => ({...point, lat: point.lat + 1}));
  assert.equal(cache.get(replaced, 2000, 2)[0].lat, route[0].lat + 1);
  assert.deepEqual(cache.get(route, 500, 2), legacySlice(route, 500).map(point => mapPoint(point, 2)));
  assert.deepEqual(cache.get([], 100), []);
});

test('the real map adapter keeps separate paths in single, comparison, city, triathlon and trail-train modes', () => {
  const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');
  const start = source.lastIndexOf('Google3DAdapter.prototype.render=function(state){');
  const end = source.indexOf('\nfunction bindDuration()', start);
  const node = () => ({style: {}, isConnected: true});
  for (const {mode,postproduction} of ['single', 'physio', 'comparison', 'city', 'triathlon', 'trail-train'].flatMap(mode=>[false,true].map(postproduction=>({mode,postproduction})))) {
    const secondary = route.map(point => ({...point, lng: point.lng + .01}));
    let poiSyncs=0,checkpointSyncs=0,movingRunnerRenders=0;
    const context = vm.createContext({
      Google3DAdapter: function () {}, beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame, traceAltitudeOptions, traceMapPosition, clamp, Map, Number, Math, performance,
      raceMode: {renderMap() {movingRunnerRenders++;}}, raceCheckpoints: {renderMap() {checkpointSyncs++;}}, playing: false, hidePostproductionPois,
      project: {route: {altitudeOffsetM: 0, style: {strokeWidth: 7, strokeColor: '#ffcc00'}}},
      isTriathlon: () => mode === 'triathlon' || mode === 'trail-train', isTrailTrain: () => mode === 'trail-train', isComparison: () => mode === 'comparison',
      comparisonSettings: () => ({coordinates: secondary, style: {strokeWidth: 5, strokeColor: '#ff00aa', opacityPercent: 75}}),
      colorWithOpacity: color => color, routePoints: () => route,
      triathlonTiming: () => ({transitions: []}), activeTraceSegment: () => null,
      activeTriathlonTransition: () => null,
      frameCaptureJob: null, videoRecorder: null,
    });
    vm.runInContext(source.slice(start, end) + ';adapter=new Google3DAdapter();', context);
    const adapter = context.adapter;
    Object.assign(adapter, {map: {}, postproduction, route: node(), routeGloss: node(), routeGlint: node(), comparisonRoute: node(),
      triathlonRoutes: Array.from({length: 3}, () => ({route: node(), gloss: node()})),
      poiNodes: new Map(), kilometerNodes: new Map(), transitionNodes: new Map(),
      setOverlayAttached(element, attached) { if (!element) return false; const changed = element.isConnected !== attached; element.isConnected = attached; return changed; },
      syncTriathlonRoutes() {}, syncPois() {poiSyncs++;}, syncKilometerMarkers() {poiSyncs++;}, syncTransitionMarkers() {poiSyncs++;},
    });
    for (const distance of [10, 600.2, 5000, 100, null, 100]) {
      const full = distance === null, current = full ? route.at(-1).distanceM : distance;
      const visible = full ? route : legacySlice(route, current);
      const state = {visible, routeDisplayDistance: distance, comparisonVisible: full ? secondary : legacySlice(secondary, current), comparisonDistance: current,
        comparisonDisplayDistance: distance, distance: current, time: 20, pois: [], camera: {mode: 'free'},
        visibleSegments: Array.from({length: 3}, (_, index) => {const coordinates=mode==='trail-train'?route.map(point=>({...point,lng:point.lng+index})):route;return {coordinates, points: legacySlice(coordinates, current), localDistanceM: current, endDistanceM: 10000 + index, color: '#ffcc00'}}),
      };
      adapter.render(state);
      assert.equal(adapter.routeGlint.isConnected, false);
      if (mode === 'triathlon' || mode === 'trail-train') {
        for (const [index, entry] of adapter.triathlonRoutes.entries()) {
          const coordinates=state.visibleSegments[index].coordinates,expected=full&&mode==='trail-train'?coordinates:legacySlice(coordinates,current);
          assert.deepEqual(entry.route.path, expected.map(point => mapPoint(point)));
          assert.equal(entry.route.altitudeMode, 'CLAMP_TO_GROUND');
          assert.equal(entry.route.drawsOccludedSegments, false);
          assert.equal(entry.gloss.path, undefined);
          assert.equal(entry.gloss.isConnected, false);
          assert.equal(entry.route.outerWidth, 0);
        }
      } else {
        assert.deepEqual(adapter.route.path, visible.map(point => mapPoint(point)));
        assert.equal(adapter.routeGloss.path, undefined);
        assert.equal(adapter.routeGloss.isConnected, false);
        assert.equal(adapter.route.outerWidth, 0);
        assert.equal(adapter.route.drawsOccludedSegments, false);
        if (mode === 'comparison') {
          assert.deepEqual(adapter.comparisonRoute.path, state.comparisonVisible.map(point => mapPoint(point)));
          assert.equal(adapter.comparisonRoute.drawsOccludedSegments, false);
        }
      }
    }
    assert.equal(poiSyncs,postproduction?0:18,'Clean rendering must skip all static POI creation');
    assert.equal(checkpointSyncs,postproduction?0:6,'Clean rendering must skip checkpoint creation');
    assert.equal(movingRunnerRenders,6,'Moving runners must still render');
  }
});


test('the Google map keeps camera position, heading and tilt smooth during playback and frame capture', () => {
  const start = sourceForCamera().lastIndexOf('Google3DAdapter.prototype.render=function(state){');
  const end = sourceForCamera().indexOf('\nfunction bindDuration()', start);
  const context = vm.createContext({
    Google3DAdapter: function () {}, beginProgressiveFrame, endProgressiveFrame, clamp, smoothCameraPose, rollForTurn, CAMERA_FOLLOW_LEAD_SEC, Map, Number, Math, performance,
    raceMode: {renderMap() {}}, raceCheckpoints: {renderMap() {}}, playing: true,
    project: {route: {style: {strokeColor: '#fff', strokeWidth: 7}}}, isTriathlon: () => false, isTrailTrain: () => false, isComparison: () => false,
    activeTraceSegment: () => null, frameCaptureJob: null, videoRecorder: null,
  });
  vm.runInContext(sourceForCamera().slice(start, end) + ';adapter=new Google3DAdapter();', context);
  const adapter = context.adapter;
  Object.assign(adapter, {map: {}, poiNodes: new Map(), kilometerNodes: new Map(), transitionNodes: new Map(),
    setOverlayAttached() {}, syncPois() {}, syncKilometerMarkers() {}, syncTransitionMarkers() {},
  });
  const head = {lat:45.123, lng:6.456, altitude:1234};
  const previous = {target: {lat:45, lng:6, altitude:1000}, heading:10, tilt:50, range:1000};
  const state = {head, distance:0, time:20, pois:[], camera: {mode:'follow', target:head, heading:90, tilt:70, range:2000}};
  for (const tilt of [70, 120, 180]) for (const capture of [null, {renderingFrameIndex:10}]) {
    state.camera.tilt = tilt;
    adapter.cameraPose = structuredClone(previous); adapter.lastCameraMode='follow'; adapter.lastCameraFrame=performance.now()-16;
    context.frameCaptureJob = capture;
    adapter.render(state);
    assert.ok(adapter.map.center.lat > previous.target.lat && adapter.map.center.lat < head.lat, 'Position moves smoothly toward the route');
    assert.ok(adapter.map.center.lng > previous.target.lng && adapter.map.center.lng < head.lng);
    assert.ok(adapter.map.heading > 10 && adapter.map.heading < 90, 'Heading remains smoothly animated');
    assert.ok(adapter.map.tilt > 50 && adapter.map.tilt < tilt, 'Inclination remains smoothly animated');
  }
  for (const tilt of [95, 120, 180]) {
    context.frameCaptureJob = {renderingFrameIndex: 0};
    state.camera.tilt = tilt;
    adapter.render(state);
    assert.equal(adapter.map.tilt, tilt, 'The first exported frame retains the exact high inclination');
  }
  adapter.cameraPose = structuredClone(previous); adapter.lastCameraMode='follow';
  context.frameCaptureJob = null;
  adapter.render({...state, cityTour:true});
  assert.ok(adapter.map.center.lat < head.lat, 'City tours retain their camera transitions');
});

function sourceForCamera() {return readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');}
