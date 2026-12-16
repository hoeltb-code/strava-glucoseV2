import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {clamp, positionAtDistance, routeSliceAtDistance, routeLowerBound, routeUpperBound} from '../static/js/gps-3d-core.js';
import {createRoutePathCache} from '../static/js/gps-3d-render-cache.js';
import {beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame} from '../static/js/gps-3d-progressive-line.js';

const route = Array.from({length: 2001}, (_, i) => ({lat: 45 + Math.sin(i / 80) / 100, lng: 6 + i / 100000, altitude: i % 17 ? i % 400 : undefined, distanceM: Math.floor(i / 2) * 5}));
const legacySlice = (points, distance) => {
  const head = positionAtDistance(points, distance);
  return head ? [...points.filter(point => point.distanceM <= distance), head] : [];
};
const mapPoint = (point, altitude) => altitude === undefined ? {lat: point.lat, lng: point.lng} : {lat: point.lat, lng: point.lng, altitude};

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
    section('function renderElevationProfileHud(', '\nfunction renderTimeline('),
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
  for (const mode of ['single', 'comparison', 'city', 'triathlon', 'trail-train']) {
    const secondary = route.map(point => ({...point, lng: point.lng + .01}));
    const context = vm.createContext({
      Google3DAdapter: function () {}, beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame, clamp, Map, Number, Math, performance,
      raceMode: {renderMap() {}}, raceCheckpoints: {renderMap() {}}, playing: false,
      project: {route: {style: {strokeWidth: 7, strokeColor: '#ffcc00'}}},
      isTriathlon: () => mode === 'triathlon' || mode === 'trail-train', isTrailTrain: () => mode === 'trail-train', isComparison: () => mode === 'comparison',
      comparisonSettings: () => ({coordinates: secondary, style: {strokeWidth: 5, strokeColor: '#ff00aa', opacityPercent: 75}}),
      colorWithOpacity: color => color, routePoints: () => route,
      triathlonTiming: () => ({transitions: []}), activeTraceSegment: () => null,
      activeTriathlonTransition: () => null, triathlonAltitudeOffset: index => 2 + index * 2,
      frameCaptureJob: null, videoRecorder: null,
    });
    vm.runInContext(source.slice(start, end) + ';adapter=new Google3DAdapter();', context);
    const adapter = context.adapter;
    Object.assign(adapter, {map: {}, route: node(), routeGloss: node(), comparisonRoute: node(),
      triathlonRoutes: Array.from({length: 3}, () => ({route: node(), gloss: node()})),
      poiNodes: new Map(), kilometerNodes: new Map(), transitionNodes: new Map(),
      setOverlayAttached(element, attached) { if (!element) return false; const changed = element.isConnected !== attached; element.isConnected = attached; return changed; },
      syncTriathlonRoutes() {}, syncPois() {}, syncKilometerMarkers() {}, syncTransitionMarkers() {},
    });
    for (const distance of [10, 600.2, 5000, 100, null, 100]) {
      const full = distance === null, current = full ? route.at(-1).distanceM : distance;
      const visible = full ? route : legacySlice(route, current);
      const state = {visible, routeDisplayDistance: distance, comparisonVisible: full ? secondary : legacySlice(secondary, current), comparisonDistance: current,
        comparisonDisplayDistance: distance, distance: current, time: 20, pois: [], camera: {mode: 'free'},
        visibleSegments: Array.from({length: 3}, (_, index) => {const coordinates=mode==='trail-train'?route.map(point=>({...point,lng:point.lng+index})):route;return {coordinates, points: legacySlice(coordinates, current), localDistanceM: current, endDistanceM: 10000 + index, color: '#ffcc00'}}),
      };
      adapter.render(state);
      if (mode === 'triathlon' || mode === 'trail-train') {
        for (const [index, entry] of adapter.triathlonRoutes.entries()) {
          const coordinates=state.visibleSegments[index].coordinates,expected=full&&mode==='trail-train'?coordinates:legacySlice(coordinates,current);
          assert.deepEqual(entry.route.path, expected.map(point => mapPoint(point, 2 + index * 2)));
          assert.deepEqual(entry.gloss.path, expected.map(point => mapPoint(point, 2 + index * 2 + .12)));
        }
      } else {
        assert.deepEqual(adapter.route.path, visible.map(point => mapPoint(point)));
        assert.deepEqual(adapter.routeGloss.path, adapter.route.path);
        if (mode === 'comparison') assert.deepEqual(adapter.comparisonRoute.path, state.comparisonVisible.map(point => mapPoint(point)));
      }
    }
  }
});
