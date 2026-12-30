import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {normalizeTraceAltitude, traceAltitudeOffset, traceAltitudeOptions, traceMapPosition} from '../static/js/gps-3d-altitude.js';
import {createTraceTerrainCache} from '../static/js/gps-3d-terrain.js';
import {positionAtDistance, routeSliceAtDistance, clamp} from '../static/js/gps-3d-core.js';
import {beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame} from '../static/js/gps-3d-progressive-line.js';
import {renderTraceStyles} from '../static/js/gps-3d-trace-renderer.js';
import {traceAppearance, resolvedTraceStyle, traceHeadMetrics, traceHeadColor, traceTracks} from '../static/js/gps-3d-trace-appearance.js';
import {createRaceMode} from '../static/js/gps-3d-race.js';

const coordinates = [
  {lat: 45, lng: 6, distanceM: 0, altitude: -20},
  {lat: 45.001, lng: 6, distanceM: 100, altitude: 0},
  {lat: 45.002, lng: 6, distanceM: 200, altitude: 1800},
];
const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');

class Overlay {
  constructor(options = {}) {Object.assign(this, options); this.style = {};}
  remove() {this.isConnected = false;}
}
function adapter() {
  const nodes = [];
  class Line extends Overlay {constructor(options) {super(options); nodes.push(this);}}
  return {nodes, lib: {Polyline3DElement: Line}, map: {append(...items) {items.forEach(item => {item.isConnected = true;});}},
    setOverlayAttached(node, attached) {if (!node) return false; const changed = !!node.isConnected !== attached; node.isConnected = attached; return changed;}};
}
function project() {
  return {route: {mode: 'single', coordinates, altitudeOffsetM: 0, style: {strokeColor: '#f9d423', strokeWidth: 7}, comparison: {coordinates: [], style: {}}}};
}

test('real trace constructors preserve occlusion for base, comparison, effects, heads and discipline routes', async () => {
  const a = adapter();
  const context = vm.createContext({window: {}, customElements: {whenDefined: () => Promise.resolve()},
    google: {maps: {importLibrary: async () => a.lib}}, $: () => a.map,
    setTimeout() {}, notice() {}, traceAltitudeOptions, traceMapPosition});
  const declarations = [source.split('\n').find(line => line.startsWith('class Google3DAdapter')),
    source.split('\n').find(line => line.startsWith('function installTraceHead(')),
    source.split('\n').find(line => line.startsWith('Google3DAdapter.prototype.syncTriathlonRoutes='))];
  vm.runInContext(declarations.join('\n') + ';globalThis.actualAdapter=new Google3DAdapter();', context);
  await context.actualAdapter.init('test-key');
  context.installTraceHead(context.actualAdapter);
  context.actualAdapter.syncTriathlonRoutes();
  assert.equal(a.nodes.length, 12);
  for (const node of a.nodes) assert.equal(node.drawsOccludedSegments, false);
});

test('legacy projects use Terrain; GPX and flight retain signed elevations after save/load', () => {
  const p = project();
  normalizeTraceAltitude(p.route);
  assert.equal(p.route.altitudeMode, 'terrain');
  for (const mode of ['terrain', 'gpx', 'flight']) {
    p.route.altitudeMode = mode;
    const restored = JSON.parse(JSON.stringify(p));
    normalizeTraceAltitude(restored.route);
    const {altitudeMode} = traceAltitudeOptions(restored);
    assert.equal(altitudeMode, mode === 'terrain' ? 'CLAMP_TO_GROUND' : 'ABSOLUTE');
    const mapped = restored.route.coordinates.map(point => traceMapPosition(point, altitudeMode));
    assert.deepEqual(mapped.map(point => point.altitude), mode === 'terrain' ? [undefined, undefined, undefined] : [-20, 0, 1800]);
  }
  p.route.altitudeMode = 'invalid'; normalizeTraceAltitude(p.route);
  assert.equal(p.route.altitudeMode, 'terrain');
  for (const altitude of [undefined, null, NaN, Infinity]) {
    const incomplete = coordinates.map((point, index) => index === 1 ? {...point, altitude} : point);
    p.route.altitudeMode = 'flight';
    assert.equal(traceAltitudeOptions(p, incomplete).altitudeMode, 'CLAMP_TO_GROUND');
  }
});

test('long progressive GPX geometry and completed chunks change mode immediately during playback', () => {
  const points = Array.from({length: 7000}, (_, index) => ({lat: 45 + index / 1e6, lng: 6, distanceM: index, altitude: index * 2 - 20}));
  const a = adapter(), line = new a.lib.Polyline3DElement(), p = project();
  p.route.coordinates = points;
  for (const mode of ['gpx', 'terrain', 'flight', 'terrain', 'flight']) {
    p.route.altitudeMode = mode;
    beginProgressiveFrame(a);
    renderProgressiveLine(a, line, points, 5500.5, {...traceAltitudeOptions(p), refresh: false});
    endProgressiveFrame(a);
    const live = a.nodes.filter(node => node.isConnected);
    assert.ok(live.length > 1);
    assert.ok(live.every(node => node.altitudeMode === (mode === 'terrain' ? 'CLAMP_TO_GROUND' : 'ABSOLUTE')));
    for (const node of live) for (const point of node.path) {
      if (mode === 'terrain') assert.equal(point.altitude, undefined);
      else assert.ok(Math.abs(point.altitude - ((point.lat - 45) * 1e6 * 2 - 20)) < 1e-6, 'altitude follows every GPX vertex');
    }
    assert.equal(line.path.at(-1).altitude, mode === 'terrain' ? undefined : 10981);
    assert.ok(live.every(node => node.drawsOccludedSegments === false));
  }
});

test('the real adapter keeps the trace, all styles and yellow head at the same GPX altitude, including terrain correction, live offsets and seeks', async () => {
  const start = source.lastIndexOf('Google3DAdapter.prototype.render=function(state){');
  const end = source.indexOf('\nfunction bindDuration()', start);
  for (const style of ['classic', 'minimal', 'neon', 'comet']) {
    const p = project(), a = adapter();
    const original = JSON.stringify(p.route.coordinates);
    const terrain = createTraceTerrainCache(async points => points.map(() => 1000));
    const corrected = await terrain.wait(coordinates);
    a.traceRenderPoints = model => model.route.altitudeMode === 'gpx' ? corrected : coordinates;
    traceAppearance(p).globalStyle = style;
    Object.assign(a, {route: new a.lib.Polyline3DElement({drawsOccludedSegments: false}), poiNodes: new Map(), kilometerNodes: new Map(), transitionNodes: new Map(),
      syncPois() {}, syncKilometerMarkers() {}, syncTransitionMarkers() {}, usesCustomTrace: id => resolvedTraceStyle(p, id) !== 'classic',
      renderTraceAppearance(state) {renderTraceStyles(this, p, state, {playing: context.playing});}});
    const context = vm.createContext({Google3DAdapter: function () {}, a, project: p, playing: true, performance,
      beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame, traceAltitudeOptions, traceMapPosition, traceHeadMetrics, traceHeadColor, positionAtDistance, clamp,
      raceMode: {renderMap() {}}, raceCheckpoints: {renderMap() {}}, isTriathlon: () => false, isComparison: () => false,
      comparisonSettings: () => p.route.comparison, routePoints: () => coordinates, colorWithOpacity: color => color,
      activeTraceSegment: () => ({index: 0, coordinates}), activeTriathlonTransition: () => null});
    vm.runInContext(['traceHeadCircle', 'installTraceHead'].map(name => source.split('\n').find(line => line.startsWith(`function ${name}(`))).join('\n')
      + '\n' + source.split('\n').find(line => line.startsWith('Google3DAdapter.prototype.traceHeadPoint=')) + '\n' + source.slice(start, end) + ';installTraceHead(a);a.render=Google3DAdapter.prototype.render;a.traceHeadPoint=Google3DAdapter.prototype.traceHeadPoint;', context);
    for (const mode of ['terrain', 'gpx', 'flight', 'terrain']) {
      p.route.altitudeMode = mode;
      for (const offset of [0, 3, 20]) {
        p.route.altitudeOffsetM = offset;
        for (const [step, distance] of [0, 150, 200, 50, 0].entries()) {
          context.playing = step === 0;
          const head = positionAtDistance(coordinates, distance);
          a.render({head, distance, time: 20, visible: routeSliceAtDistance(coordinates, distance), routeDisplayDistance: distance, camera: {mode: 'free', range: 1800}, pois: []});
          const expectedMode = mode === 'terrain' ? offset ? 'RELATIVE_TO_GROUND' : 'CLAMP_TO_GROUND' : 'ABSOLUTE';
          const expectedAltitude = mode === 'terrain' ? offset || undefined : (mode === 'gpx' ? positionAtDistance(corrected, distance).altitude : head.altitude) + offset;
          const lines = style === 'classic' ? [a.route] : a.traceStyleNodes.get('primary').layers.map(layer => layer.line);
          for (const line of lines) {
            assert.equal(line.altitudeMode, expectedMode);
            assert.equal(line.path.at(-1).altitude, expectedAltitude);
            assert.equal(line.drawsOccludedSegments, false);
          }
          assert.equal(a.head.altitudeMode, expectedMode);
          assert.ok(a.head.path.every(point => point.altitude === expectedAltitude));
          assert.equal(a.head.drawsOccludedSegments, false);
          for (const tail of a.traceStyleNodes?.get('primary')?.trail || []) if (tail.isConnected) {
            assert.equal(tail.altitudeMode, expectedMode);
            assert.equal(tail.drawsOccludedSegments, false);
            assert.ok(tail.path.every(point => mode === 'terrain' && !offset ? point.altitude === undefined : Number.isFinite(point.altitude)));
          }
        }
      }
    }
    assert.equal(JSON.stringify(p.route.coordinates), original);
  }
});

test('offset defaults to 3 m, preserves zero and fractional metres and stays between 0 and 20 after JSON reload', () => {
  assert.equal(traceAltitudeOffset({}), 3);
  for (const [input, expected] of [[undefined, 3], [null, 3], [NaN, 3], [-5, 0], [0, 0], [3, 3], [7.5, 7.5], [20, 20], [100, 20]]) {
    const p = project(); p.route.altitudeOffsetM = input;
    normalizeTraceAltitude(p.route);
    const restored = JSON.parse(JSON.stringify(p));
    assert.equal(restored.route.altitudeOffsetM, expected);
    for (const mode of ['terrain', 'gpx', 'flight']) {
      restored.route.altitudeMode = mode;
      const placement = traceAltitudeOptions(restored);
      const point = traceMapPosition(coordinates[2], placement.altitudeMode, placement.altitude, placement.altitudeOffsetM);
      assert.equal(point.altitude, mode === 'terrain' ? expected || undefined : 1800 + expected);
    }
  }
});

test('offset changes re-upload every progressive chunk on a throttled frame, without modifying GPX data', () => {
  const points = Array.from({length: 7000}, (_, index) => ({lat: 45 + index / 1e6, lng: 6, distanceM: index, altitude: index * 2}));
  const original = JSON.stringify(points), a = adapter(), line = new a.lib.Polyline3DElement();
  for (const altitudeOffsetM of [3, 20, 0, 7.5]) {
    beginProgressiveFrame(a);
    renderProgressiveLine(a, line, points, 5500.5, {altitudeMode: 'ABSOLUTE', altitudeOffsetM, refresh: false});
    endProgressiveFrame(a);
    for (const node of a.nodes.filter(node => node.isConnected)) {
      assert.equal(node.drawsOccludedSegments, false);
      for (const point of node.path) assert.ok(Math.abs(point.altitude - ((point.lat - 45) * 1e6 * 2 + altitudeOffsetM)) < 1e-6);
    }
    assert.equal(line.path.at(-1).altitude, 11001 + altitudeOffsetM);
  }
  assert.equal(JSON.stringify(points), original);
});

test('render-only terrain samples keep bridges above ground and lift buried sections, including sparse intermediate relief', async () => {
  const points = [{lat: 45, lng: 6, altitude: 100, distanceM: 0}, {lat: 45.01, lng: 6, altitude: 200, distanceM: 300}];
  const original = JSON.stringify(points);
  let calls = 0;
  const cache = createTraceTerrainCache(async locations => {
    calls++;
    return locations.map(({lat}) => lat > 45.004 && lat < 45.006 ? 350 : 50);
  });
  const first = cache.request(points);
  assert.equal(first.status, 'loading');
  const corrected = await cache.wait(points);
  assert.equal(cache.status(points), 'ready');
  assert.equal(corrected[0].altitude, 100, 'bridge GPX altitude is preserved above terrain');
  assert.equal(corrected.at(-1).altitude, 200);
  assert.equal(positionAtDistance(corrected, 150).altitude, 350, 'intermediate relief between sparse GPX vertices is sampled');
  for (let index = 1; index < corrected.length; index++) assert.ok(corrected[index].distanceM - corrected[index - 1].distanceM <= 30);
  assert.equal(traceMapPosition(positionAtDistance(corrected, 150), 'ABSOLUTE', undefined, 3).altitude, 353);
  assert.strictEqual(await cache.wait(points), corrected);
  assert.equal(calls, 1);
  assert.equal(JSON.stringify(points), original);
});

test('terrain requests respect Google’s 512 location limit and API failures block exports until retry succeeds', async () => {
  const points = Array.from({length: 1200}, (_, index) => ({lat: 45 + index / 1e6, lng: 6, altitude: 100, distanceM: index}));
  const batches = [], cache = createTraceTerrainCache(async locations => {batches.push(locations.length); return locations.map(() => 150);});
  const corrected = await cache.wait(points);
  assert.deepEqual(batches, [512, 512, 176]);
  assert.ok(corrected.every(point => point.altitude === 150));
  let allowed = false;
  const failed = createTraceTerrainCache(async locations => {if (!allowed) throw Error('REQUEST_DENIED'); return locations.map(() => 90);});
  await assert.rejects(failed.wait(points), /REQUEST_DENIED/);
  assert.equal(failed.status(points), 'error');
  allowed = true;
  await assert.rejects(failed.wait(points), /REQUEST_DENIED/, 'failed requests do not loop automatically during rendering');
  failed.retry(points);
  assert.ok((await failed.wait(points)).every(point => point.altitude === 100));
  const invalid = createTraceTerrainCache(async () => [NaN]);
  await assert.rejects(invalid.wait(points), /incomplètes/);
});

test('the studio loads Elevation once per route, corrects only the GPX render and leaves the camera and source untouched', async () => {
  const p = project(); p.route.altitudeMode = 'gpx';
  p.cameraSettings = {heading: 35, range: 1800, tilt: 68};
  const camera = JSON.stringify(p.cameraSettings), original = JSON.stringify(p.route.coordinates);
  let queries = 0, imports = 0;
  const context = vm.createContext({project: p, currentTime: 0, createTraceTerrainCache, traceTracks,
    hasTraceAltitudes: points => points.every(point => Number.isFinite(point.altitude)), setTimeout, clearTimeout,
    requestAnimationFrame: callback => callback(), renderTraceAltitudeControls() {}, renderAt() {},
    google: {maps: {async importLibrary(name) {
      assert.equal(name, 'elevation'); imports++;
      return {ElevationService: class {async getElevationForLocations({locations}) {queries++; return {results: locations.map(() => ({elevation: 1000}))};}}};
    }}}});
  const start = source.indexOf('function installTraceTerrain(adapter){'), end = source.indexOf('\nGoogle3DAdapter.prototype.traceHeadPoint=', start);
  vm.runInContext(source.slice(start, end) + ';adapter={};installTraceTerrain(adapter);', context);
  const a = context.adapter;
  assert.strictEqual(a.traceRenderPoints(p, coordinates), coordinates, 'preview uses original data while Elevation is pending');
  await a.waitForTraceTerrain();
  assert.equal(positionAtDistance(a.traceRenderPoints(p, coordinates), 150).altitude, 1000);
  p.route.altitudeOffsetM = 20;
  await a.waitForTraceTerrain();
  assert.equal(queries, 1, 'offset changes reuse terrain data');
  assert.equal(imports, 1);
  p.route.altitudeMode = 'flight';
  assert.strictEqual(a.traceRenderPoints(p, coordinates), coordinates);
  assert.equal(JSON.stringify(p.cameraSettings), camera);
  assert.equal(JSON.stringify(p.route.coordinates), original);
});

test('runner heads update on vertical movement and altitude-mode changes at identical coordinates', () => {
  const p = project(); p.route.mode = 'runners'; p.route.altitudeMode = 'flight';
  const a = adapter(), race = createRaceMode({getProject: () => p, isPlaying: () => true, headCircle: position => [{...position}]});
  const runner = {id: 'runner', color: '#f9d423', coordinates};
  const state = {started: true, runners: [{runner, sample: {routeDistanceM: 150}}]};
  race.renderMap(a, state, 1800, 20);
  const entry = a.raceNodes.get('runner');
  assert.equal(entry.head.path[0].altitude, 900);
  assert.equal(entry.head.altitudeMode, 'ABSOLUTE');
  for (const offset of [3, 20, 0]) {
    p.route.altitudeOffsetM = offset; race.renderMap(a, state, 1800, 20);
    assert.equal(entry.head.path[0].altitude, 900 + offset);
    assert.equal(entry.line.path.at(-1).altitude, 900 + offset);
  }
  p.route.altitudeMode = 'terrain'; race.renderMap(a, state, 1800, 20);
  assert.equal(entry.head.altitudeMode, 'CLAMP_TO_GROUND');
  assert.equal(entry.head.path[0].altitude, undefined);
  p.route.altitudeMode = 'gpx'; race.renderMap(a, state, 1800, 20);
  assert.equal(entry.head.path[0].altitude, 900);
  const vertical = [{lat: 45, lng: 6, distanceM: 0, altitude: 0}, {lat: 45, lng: 6, distanceM: 100, altitude: 1000}];
  runner.coordinates = vertical;
  state.runners[0].sample.routeDistanceM = 25; race.renderMap(a, state, 1800, 20);
  assert.equal(entry.head.path[0].altitude, 250);
  state.runners[0].sample.routeDistanceM = 75; race.renderMap(a, state, 1800, 20);
  assert.equal(entry.head.path[0].altitude, 750);
  assert.equal(entry.head.drawsOccludedSegments, false);
  assert.equal(entry.line.drawsOccludedSegments, false);
});

test('the selector restores saved modes and explains fallback for incomplete GPX elevations', () => {
  const nodes = new Map(), $ = id => {if (!nodes.has(id)) nodes.set(id, {nextElementSibling: {}}); return nodes.get(id);};
  const p = project(), start = source.indexOf('function renderTraceAltitudeControls(){'), end = source.indexOf('\nfunction ', start + 1);
  const context = vm.createContext({$, project: p, mapAdapter: null, normalizeTraceAltitude, traceTracks, hasTraceAltitudes: points => points.every(point => Number.isFinite(point.altitude))});
  vm.runInContext(source.slice(start, end), context);
  for (const mode of ['terrain', 'gpx', 'flight']) {
    context.project = JSON.parse(JSON.stringify({...p, route: {...p.route, altitudeMode: mode}}));
    context.renderTraceAltitudeControls();
    assert.equal($('trace-altitude-mode').value, mode);
    assert.doesNotMatch($('trace-altitude-hint').textContent, /incomplètes/);
  }
  delete context.project.route.coordinates[1].altitude;
  context.renderTraceAltitudeControls();
  assert.match($('trace-altitude-hint').textContent, /incomplètes/);
  assert.match($('trace-altitude-hint').textContent, /mode Terrain/);
});
