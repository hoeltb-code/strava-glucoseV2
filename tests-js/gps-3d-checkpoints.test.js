import test from 'node:test';
import assert from 'node:assert/strict';
import {normalizeRoute} from '../static/js/gps-3d-core.js';
import {raceStatesAtTime} from '../static/js/gps-3d-race-core.js';
import {createRaceCheckpoints} from '../static/js/gps-3d-checkpoints.js';
import {CHECKPOINT_DEFAULTS, normalizeCheckpointSettings, checkpointElapsedAtDistance, checkpointPassages, compileCheckpoints, checkpointPopupAt, checkpointMarkerVisibleAt, checkpointLiveGapsAt} from '../static/js/gps-3d-checkpoints-core.js';

const metersPerDegree = Math.PI / 180 * 6371008.8;
function runner(id, xs = [0, 1000, 2000, 3000], times = [0, 100, 200, 300], offset = 0) {
  const route = normalizeRoute(xs.map(x => ({lat: offset / metersPerDegree, lng: x / metersPerDegree})));
  return {id, coordinates: route.points, totalDistanceM: route.totalDistanceM,
    samples: route.points.map((point, index) => ({routeDistanceM: point.distanceM, elapsedSec: times[index]}))};
}
function point(source, index, id = `cp-${index}`) {
  const coordinate = source.coordinates[index];
  return {id, name: id, runnerId: source.id, routeDistanceM: coordinate.distanceM,
    sourceDistanceM: coordinate.distanceM, position: {lat: coordinate.lat, lng: coordinate.lng}, passages: {}};
}
const close = (actual, expected) => assert.ok(Math.abs(actual - expected) < .0001, `${actual} != ${expected}`);

test('points and settings survive project JSON and preserve zero-valued coordinates', () => {
  const config = {...CHECKPOINT_DEFAULTS, points: [point(runner('ref'), 0)], toleranceM: 30, enabled: false, showMarkers: false, durationSec: 4, xPercent: 10, yPercent: 2, scalePercent: 80, backgroundTransparencyPercent: 65};
  assert.deepEqual(normalizeCheckpointSettings(JSON.parse(JSON.stringify(config))), config);
  const invalid = normalizeCheckpointSettings({toleranceM: -1, durationSec: Infinity, points: [null, {id: 'bad', position: {lat: NaN, lng: 0}}]});
  assert.equal(invalid.toleranceM, 5); assert.equal(invalid.durationSec, 8); assert.deepEqual(invalid.points, []);
  assert.deepEqual(normalizeCheckpointSettings().points, []);
  assert.equal(normalizeCheckpointSettings().backgroundTransparencyPercent, 5);
  for (const [input, expected] of [[0, 0], [100, 100], [-10, 0], [150, 100], [NaN, 5]]) assert.equal(normalizeCheckpointSettings({backgroundTransparencyPercent: input}).backgroundTransparencyPercent, expected);
});

test('timestamps use first arrival and retain stops in the following section', () => {
  const samples = [{routeDistanceM: 0, elapsedSec: 0}, {routeDistanceM: 1000, elapsedSec: 100}, {routeDistanceM: 1000, elapsedSec: 160}, {routeDistanceM: 2000, elapsedSec: 260}];
  assert.equal(checkpointElapsedAtDistance(samples, 1000), 100);
  assert.equal(checkpointElapsedAtDistance(samples, 1500), 210);
  assert.equal(checkpointElapsedAtDistance(samples, 2100), null);
  assert.equal(checkpointElapsedAtDistance([], 0), null);
});

test('spatial projection detects passage between sparse GPX vertices', () => {
  const source = runner('sparse', [-1000, 1000], [0, 120]);
  const visits = checkpointPassages(source, {lat: 0, lng: 0}, 5);
  assert.equal(visits.length, 1); close(visits[0].elapsedSec, 60); close(visits[0].errorM, 0);
});

test('nearby tracks match within tolerance and use actual timestamps, not equal distance progress', () => {
  const ref = runner('ref'), other = runner('other', undefined, [0, 120, 230, 350], 20);
  const entries = compileCheckpoints([ref, other], [point(ref, 2), point(ref, 1)], ref.id, 30);
  assert.equal(entries[0].point.id, 'cp-1');
  close(entries[0].rows[1].gapSec, 20); close(entries[0].rows[1].sectionGapSec, 20);
  close(entries[1].rows[1].gapSec, 30); close(entries[1].rows[1].sectionGapSec, 10);
  close(entries[0].rows[1].errorM, 20);
  assert.equal(compileCheckpoints([ref, other], [point(ref, 1)], ref.id, 10)[0].rows[1].status, 'missing');
});

test('several runners can gain or lose time independently on a section', () => {
  const ref = runner('ref'), slow = runner('slow', undefined, [0, 140, 220, 350]), fast = runner('fast', undefined, [0, 90, 170, 260]);
  const entries = compileCheckpoints([ref, slow, fast], [point(ref, 1), point(ref, 2)], 'ref');
  close(entries[1].rows[1].gapSec, 20); close(entries[1].rows[1].sectionGapSec, -20);
  close(entries[1].rows[2].gapSec, -30); close(entries[1].rows[2].sectionGapSec, -20);
});

test('the camera reference can differ from the runner controlling video duration', () => {
  const ref = runner('ref'), other = runner('other', undefined, [0, 120, 230, 350]);
  const entries = compileCheckpoints([ref, other], [point(ref, 1)], 'other');
  close(entries[0].rows[0].gapSec, -20);
  const popup = checkpointPopupAt(entries, 50, 10, 110, 300, 8);
  assert.equal(popup.runnerId, 'ref'); close(popup.atSec, 10 + 100 / 300 * 100);
});

test('loops remain ambiguous until a visit is selected, while a creation anchor retains its exact lap', () => {
  const ref = runner('ref'), loop = runner('loop', [0, 1000, 0, 1000, 2000], [0, 100, 200, 300, 400]);
  const cp = point(ref, 1);
  let entry = compileCheckpoints([ref, loop], [cp], 'ref')[0];
  assert.equal(entry.rows[1].status, 'ambiguous'); assert.equal(entry.rows[1].candidates.length, 2); assert.equal(entry.rows[1].gapSec, null);
  cp.passages.loop = 1;
  entry = compileCheckpoints([ref, loop], [cp], 'ref')[0]; close(entry.rows[1].elapsedSec, 300);
  const anchored = point(loop, 3);
  entry = compileCheckpoints([loop], [anchored], 'loop')[0]; close(entry.rows[0].elapsedSec, 300);
});

test('incorrect lap selections cannot create negative segment durations', () => {
  const ref = runner('ref', [0, 500, 1000, 2000]), loop = runner('loop', [0, 1000, 0, 1000, 2000], [0, 100, 200, 300, 400]);
  const first = point(ref, 1), second = point(ref, 2); first.passages.loop = 2; second.passages.loop = 0;
  const result = compileCheckpoints([ref, loop], [first, second], 'ref');
  assert.equal(result[1].rows[1].status, 'out-of-order'); assert.equal(result[1].rows[1].gapSec, null);
});

test('a missed point does not invent a segment gap at the following point', () => {
  const ref = runner('ref');
  const route = normalizeRoute([{lat: 100 / metersPerDegree, lng: 0}, {lat: 100 / metersPerDegree, lng: 1000 / metersPerDegree}, {lat: 0, lng: 2000 / metersPerDegree}]);
  const other = {id: 'other', coordinates: route.points, samples: route.points.map((p, i) => ({routeDistanceM: p.distanceM, elapsedSec: [0, 120, 220][i]}))};
  const result = compileCheckpoints([ref, other], [point(ref, 1), point(ref, 2)], 'ref', 10);
  assert.equal(result[0].rows[1].elapsedSec, null); close(result[1].rows[1].gapSec, 20); assert.equal(result[1].rows[1].sectionGapSec, null);
});

test('unmatched reference and distant runners never get manufactured gaps', () => {
  const ref = runner('ref'), other = runner('other', undefined, undefined, 200);
  const result = compileCheckpoints([ref, other], [point(ref, 1)], 'other', 20);
  assert.equal(result[0].rows[0].gapSec, null); assert.equal(result[0].rows[1].gapSec, null);
});

test('the first arrival selects a point, persists and never returns to an older point', () => {
  const ref = runner('ref'), other = runner('other', undefined, [0, 250, 280, 350]);
  const entries = compileCheckpoints([ref, other], [point(ref, 1), point(ref, 2)], 'ref');
  const popup = time => checkpointPopupAt(entries, time, 10, 110, 350);
  assert.equal(popup(0), null); assert.equal(popup(38), null);
  assert.equal(popup(40).entry.point.id, 'cp-1');
  assert.equal(popup(40).runnerId, 'ref');
  close(popup(40).atSec, 10 + 100 / 350 * 100);
  assert.equal(popup(70).entry.point.id, 'cp-2');
  // The slower runner passes cp-1 after the leader has already reached cp-2.
  assert.equal(popup(82).entry.point.id, 'cp-2');
  assert.deepEqual(popup(40), popup(40));
  assert.equal(popup(200).entry.point.id, 'cp-2');
  assert.equal(checkpointPopupAt(entries, 120, 10, 110, 50), null);
  assert.equal(checkpointPopupAt(entries, NaN, 10, 110, 350), null);
});

test('live gaps start empty, count in race seconds, then freeze after both passages', () => {
  const ref = runner('ref'), other = runner('other', undefined, [0, 120, 230, 350]);
  const entries = compileCheckpoints([ref, other], [point(ref, 1), point(ref, 2)], 'ref');
  const gaps = (index, time) => checkpointLiveGapsAt(entries[index], time).find(row => row.runnerId === 'other');
  for (const time of [99, 100]) {assert.equal(gaps(0, time).gapSec, null); assert.equal(gaps(0, time).sectionGapSec, null);}
  close(gaps(0, 105).gapSec, 5); assert.equal(gaps(0, 105).sectionGapSec, null);
  assert.equal(gaps(0, 105).live, true);
  for (const time of [120, 150, 200]) {close(gaps(0, time).gapSec, 20); close(gaps(0, time).sectionGapSec, 20); assert.equal(gaps(0, time).live, false);}
  assert.equal(gaps(1, 200).gapSec, null); assert.equal(gaps(1, 200).sectionGapSec, null);
  close(gaps(1, 210).gapSec, 10); assert.equal(gaps(1, 210).sectionGapSec, null);
  close(gaps(1, 230).gapSec, 30); close(gaps(1, 230).sectionGapSec, 10);
  // A backward seek restarts from the correct elapsed gap, without memory.
  close(gaps(0, 105).gapSec, 5);
});

test('a camera reference behind the leader starts negative live gaps on the first arrival', () => {
  const fast = runner('fast'), camera = runner('camera', undefined, [0, 120, 230, 350]);
  const entries = compileCheckpoints([fast, camera], [point(fast, 1), point(fast, 2)], 'camera');
  assert.equal(checkpointPopupAt(entries, 100, 0, 350, 350).runnerId, 'fast');
  const gaps = time => checkpointLiveGapsAt(entries[0], time)[0];
  assert.equal(gaps(100).gapSec, null);
  close(gaps(105).gapSec, -5); assert.equal(gaps(105).sectionGapSec, null);
  assert.equal(gaps(105).live, true);
  for (const time of [120, 130, 300]) {close(gaps(time).gapSec, -20); close(gaps(time).sectionGapSec, -20); assert.equal(gaps(time).live, false);}
  const liveSection = checkpointLiveGapsAt(entries[1], 210)[0], finalSection = checkpointLiveGapsAt(entries[1], 230)[0];
  close(liveSection.gapSec, -10); assert.equal(liveSection.sectionGapSec, null);
  close(finalSection.gapSec, -30); close(finalSection.sectionGapSec, -10);
});

test('several runners count and freeze independently without future section data', () => {
  const ref = runner('ref'), slow = runner('slow', undefined, [0, 140, 220, 350]), fast = runner('fast', undefined, [0, 90, 170, 260]);
  const [entry] = compileCheckpoints([ref, slow, fast], [point(ref, 1)], 'ref');
  const at = time => Object.fromEntries(checkpointLiveGapsAt(entry, time).map(row => [row.runnerId, row]));
  assert.equal(at(95).slow.gapSec, null); close(at(95).fast.gapSec, -5);
  close(at(105).slow.gapSec, 5); assert.equal(at(105).slow.live, true);
  close(at(105).fast.gapSec, -10); assert.equal(at(105).fast.live, false);
  close(at(140).slow.gapSec, 40); assert.equal(at(140).slow.live, false);
  const late = runner('late', undefined, [0, 250, 280, 350]);
  const entries = compileCheckpoints([ref, late], [point(ref, 1), point(ref, 2)], 'ref');
  const row = checkpointLiveGapsAt(entries[1], 210)[1];
  close(row.gapSec, 10); assert.equal(row.sectionGapSec, null, 'Previous point still waiting for the other runner');
});

test('unmatched passages remain unavailable and simultaneous arrivals freeze at zero', () => {
  const ref = runner('ref'), missing = runner('missing', undefined, undefined, 200), equal = runner('equal');
  const [entry] = compileCheckpoints([ref, missing, equal], [point(ref, 1)], 'ref', 20);
  const rows = checkpointLiveGapsAt(entry, 100);
  assert.equal(rows[1].gapSec, null); assert.equal(rows[1].sectionGapSec, null);
  assert.equal(rows[2].gapSec, 0); assert.equal(rows[2].sectionGapSec, 0); assert.equal(rows[2].live, false);
});

class Element {
  constructor() {this.children = []; this.dataset = {}; this.selected = new Map(); this.style = {values: new Map(), setProperty(name, value) {this.values.set(name, value);}}; this.classList = {toggle: (name, active) => this.selected.set(name, active)}; this.queries = new Map();}
  setAttribute(name, value) {this[name] = value;}
  addEventListener(name, handler) {(this.listeners ||= {})[name] = handler;}
  append(...children) {this.children.push(...children); children.forEach(child => {child.isConnected = true;});}
  replaceChildren(...children) {this.children = []; this.append(...children);}
  querySelector(selector) {if (!this.queries.has(selector)) this.queries.set(selector, new Element()); return this.queries.get(selector);}
  remove() {this.isConnected = false; this.removed = true;}
}

test('the real HUD renders passed gaps, seeks deterministically, updates camera reference and caches geometry', () => {
  const oldDocument = globalThis.document, nodes = new Map();
  const get = id => {if (!nodes.has(id)) nodes.set(id, new Element()); return nodes.get(id);};
  globalThis.document = {getElementById: get, createElement: () => new Element()};
  try {
    const ref = {...runner('ref'), name: 'Alex'}, other = {...runner('other', undefined, [0, 120, 230, 350]), name: 'Camille'};
    let reads = 0, time = 100;
    ref.coordinates = new Proxy(ref.coordinates, {get(target, key) {if (/^\d+$/.test(String(key))) reads++; return target[key];}});
    const project = {route: {mode: 'runners', traceStartAtSec: 0, traceFinishAtSec: 300}, race: {runners: [ref, other], cameraId: 'ref', checkpoints: {points: [point(ref, 1)]}}};
    const state = t => raceStatesAtTime(project.race.runners, 'ref', t, 0, 300, project.race.cameraId);
    const feature = createRaceCheckpoints({getProject: () => project, getState: state, getTime: () => time});
    feature.normalize(); feature.renderHud(state(time), time);
    const body = get('checkpoint-hud-rows'), firstRow = body.children[0];
    assert.equal(get('race-checkpoint-hud').hidden, false);
    assert.deepEqual(firstRow.children.map(cell => cell.textContent), ['Camille', '—', '—']);
    const projectionReads = reads;
    time = 105; feature.renderHud(state(time), time);
    assert.deepEqual(firstRow.children.map(cell => cell.textContent), ['Camille', '+0:05', '—']);
    assert.equal(body.children[0], firstRow, 'Live counters reuse the DOM');
    assert.equal(reads, projectionReads, 'Live counters do not rescan routes');
    time = 121; feature.renderHud(state(time), time);
    assert.deepEqual(firstRow.children.map(cell => cell.textContent), ['Camille', '+0:20', '+0:20']);
    assert.equal(firstRow.selected.get('is-passage'), false);
    const previousReads = reads; time = 122; feature.renderHud(state(time), time);
    assert.equal(reads, previousReads, 'No repeated GPS projection during playback');
    assert.equal(body.children[0], firstRow, 'No repeated DOM allocation between passage events');
    time = 150; feature.renderHud(state(time), time);
    assert.equal(get('race-checkpoint-hud').hidden, false, 'The point stays visible while waiting for the next one');
    time = 99; feature.renderHud(state(time), time);
    assert.equal(get('race-checkpoint-hud').hidden, false);
    assert.equal(get('checkpoint-hud-name').textContent, 'Départ');
    assert.deepEqual(body.children[0].children.map(cell => cell.textContent), ['Camille', '—', '—']);
    time = 121; feature.renderHud(state(time), time); assert.equal(get('race-checkpoint-hud').hidden, false);
    project.race.cameraId = 'other'; feature.renderHud(state(time), time);
    assert.match(get('checkpoint-hud-reference').textContent, /Camille/);
    assert.equal(body.children[0].children[1].textContent, '−0:20');
    time = 105; feature.renderHud(state(time), time);
    assert.deepEqual(body.children[0].children.map(cell => cell.textContent), ['Alex', '−0:05', '—']);
    project.race.checkpoints.enabled = false; feature.renderHud(state(time), time); assert.equal(get('race-checkpoint-hud').hidden, true);
  } finally {globalThis.document = oldDocument;}
});

test('the real map timing flags retain geographic positions and are removed on mode exit', () => {
  const oldDocument = globalThis.document;
  globalThis.document = {getElementById: () => new Element(), createElement: () => new Element()};
  try {
    const ref = {...runner('ref'), name: 'Alex', color: '#123456'}, cp = point(ref, 1);
    const project = {route: {mode: 'runners', traceStartAtSec: 0, traceFinishAtSec: 300}, race: {runners: [ref], checkpoints: {points: [cp]}}};
    let time = 97;
    const state = () => raceStatesAtTime([ref], 'ref', time, 0, 300, 'ref');
    const feature = createRaceCheckpoints({getProject: () => project, getState: state, getTime: () => time}); feature.normalize();
    const adapter = {map: new Element(), lib: {MarkerElement: class extends Element {constructor(options) {super(); Object.assign(this, options);}}}};
    feature.renderMap(adapter, state());
    const entry = adapter.checkpointNodes.get(cp.id);
    assert.deepEqual(entry.marker.position, {...cp.position, altitude: 12});
    assert.equal(entry.label.querySelector('strong').textContent, cp.name);
    assert.ok(!entry.marker.isConnected);
    assert.equal(entry.visible, false);
    assert.equal(entry.label.innerHTML, '<small>CHRONO</small><strong></strong><i></i>');
    time = 98; feature.renderMap(adapter, state()); assert.equal(entry.marker.isConnected, true);
    time = 102.99; feature.renderMap(adapter, state()); assert.equal(entry.marker.isConnected, true);
    time = 103; feature.renderMap(adapter, state()); assert.equal(entry.marker.isConnected, false);
    assert.equal(entry.visible, false);
    time = 100; feature.renderMap(adapter, state()); assert.equal(entry.marker.isConnected, true);
    assert.equal(adapter.checkpointNodes.get(cp.id), entry, 'Seeking reuses the marker');
    feature.renderMap(adapter, null);
    assert.equal(adapter.checkpointNodes.size, 0); assert.equal(entry.marker.removed, true);
  } finally {globalThis.document = oldDocument;}
});


test('live layout settings preserve projection cache and preview never leaks into capture', () => {
  const oldDocument = globalThis.document, nodes = new Map();
  const get = id => {
    if (!nodes.has(id)) {const element = new Element(); element.nextElementSibling = new Element(); nodes.set(id, element);}
    return nodes.get(id);
  };
  globalThis.document = {getElementById: get, createElement: () => new Element()};
  try {
    const ref = {...runner('ref'), name: 'Alex'}, other = {...runner('other', undefined, [0, 120, 230, 350]), name: 'Camille'};
    let reads = 0, capturing = false, playing = false;
    ref.coordinates = new Proxy(ref.coordinates, {get(target, key) {if (/^\d+$/.test(String(key))) reads++; return target[key];}});
    const project = {route: {mode: 'runners', traceStartAtSec: 0, traceFinishAtSec: 300}, race: {runners: [ref, other], checkpoints: {points: [point(ref, 1)]}}};
    const state = () => raceStatesAtTime(project.race.runners, 'ref', 50, 0, 300, 'ref');
    let changes = 0;
    const feature = createRaceCheckpoints({getProject: () => project, getState: state, getTime: () => 50, pause() {}, changed() {changes++;}, renderAt() {feature.renderHud(state(), 50);}, isCapturing: () => capturing, isPlaying: () => playing});
    feature.normalize(); feature.bind(); feature.renderHud(state(), 50);
    assert.equal(get('race-checkpoint-hud').hidden, false);
    assert.equal(get('checkpoint-hud-name').textContent, 'Départ');
    get('race-checkpoints-preview').onclick();
    assert.equal(get('race-checkpoint-hud').hidden, false);
    assert.deepEqual(get('checkpoint-hud-rows').children[0].children.map(cell => cell.textContent), ['Camille', '+0:20', '+0:20']);
    const previousReads = reads, previousPoint = project.race.checkpoints.points[0];
    for (const [suffix, field, value] of [['x', 'xPercent', 90], ['scale', 'scalePercent', 130], ['value-font', 'valueFontPercent', 150], ['transparency', 'backgroundTransparencyPercent', 100]]) {
      const input = get(`race-checkpoints-${suffix}`); input.value = String(value);
      input.listeners.input({target: input});
      assert.equal(project.race.checkpoints[field], value);
    }
    assert.equal(changes, 4);
    assert.equal(reads, previousReads);
    assert.equal(project.race.checkpoints.points[0], previousPoint);
    const saved = normalizeCheckpointSettings(JSON.parse(JSON.stringify(project.race.checkpoints)));
    assert.equal(saved.backgroundTransparencyPercent, 100);
    assert.equal(saved.valueFontPercent, 150); assert.equal(saved.scalePercent, 130);
    capturing = true; feature.renderHud(state(), 50);
    assert.equal(get('checkpoint-hud-name').textContent, 'Départ');
    assert.deepEqual(get('checkpoint-hud-rows').children[0].children.map(cell => cell.textContent), ['Camille', '—', '—']);
    capturing = false; feature.renderHud(state(), 50);
    assert.equal(get('race-checkpoint-hud').hidden, false);
    playing = true; feature.renderHud(state(), 50);
    assert.equal(get('checkpoint-hud-name').textContent, 'Départ', 'Playback always uses real live timing');
    assert.deepEqual(get('checkpoint-hud-rows').children[0].children.map(cell => cell.textContent), ['Camille', '—', '—']);
  } finally {globalThis.document = oldDocument;}
});


test('map flags follow every runner in video seconds, with overlap, seeks and missing passages', () => {
  const entry = {rows: [{elapsedSec: 100}, {elapsedSec: 200}, {elapsedSec: null}, {elapsedSec: 1200}]};
  // 1000 race seconds compressed into 100 video seconds, starting at 10.
  const visible = time => checkpointMarkerVisibleAt(entry, time, 10, 110, 1000);
  for (const time of [17.99, 23, 27.99, 33, 128]) assert.equal(visible(time), false, `${time}`);
  for (const time of [18, 20, 22.99, 28, 30, 32.99, 18]) assert.equal(visible(time), true, `${time}`);
  assert.equal(checkpointMarkerVisibleAt(entry, 20, 10, 10, 1000), false);
  assert.equal(checkpointMarkerVisibleAt(entry, 20, 10, 110, 0), false);
  assert.equal(checkpointMarkerVisibleAt(entry, NaN, 10, 110, 1000), false);
  const overlap = {rows: [{elapsedSec: 100}, {elapsedSec: 130}]};
  for (const time of [18, 22.99, 23, 25.99]) assert.equal(checkpointMarkerVisibleAt(overlap, time, 10, 110, 1000), true);
  assert.equal(checkpointMarkerVisibleAt(overlap, 26, 10, 110, 1000), false);
});


test('a runner beyond the simulated finish never reveals their future final gap', () => {
  const ref = runner('ref'), other = runner('other', undefined, [0, 120, 230, 350]);
  const [entry] = compileCheckpoints([ref, other], [point(ref, 3)], 'ref');
  assert.equal(checkpointPopupAt([entry], 301, 0, 300, 300).runnerId, 'ref');
  const state = raceStatesAtTime([ref, other], 'ref', 400, 0, 300, 'ref');
  assert.equal(state.elapsedSec, 300);
  const row = checkpointLiveGapsAt(entry, state.elapsedSec)[1];
  assert.equal(row.gapSec, null); assert.equal(row.sectionGapSec, null); assert.equal(row.live, true);
});


test('the start shows dashes for every runner until the first passage, even with the camera behind', () => {
  const oldDocument = globalThis.document, nodes = new Map();
  const get = id => {if (!nodes.has(id)) nodes.set(id, new Element()); return nodes.get(id);};
  globalThis.document = {getElementById: get, createElement: () => new Element()};
  try {
    const ref = {...runner('ref'), name: 'Alex'}, other = {...runner('other', undefined, [0, 120, 230, 350]), name: 'Camille'}, third = {...runner('third', undefined, [0, 130, 240, 360]), name: 'Lou'};
    const project = {route: {mode: 'runners', traceStartAtSec: 10, traceFinishAtSec: 310}, race: {runners: [ref, other, third], checkpoints: {points: [point(ref, 1)]}}};
    let time = 0;
    const state = () => raceStatesAtTime(project.race.runners, 'ref', time, 10, 310, 'other');
    const feature = createRaceCheckpoints({getProject: () => project, getState: state, getTime: () => time});
    feature.normalize();
    for (time of [0, 10, 60, 109]) {
      feature.renderHud(state(), time);
      assert.equal(get('race-checkpoint-hud').hidden, false);
      assert.equal(get('checkpoint-hud-name').textContent, 'Départ');
      assert.equal(get('checkpoint-hud-distance').textContent, '0 KM');
      assert.equal(get('checkpoint-hud-reference').textContent, 'Réf. Camille');
      assert.deepEqual(get('checkpoint-hud-rows').children.map(row => row.children.map(cell => cell.textContent)), [['Alex', '—', '—'], ['Lou', '—', '—']]);
    }
    time = 110; feature.renderHud(state(), time);
    assert.equal(get('checkpoint-hud-name').textContent, 'cp-1');
    time = 115; feature.renderHud(state(), time);
    assert.equal(get('checkpoint-hud-rows').children[0].children[1].textContent, '−0:05');
    project.race.checkpoints.enabled = false; feature.renderHud(state(), time);
    assert.equal(get('race-checkpoint-hud').hidden, true);
    project.race.checkpoints.enabled = true; project.race.checkpoints.points = []; time = 0;
    feature.renderHud(state(), time); assert.equal(get('race-checkpoint-hud').hidden, true);
  } finally {globalThis.document = oldDocument;}
});

test('instant mode groups every runner, displays live pace, preserves checkpoints and restores individual blocks', async () => {
  const {createRaceMode} = await import('../static/js/gps-3d-race.js');
  const oldDocument = globalThis.document, nodes = new Map();
  const get = id => {if (!nodes.has(id)) {const node = new Element(); node.nextElementSibling = new Element(); nodes.set(id, node);} return nodes.get(id);};
  globalThis.document = {getElementById: get, createElement: () => new Element()};
  try {
    const ref = {...runner('ref'), name: 'Alex', color: '#9EFF67', showHud: true};
    const other = {...runner('other', undefined, [0, 120, 240, 360], 20), name: 'Camille', color: '#28D7FF', showHud: true};
    ref.samples = ref.samples.map(s => ({...s, paceSecPerKm: 300, cumulativeGainM: s.routeDistanceM / 10})); other.samples = other.samples.map(s => ({...s, paceSecPerKm: 330, cumulativeGainM: s.routeDistanceM / 5}));
    ref.ranges = {min: 180, max: 420}; other.ranges = {min: 300, max: 900};
    const cp = point(ref, 1), project = {route: {mode: 'runners', style: {}, traceStartAtSec: 0, traceFinishAtSec: 300}, race: {runners: [ref, other], cameraId: 'ref', checkpoints: {mode: 'instant', points: [cp]}}};
    const formatPace = seconds => Number.isFinite(seconds) ? `${Math.floor(seconds / 60)}:${String(Math.round(seconds % 60)).padStart(2, '0')}` : '—';
    let time = 150, changes = 0;
    const state = () => raceStatesAtTime(project.race.runners, 'ref', time, 0, 300, project.race.cameraId);
    const race = createRaceMode({getProject: () => project, formatPace});
    const feature = createRaceCheckpoints({getProject: () => project, getState: state, getTime: () => time, formatPace, changed() {changes++;}, renderAll() {race.renderHud(state()); feature.renderControls(); feature.renderHud(state(), time);}});
    feature.normalize(); feature.bind(); feature.renderControls(); race.renderHud(state()); feature.renderHud(state(), time);
    const rows = () => get('checkpoint-hud-rows').children.map(row => row.children.map(cell => cell.children.length ? cell.children[0].children.map(part => part.textContent).join(' ') : cell.textContent));
    assert.equal(get('race-checkpoint-hud').hidden, false);
    assert.equal(get('race-hud-layer').hidden, true);
    assert.equal(get('race-checkpoint-add').hidden, true);
    assert.equal(get('race-checkpoint-list').hidden, true);
    assert.equal(get('checkpoint-hud-last-label').textContent, 'Allure');
    assert.equal(get('checkpoint-hud-pace-unit').hidden, false);
    assert.equal(get('checkpoint-hud-reference').hidden, true);
    assert.equal(get('checkpoint-hud-reference').textContent, '');
    assert.equal(get('checkpoint-hud-distance').textContent, '1,5 KM · D+ 150 M');
    assert.equal(get('checkpoint-hud-distance').title, 'En tête : Alex');
    assert.deepEqual(rows(), [['Alex 1,5 KM', 'Réf.', '5:00'], ['Camille 1,3 KM', '+0:30', '5:30']]);
    const paceCell = index => get('checkpoint-hud-rows').children[index].children[2];
    const gauge = index => Number(paceCell(index).style.values.get('--checkpoint-pace-level'));
    assert.equal(paceCell(0).selected.get('checkpoint-pace-cell'), true);
    close(gauge(0), .5); close(gauge(1), .95);
    project.race.paceScale = {enabled: true, minSecPerKm: 240, maxSecPerKm: 600};
    feature.renderHud(state(), time);
    close(gauge(0), 5 / 6); close(gauge(1), .75);
    project.race.paceScale = {enabled: true, minSecPerKm: 300, maxSecPerKm: 600};
    feature.renderHud(state(), time);
    close(gauge(0), 1); close(gauge(1), .9);
    time = 300; feature.renderHud(state(), time);
    assert.equal(paceCell(0).textContent, '—'); assert.equal(gauge(0), 0);
    time = 150; feature.renderHud(state(), time);
    const firstRow = get('checkpoint-hud-rows').children[1];
    time = 160; feature.renderHud(state(), time);
    assert.equal(get('checkpoint-hud-rows').children[1], firstRow, 'Instant metrics reuse table rows');
    assert.equal(firstRow.children[1].textContent, '+0:32');
    project.race.checkpoints.toleranceM = 10; feature.renderHud(state(), time);
    assert.equal(firstRow.children[1].textContent, '—', 'A failed match clears the old gap');
    project.race.checkpoints.toleranceM = 50; project.race.cameraId = 'other'; time = 120;
    feature.renderHud(state(), time);
    assert.deepEqual(rows(), [['Alex 1,2 KM', '−0:20', '5:00'], ['Camille 1,0 KM', 'Réf.', '5:30']]);
    assert.equal(get('checkpoint-hud-distance').textContent, '1,2 KM · D+ 120 M', 'Header follows the leader even when the camera runner is behind');
    assert.equal(get('checkpoint-hud-distance').title, 'En tête : Alex');
    const points = project.race.checkpoints.points;
    get('race-timing-mode').onchange({target: {value: 'checkpoints'}});
    assert.equal(project.race.checkpoints.points, points);
    assert.equal(project.race.checkpoints.points[0].name, cp.name);
    assert.equal(get('race-hud-layer').hidden, false);
    assert.equal(get('race-checkpoint-add').hidden, false);
    assert.equal(get('checkpoint-hud-last-label').textContent, 'Section');
    assert.equal(get('checkpoint-hud-pace-unit').hidden, true);
    assert.equal(get('checkpoint-hud-reference').hidden, false);
    assert.match(get('checkpoint-hud-reference').textContent, /Réf. Camille/);
    assert.equal(rows().length, 1);
    get('race-timing-mode').onchange({target: {value: 'instant'}});
    assert.equal(get('race-hud-layer').hidden, true);
    project.race.checkpoints.enabled = false;
    race.renderHud(state()); feature.renderHud(state(), time);
    assert.equal(get('race-hud-layer').hidden, false);
    assert.equal(get('race-checkpoint-hud').hidden, true);
    assert.equal(ref.showHud, true); assert.equal(other.showHud, true);
    assert.equal(changes, 2);
    project.race.checkpoints.enabled = true; project.race.checkpoints.points = []; time = 0;
    feature.renderHud(state(), time);
    assert.equal(get('race-checkpoint-hud').hidden, false, 'Instant timing needs no checkpoints');
    assert.deepEqual(rows(), [['Alex 0,0 KM', '—', '5:00'], ['Camille 0,0 KM', 'Réf.', '5:30']]);
    const adapter = {map: new Element(), lib: {MarkerElement: class extends Element {}}};
    feature.renderMap(adapter, state(), time);
    assert.equal(adapter.checkpointNodes.size, 0);
  } finally {globalThis.document = oldDocument;}
});
