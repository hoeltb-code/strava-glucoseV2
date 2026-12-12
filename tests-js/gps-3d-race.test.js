import test from 'node:test';
import assert from 'node:assert/strict';
import {referenceRunner, raceStatesAtTime, sampleAtElapsed, raceVideoTimeAtDistance, parseRacePaceBound, formatRacePaceBound, normalizeRacePaceScale, runnerPaceGaugeLevel} from '../static/js/gps-3d-race-core.js';
import {createRaceMode} from '../static/js/gps-3d-race.js';

const sample = (elapsedSec, routeDistanceM, paceSecPerKm = 300) => ({elapsedSec, routeDistanceM, sourceDistanceM: routeDistanceM, cumulativeGainM: routeDistanceM / 10, paceSecPerKm});
const fast = {id: 'fast', samples: [sample(0, 0), sample(50, 600), sample(100, 1000)]};
const slow = {id: 'slow', samples: [sample(0, 0), sample(50, 300), sample(100, 700), sample(150, 1000)]};

test('race timing defaults to fastest finisher and accepts a selected reference', () => {
  assert.equal(referenceRunner([slow, fast], '').id, 'fast');
  assert.equal(referenceRunner([slow, fast], 'slow').id, 'slow');
  assert.equal(referenceRunner([slow, fast], 'deleted').id, 'fast');
  assert.equal(referenceRunner([], ''), null);
});

test('runners share elapsed race time instead of distance or finish percentage', () => {
  const middle = raceStatesAtTime([fast, slow], '', 65, 10, 120);
  assert.equal(middle.elapsedSec, 50);
  assert.equal(middle.runners[0].sample.routeDistanceM, 600);
  assert.equal(middle.runners[1].sample.routeDistanceM, 300);
  const end = raceStatesAtTime([fast, slow], '', 120, 10, 120);
  assert.equal(end.runners[0].sample.routeDistanceM, 1000);
  assert.equal(end.runners[1].sample.routeDistanceM, 700);
  assert.equal(end.runners[1].finished, false);
});

test('changing reference remaps video time and freezes runners who have finished', () => {
  const end = raceStatesAtTime([fast, slow], 'slow', 120, 0, 120);
  assert.equal(end.elapsedSec, 150);
  assert.equal(end.runners[0].sample.elapsedSec, 100);
  assert.equal(end.runners[0].sample.routeDistanceM, 1000);
  assert.ok(end.runners.every(runner => runner.finished));
  const before = raceStatesAtTime([fast, slow], '', 5, 10, 120);
  assert.equal(before.started, false);
  assert.equal(before.elapsedSec, 0);
});

test('camera keeps the fastest finisher while the selected slower runner sets video timing', () => {
  const middle = raceStatesAtTime([slow, fast], 'slow', 70, 10, 130);
  assert.equal(middle.reference.id, 'slow');
  assert.equal(middle.cameraRunner.id, 'fast');
  assert.equal(middle.elapsedSec, 75);
  assert.equal(middle.runners.find(entry => entry.runner.id === 'fast').sample.routeDistanceM, 800);
  const afterWinnerFinish = raceStatesAtTime([slow, fast], 'slow', 110, 10, 130);
  assert.equal(afterWinnerFinish.cameraRunner.id, 'fast');
  assert.equal(afterWinnerFinish.runners.find(entry => entry.runner.id === 'fast').sample.routeDistanceM, 1000);
  assert.equal(afterWinnerFinish.runners.find(entry => entry.runner.id === 'slow').finished, false);
  // A kilometer on the followed route occurs at its actual race time,
  // compressed using the selected runner's duration.
  assert.equal(raceVideoTimeAtDistance(fast, 1000, 10, 130, slow), 90);
  const project = {durationSec: 130, route: {mode: 'runners', traceStartAtSec: 10, traceFinishAtSec: 130, style: {}}, race: {runners: [{...slow, coordinates: ['slow-route']}, {...fast, coordinates: ['fast-route']}], referenceId: 'slow'}};
  const mode = createRaceMode({getProject: () => project});
  mode.syncReference();
  assert.deepEqual(project.route.coordinates, ['fast-route']);
  assert.equal(mode.timeAtDistance(1000), 90);
});

test('camera selection and trace timing stay independent from the full video duration and survive save/load', () => {
  const project = JSON.parse(JSON.stringify({durationSec: 200, route: {mode: 'runners', traceStartAtSec: 20, traceFinishAtSec: 120, style: {}}, race: {runners: [{...fast, coordinates: ['fast-route']}, {...slow, coordinates: ['slow-route']}], referenceId: 'fast', cameraId: 'slow'}}));
  const mode = createRaceMode({getProject: () => project});
  mode.syncReference();
  assert.deepEqual(project.route.coordinates, ['slow-route']);
  assert.equal(project.route.traceFinishAtSec, 120);
  const start = mode.stateAt(20), middle = mode.stateAt(70), finish = mode.stateAt(120), after = mode.stateAt(190);
  assert.equal(start.elapsedSec, 0);
  assert.equal(middle.reference.id, 'fast');
  assert.equal(middle.cameraRunner.id, 'slow');
  assert.equal(middle.elapsedSec, 50);
  assert.equal(middle.runners.find(entry => entry.runner.id === 'slow').sample.routeDistanceM, 300);
  assert.equal(finish.elapsedSec, 100);
  assert.equal(finish.runners.find(entry => entry.runner.id === 'fast').finished, true);
  assert.equal(finish.runners.find(entry => entry.runner.id === 'slow').finished, false);
  assert.deepEqual(after.runners, finish.runners);
  assert.equal(mode.stateAt(10).elapsedSec, 0);
  assert.equal(mode.timeAtDistance(300), 70);
  // A missing or removed camera choice falls back to the fastest runner.
  project.race.cameraId = 'deleted';
  mode.syncReference();
  assert.equal(mode.stateAt(70).cameraRunner.id, 'fast');
  assert.deepEqual(project.route.coordinates, ['fast-route']);
});

test('elapsed-time interpolation preserves stops and missing pace values', () => {
  const samples = [sample(0, 0), sample(20, 200), sample(40, 200, null), sample(60, 400)];
  const stopped = sampleAtElapsed(samples, 35);
  assert.equal(stopped.routeDistanceM, 200);
  assert.equal(stopped.elapsedSec, 35);
  assert.equal(stopped.paceSecPerKm, null);
  const moving = sampleAtElapsed(samples, 50);
  assert.equal(moving.routeDistanceM, 300);
  assert.equal(moving.cumulativeGainM, 30);
  assert.equal(sampleAtElapsed([], 5), null);
});

test('kilometer events use reference timestamps, including time lost at stops', () => {
  const runner = {samples: [sample(0, 0), sample(20, 200), sample(40, 200), sample(100, 1000)]};
  assert.equal(raceVideoTimeAtDistance(runner, 200, 10, 110), 30);
  assert.equal(raceVideoTimeAtDistance(runner, 600, 10, 110), 80);
  assert.equal(raceVideoTimeAtDistance(runner, 1000, 10, 110), 110);
});

test('map overlays draw each runner at their own elapsed-time distance and clean up on mode exit', () => {
  class Overlay {
    constructor(options = {}) { Object.assign(this, options); this.children = []; this.classList = {add() {}}; this.style = {setProperty() {}}; }
    set path(value) { this._path = value; this.pathWrites = (this.pathWrites || 0) + 1; }
    get path() { return this._path; }
    append(...nodes) { this.children.push(...nodes); }
    get firstElementChild() { return this.children[0]; }
    remove() { this.isConnected = false; }
  }
  const previousDocument = globalThis.document;
  globalThis.document = {createElement: () => new Overlay()};
  try {
    const coordinates = [{lat: 45, lng: 6, distanceM: 0}, {lat: 45.01, lng: 6, distanceM: 1000}];
    const runners = [fast, slow].map((runner, i) => ({...runner, name: `Coureur ${i}`, color: ['#28D7FF', '#FF4D8D'][i], coordinates, showLabel: true}));
    const project = {durationSec: 120, route: {mode: 'runners', traceStartAtSec: 10, traceFinishAtSec: 120, style: {strokeWidth: 7}}, race: {runners, referenceId: ''}};
    const mode = createRaceMode({getProject: () => project, isPlaying: () => false, headCircle: position => [position]});
    const adapter = {lib: {Polyline3DElement: Overlay, MarkerElement: Overlay}, setOverlayAttached(node, attached) { const changed = !!node.isConnected !== !!attached; node.isConnected = !!attached; return changed; }};
    mode.renderMap(adapter, mode.stateAt(65), 1800, 65);
    const fastNodes = adapter.raceNodes.get('fast'), slowNodes = adapter.raceNodes.get('slow');
    assert.equal(fastNodes.line.strokeColor, '#28D7FF');
    assert.ok(Math.abs(fastNodes.line.path.at(-1).lat - 45.006) < 1e-8);
    assert.ok(Math.abs(slowNodes.line.path.at(-1).lat - 45.003) < 1e-8);
    assert.equal(fastNodes.label.firstElementChild.textContent, 'Coureur 0');
    assert.equal(fastNodes.marker.isConnected, true);
    const partialWrites = fastNodes.line.pathWrites;
    mode.renderMap(adapter, mode.stateAt(65), 1800, 65);
    assert.equal(fastNodes.line.pathWrites, partialWrites);
    project.route.fullTraceVisible = true;
    mode.renderMap(adapter, mode.stateAt(65), 1800, 65);
    const fullWrites = fastNodes.line.pathWrites;
    mode.renderMap(adapter, mode.stateAt(90), 1800, 90);
    assert.equal(fastNodes.line.pathWrites, fullWrites);
    project.route.fullTraceVisible = false;
    project.race.referenceId = 'slow';
    mode.renderMap(adapter, mode.stateAt(100), 1800, 100);
    const finishedWrites = fastNodes.line.pathWrites;
    mode.renderMap(adapter, mode.stateAt(110), 1800, 110);
    assert.equal(fastNodes.line.pathWrites, finishedWrites);
    assert.ok(slowNodes.line.path.at(-1).lat > 45.007);
    mode.renderMap(adapter, mode.stateAt(5), 1800, 5);
    assert.equal(fastNodes.line.isConnected, false);
    assert.equal(fastNodes.marker.isConnected, false);
    mode.renderMap(adapter, null, 1800, 0);
    assert.equal(adapter.raceNodes.size, 0);
  } finally {
    if (previousDocument === undefined) delete globalThis.document;
    else globalThis.document = previousDocument;
  }
});


test('shared pace bounds accept min/km, validate ordering and survive save/load', () => {
  assert.equal(parseRacePaceBound('5:30'), 330);
  assert.equal(parseRacePaceBound(' 5,5 '), 330);
  assert.equal(formatRacePaceBound(330), '5:30');
  for (const value of ['', '5:75', '-2:00', '0:00', '121:00', 'abc']) assert.equal(parseRacePaceBound(value), null);
  const config = {enabled: true, minSecPerKm: 240, maxSecPerKm: 600};
  assert.deepEqual(normalizeRacePaceScale(JSON.parse(JSON.stringify(config))), config);
  assert.equal(normalizeRacePaceScale({enabled: true, minSecPerKm: 600, maxSecPerKm: 240}).enabled, false);
  assert.equal(normalizeRacePaceScale().enabled, false);
});

test('shared pace gauges give all runners identical levels and clamp outside bounds', () => {
  const scale = {enabled: true, minSecPerKm: 240, maxSecPerKm: 600};
  const fastRange = {min: 180, max: 420}, slowRange = {min: 300, max: 900};
  assert.equal(runnerPaceGaugeLevel(420, fastRange, scale), .5);
  assert.equal(runnerPaceGaugeLevel(420, slowRange, scale), .5);
  assert.equal(runnerPaceGaugeLevel(200, slowRange, scale), 1);
  assert.equal(runnerPaceGaugeLevel(1000, fastRange, scale), 0);
  for (const value of [null, NaN, Infinity, 0]) assert.equal(runnerPaceGaugeLevel(value, fastRange, scale), 0);
  assert.equal(runnerPaceGaugeLevel(420, fastRange, {...scale, enabled: false}), 0);
  assert.equal(runnerPaceGaugeLevel(420, slowRange, {...scale, enabled: false}), .8);
});
