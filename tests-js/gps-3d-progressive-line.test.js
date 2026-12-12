import test from 'node:test';
import assert from 'node:assert/strict';
import {positionAtDistance} from '../static/js/gps-3d-core.js';
import {createProgressiveLine, beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame} from '../static/js/gps-3d-progressive-line.js';

const route = Array.from({length: 65642}, (_, i) => ({lat: 45 + i / 1e6, lng: 6 + Math.sin(i / 100) / 100, distanceM: Math.floor(i / 2) * 5}));
const point = (p, altitude = 2) => ({lat: p.lat, lng: p.lng, altitude});
function fixture() {
  const nodes = [];
  class Line {
    constructor(options = {}) {Object.assign(this, options); nodes.push(this); this.isConnected = false;}
    set path(value) {this._path = value; this.writes = (this.writes || 0) + 1;}
    get path() {return this._path;}
    remove() {this.isConnected = false;}
  }
  const adapter = {lib: {Polyline3DElement: Line}, setOverlayAttached(node, attached) {const changed = node.isConnected !== attached; node.isConnected = attached; return changed;}};
  const line = new Line(), renderer = createProgressiveLine(adapter, line);
  return {nodes, adapter, line, renderer};
}
function combined({nodes, line}) {
  const history = nodes.filter(node => node !== line && node.isConnected);
  return [...history.flatMap(node => node.path.slice(0, -1)), ...(line.isConnected ? line.path : [])];
}

test('long traces retain every vertex across chunk boundaries, backward seeks, finish and full visibility', () => {
  const f = fixture();
  const style = {strokeColor: '#ffcc00', strokeWidth: 7, outerWidth: 0, zIndex: 4};
  for (const distance of [0, 2559.8, 2560, 2560.1, 140000.25, 8000, route.at(-1).distanceM, 90]) {
    f.renderer.update(route, distance, {altitude: 2, style});
    const expected = [...route.filter(p => p.distanceM <= distance), positionAtDistance(route, distance)].map(p => point(p));
    assert.deepEqual(combined(f), expected);
    assert.ok(f.line.path.length <= 1027, `active part at ${distance} has ${f.line.path.length} vertices`);
    for (const node of f.nodes.filter(n => n.isConnected && n !== f.line)) {
      assert.equal(node.strokeColor, style.strokeColor);
      assert.equal(node.drawsOccludedSegments, false);
      assert.equal(node.altitudeMode, 'RELATIVE_TO_GROUND');
    }
  }
  f.renderer.update(route, 90, {full: true, altitude: 2, style});
  assert.deepEqual(combined(f), route.map(p => point(p)));
  f.renderer.update(route, 100000, {optimize: false, altitude: 2, style});
  assert.deepEqual(combined(f), [...route.filter(p => p.distanceM <= 100000), positionAtDistance(route, 100000)].map(p => point(p)));
  f.renderer.dispose();
  assert.ok(f.nodes.every(node => !node.isConnected));
});

test('after 1000 frames, only the active part and newly completed parts are uploaded', () => {
  const f = fixture();
  let uploaded = 0;
  for (let frame = 0; frame < 1800; frame++) {
    const stats = f.renderer.update(route, frame * 80, {altitude: 2});
    if (frame > 1000) {
      assert.ok(stats.activeVertices <= 1027);
      assert.ok(stats.verticesUploaded <= 2052);
      uploaded += stats.verticesUploaded;
    }
  }
  assert.ok(uploaded > 0);
  const writes = f.nodes.reduce((sum, node) => sum + (node.writes || 0), 0);
  assert.equal(f.renderer.update(route, 1799 * 80, {altitude: 2}).verticesUploaded, 0);
  assert.equal(f.nodes.reduce((sum, node) => sum + (node.writes || 0), 0), writes);
  assert.ok(f.nodes.length < 65, 'the number of overlays depends on route length, not frame count');
});

test('hiding, replacing the route and changing altitude or style clears or updates historical overlays', () => {
  const f = fixture();
  f.renderer.update(route, 90000, {altitude: 2});
  f.renderer.hide();
  assert.ok(f.nodes.every(node => !node.isConnected));
  f.renderer.update(route, 90000, {altitude: 2, style: {strokeColor: '#ff00aa', strokeWidth: 10}});
  assert.ok(f.nodes.filter(node => node.isConnected).every(node => node.strokeColor === '#ff00aa' && node.strokeWidth === 10));
  const old = f.nodes.filter(node => node !== f.line);
  f.renderer.update(route, 90000, {altitude: 7});
  assert.ok(old.every(node => !node.isConnected));
  assert.ok(combined(f).every(p => p.altitude === 7));
  const replaced = route.slice(0, 10).map(p => ({...p, lat: p.lat + 1}));
  f.renderer.update(replaced, 20, {altitude: 7});
  assert.equal(combined(f)[0].lat, replaced[0].lat);
  assert.ok(f.nodes.filter(node => node !== f.line).every(node => !node.isConnected));
});

test('mode switches hide inactive historical parts and restore them even on a throttled frame', () => {
  const f = fixture();
  beginProgressiveFrame(f.adapter);
  renderProgressiveLine(f.adapter, f.line, route, 90000, {altitude: 2});
  endProgressiveFrame(f.adapter);
  assert.ok(f.nodes.filter(node => node.isConnected).length > 1);
  beginProgressiveFrame(f.adapter); endProgressiveFrame(f.adapter);
  assert.ok(f.nodes.every(node => !node.isConnected));
  beginProgressiveFrame(f.adapter);
  renderProgressiveLine(f.adapter, f.line, route, 90000, {altitude: 2, refresh: false});
  endProgressiveFrame(f.adapter);
  assert.deepEqual(combined(f), [...route.filter(p => p.distanceM <= 90000), positionAtDistance(route, 90000)].map(p => point(p)));
});
