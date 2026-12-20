import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {clamp} from '../static/js/gps-3d-core.js';
import {normalizePoiServiceType, poiServiceLabel, poiServiceFontRatio} from '../static/js/gps-3d-poi.js';

const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');
const line = name => source.split('\n').find(value => value.startsWith(`function ${name}(`));

class Node {
  constructor(options = {}) {
    Object.assign(this, options); this.children = []; this.className = ''; this.attributes = {};
    this.style = {setProperty(name, value) {this[name] = value;}};
    this.offsetWidth = 160; this.offsetHeight = 42;
    this.classList = {contains: name => this.className.split(' ').includes(name), add: name => {this.className += ` ${name}`;}, toggle: (name, active) => {this.className = this.className.split(' ').filter(value => value !== name).concat(active ? [name] : []).join(' ');}};
  }
  append(...children) {this.children.push(...children);}
  replaceChildren(...children) {this.children = children;}
  setAttribute(name, value) {this.attributes[name] = value;}
  remove() {this.removed = true;}
}

function fixture() {
  const project = {durationSec: 120, route: {style: {strokeColor: '#f9d423'}}, pois: []}, controls = new Map();
  const $ = id => {if (!controls.has(id)) controls.set(id, {}); return controls.get(id);};
  let selected, changes = 0, renders = 0;
  const context = vm.createContext({
    project, $, clamp, normalizePoiServiceType, poiServiceLabel, crypto: {randomUUID: () => 'test'},
    nearestRouteAltitude: () => 100, cityTourSettings: () => ({defaultDwellSec: 5}),
    selectedPoi: () => selected, markDirty: () => changes++, renderAll: () => renders++,
    root: {}, POI_MARKER_BASE_ELEVATION_M: 65, getComputedStyle: () => ({getPropertyValue: () => '1'}),
    document: {createElement: () => new Node(), createElementNS: () => new Node()},
    Google3DAdapter: function () {},
  });
  const start = source.indexOf('Google3DAdapter.prototype.syncPois=function('), end = source.indexOf('\n};', start) + 3;
  vm.runInContext([
    ...['normalizePoi', 'labelPercent', 'poiBaseSize', 'poiFontSize', 'poiServiceScale', 'splitPoiLabel', 'fillPoiPanel', 'easedProgress', 'updateOutlineGeometry', 'updatePoiAnimation'].map(line),
    source.split('\n').find(value => value.startsWith('Google3DAdapter.prototype.removePoiPanel=')),
    source.slice(start, end), source.split('\n').find(value => value.startsWith("$('poi-service-type').onchange=")),
    'adapter=new Google3DAdapter();',
  ].join('\n'), context);
  context.adapter.lib = {MarkerElement: Node}; context.adapter.map = new Node(); context.adapter.poiNodes = new Map();
  return {context, project, $, select: poi => {selected = poi;}, changes: () => changes, renders: () => renders};
}

test('service types use safe defaults and do not interpret arbitrary captions as markup', () => {
  for (const value of [undefined, null, '', 'toString', '__proto__', {}, ['base-vie'], '<b>Base vie</b>']) assert.equal(normalizePoiServiceType(value), 'standard');
  assert.equal(poiServiceLabel({serviceType: 'base-vie'}), 'Base vie');
  assert.equal(poiServiceLabel({serviceType: 'ravitaillement'}), 'Ravitaillement');
  assert.equal(poiServiceLabel({}), '');
  assert.equal(poiServiceFontRatio(), .55);
  assert.equal(poiServiceFontRatio(2), 1.1);
  assert.equal(poiServiceFontRatio(0), .275);
  assert.equal(poiServiceFontRatio(10), 1.375);
  assert.equal(poiServiceFontRatio(NaN), .55);
});

test('the actual editor changes only the selected POI and preserves the type across JSON normalization', () => {
  const f = fixture(), a = f.context.normalizePoi({id: 'a', name: 'Lac', position: {lat: 45, lng: 6}}), b = f.context.normalizePoi({id: 'b', name: 'Col', position: {lat: 45.1, lng: 6.1}});
  assert.equal(a.serviceType, 'standard'); f.select(a);
  f.$('poi-service-type').onchange({target: {value: 'base-vie'}});
  assert.equal(a.serviceType, 'base-vie'); assert.equal(b.serviceType, 'standard');
  f.select(b); f.$('poi-service-type').onchange({target: {value: 'ravitaillement'}});
  const loaded = JSON.parse(JSON.stringify([a, b])).map(poi => f.context.normalizePoi(poi));
  assert.deepEqual(loaded.map(poiServiceLabel), ['Base vie', 'Ravitaillement']);
  assert.equal(f.changes(), 2); assert.equal(f.renders(), 2);
  f.select(a); f.$('poi-service-type').onchange({target: {value: 'standard'}});
  assert.equal(poiServiceLabel(a), ''); assert.equal(poiServiceLabel(b), 'Ravitaillement');
});

test('DOM map markers refresh captions when a POI type changes and share the name animation', () => {
  const {context: c} = fixture();
  const poi = c.normalizePoi({id: 'p', name: 'CHALET DU LAC', position: {lat: 45, lng: 6}, popupStartAtSec: 0, popupEndAtSec: 10});
  c.adapter.syncPois([poi]);
  const standard = c.adapter.poiNodes.get('p'); assert.equal(standard.serviceLabel.hidden, true);
  poi.serviceType = 'base-vie'; c.adapter.syncPois([poi]);
  const base = c.adapter.poiNodes.get('p'); assert.notEqual(base, standard); assert.equal(standard.marker.removed, true);
  assert.equal(base.serviceLabel.textContent, 'Base vie'); assert.equal(base.serviceLabel.hidden, false);
  assert.equal(base.content.classList.contains('has-service-label'), true);
  assert.equal(base.panel.children.includes(base.serviceLabel), true);
  c.adapter.syncPois([poi]); assert.equal(c.adapter.poiNodes.get('p'), base, 'Playback retains cached markers');
  c.project.labelSizes = {poiService: 150}; c.adapter.syncPois([poi]);
  const resized = c.adapter.poiNodes.get('p');
  assert.notEqual(resized, base);
  assert.equal(resized.content.style['--poi-service-font-scale'], '1.5');
  c.project.labelSizes.poiService = 100; c.adapter.syncPois([poi]);
  for (const time of [0, .8, 2, 9.8, 10]) {
    c.updatePoiAnimation(base, poi, time);
    assert.equal(base.serviceLabel.style.opacity, base.textLayer.style.opacity);
  }
  poi.serviceType = 'ravitaillement'; c.adapter.syncPois([poi]);
  assert.equal(c.adapter.poiNodes.get('p').serviceLabel.textContent, 'Ravitaillement');
  poi.serviceType = 'standard'; c.adapter.syncPois([poi]);
  const restored = c.adapter.poiNodes.get('p'); assert.equal(restored.serviceLabel.hidden, true);
  assert.equal(restored.content.classList.contains('has-service-label'), false);
});
