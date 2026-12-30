import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {clamp} from '../static/js/gps-3d-core.js';
import {normalizePoiServiceType, poiServiceLabel, poiServiceFontRatio, defaultPoiElevationM, poiHasCustomElevation, normalizePoiElevation, poiElevationM} from '../static/js/gps-3d-poi.js';

const source = readFileSync(new URL('../static/js/gps-3d-studio.js', import.meta.url), 'utf8');
const line = name => source.split('\n').find(value => value.startsWith(`function ${name}(`));
const functionSource = name => {const start=source.indexOf(`function ${name}(`);return source.slice(start,source.indexOf('\nfunction ',start+1));};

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
  const $ = id => {if (!controls.has(id)) controls.set(id, {nextElementSibling:{}}); return controls.get(id);};
  let selected, changes = 0, renders = 0;
  const context = vm.createContext({
    project, $, clamp, normalizePoiServiceType, poiServiceLabel, defaultPoiElevationM, poiHasCustomElevation, normalizePoiElevation, poiElevationM, crypto: {randomUUID: () => 'test'},
    nearestRouteAltitude: () => 100, cityTourSettings: () => ({defaultDwellSec: 5}),
    selectedPoi: () => selected, markDirty: () => changes++, renderAll: () => renders++,
    renderPoiList() {}, renderAt() {}, currentTime:20, isCityTour:()=>false, cityTourSchedule:()=>[], automaticPoiColor:()=>project.route.style.strokeColor, formatTime:String,
    root: {}, getComputedStyle: () => ({getPropertyValue: () => '1'}),
    document: {createElement: () => new Node(), createElementNS: () => new Node()},
    Google3DAdapter: function () {},
  });
  const start = source.indexOf('Google3DAdapter.prototype.syncPois=function('), end = source.indexOf('\n};', start) + 3;
  vm.runInContext([
    ...['normalizePoi', 'labelPercent', 'poiBaseSize', 'poiFontSize', 'poiServiceScale', 'splitPoiLabel', 'fillPoiPanel', 'easedProgress', 'updateOutlineGeometry', 'updatePoiAnimation'].map(line),
    source.split('\n').find(value => value.startsWith('Google3DAdapter.prototype.removePoiPanel=')),
    source.slice(start, end), source.split('\n').find(value => value.startsWith("$('poi-service-type').onchange=")),
    functionSource('renderPoiHeightControls'),functionSource('bindPoiHeights'),functionSource('renderPoiEditor'),line('addPoiAtPosition'),
    'bindPoiHeights();',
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

test('POI heights inherit the project default while explicit zero and legacy custom heights are preserved',()=>{
  const project={poiSettings:{elevationM:200}};
  for(const [input,expected,custom] of [
    [{},200,false],[{elevationM:0},200,false],[{elevationM:120},120,true],
    [{elevationM:0,elevationOverride:true},0,true],[{elevationM:120,elevationOverride:false},200,false],
    [{elevationM:2800},2800,true],
  ]){
    const poi=normalizePoiElevation({...input});
    assert.equal(poiElevationM(project,poi),expected);assert.equal(poiHasCustomElevation(poi),custom);
    const saved=JSON.parse(JSON.stringify(poi));normalizePoiElevation(saved);
    assert.deepEqual(saved,poi);assert.equal(poiElevationM(project,saved),expected);
  }
  assert.equal(defaultPoiElevationM({}),0);
  for(const value of [undefined,null,NaN,Infinity,'',false,{},-10])assert.equal(defaultPoiElevationM({poiSettings:{elevationM:value}}),0);
  assert.equal(defaultPoiElevationM({poiSettings:{elevationM:9000}}),3000);
  assert.equal(defaultPoiElevationM({poiSettings:{elevationM:'42'}}),42);
});

test('the actual common height and per-POI controls preserve exceptions and support returning to inheritance',()=>{
  const f=fixture(),c=f.context;
  const inherited=c.normalizePoi({id:'a',position:{lat:45,lng:6}}),custom=c.normalizePoi({id:'b',position:{lat:45,lng:6},elevationM:120}),zero=c.normalizePoi({id:'c',position:{lat:45,lng:6},elevationM:0,elevationOverride:true});
  f.project.pois=[inherited,custom,zero];f.select(inherited);
  const changeDefault=value=>{const input=f.$('poi-default-elevation');input.value=String(value);input.oninput({target:input});};
  const force=checked=>{const input=f.$('poi-elevation-override');input.checked=checked;input.onchange({target:input});};
  changeDefault(200);
  assert.deepEqual(f.project.pois.map(p=>poiElevationM(f.project,p)),[200,120,0]);
  assert.equal(f.$('poi-elevation').value,'200');assert.equal(f.$('poi-elevation').disabled,true);
  assert.equal(f.$('poi-elevation-override').checked,false);
  assert.match(f.$('poi-elevation-hint').textContent,/commune.*200/);
  force(true);changeDefault(300);
  assert.equal(inherited.elevationM,200);assert.equal(f.$('poi-elevation').disabled,false);
  assert.deepEqual(f.project.pois.map(p=>poiElevationM(f.project,p)),[200,120,0]);
  const individual=f.$('poi-elevation');individual.value='450';individual.oninput({target:individual});
  assert.equal(poiElevationM(f.project,inherited),450);
  force(false);changeDefault(600);
  assert.deepEqual(f.project.pois.map(p=>poiElevationM(f.project,p)),[600,120,0]);
  assert.equal(f.$('poi-elevation').value,'600');assert.equal(f.$('poi-elevation').disabled,true);
  assert.equal(individual.nextElementSibling.value,'600 m');
  const loaded=JSON.parse(JSON.stringify(f.project));loaded.pois.forEach(p=>c.normalizePoi(p));
  assert.deepEqual(loaded.pois.map(p=>poiElevationM(loaded,p)),[600,120,0]);
  assert.equal(loaded.pois[0].elevationOverride,false);
});

test('new POIs follow the current common height and future changes',()=>{
  const f=fixture();f.project.poiSettings={elevationM:250};
  const poi=f.context.addPoiAtPosition({lat:45,lng:6,altitude:1200});
  assert.equal(poi.elevationOverride,false);assert.equal(poiElevationM(f.project,poi),250);
  assert.equal(poi.groundAltitudeM,1200);
  f.project.poiSettings.elevationM=450;
  assert.equal(poiElevationM(f.project,poi),450);
  const saved=JSON.parse(JSON.stringify(f.project));saved.pois.forEach(p=>f.context.normalizePoi(p));
  assert.equal(poiElevationM(saved,saved.pois[0]),450);
});

test('common height changes refresh inherited map markers and retain cached custom markers',()=>{
  const {context:c,project}=fixture();
  const inherited=c.normalizePoi({id:'a',name:'Lac',position:{lat:45,lng:6}}),custom=c.normalizePoi({id:'b',name:'Col',position:{lat:45,lng:6},elevationM:120}),zero=c.normalizePoi({id:'z',position:{lat:45,lng:6},elevationOverride:true,elevationM:0});
  const pois=[inherited,custom,zero];c.adapter.syncPois(pois);
  const first=c.adapter.poiNodes.get('a'),fixed=c.adapter.poiNodes.get('b'),ground=c.adapter.poiNodes.get('z');
  project.poiSettings={elevationM:100};c.adapter.syncPois(pois);
  const changed=c.adapter.poiNodes.get('a');
  assert.notEqual(changed,first);assert.equal(first.marker.removed,true);
  assert.equal(changed.marker.position.altitude,100);
  assert.equal(c.adapter.poiNodes.get('b'),fixed);assert.equal(fixed.marker.position.altitude,120);
  assert.equal(c.adapter.poiNodes.get('z'),ground);assert.equal(ground.marker.position.altitude,0);
  c.adapter.syncPois(pois);assert.equal(c.adapter.poiNodes.get('a'),changed,'Playback reuses the new marker');
});

test('zero-height POIs stay at ground level without creating a stem, including explicit zero overrides',()=>{
  const {context:c,project}=fixture();
  let lines=0;
  c.adapter.lib.Polyline3DElement=class extends Node{constructor(options){super(options);lines++;}};
  const inherited=c.normalizePoi({id:'a',position:{lat:45,lng:6}}),customZero=c.normalizePoi({id:'b',position:{lat:45.1,lng:6.1},elevationM:0,elevationOverride:true});
  c.adapter.syncPois([inherited,customZero]);
  assert.equal(lines,0);
  for(const poi of [inherited,customZero]){
    const entry=c.adapter.poiNodes.get(poi.id);
    assert.deepEqual({...entry.marker.position},{...poi.position,altitude:0});
    assert.equal(entry.line,null);assert.equal(entry.parts.length,1);
  }
  const initial=c.adapter.poiNodes.get('a'),fixed=c.adapter.poiNodes.get('b');
  project.poiSettings={elevationM:30};c.adapter.syncPois([inherited,customZero]);
  const raised=c.adapter.poiNodes.get('a');
  assert.equal(lines,1);assert.equal(raised.marker.position.altitude,30);
  assert.equal(c.adapter.poiNodes.get('b'),fixed);assert.equal(fixed.line,null);
  project.poiSettings.elevationM=0;c.adapter.syncPois([inherited,customZero]);
  const grounded=c.adapter.poiNodes.get('a');
  assert.equal(lines,1,'Returning to zero must not create another stem');
  assert.equal(initial.marker.removed,true);assert.equal(raised.marker.removed,true);assert.equal(raised.line.removed,true);
  assert.equal(grounded.marker.position.altitude,0);assert.equal(grounded.line,null);
});

test('POI stems end at the selected height with no fixed offset or minimum stem height',()=>{
  const {context:c,project}=fixture();c.adapter.lib.Polyline3DElement=Node;
  const poi=c.normalizePoi({id:'a',position:{lat:45,lng:6}});
  for(const height of [.25,1,65,3000]){
    project.poiSettings={elevationM:height};c.adapter.syncPois([poi]);
    const {marker,line:stem}=c.adapter.poiNodes.get('a');
    assert.equal(marker.position.altitude,height);
    assert.equal(stem.path[0].altitude,0);assert.equal(stem.path[1].altitude,height);
    assert.deepEqual(stem.path[1],marker.position);
    assert.equal(stem.drawsOccludedSegments,false);
    assert.equal(stem.attributes.path,`45,6,0 ${marker.position.lat},6,${height}`);
  }
});

test('native 3D POI markers resolve the common height and custom overrides too',()=>{
  const {context:c,project}=fixture();
  c.adapter.lib={Marker3DElement:Node};c.poiPanelSvg=()=>({template:new Node()});
  project.poiSettings={elevationM:300};
  const inherited=c.normalizePoi({id:'a',position:{lat:45,lng:6}}),custom=c.normalizePoi({id:'b',position:{lat:45,lng:6},elevationM:20});
  c.adapter.syncPois([inherited,custom]);
  assert.equal(c.adapter.poiNodes.get('a').marker.position.altitude,300);
  assert.equal(c.adapter.poiNodes.get('b').marker.position.altitude,20);
});

test('city camera targets and world-space panels use the same resolved POI height',()=>{
  const a={id:'a',position:{lat:45,lng:6},groundAltitudeM:1000,elevationM:0,elevationOverride:false},b={id:'b',position:{lat:46,lng:7},groundAltitudeM:1200,elevationM:0,elevationOverride:true};
  const project={poiSettings:{elevationM:80}},schedule=[{poi:a,arrivalAtSec:0,holdEndAtSec:5},{poi:b,arrivalAtSec:10,holdEndAtSec:15}];
  const context=vm.createContext({project,poiElevationM,clamp,isCityTour:()=>true,cityTourSchedule:()=>schedule,easedProgress:t=>t});
  vm.runInContext(line('cityTourState')+'\n'+line('poiPanelWorldPoint'),context);
  assert.equal(context.cityTourState(2).target.altitude,1080);
  assert.equal(context.cityTourState(7.5).target.altitude,1140);
  assert.equal(context.cityTourState(12).target.altitude,1200);
  assert.equal(context.poiPanelWorldPoint(a,0,10).altitude,1090);
  project.poiSettings.elevationM=150;
  assert.equal(context.cityTourState(2).target.altitude,1150);
  assert.equal(context.cityTourState(12).target.altitude,1200);
  assert.equal(context.poiPanelWorldPoint(a,0,10).altitude,1160);
});
