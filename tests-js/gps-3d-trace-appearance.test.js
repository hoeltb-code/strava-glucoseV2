import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {traceAppearance, traceTracks, traceColor, setTraceColor, resolvedTraceStyle, setSharedTraceStyle, setTraceStyle, pruneTraceAppearance, traceLayers, traceHeadMetrics, cometLength, neonIntensity, traceHeadColor, transitionPanelHeight, transitionStemLength} from '../static/js/gps-3d-trace-appearance.js';
import {renderTraceStyles, traceRenderStates, traceSection, drawCanvasTrace} from '../static/js/gps-3d-trace-renderer.js';
import {createRaceMode} from '../static/js/gps-3d-race.js';
import {createStudioLayout} from '../static/js/gps-3d-studio-layout.js';
import {createTracePanel} from '../static/js/gps-3d-trace-panel.js';
import {beginProgressiveFrame, renderProgressiveLine, endProgressiveFrame} from '../static/js/gps-3d-progressive-line.js';
import {clamp} from '../static/js/gps-3d-core.js';
import {traceAltitudeOptions, traceMapPosition} from '../static/js/gps-3d-altitude.js';

const coordinates = [
  {lat:45,lng:6,distanceM:0}, {lat:45.01,lng:6,distanceM:100},
  {lat:45.01,lng:6.01,distanceM:200}, {lat:45,lng:6.01,distanceM:300},
  {lat:45,lng:6,distanceM:400}, {lat:45.01,lng:6,distanceM:500},
];
function project(mode = 'single') {
  return {route:{mode,coordinates,altitudeOffsetM:0,style:{strokeColor:'#123456',strokeWidth:7},comparison:{coordinates,style:{strokeColor:'#abcdef',strokeWidth:5,opacityPercent:60},stats:{primaryName:'Aller',secondaryName:'Retour'}},
    segments:['swim','bike','run'].map((sport,index)=>({sport,label:sport,color:['#20BCEB','#F9D423','#FF4D8D'][index],coordinates})),
    trainSegments:['outbound','trail','return'].map(sport=>({sport,label:sport,color:'#3985C6',coordinates,enabled:sport!=='outbound'}))},
    race:{runners:Array.from({length:5},(_,index)=>({id:`runner-${index}`,name:`Personne ${index}`,coordinates,color:'#28D7FF'}))}};
}
function scene(distance = 250) {
  return {distance,time:40,visible:coordinates,routeDisplayDistance:distance,comparisonDistance:distance/2,comparisonVisible:coordinates,comparisonDisplayDistance:distance/2,
    visibleSegments:[0,1,2].map(index=>({points:coordinates,localDistanceM:distance-index*100,endDistanceM:500+index*500,coordinates,color:'#20BCEB'}))};
}
test('legacy appearance initialization is idempotent and does not alter colors, geometry or timing',()=>{
  const p=project('triathlon'), before=JSON.stringify(p.route);
  assert.equal(resolvedTraceStyle(p,'tri-swim'),'classic');
  const config=traceAppearance(p); traceAppearance(p);
  assert.equal(config, p.traceAppearance);
  assert.deepEqual(JSON.parse(JSON.stringify(config)),{version:1,sharedStyle:true,globalStyle:'classic',cometLengthM:2000,neonIntensityPercent:100,tracks:{}});
  assert.equal(JSON.stringify(p.route),before);
});
test('all existing modes expose their actual trace models without copying coordinates',()=>{
  for(const [mode,count] of [['single',1],['physio',1],['comparison',2],['triathlon',3],['trail-train',2],['runners',5],['city',0]]) {
    const p=project(mode), tracks=traceTracks(p);
    assert.equal(tracks.length,count,mode);
    for(const track of tracks) {assert.equal(track.coordinates,coordinates);setTraceColor(track,'#112233');assert.equal(track.model[track.colorKey],'#112233');}
    if(mode==='runners') assert.equal(p.race.runners[4].color,'#112233');
    if(mode==='comparison') assert.equal(p.route.comparison.style.strokeColor,'#112233');
  }
  const p=project('city');p.cityTour={traceEnabled:true};assert.equal(traceTracks(p).length,1);
});
test('shared and individual styles survive toggling, save/reload and adding a runner without touching colors',()=>{
  let p=project('runners');const colors=p.race.runners.map(r=>r.color);
  traceAppearance(p).globalStyle='neon';setSharedTraceStyle(p,false);
  assert.equal(resolvedTraceStyle(p,'runner-0'),'neon');
  setTraceStyle(p,'runner-0','comet');setSharedTraceStyle(p,true);
  assert.equal(resolvedTraceStyle(p,'runner-0'),'neon');
  p.race.runners.push({id:'runner-new',name:'Ajout',color:'#ff0000',coordinates});
  setSharedTraceStyle(p,false);
  p=JSON.parse(JSON.stringify(p));
  assert.equal(resolvedTraceStyle(p,'runner-0'),'comet');
  assert.equal(resolvedTraceStyle(p,'runner-new'),'neon');
  assert.deepEqual(p.race.runners.slice(0,5).map(r=>r.color),colors);
});
test('reordering, renaming, deleting and adding runners preserve unrelated choices and inactive modes',()=>{
  const p=project('runners');setSharedTraceStyle(p,false);setTraceStyle(p,'runner-1','comet');setTraceStyle(p,'tri-swim','neon');
  p.race.runners.reverse();p.race.runners.find(r=>r.id==='runner-1').name='Nouveau nom';
  assert.equal(resolvedTraceStyle(p,traceTracks(p).find(t=>t.name==='Nouveau nom').id),'comet');
  p.race.runners=p.race.runners.filter(r=>r.id!=='runner-0');pruneTraceAppearance(p);
  assert.equal(p.traceAppearance.tracks['runner-0'],undefined);
  assert.equal(p.traceAppearance.tracks['runner-1'].style,'comet');
  assert.equal(p.traceAppearance.tracks['tri-swim'].style,'neon');
});
test('fixed discipline identifiers do not depend on their current array order',()=>{
  const p=project('triathlon');setSharedTraceStyle(p,false);setTraceStyle(p,'tri-run','comet');
  p.route.segments.reverse();assert.equal(resolvedTraceStyle(p,traceTracks(p)[0].id),'comet');
  p.route.mode='trail-train';assert.deepEqual(traceTracks(p).map(t=>t.id),['train-trail','train-return']);
});
test('comet slices use cumulative distance at loops, crossings, irregular samples and exact endpoints',()=>{
  const part=traceSection(coordinates,350,450);
  assert.equal(part.length,3);
  assert.equal(part[1],coordinates[4]);
  assert.equal(part[0].distanceM,350);assert.equal(part.at(-1).distanceM,450);
  assert.equal(part[0].lat,45);
  assert.ok(Math.abs(part.at(-1).lat-45.005)<1e-10);
  assert.deepEqual(traceSection(coordinates,500,600),[]);
  assert.deepEqual(traceSection(coordinates,10,10),[]);
});
test('comparison opacity applies to every neon layer, including the pale core',()=>{
  const layers=traceLayers('neon','#0000ff',7,.6);
  assert.equal(layers.length,4);
  assert.ok(layers.every(l=>l.strokeColor.startsWith('rgba(')));
  assert.equal(layers.at(-1).strokeColor,'rgba(199,199,255,0.6)');
  assert.equal(traceLayers('minimal','#ffffff',7)[0].outerColor,'#18212B');
  assert.equal(traceLayers('minimal','#000000',7)[0].outerColor,'#FFFFFF');
});
class Overlay {
  constructor(options={}){Object.assign(this,options);this.style={};}
  set path(value){this._path=value;this.writes=(this.writes||0)+1;}
  get path(){return this._path;}
  remove(){this.isConnected=false;}
}
function adapter(){return {lib:{Polyline3DElement:Overlay},route:new Overlay(),routeGloss:new Overlay(),routeGlint:new Overlay(),head:new Overlay(),comparisonRoute:new Overlay(),
  triathlonRoutes:Array.from({length:3},()=>({route:new Overlay(),gloss:new Overlay()})),
  setOverlayAttached(node,attached){if(!node)return false;const changed=!!node.isConnected!==!!attached;node.isConnected=!!attached;return changed;}};}
test('style layers and comet tails stay behind terrain in every route mode',()=>{
  for(const mode of ['single','physio','comparison','triathlon','trail-train','runners','city']) {
    for(const style of ['minimal','neon','comet']) {
      const p=project(mode),a=adapter(),state=scene(350);
      p.cityTour={traceEnabled:true};traceAppearance(p).globalStyle=style;
      if(mode==='runners')state.raceState={started:true,runners:p.race.runners.map(runner=>({runner,sample:{routeDistanceM:250}}))};
      renderTraceStyles(a,p,state);
      const visible=[...a.traceStyleNodes.values()].flatMap(entry=>[...entry.layers.map(layer=>layer.line),...entry.trail]).filter(node=>node.isConnected);
      assert.ok(visible.length>0,`${mode}/${style} has visible trace overlays`);
      for(const node of visible)assert.equal(node.drawsOccludedSegments,false,`${mode}/${style} must respect terrain occlusion`);
    }
  }
});
test('Classic creates no new overlays and leaves the existing rendering untouched',()=>{
  const p=project(),a=adapter();a.route.path=[{lat:1,lng:2}];const before=a.route.path;
  renderTraceStyles(a,p,scene());assert.equal(a.traceStyleNodes.size,0);assert.equal(a.route.path,before);
  assert.equal(a.routeGloss.isConnected,undefined);
});
test('mixed comparison styles retain separate distances, opacity and color after seeks and reloads',()=>{
  let p=project('comparison');setSharedTraceStyle(p,false);setTraceStyle(p,'primary','comet');setTraceStyle(p,'comparison','neon');
  const a=adapter();renderTraceStyles(a,p,scene(350));
  assert.equal(a.traceStyleNodes.size,2);
  assert.equal(a.traceStyleNodes.get('comparison').layers.length,4);
  assert.equal(a.traceStyleNodes.get('comparison').layers[2].line.strokeColor,'rgba(171,205,239,0.6)');
  assert.ok(Math.abs(a.traceStyleNodes.get('comparison').layers[0].line.path.at(-1).lng-6.0075)<1e-10);
  const prior=a.traceStyleNodes.get('primary').trail.map(n=>n.path);
  renderTraceStyles(a,p,scene(100));renderTraceStyles(a,p,scene(350));
  assert.deepEqual(a.traceStyleNodes.get('primary').trail.map(n=>n.path),prior);
  p=JSON.parse(JSON.stringify(p));renderTraceStyles(a,p,scene(350));
  assert.deepEqual(a.traceStyleNodes.get('primary').trail.map(n=>n.path),prior);
  setSharedTraceStyle(p,true);p.traceAppearance.globalStyle='classic';renderTraceStyles(a,p,scene());
  assert.equal(a.traceStyleNodes.size,0);
});
test('each runner style uses its own physio distance and resources are freed after removal or mode change',()=>{
  const p=project('runners');traceAppearance(p).globalStyle='comet';
  const a=adapter();const state=scene();state.raceState={started:true,runners:p.race.runners.map((runner,index)=>({runner,sample:{routeDistanceM:50+index*75}}))};
  renderTraceStyles(a,p,state);assert.equal(a.traceStyleNodes.size,5);
  assert.notDeepEqual(a.traceStyleNodes.get('runner-0').layers[0].line.path,a.traceStyleNodes.get('runner-4').layers[0].line.path);
  const removed=a.traceStyleNodes.get('runner-0');p.race.runners.shift();state.raceState.runners.shift();renderTraceStyles(a,p,state);
  assert.equal(a.traceStyleNodes.size,4);assert.ok(removed.trail.every(n=>!n.isConnected));
  p.route.mode='single';delete state.raceState;renderTraceStyles(a,p,state);assert.deepEqual([...a.traceStyleNodes.keys()],['primary']);
});
test('triathlon and train styles keep geographically separate paths clamped to terrain',()=>{
  for(const mode of ['triathlon','trail-train']) {
    const p=project(mode);traceAppearance(p).globalStyle='neon';const a=adapter();renderTraceStyles(a,p,scene());
    for(const [id,entry] of a.traceStyleNodes) {
      assert.equal(entry.layers[0].line.altitudeMode,'CLAMP_TO_GROUND');
      assert.ok(entry.layers[0].line.path.every(point=>point.altitude===undefined));
    }
  }
});
test('long Neon traces reuse completed geometry and dispose of every history overlay on style change',()=>{
  const p=project();p.route.coordinates=Array.from({length:10000},(_,i)=>({lat:45+i/1e6,lng:6,distanceM:i}));traceAppearance(p).globalStyle='neon';
  const a=adapter(),state=scene(8500);renderTraceStyles(a,p,state);
  const entry=a.traceStyleNodes.get('primary');assert.ok(entry.layers.every(l=>l.line.path.length<1100));
  const writes=entry.layers.map(l=>l.line.writes);renderTraceStyles(a,p,state);assert.deepEqual(entry.layers.map(l=>l.line.writes),writes);
  p.traceAppearance.globalStyle='classic';renderTraceStyles(a,p,state);assert.ok(entry.layers.every(l=>!l.line.isConnected));
});
test('the actual adapter calls the appearance renderer while preserving Classic path tests',()=>{
  const source=readFileSync(new URL('../static/js/gps-3d-studio.js',import.meta.url),'utf8');
  const start=source.lastIndexOf('Google3DAdapter.prototype.render=function(state){'),end=source.indexOf('\nfunction bindDuration()',start);
  const p=project('comparison');traceAppearance(p).globalStyle='neon';
  const ctx=vm.createContext({Google3DAdapter:function(){},beginProgressiveFrame,renderProgressiveLine,endProgressiveFrame,traceAltitudeOptions,traceMapPosition,clamp,performance,project:p,playing:false,
    raceMode:{renderMap(){}},raceCheckpoints:{renderMap(){}},isTriathlon:()=>false,isComparison:()=>true,routePoints:()=>coordinates,
    comparisonSettings:()=>p.route.comparison,colorWithOpacity:color=>color,activeTraceSegment:()=>null,activeTriathlonTransition:()=>null,
    frameCaptureJob:null,videoRecorder:null,routeSegmentBetween:traceSection});
  vm.runInContext(source.slice(start,end)+';adapter=new Google3DAdapter()',ctx);
  const a=ctx.adapter;Object.assign(a,adapter(),{map:{},poiNodes:new Map(),kilometerNodes:new Map(),transitionNodes:new Map(),syncPois(){},syncKilometerMarkers(){},syncTransitionMarkers(){},
    renderTraceAppearance(state){renderTraceStyles(this,p,state);},usesCustomTrace:()=>true});
  a.mapPath=points=>points.map(({lat,lng})=>({lat,lng}));a.render({...scene(),camera:{mode:'free'},pois:[]});
  assert.equal(a.traceStyleNodes.size,2);assert.equal(a.route.isConnected,false);assert.equal(a.comparisonRoute.isConnected,false);
  p.traceAppearance.globalStyle='classic';a.usesCustomTrace=()=>false;a.render({...scene(),camera:{mode:'free'},pois:[]});
  assert.equal(a.traceStyleNodes.size,0);assert.equal(a.route.isConnected,true);assert.equal(a.routeGloss.isConnected,false);assert.equal(a.routeGlint.isConnected,false);
});

class Element {
  constructor(tag='div'){this.tagName=tag;this.children=[];this.dataset={};this.style={};this.listeners={};}
  append(...children){for(const child of children){child.parent=this;this.children.push(child);}}
  replaceChildren(){this.children=[];this._text='';}
  set textContent(value){this.children=[];this._text=String(value);}
  get textContent(){return this.children.map(child=>child.textContent).join('')+(this._text||'');}
  setAttribute(key,value){this[key]=value;}
  addEventListener(type,listener){this.listeners[type]=listener;}
  get nextElementSibling(){return this.parent?.children[this.parent.children.indexOf(this)+1];}
  matches(selector){if(selector.startsWith('.'))return (this.className||'').split(' ').includes(selector.slice(1));return Object.hasOwn(this.dataset,selector.slice(6,-1).replace(/-([a-z])/g,(_,letter)=>letter.toUpperCase()));}
  closest(selector){return this.matches(selector)?this:this.parent?.closest(selector);}
  querySelector(selector){for(const child of this.children){if(child.matches(selector))return child;const found=child.querySelector(selector);if(found)return found;}return null;}
}
test('the real Trace panel edits colors in one place and restores individual selections for unlimited runners',()=>{
  const previous=globalThis.document,nodes=new Map();
  const $=id=>{if(!nodes.has(id)){const node=new Element();const wrap=new Element();wrap.append(node,new Element('output'));nodes.set(id,node);}return nodes.get(id);};
  globalThis.document={getElementById:$,createElement:tag=>new Element(tag),createTextNode:text=>Object.assign(new Element('#text'),{textContent:text})};
  try {
    let p=project('runners'),changes=0;
    const panel=createTracePanel({getProject:()=>p,changed:()=>changes++,syncReference(){},syncSwatches(){},renderAt(){},refreshSummary(){}});
    panel.render();const list=$('trace-appearance-tracks');assert.equal(list.children.length,5);
    $('trace-style').onchange({target:{value:'neon'}});
    $('trace-shared-style').onchange({target:{checked:false}});
    const row=list.children[2],select=row.querySelector('[data-trace-style]');select.value='comet';list.listeners.change({target:select});
    assert.equal(resolvedTraceStyle(p,'runner-2'),'comet');assert.equal($('trace-comet-settings').hidden,false);
    const input=list.children[2].querySelector('[data-trace-color]');input.value='#aa2211';list.listeners.input({target:input});
    assert.equal(p.race.runners[2].color,'#aa2211');assert.equal(input.nextElementSibling.value,'#AA2211');
    $('trace-shared-style').onchange({target:{checked:true}});
    assert.equal(resolvedTraceStyle(p,'runner-2'),'neon');
    $('trace-shared-style').onchange({target:{checked:false}});
    assert.equal(resolvedTraceStyle(p,'runner-2'),'comet');assert.equal(p.race.runners[2].color,'#aa2211');
    p=JSON.parse(JSON.stringify(p));p.race.runners.reverse();panel.render();
    assert.equal(list.children[2].dataset.traceId,'runner-2');assert.equal(list.children[2].querySelector('[data-trace-style]').value,'comet');
    p.route.mode='city';panel.render();assert.equal($('trace-appearance-controls').hidden,true);
    p.route.mode='single';panel.render();assert.equal($('trace-shared-style-wrap').hidden,true);assert.equal(list.children.length,1);
    $('trace-head-size').oninput({target:Object.assign($('trace-head-size'),{value:'36'})});
    $('trace-neon-intensity').oninput({target:Object.assign($('trace-neon-intensity'),{value:'175'})});
    $('trace-comet-length').oninput({target:Object.assign($('trace-comet-length'),{value:'12500'})});
    p=JSON.parse(JSON.stringify(p));p.route.style.strokeWidth=24;panel.render();
    assert.equal(p.traceAppearance.headSizePx,36);assert.equal($('trace-head-size').value,36);
    assert.equal(p.traceAppearance.neonIntensityPercent,175);assert.equal($('trace-neon-intensity').value,175);
    assert.equal(p.traceAppearance.cometLengthM,12500);assert.equal($('trace-comet-length').value,12500);
    assert.equal($('trace-head-color-enabled').checked,false);assert.equal($('trace-head-color-wrap').hidden,true);
    $('trace-head-color-enabled').onchange({target:{checked:true}});
    assert.equal($('trace-head-color-wrap').hidden,false);assert.equal($('trace-head-color').value,p.route.style.strokeColor);
    $('trace-head-color').oninput({target:Object.assign($('trace-head-color'),{value:'#aa00ff'})});
    const traceColorBefore=p.route.style.strokeColor;
    assert.equal(traceHeadColor(p,traceColorBefore),'#aa00ff');assert.equal(p.route.style.strokeColor,traceColorBefore);
    $('trace-head-color-enabled').onchange({target:{checked:false}});
    p.route.style.strokeColor='#11bb22';panel.render();
    assert.equal($('trace-head-color-wrap').hidden,true);assert.equal(traceHeadColor(p,p.route.style.strokeColor),'#11bb22');
    $('trace-head-color-enabled').onchange({target:{checked:true}});
    p=JSON.parse(JSON.stringify(p));panel.render();
    assert.equal($('trace-head-color').value,'#aa00ff');assert.equal(p.route.style.strokeColor,'#11bb22');
    p=project('triathlon');panel.render();
    assert.equal($('trace-transition-settings').hidden,false);
    $('trace-transition-t1-height').oninput({target:Object.assign($('trace-transition-t1-height'),{value:'160'})});
    assert.equal(transitionStemLength(p,0),160);assert.equal(transitionStemLength(p,1),.5);
    $('trace-transition-t2-height').oninput({target:Object.assign($('trace-transition-t2-height'),{value:'75'})});
    p=JSON.parse(JSON.stringify(p));panel.render();
    assert.equal($('trace-transition-t1-height').value,'160');assert.equal($('trace-transition-t2-height').value,'75');
    p.route.mode='trail-train';panel.render();assert.equal($('trace-transition-settings').hidden,true);
    assert.ok(changes>=5);
  } finally {globalThis.document=previous;}
});
test('fallback draws each custom style from the same geographic distance slices',()=>{
  const p=project(),state=scene(450);let strokes=0;const projected=[];
  const ctx={beginPath(){},moveTo(){},lineTo(){},stroke(){strokes++;}};
  for(const style of ['minimal','neon','comet']) {traceAppearance(p).globalStyle=style;drawCanvasTrace(ctx,traceRenderStates(p,state)[0],p,point=>{projected.push(point);return[point.lng,point.lat];});}
  assert.ok(strokes>=15);assert.ok(projected.every(point=>point.lng>=6&&point.lng<=6.01));
});

test('runner heads and their original lines return to Classic after a custom style',()=>{
  const p=project('runners');traceAppearance(p).globalStyle='minimal';
  const a=adapter(),race=createRaceMode({getProject:()=>p,isPlaying:()=>false,headCircle:point=>[point]});
  const state=scene();state.raceState={started:true,runners:p.race.runners.map(runner=>({runner,sample:{routeDistanceM:250}}))};
  race.renderMap(a,state.raceState,1800,40);renderTraceStyles(a,p,state);
  const head=a.raceNodes.get('runner-0').head;assert.ok(head.strokeWidth<7);
  p.traceAppearance.globalStyle='classic';race.renderMap(a,state.raceState,1800,40);renderTraceStyles(a,p,state);
  assert.equal(head.strokeWidth,7*1.6);assert.equal(head.strokeColor,p.race.runners[0].color);
  assert.equal(a.raceNodes.get('runner-0').line.isConnected,true);assert.equal(a.traceStyleNodes.size,0);
});

test('layout summary refreshes preserve the real trace controls in triathlon, comparison and runner modes',()=>{
  const globalNames=['document','localStorage','requestAnimationFrame','MutationObserver','setInterval'];
  const previous=new Map(globalNames.map(name=>[name,globalThis[name]]));
  const nodes=new Map(),frames=[];
  const $=id=>{
    if(!nodes.has(id)){const node=new Element(),wrap=new Element();wrap.append(node,new Element('output'));nodes.set(id,node);}
    return nodes.get(id);
  };
  const appearance=$('trace-appearance-controls');
  appearance.append($('trace-style'),$('trace-appearance-tracks'),$('trace-shared-style-wrap'),$('trace-reset-colors'));
  const summary=new Element('small');summary.dataset.summary='trace';
  const surface=new Element();surface.append(appearance,summary);
  function descendants(node){return node.children.flatMap(child=>[child,...descendants(child)]);}
  surface.querySelectorAll=selector=>selector==='[data-summary]'?descendants(surface).filter(node=>node.matches(selector)):[];
  surface.querySelector=()=>null;
  globalThis.document={getElementById:$,createElement:tag=>new Element(tag),createTextNode:text=>Object.assign(new Element('#text'),{textContent:text}),
    querySelectorAll:()=>[surface],addEventListener(){}};
  globalThis.localStorage={getItem:()=>null,setItem(){}};
  globalThis.requestAnimationFrame=callback=>frames.push(callback);
  globalThis.MutationObserver=class{observe(){}};
  globalThis.setInterval=()=>0;
  try {
    let p=project('triathlon');
    const layout=createStudioLayout();
    const panel=createTracePanel({getProject:()=>p,changed(){},syncReference(){},syncSwatches(){},renderAt(){},refreshSummary:layout.refresh});
    for(const [mode,count] of [['triathlon',3],['comparison',2],['runners',5]]) {
      p=project(mode);panel.render();
      for(let refresh=0;refresh<3;refresh++) {
        layout.refresh();while(frames.length)frames.shift()();
        assert.equal(appearance.querySelector('[data-trace-color]')!==null,true,`${mode}: color controls survive summary refresh`);
        assert.equal($('trace-appearance-tracks').children.length,count);
        assert.ok(appearance.children.includes($('trace-style')),`${mode}: style selector remains attached`);
        assert.ok(summary.textContent.includes(`${count} traces`));
      }
    }
  } finally {
    for(const [name,value]of previous){if(value===undefined)delete globalThis[name];else globalThis[name]=value;}
  }
});

test('manual head size is independent of trace thickness and survives saving, styles and camera zoom',()=>{
  let p=project();assert.equal(traceHeadMetrics(p,1800).strokeWidth,7*1.6);
  const legacy=traceHeadMetrics(p,1800);
  traceAppearance(p).headSizePx=35;
  const head=traceHeadMetrics(p,1800);
  assert.ok(head.radiusM>legacy.radiusM);
  p.route.style.strokeWidth=30;
  assert.deepEqual(traceHeadMetrics(p,1800),head);
  p=JSON.parse(JSON.stringify(p));
  for(const style of ['classic','minimal','neon','comet'])assert.deepEqual(traceHeadMetrics(p,1800,30,style),head);
  assert.ok(traceHeadMetrics(p,8000).radiusM>head.radiusM);
  assert.equal(traceHeadMetrics(p,8000).strokeWidth,35);
});

test('the actual map adapter changes the ring without changing the trace width',()=>{
  const source=readFileSync(new URL('../static/js/gps-3d-studio.js',import.meta.url),'utf8');
  const start=source.lastIndexOf('Google3DAdapter.prototype.render=function(state){'),end=source.indexOf('\nfunction bindDuration()',start);
  const p=project();traceAppearance(p).headSizePx=35;
  const ctx=vm.createContext({Google3DAdapter:function(){},beginProgressiveFrame,renderProgressiveLine,endProgressiveFrame,traceAltitudeOptions,traceMapPosition,clamp,performance,project:p,playing:false,
    raceMode:{renderMap(){}},raceCheckpoints:{renderMap(){}},isTriathlon:()=>false,isComparison:()=>false,routePoints:()=>coordinates,
    comparisonSettings:()=>p.route.comparison,colorWithOpacity:color=>color,activeTraceSegment:()=>({index:0,color:'#123456'}),activeTriathlonTransition:()=>null,
    traceHeadMetrics,traceHeadColor,frameCaptureJob:null,videoRecorder:null,routeSegmentBetween:traceSection});
  vm.runInContext(source.split('\n').find(line=>line.startsWith('function traceHeadCircle('))+'\n'+source.slice(start,end)+';adapter=new Google3DAdapter()',ctx);
  const a=ctx.adapter;Object.assign(a,adapter(),{map:{},poiNodes:new Map(),kilometerNodes:new Map(),transitionNodes:new Map(),syncPois(){},syncKilometerMarkers(){},syncTransitionMarkers(){},mapPath:points=>points});
  const state={...scene(),head:{lat:45,lng:6},camera:{mode:'free',range:1800},pois:[]};
  a.render(state);const ring=a.head.path;
  assert.equal(a.head.strokeWidth,35);assert.equal(a.route.strokeWidth,7);
  p.route.style.strokeWidth=25;a.render(state);
  assert.equal(a.route.strokeWidth,25);assert.equal(a.head.strokeWidth,35);assert.deepEqual(a.head.path,ring);
  p.traceAppearance.headSizePx=60;a.render(state);
  assert.equal(a.route.strokeWidth,25);assert.equal(a.head.strokeWidth,60);assert.ok(a.head.path[0].lat>ring[0].lat);
  p.traceAppearance.headColorEnabled=true;p.traceAppearance.headColor='#ff0088';a.render(state);
  assert.equal(a.head.strokeColor,'#ff0088');assert.equal(a.route.strokeColor,'#123456');
  p.traceAppearance.headColorEnabled=false;a.render(state);assert.equal(a.head.strokeColor,'#123456');

});

test('Neon has stronger colored halos and its intensity adjusts their width and opacity',()=>{
  const standard=traceLayers('neon','#008cff',7,1,100),bright=traceLayers('neon','#008cff',7,1,200);
  assert.ok(standard[0].strokeWidth>7*4);assert.equal(standard[0].strokeColor,'rgba(0,140,255,0.25)');
  assert.equal(standard[1].strokeColor,'rgba(0,140,255,0.5)');
  assert.ok(bright[0].strokeWidth>standard[0].strokeWidth);assert.equal(bright[0].strokeColor,'rgba(0,140,255,0.5)');
  const p=project();traceAppearance(p).neonIntensityPercent=175;
  assert.equal(neonIntensity(JSON.parse(JSON.stringify(p))),175);
});

test('Comet extends to 20 km, preserves existing lengths, and its geographic tail follows that distance',()=>{
  const p=project();assert.equal(cometLength(p),2000);
  p.route.coordinates=Array.from({length:501},(_,i)=>({lat:45,lng:6+i/10000,distanceM:i*100}));
  const config=traceAppearance(p);config.globalStyle='comet';config.cometLengthM=15000;
  const a=adapter(),state={...scene(30000),visible:p.route.coordinates};renderTraceStyles(a,p,state);
  const trail=a.traceStyleNodes.get('primary').trail;
  assert.equal(trail[0].path[0].lng,6.015);assert.equal(trail.at(-1).path.at(-1).lng,6.03);
  config.cometLengthM=20000;renderTraceStyles(a,p,state);
  assert.equal(trail[0].path[0].lng,6.01);assert.equal(trail.at(-1).strokeWidth,14);
  config.cometLengthM=500;traceAppearance(p);assert.equal(cometLength(p),500);
  config.cometLengthM=25000;traceAppearance(p);assert.equal(cometLength(p),20000);
});

test('head color follows the current discipline by default and uses a saved custom color only after activation',()=>{
  let p=project('triathlon');const before=JSON.stringify(p.route);
  for(const track of traceTracks(p))assert.equal(traceHeadColor(p,traceColor(track)),traceColor(track));
  const config=traceAppearance(p);config.headColor='#ff0088';
  assert.equal(traceHeadColor(p,'#00ffff'),'#00ffff');
  config.headColorEnabled=true;
  for(const track of traceTracks(p))assert.equal(traceHeadColor(p,traceColor(track)),'#ff0088');
  assert.equal(JSON.stringify(p.route),before);
  p=JSON.parse(JSON.stringify(p));assert.equal(traceHeadColor(p,'#00ffff'),'#ff0088');
  p.traceAppearance.headColorEnabled=false;assert.equal(traceHeadColor(p,'#00ffff'),'#00ffff');
  p.traceAppearance.headColorEnabled=true;p.traceAppearance.headColor='invalid';assert.equal(traceHeadColor(p,'#00ffff'),'#00ffff');
});

test('all runner styles use custom head colors without recoloring their traces or HUD models',()=>{
  const p=project('runners'),config=traceAppearance(p),a=adapter();
  p.race.runners[1].color='#ff1122';
  const colors=p.race.runners.map(runner=>runner.color);
  const race=createRaceMode({getProject:()=>p,isPlaying:()=>false,headCircle:point=>[point]});
  const state={...scene(),raceState:{started:true,runners:p.race.runners.map(runner=>({runner,sample:{routeDistanceM:250}}))}};
  for(const style of ['classic','minimal','neon','comet']){
    config.globalStyle=style;config.headColorEnabled=true;config.headColor='#ffee00';
    race.renderMap(a,state.raceState,1800,40);renderTraceStyles(a,p,state);
    for(const runner of p.race.runners)assert.equal(a.raceNodes.get(runner.id).head.strokeColor,'#ffee00');
    config.headColorEnabled=false;
    race.renderMap(a,state.raceState,1800,40);renderTraceStyles(a,p,state);
    for(const runner of p.race.runners)assert.equal(a.raceNodes.get(runner.id).head.strokeColor,runner.color);
    assert.deepEqual(p.race.runners.map(runner=>runner.color),colors);
  }
});

test('transition panel heights preserve legacy defaults, accept ground level and bound invalid saved values',()=>{
  const p=project('triathlon');
  assert.equal(transitionPanelHeight(p,0),.5);assert.equal(transitionPanelHeight(p,1),2);
  const config=traceAppearance(p);
  for(const value of [null,'100',NaN,Infinity]){
    config.transitionHeightsM={t1:value,t2:value};assert.equal(transitionPanelHeight(p,0),.5);assert.equal(transitionPanelHeight(p,1),2);
  }
  config.transitionHeightsM={t1:0,t2:125};assert.equal(transitionPanelHeight(p,0),0);assert.equal(transitionPanelHeight(p,1),125);
  config.transitionHeightsM={t1:-10,t2:1000};assert.equal(transitionPanelHeight(p,0),0);assert.equal(transitionPanelHeight(p,1),500);
});

test('transition supports migrate old altitudes, keep independent lengths and allow a panel at the route level',()=>{
  const p=project('triathlon');
  assert.equal(transitionStemLength(p,0),.5);assert.equal(transitionStemLength(p,1),.5);
  traceAppearance(p).transitionHeightsM={t1:100,t2:100};
  assert.equal(transitionStemLength(p,0),100);assert.equal(transitionStemLength(p,1),98.5);
  p.traceAppearance.transitionStemLengthsM={t1:0,t2:50};
  assert.equal(transitionStemLength(p,0),0);assert.equal(transitionStemLength(p,1),50);
  const saved=JSON.parse(JSON.stringify(p));assert.equal(transitionStemLength(saved,0),0);assert.equal(transitionStemLength(saved,1),50);
  p.traceAppearance.transitionStemLengthsM={t1:-10,t2:600};
  assert.equal(transitionStemLength(p,0),0);assert.equal(transitionStemLength(p,1),500);
});
