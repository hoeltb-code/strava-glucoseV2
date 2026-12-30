import {transitionStemLength} from '../static/js/gps-3d-trace-appearance.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {normalizePoiServiceType,normalizePoiElevation} from '../static/js/gps-3d-poi.js';
import {clamp,positionAtDistance,timeAtStagedDistance} from '../static/js/gps-3d-core.js';
import {normalizeTrailTrain,trailTrainSchedule,trailTrainStations} from '../static/js/gps-3d-trail-train.js';
import {MILE_IN_METERS,markerUnitKilometers,formatMarkerDistance,setMarkerDistanceUnit} from '../static/js/gps-3d-distance-units.js';

// Exercise the actual adapter with Google/DOM doubles, without loading a map.
const source=readFileSync(new URL('../static/js/gps-3d-studio.js',import.meta.url),'utf8');
function functionLine(name){return source.split('\n').find(line=>line.startsWith(`function ${name}(`));}
test('global label sizes preserve individual POI and kilometer adjustments across reloads',()=>{
  const controls=new Map();
  const $=id=>{
    if(!controls.has(id))controls.set(id,{nextElementSibling:{}});
    return controls.get(id);
  };
  const ctx=vm.createContext({project:{},$,clamp,currentTime:0,renderAt(){},markDirty(){},
    currentInspectorSelection:()=>({kind:'km',id:'0-1000'})});
  vm.runInContext(source.slice(source.indexOf('function labelPercent('),source.indexOf('function splitPoiLabel(' ,source.indexOf('function labelPercent(')))+'\nbindLabelSizes()',ctx);
  const change=(id,value)=>$(id).oninput({target:Object.assign($(id),{value})});
  const poi={fontSizePx:20};
  assert.equal(ctx.poiFontSize(poi),20);
  assert.equal(ctx.poiServiceScale(),1);
  assert.equal(ctx.kilometerScale('0-1000'),1);
  change('hud-poi-scale',150);
  change('hud-poi-service-scale',170);
  change('km-item-scale',125);
  change('hud-km-scale',80);
  ctx.project=JSON.parse(JSON.stringify(ctx.project));
  ctx.renderLabelSizes('km','0-1000');
  assert.equal($('km-item-scale').value,'125');
  assert.equal(ctx.kilometerScale('0-1000'),1);
  assert.equal(ctx.kilometerScale('0-2000'),.8);
  assert.equal(ctx.poiFontSize(poi),30);
  assert.equal(ctx.poiServiceScale(),1.7);
  assert.equal($('hud-poi-service-scale').value,'170');
  assert.equal(ctx.poiFontSize({}),22.5);
  assert.equal(poi.fontSizePx,20);
  change('km-item-scale',100);
  assert.equal(ctx.kilometerScale('0-1000'),.8);
});
class NodeDouble {
  constructor(options={}){Object.assign(this,options);this.style={setProperty(){}};this.classList={add(){}};this.children=[];this.attributes={};}
  append(...children){this.children.push(...children)}
  setAttribute(name,value){this.attributes[name]=value}
  remove(){this.removed=true;}
}
function fixture(mode='single',settings={enabled:true}){
  const points=[{lat:45,lng:6},{lat:45.1,lng:6.1}];
  const context=vm.createContext({
    clamp,Number,Map,markerUnitKilometers,project:{route:{mode,coordinates:points,totalDistanceM:3000,style:{strokeColor:'#f9d423'},kilometerMarkers:settings}},
    KILOMETER_MARKER_ELEVATION_M:85,root:{},currentTime:10,
    document:{createElement:()=>new NodeDouble(),createElementNS:()=>new NodeDouble()},
    getComputedStyle:()=>({getPropertyValue:()=>1}),
    Google3DAdapter:function(){},isCityTour:()=>false,isTriathlon:()=>mode==='triathlon',isComparison:()=>mode==='comparison',
    routePoints:()=>points,ensureTriathlonSegments:()=>[{kilometerMarkersEnabled:true}],
    comparisonSettings:()=>({coordinates:[],style:{strokeColor:'#fff'}}),
    kilometerMarkerPositions:()=>points.map((position,i)=>({id:String(i),position,label:`${i+1} km`,startAtSec:i,endAtSec:i+5})),
    renderKilometerControls(){},markDirty(){},renderAt(){},
  });
  const adapterStart=source.indexOf('Google3DAdapter.prototype.syncKilometerMarkers=function(){');
  const adapterEnd=source.indexOf('\n};',adapterStart)+3;
  vm.runInContext([
    functionLine('kilometerSettings'),functionLine('verticalMapLinePath'),functionLine('setKilometerHeight'),
    source.split('\n').find(line=>line.startsWith('Google3DAdapter.prototype.clearKilometerMarkers=')),
    source.slice(adapterStart,adapterEnd),
    'adapter=new Google3DAdapter();',
  ].join('\n'),context);
  context.adapter.lib={MarkerElement:NodeDouble,Polyline3DElement:NodeDouble};
  return context;
}

test('legacy projects retain the exact 85 m marker and stem height',()=>{
  const ctx=fixture();ctx.adapter.syncKilometerMarkers();
  for(const {marker,line} of ctx.adapter.kilometerNodes.values()){
    assert.equal(marker.position.altitude,85);
    assert.equal(marker.altitudeMode,'RELATIVE_TO_GROUND');
    assert.equal(line.path.at(-1).altitude,85);
  }
});

test('projects saved with fixed orientation display kilometer markers facing the camera',()=>{
  const ctx=fixture();
  ctx.project.labelSizes={kmOrientation:'fixed'};
  ctx.adapter.syncKilometerMarkers();
  assert.equal(ctx.adapter.kilometerNodes.size,2);
  assert.ok([...ctx.adapter.kilometerNodes.values()].every(entry=>entry.marker&&entry.line));
});

test('height changes rebuild every marker and stem in single, comparison and triathlon modes',()=>{
  for(const mode of ['single','comparison','triathlon']){
    const ctx=fixture(mode,{enabled:mode!=='triathlon'});
    ctx.adapter.syncKilometerMarkers();
    const previous=[...ctx.adapter.kilometerNodes.values()];
    ctx.setKilometerHeight(220);ctx.adapter.syncKilometerMarkers();
    assert.equal(ctx.adapter.kilometerNodes.size,2);
    assert.ok(previous.every(entry=>entry.marker.removed&&entry.line.removed));
    for(const {marker,line} of ctx.adapter.kilometerNodes.values()){
      assert.equal(marker.position.altitude,220);
      assert.equal(line.path.at(-1).altitude,220);
      assert.equal(line.path[0].altitude,.5);
    }
    // Both save/download and export serialize this same project object.
    const saved=JSON.parse(JSON.stringify(ctx.project));
    const reopened=fixture(mode,saved.route.kilometerMarkers);
    assert.equal(reopened.kilometerSettings().elevationM,220);
    ctx.setKilometerHeight(85);ctx.adapter.syncKilometerMarkers();
    assert.equal([...ctx.adapter.kilometerNodes.values()][0].marker.position.altitude,85);
  }
});

test('invalid saved heights fall back to 85 m and numeric heights stay bounded',()=>{
  for(const value of [undefined,null,NaN,Infinity,'invalid',{},true]){
    assert.equal(fixture('single',{elevationM:value}).kilometerSettings().elevationM,85);
  }
  for(const [value,expected] of [[-10,1],[0,1],[1,1],[500,500],[900,500]]){
    assert.equal(fixture('single',{elevationM:value}).kilometerSettings().elevationM,expected);
  }
});

test('mile markers use real mile spacing and official-distance calibration, including comparison traces',()=>{
  const total=42617,points=[{lat:40.7,lng:-74,distanceM:0},{lat:40.9,lng:-73.9,distanceM:total}];
  const secondary=[{lat:40.7,lng:-74.01,distanceM:0},{lat:40.9,lng:-73.91,distanceM:40000}];
  const ctx=vm.createContext({project:{route:{totalDistanceM:total,coordinates:points,style:{strokeColor:'#FBFF00'},
    kilometerMarkers:{enabled:true,unit:'mi',intervalKm:MILE_IN_METERS/1000,referenceDistanceKm:42.195}}},
    clamp,markerUnitKilometers,formatMarkerDistance,positionAtDistance,KILOMETER_MARKER_ELEVATION_M:85,
    isCityTour:()=>false,isTriathlon:()=>false,isComparison:()=>true,routePoints:()=>points,
    comparisonSettings:()=>({coordinates:secondary,totalDistanceM:40000,style:{strokeColor:'#20BCEB'}}),
    timeAtRouteDistance:distance=>distance/total*120});
  vm.runInContext(functionLine('kilometerSettings')+'\n'+functionLine('kilometerMarkerPositions'),ctx);
  const markers=ctx.kilometerMarkerPositions(),primary=markers.filter(marker=>marker.id.startsWith('primary-')),comparison=markers.filter(marker=>marker.id.startsWith('secondary-'));
  assert.equal(primary.length,26);
  assert.equal(primary[0].label,'1 mi');assert.equal(primary.at(-1).label,'26 mi');
  assert.equal(primary[0].displayedDistanceM,MILE_IN_METERS);
  const expected=MILE_IN_METERS/42195*total;
  assert.ok(Math.abs(primary[0].distanceM-expected)<1e-8);
  assert.ok(Math.abs(primary[0].arrivalAtSec-expected/total*120)<1e-8);
  assert.ok(Math.abs(primary[0].startAtSec-(primary[0].arrivalAtSec-1))<1e-8);
  assert.equal(comparison.length,24);assert.equal(comparison[0].label,'1 mi');
  assert.ok(Math.abs(comparison[0].distanceM-MILE_IN_METERS)<1e-8);
  assert.ok(Math.abs(comparison[0].arrivalAtSec-MILE_IN_METERS/40000*120)<1e-8);
  assert.equal(ctx.project.route.kilometerMarkers.referenceDistanceKm,42.195);
});

test('unit selection preserves interval numbers for every sport and trail, with saved projects defaulting to km',()=>{
  const ctx=fixture('single',{enabled:true,intervalKm:5,referenceDistanceKm:42.195});
  ctx.project.route.segments=[{kilometerIntervalKm:.5},{kilometerIntervalKm:10},{kilometerIntervalKm:1}];
  ctx.project.route.trainSegments=[{},{kilometerIntervalKm:2},{}];
  assert.equal(ctx.kilometerSettings().unit,'km');
  const points=JSON.stringify(ctx.project.route.coordinates);
  setMarkerDistanceUnit(ctx.project,'mi');
  assert.equal(ctx.kilometerSettings().unit,'mi');
  assert.equal(ctx.kilometerSettings().intervalKm,5*markerUnitKilometers('mi'));
  assert.equal(ctx.project.route.segments[1].kilometerIntervalKm,10*markerUnitKilometers('mi'));
  assert.equal(ctx.project.route.trainSegments[1].kilometerIntervalKm,2*markerUnitKilometers('mi'));
  ctx.project=JSON.parse(JSON.stringify(ctx.project));
  assert.equal(ctx.kilometerSettings().unit,'mi');
  setMarkerDistanceUnit(ctx.project,'km');
  assert.ok(Math.abs(ctx.kilometerSettings().intervalKm-5)<1e-10);
  assert.ok(Math.abs(ctx.project.route.segments[1].kilometerIntervalKm-10)<1e-10);
  assert.ok(Math.abs(ctx.project.route.trainSegments[1].kilometerIntervalKm-2)<1e-10);
  assert.equal(ctx.kilometerSettings().referenceDistanceKm,42.195);
  assert.equal(JSON.stringify(ctx.project.route.coordinates),points);
  assert.equal(fixture('single',{unit:'invalid'}).kilometerSettings().unit,'km');
  assert.equal(formatMarkerDistance(MILE_IN_METERS/2,'mi'),'0,5 mi');
});

test('mile interval controls edit and reload miles while keeping the legacy storage and reference distances in km',()=>{
  const ctx=fixture('single',{enabled:true,unit:'mi',intervalKm:MILE_IN_METERS/1000,referenceDistanceKm:42.195});
  const nodes=new Map(),$=id=>{if(!nodes.has(id))nodes.set(id,{nextElementSibling:{}});return nodes.get(id);};
  const labels=[{},{}];
  Object.assign(ctx,{$,formatMarkerDistance,currentTime:0,renderRouteModeControls(){},renderTrailTrainControls(){}});
  ctx.document.querySelectorAll=()=>labels;
  vm.runInContext(functionLine('formatKilometerInterval')+'\n'+functionLine('renderKilometerControls')+'\n'+source.split('\n').find(line=>line.startsWith("$('trace-kilometers-interval').oninput=")),ctx);
  ctx.renderKilometerControls();
  assert.equal($('trace-distance-unit').value,'mi');
  assert.equal($('trace-kilometers-interval').value,'1');
  assert.equal($('trace-kilometers-interval').nextElementSibling.value,'1 mi');
  assert.ok(labels.every(label=>label.textContent==='mi'));
  const input=$('trace-kilometers-interval');input.value='5';input.oninput({target:input});
  assert.equal(ctx.kilometerSettings().intervalKm,5*markerUnitKilometers('mi'));
  assert.equal(input.nextElementSibling.value,'5 mi');
  ctx.project=JSON.parse(JSON.stringify(ctx.project));ctx.renderKilometerControls();
  assert.equal(input.value,'5');assert.equal($('trace-reference-distance').value,'42,195');
});

test('mile markers on multiple disciplines start at each sport and train intervals retain the full miles range',()=>{
  const factor=markerUnitKilometers('mi');
  const segments=[0,1,2].map(index=>({id:`tri-${index}`,coordinates:[{lat:45,lng:6+index,distanceM:0},{lat:45.1,lng:6+index,distanceM:4*MILE_IN_METERS}],
    totalDistanceM:4*MILE_IN_METERS,startDistanceM:index*4*MILE_IN_METERS,kilometerMarkersEnabled:true,kilometerIntervalKm:2*factor}));
  const ctx=vm.createContext({project:{route:{totalDistanceM:12*MILE_IN_METERS}},kilometerSettings:()=>({unit:'mi'}),
    isCityTour:()=>false,isTriathlon:()=>true,routePoints:()=>segments[0].coordinates,triathlonSegmentsWithOffsets:()=>segments,
    positionAtDistance,formatMarkerDistance,timeAtRouteDistance:distance=>distance/100});
  vm.runInContext(functionLine('kilometerMarkerPositions'),ctx);
  const markers=ctx.kilometerMarkerPositions();
  assert.deepEqual(Array.from(markers,marker=>marker.label),['2 mi','4 mi','2 mi','4 mi','2 mi','4 mi']);
  assert.ok(Math.abs(markers[2].distanceM-6*MILE_IN_METERS)<1e-8);
  assert.ok(Math.abs(markers[2].arrivalAtSec-6*MILE_IN_METERS/100)<1e-8);
  const train=normalizeTrailTrain([{}, {kilometerIntervalKm:100*factor}, {}],false,'mi');
  assert.equal(train[1].kilometerIntervalKm,100*factor);
  const reopened=normalizeTrailTrain(JSON.parse(JSON.stringify(train)),false,'mi');
  assert.equal(reopened[1].kilometerIntervalKm,100*factor);
});

test('trail-train kilometer markers start at the trail and retain their settings after reload',()=>{
  const tracks=[
    {coordinates:[{lat:45,lng:6},{lat:45,lng:6.02}],durationSec:12,kilometerMarkersEnabled:true},
    {coordinates:[{lat:45,lng:6.02},{lat:45,lng:6.06}],durationSec:60,kilometerMarkersEnabled:true,kilometerIntervalKm:1},
    {coordinates:[{lat:45,lng:6.06},{lat:45,lng:6}],durationSec:20,kilometerMarkersEnabled:true},
  ];
  for(const outbound of [false,true]){
    const segments=normalizeTrailTrain(JSON.parse(JSON.stringify(tracks)),outbound);
    assert.deepEqual(segments.map(segment=>segment.kilometerMarkersEnabled),[false,true,false]);
    const schedule=trailTrainSchedule(segments,1),stage=schedule.stages.find(entry=>entry.segmentIndex===1);
    let offset=0;
    const withOffsets=segments.map((segment,index)=>{const startDistanceM=offset;offset+=segment.enabled?segment.totalDistanceM:0;return {...segment,id:`tri-${index}`,startDistanceM,endDistanceM:offset,totalDistanceM:segment.enabled?segment.totalDistanceM:0}});
    const ctx=vm.createContext({
      project:{route:{totalDistanceM:offset,style:{strokeColor:'#aaa'}}},isCityTour:()=>false,isTriathlon:()=>true,
      kilometerSettings:()=>({}),routePoints:()=>segments[1].coordinates,triathlonSegmentsWithOffsets:()=>withOffsets,
      timeAtRouteDistance:distance=>timeAtStagedDistance(schedule.stages,distance),positionAtDistance,formatMarkerDistance,
    });
    vm.runInContext(functionLine('kilometerMarkerPositions'),ctx);
    const markers=ctx.kilometerMarkerPositions();
    assert.equal(markers.length,3);
    assert.deepEqual(Array.from(markers,marker=>marker.label),['1 km','2 km','3 km']);
    assert.ok(markers.every(marker=>marker.id.startsWith('tri-1-')));
    assert.ok(Math.abs(markers[0].arrivalAtSec-(stage.startAtSec+60*1000/segments[1].totalDistanceM))<1e-8);
    segments[1].kilometerIntervalKm=2;
    const reopened=normalizeTrailTrain(JSON.parse(JSON.stringify(segments)),outbound);
    assert.equal(reopened[1].kilometerMarkersEnabled,true);
    assert.equal(reopened[1].kilometerIntervalKm,2);
  }
  assert.equal(normalizeTrailTrain([{}, {}, {}])[1].kilometerMarkersEnabled,false);
});

test('station POIs migrate legacy names once and remain editable after reload or deletion',()=>{
  for(const outbound of [false,true]){
    const tracks=Array.from({length:3},(_,index)=>({coordinates:[{lat:45,lng:6+index*.1},{lat:45,lng:6.01+index*.1}],durationSec:10}));
    const segments=normalizeTrailTrain(tracks,outbound),schedule=trailTrainSchedule(segments,1);
    const ctx=vm.createContext({
      project:{durationSec:120,route:{mode:'trail-train',trainStationNames:{A:'Paris',B:'Lyon',C:'Grenoble'}},pois:[{id:'existing',name:'POI existant'}]},
      isTrailTrain:()=>true,ensureTrailTrainSegments:()=>segments,triathlonTiming:()=>schedule,
      trailTrainStations,clamp,nearestRouteAltitude:()=>0,cityTourSettings:()=>({defaultDwellSec:5}),crypto,
    });
    const start=source.indexOf('function createTrailTrainStationPois('),end=source.indexOf('\nfunction notice(',start);
    ctx.normalizePoiServiceType=normalizePoiServiceType;
    ctx.normalizePoiElevation=normalizePoiElevation;
    vm.runInContext(functionLine('normalizePoi')+'\n'+source.slice(start,end),ctx);
    assert.equal(ctx.ensureTrailTrainStationPois(),true);
    assert.equal(ctx.project.pois[0].name,'POI existant');
    const created=ctx.project.pois.slice(1);
    assert.deepEqual(Array.from(created,p=>p.name),outbound?['Paris','Lyon','Lyon','Grenoble','Grenoble','Paris']:['Paris','Lyon','Lyon','Paris']);
    assert.equal(created[0].trainStationRole,outbound?'DÉPART · TRAIN':'DÉPART · TRAIL');
    assert.equal(created[0].popupStartAtSec,0);
    assert.equal(created[0].popupEndAtSec,4);
    assert.equal(created[0].position.lng,segments[outbound?0:1].coordinates[0].lng);
    created[0].name='Ma gare';created[0].fontSizePx=35;created[0].position.lat=44;
    ctx.project.pois.splice(2,1);
    ctx.project=JSON.parse(JSON.stringify(ctx.project));
    assert.equal(ctx.ensureTrailTrainStationPois(),false);
    assert.equal(ctx.project.pois[1].name,'Ma gare');
    assert.equal(ctx.project.pois[1].fontSizePx,35);
    assert.equal(ctx.project.pois[1].position.lat,44);
    assert.equal(ctx.project.pois.length,created.length);
    assert.equal(ctx.createTrailTrainStationPois(),created.length);
  }
});

test('station POIs wait until every enabled track is loaded',()=>{
  const segments=normalizeTrailTrain([{}, {coordinates:[{lat:45,lng:6},{lat:45,lng:6.01}]}, {}]);
  const ctx=vm.createContext({project:{route:{},pois:[]},isTrailTrain:()=>true,ensureTrailTrainSegments:()=>segments,trailTrainStations,triathlonTiming:()=>trailTrainSchedule(segments)});
  const start=source.indexOf('function createTrailTrainStationPois('),end=source.indexOf('\nfunction notice(',start);
  vm.runInContext(source.slice(start,end),ctx);
  assert.equal(ctx.ensureTrailTrainStationPois(),false);
  assert.equal(ctx.project.pois.length,0);
  assert.equal(ctx.project.route.trainStationPoisInitialized,undefined);
});

test('triathlon transition markers show the correct sport symbols and accessible labels',()=>{
  const transitions=[
    {id:'swim-bike',previousIndex:0,nextIndex:1,position:{lat:45,lng:6},previousColor:'#00aaff',nextColor:'#ffff00'},
    {id:'bike-run',previousIndex:1,nextIndex:2,position:{lat:45,lng:6.1},previousColor:'#ffff00',nextColor:'#ff0088'},
  ];
  const ctx=vm.createContext({
    Google3DAdapter:function(){},Map,Object,String,project:{},transitionStemLength,verticalMapLinePath:undefined,
    isTriathlon:()=>true,isTrailTrain:()=>false,triathlonTiming:()=>({transitions}),triathlonAltitudeOffset:index=>[0,1.5,7][index],
    TRIATHLON_DEFAULTS:[{label:'Natation'},{label:'Vélo'},{label:'Course à pied'}],
    document:{createElement:()=>new NodeDouble(),createElementNS:()=>new NodeDouble()},
  });
  const start=source.indexOf('Google3DAdapter.prototype.clearTransitionMarkers=');
  const end=source.indexOf('Google3DAdapter.prototype.syncKilometerMarkers=',start);
  vm.runInContext(functionLine('verticalMapLinePath')+'\n'+source.slice(start,end)+';adapter=new Google3DAdapter();',ctx);
  ctx.adapter.lib={MarkerElement:NodeDouble,Polyline3DElement:NodeDouble};ctx.adapter.syncTransitionMarkers();
  for(const [id,title,circleCounts] of [['swim-bike','Natation vers Vélo',[1,0,3]],['bike-run','Vélo vers Course à pied',[3,0,1]]]){
    const marker=ctx.adapter.transitionNodes.get(id).marker;
    const icons=marker.children[0].children[0].children[0];
    assert.equal(marker.position.altitude,id==='swim-bike'?.5:2);
    assert.equal(marker.title,title);
    assert.equal(icons.attributes['aria-label'],title);
    assert.equal(icons.children.length,3);
    assert.deepEqual(Array.from(icons.children,svg=>svg.children.filter(child=>child.attributes.cx!==undefined).length),circleCounts);
  }
  const previousT1=ctx.adapter.transitionNodes.get('swim-bike').marker,previousLine=ctx.adapter.transitionNodes.get('swim-bike').line;
  assert.equal(previousT1.children[0].children.length,1); // No fixed CSS stem below the panel.
  assert.equal(previousLine.path[0].altitude,0);
  ctx.project.traceAppearance={transitionHeightsM:{t1:125,t2:45}};ctx.adapter.syncTransitionMarkers();
  assert.equal(previousT1.removed,true);assert.equal(previousLine.removed,true);
  assert.equal(ctx.adapter.transitionNodes.get('swim-bike').marker.position.altitude,125);
  assert.equal(ctx.adapter.transitionNodes.get('bike-run').marker.position.altitude,45);
  const t2=ctx.adapter.transitionNodes.get('bike-run').marker;
  ctx.project=JSON.parse(JSON.stringify(ctx.project));ctx.project.traceAppearance.transitionHeightsM.t1=200;ctx.adapter.syncTransitionMarkers();
  assert.equal(ctx.adapter.transitionNodes.get('swim-bike').marker.position.altitude,200);
  assert.deepEqual(ctx.adapter.transitionNodes.get('bike-run').marker.position,t2.position);
  assert.equal(ctx.adapter.transitionNodes.get('bike-run').marker.altitudeMode,'RELATIVE_TO_GROUND');
  ctx.project.traceAppearance.transitionStemLengthsM={t1:0,t2:80};ctx.adapter.syncTransitionMarkers();
  const ground=ctx.adapter.transitionNodes.get('swim-bike'),raised=ctx.adapter.transitionNodes.get('bike-run');
  assert.equal(ground.marker.position.altitude,0);assert.equal(ground.line,null);assert.equal(ground.parts.length,1);
  assert.equal(raised.line.path[0].altitude,1.5);assert.equal(raised.line.path[1].altitude,81.5);
  assert.equal(raised.marker.position,raised.line.path[1]);assert.equal(raised.parts.length,2);
  assert.equal(raised.line.path[0].lat,transitions[1].position.lat);
  const appended=[];ctx.isCityTour=()=>false;ctx.adapter.map={append:node=>appended.push(node)};raised.visible=true;
  vm.runInContext(source.split('\n').find(line=>line.startsWith('Google3DAdapter.prototype.reattachOverlays=')),ctx);
  ctx.adapter.reattachOverlays();assert.ok(appended.includes(raised.line));assert.ok(appended.includes(raised.marker));
  ctx.adapter.clearTransitionMarkers();assert.equal(raised.line.removed,true);assert.equal(raised.marker.removed,true);assert.equal(ctx.adapter.transitionNodes.size,0);

});
