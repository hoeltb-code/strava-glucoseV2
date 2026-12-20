import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {clamp, routeLowerBound} from '../static/js/gps-3d-core.js';
import {triathlonElevationState} from '../static/js/gps-3d-elevation-profile.js';

const points = altitudes => altitudes.map((altitude, index) => ({distanceM:index*500, altitude}));
function fixture(){
  const segments=[
    {index:0,sport:'swim',label:'Natation',color:'#20BCEB',startDistanceM:0,coordinates:points([10,50,-10]),referenceDistanceKm:1.5},
    {index:1,sport:'bike',label:'Vélo',color:'#F9D423',startDistanceM:1000,coordinates:points([100,200,100]),referenceDistanceKm:2},
    {index:2,sport:'run',label:'Course à pied',color:'#FF4D8D',startDistanceM:2000,coordinates:points([50,150,250])},
  ];
  const timing={stages:segments.map((segment,index)=>({segmentIndex:index,startAtSec:index*12,endAtSec:index*12+10})),transitions:[{previousIndex:0,startAtSec:10,endAtSec:12},{previousIndex:1,startAtSec:22,endAtSec:24}]};
  return {segments,timing};
}
test('triathlon profile switches by timeline, resets distance at sport boundaries and seeks backwards',()=>{
  const {segments,timing}=fixture(),state=(time,distance)=>triathlonElevationState(segments,timing,time,distance);
  assert.equal(state(-1,0).sport,'swim');
  assert.equal(state(10,1000).sport,'swim');assert.equal(state(11.99,1000).distanceM,1000);
  assert.equal(state(12,1000).sport,'bike');assert.equal(state(12,1000).distanceM,0);
  assert.equal(state(18,1500).distanceM,500);
  assert.equal(state(23,2000).sport,'bike');
  assert.equal(state(24,2000).sport,'run');assert.equal(state(24,2000).distanceM,0);
  assert.equal(state(40,5000).distanceM,1000);
  assert.equal(state(5,500).sport,'swim');
});
test('swimming is a flat display using a stable reference without changing the imported elevations',()=>{
  const {segments,timing}=fixture(),before=JSON.stringify(segments);
  const first=triathlonElevationState(segments,timing,1,100),next=triathlonElevationState(segments,timing,8,800);
  assert.equal(first.flat,true);assert.equal(first.altitudeUnknown,false);
  assert.deepEqual(first.points,[{distanceM:0,altitude:10},{distanceM:1000,altitude:10}]);
  assert.equal(first.points,next.points);assert.equal(JSON.stringify(segments),before);
  assert.equal(triathlonElevationState(segments,timing,16,1400).points,segments[1].coordinates);
});
test('swimming without altitude still has a schematic flat profile and no invented altitude reading',()=>{
  const {segments,timing}=fixture();segments[0].coordinates=points([undefined,undefined,undefined]);
  const state=triathlonElevationState(segments,timing,5,500);
  assert.equal(state.flat,true);assert.equal(state.altitudeUnknown,true);
  assert.equal(state.points[0].altitude,state.points[1].altitude);
  assert.equal(triathlonElevationState([],timing,1,0),null);
});

function actualHud(){
  const source=readFileSync(new URL('../static/js/gps-3d-studio.js',import.meta.url),'utf8');
  const section=(start,end)=>source.slice(source.indexOf(start),source.indexOf(end,source.indexOf(start)));
  const nodes=new Map();
  const $=id=>{
    if(!nodes.has(id))nodes.set(id,{style:{values:{},setProperty(key,value){this.values[key]=value;}},classList:{contains:()=>true,toggle(){}},attributes:{},setAttribute(key,value){this.attributes[key]=value;},nextElementSibling:{},clientWidth:360});
    return nodes.get(id);
  };
  const {segments,timing}=fixture();
  const settings={enabled:true,countersOnly:false,showDistance:true,showGain:true,showAltitude:true,xPercent:50,yPercent:71,widthPercent:65,heightPercent:15,fontSizePercent:100,backgroundTransparencyPercent:25};
  const context=vm.createContext({$,clamp,routeLowerBound,triathlonElevationState,settings,currentTime:0,
    project:{route:{mode:'triathlon',style:{strokeColor:'#ffffff'}}},
    elevationProfileCache:new WeakMap(),routeGainCache:new WeakMap(),elevationProfileSettings:()=>settings,
    triathlonSegmentsWithOffsets:()=>segments,triathlonTiming:()=>timing,
    routePoints:()=>segments.flatMap(segment=>segment.coordinates),kilometerSettings:()=>({referenceDistanceKm:999}),displayedRouteGainAtDistance:()=>9999,renderElevationProfileSparkle(){}});
  vm.runInContext([
    section('const ELEVATION_PROFILE_COUNTERS=','\n'),
    section('function elevationProfileAltitudeAtDistance(','\nfunction colorWithOpacity('),
    section('function elevationProfileSource(','\nfunction renderTimeline('),
    section('function renderElevationProfileControls(','\nfunction '),
  ].join('\n'),context);
  return {$,context,segments,settings,render(time,distance){context.currentTime=time;context.renderElevationProfileHud(distance);}};
}
test('the actual triathlon HUD changes profile, color, distance and gain at each discipline',()=>{
  const {$,context,segments,render}=actualHud(),before=JSON.stringify(segments);
  context.renderElevationProfileControls();assert.equal($('elevation-profile-settings').hidden,false);assert.equal($('elevation-profile-triathlon-hint').hidden,false);
  render(5,500);
  assert.equal($('elevation-profile-hud').hidden,false);assert.equal($('elevation-profile-discipline').textContent,'Natation · profil à plat');
  assert.equal($('elevation-profile-distance').textContent,'0,8');assert.equal($('elevation-profile-gain').textContent,'0');assert.equal($('elevation-profile-altitude').textContent,'10');
  assert.equal($('elevation-profile-altitude-label').textContent,'ALTITUDE DE RÉFÉRENCE');
  const flatPath=$('elevation-profile-line').attributes.d;
  render(11,1000);assert.equal($('elevation-profile-discipline').textContent,'Natation · profil à plat');
  render(12,1000);assert.equal($('elevation-profile-discipline').textContent,'Vélo');assert.equal($('elevation-profile-distance').textContent,'0,0');assert.equal($('elevation-profile-gain').textContent,'0');
  render(17,1500);assert.equal($('elevation-profile-altitude').textContent,'200');assert.equal($('elevation-profile-gain').textContent,'100');assert.equal($('elevation-profile-distance').textContent,'1,0');
  assert.equal($('elevation-profile-hud').style.values['--profile-color'],'#F9D423');assert.notEqual($('elevation-profile-line').attributes.d,flatPath);
  render(29,2500);assert.equal($('elevation-profile-discipline').textContent,'Course à pied');assert.equal($('elevation-profile-altitude').textContent,'150');assert.equal($('elevation-profile-gain').textContent,'100');assert.equal($('elevation-profile-distance').textContent,'0,5');
  render(5,500);assert.equal($('elevation-profile-line').attributes.d,flatPath);assert.equal($('elevation-profile-gain').textContent,'0');
  assert.equal(JSON.stringify(segments),before);
});
test('the flat swimming HUD handles missing altitude, counters-only mode, disabling and project reloads',()=>{
  const {$,context,segments,settings,render}=actualHud();segments[0].coordinates=points([undefined,undefined,undefined]);
  render(5,500);assert.equal($('elevation-profile-chart').hidden,false);assert.equal($('elevation-profile-altitude').textContent,'—');assert.equal($('elevation-profile-min').textContent,'—');assert.equal($('elevation-profile-gain').textContent,'0');
  settings.countersOnly=true;render(5,500);assert.equal($('elevation-profile-chart').hidden,true);assert.equal($('elevation-profile-hud').hidden,false);
  settings.enabled=false;render(5,500);assert.equal($('elevation-profile-hud').hidden,true);
  settings.enabled=true;context.project=JSON.parse(JSON.stringify(context.project));render(17,1500);assert.equal($('elevation-profile-hud').hidden,false);assert.equal($('elevation-profile-altitude').textContent,'200');
  context.project.route.mode='comparison';context.renderElevationProfileControls();render(17,1500);assert.equal($('elevation-profile-settings').hidden,true);assert.equal($('elevation-profile-hud').hidden,true);
});
