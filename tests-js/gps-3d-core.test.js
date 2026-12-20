import test from'node:test';import assert from'node:assert/strict';import{haversine,parseTime,normalizeRoute,projectPoint,buildAnchors,buildCityTourSchedule,distanceAtTime,stagedDistanceAtTime,timeAtStagedDistance,buildPhysioMetrics,movingPaceRange,physioAtDistance,positionAtDistance,shortestHeading,cameraPlanAt,evaluateCameraKeyframes,smoothCameraPose,rollForTurn,normalizeTranscription,buildSubtitleCues}from'../static/js/gps-3d-core.js';
import {normalizeTrailTrain,trailTrainSchedule,trailTrainPosition,trailTrainTimeAtDistance,trailTrainCameraPlan,trailTrainGaps,trailTrainStations} from '../static/js/gps-3d-trail-train.js';
import {applyCameraMotion,composeCameraPose,planFollowingCamera,triathlonCameraSegment,CAMERA_FOLLOW_LEAD_SEC} from '../static/js/gps-3d-camera-motion.js';
const route=normalizeRoute([{lat:0,lng:0},{lat:0,lng:.1},{lat:0,lng:.2}]);
test('timecodes mm:ss.s',()=>{assert.equal(parseTime('01:05'),65);assert.equal(parseTime('00:34.5'),34.5)});
test('city tour follows timeline times and preserves two seconds of travel',()=>{const first={id:'a',cityAtSec:10,cityDwellSec:5},tooSoon={id:'b',cityAtSec:12,cityDwellSec:4},later={id:'c',cityAtSec:30,cityDwellSec:6},schedule=buildCityTourSchedule([later,tooSoon,first],60,5,2);assert.deepEqual(schedule.map(entry=>entry.poi.id),['a','b','c']);assert.deepEqual(schedule.map(entry=>entry.arrivalAtSec),[10,17,30]);assert.deepEqual(schedule.map(entry=>entry.holdEndAtSec),[15,21,36])});
test('trace progression is linear and ignores POI timing or position',()=>{const project={route:{traceStartAtSec:12,traceFinishAtSec:108,totalDistanceM:10000},pois:[{id:'col',arrivalAtSec:90,routeAnchor:{distanceAlongRouteM:3000}},{id:'sommet',arrivalAtSec:20,routeAnchor:{distanceAlongRouteM:7000}}]};const{anchors,errors}=buildAnchors(project);assert.deepEqual(errors,[]);assert.equal(anchors.length,2);assert.equal(distanceAtTime(anchors,60),5000);assert.equal(distanceAtTime(anchors,5),0);assert.equal(distanceAtTime(anchors,200),10000)});
test('triathlon stages progress independently and freeze during transitions',()=>{const stages=[{startAtSec:1,endAtSec:18,startDistanceM:0,endDistanceM:2000},{startAtSec:20,endAtSec:113.5,startDistanceM:2000,endDistanceM:88000},{startAtSec:115.5,endAtSec:175,startDistanceM:88000,endDistanceM:109000}];assert.equal(stagedDistanceAtTime(stages,1),0);assert.equal(stagedDistanceAtTime(stages,9.5),1000);assert.equal(stagedDistanceAtTime(stages,19),2000);assert.equal(stagedDistanceAtTime(stages,66.75),45000);assert.equal(stagedDistanceAtTime(stages,114.5),88000);assert.equal(stagedDistanceAtTime(stages,175),109000);assert.equal(timeAtStagedDistance(stages,45000),66.75)});
test('trail and train keep independent durations and jump between disconnected GPX tracks',()=>{
 const coordinates=lng=>[{lat:45,lng},{lat:45,lng:lng+.01}];
 const segments=normalizeTrailTrain([{coordinates:coordinates(1),durationSec:5},{coordinates:coordinates(2),durationSec:10},{coordinates:coordinates(4),durationSec:20}]);
 const schedule=trailTrainSchedule(segments,1);
 assert.deepEqual(schedule.stages.map(stage=>[stage.segmentIndex,stage.startAtSec,stage.endAtSec]),[[1,1,11],[2,13,33]]);
 assert.equal(trailTrainPosition(segments,schedule,12).point.lng,2.01);
 assert.equal(trailTrainPosition(segments,schedule,13).point.lng,4);
 assert.ok(trailTrainGaps(segments)[0].distanceM>100000);
 assert.deepEqual(trailTrainStations(segments,schedule).map(station=>station.label),['GARE A','GARE B','GARE B','GARE A']);
});
test('optional outbound train and reversed track survive a project JSON round trip',()=>{
 const route=[{lat:45,lng:6},{lat:45,lng:6.01}];
 const segments=normalizeTrailTrain([{coordinates:route,durationSec:7},{coordinates:[...route].reverse(),durationSec:9},{coordinates:route,durationSec:11}],true);
 const restored=normalizeTrailTrain(JSON.parse(JSON.stringify(segments)),true),schedule=trailTrainSchedule(restored,0);
 assert.deepEqual(schedule.stages.map(stage=>[stage.segmentIndex,stage.startAtSec,stage.endAtSec]),[[0,0,7],[1,9,18],[2,20,31]]);
 assert.equal(restored[1].coordinates[0].lng,6.01);
 assert.equal(restored[1].coordinates.at(-1).lng,6);
 assert.deepEqual(trailTrainStations(restored,schedule).map(station=>station.label),['GARE A','GARE B','GARE C','GARE A']);
});
test('train acceleration and braking stay synchronized with distance while trail remains linear',()=>{
 const coordinates=lng=>[{lat:45,lng},{lat:45,lng:lng+.1}];
 const segments=normalizeTrailTrain([0,1,2].map(lng=>({coordinates:coordinates(lng),durationSec:20})),true);
 const schedule=trailTrainSchedule(segments,1);
 for(const stage of schedule.stages){
  const segment=segments[stage.segmentIndex];
  for(const fraction of [.1,.25,.5,.75,.9]){
   const time=stage.startAtSec+20*fraction,state=trailTrainPosition(segments,schedule,time);
   const expected=segment.sport==='trail'?fraction:fraction*fraction*(3-2*fraction);
   assert.ok(Math.abs(state.localDistanceM/segment.totalDistanceM-expected)<1e-10);
   assert.ok(Math.abs(trailTrainTimeAtDistance(segments,schedule,state.distanceM)-time)<1e-7);
   assert.ok(Math.abs(state.point.lng-(segment.coordinates[0].lng+.1*expected))<1e-8);
  }
 }
});
test('train camera moves continuously across joined and distant tracks with two or three stages',()=>{
 for(const outbound of [false,true])for(const gap of [0,1]){
  const segments=normalizeTrailTrain([0,1,2].map(index=>({coordinates:[{lat:45,lng:index*(.1+gap)},{lat:45,lng:index*(.1+gap)+.1}],durationSec:10})),outbound);
  const schedule=trailTrainSchedule(segments,1);
  for(const transition of schedule.transitions){
   for(const time of [transition.startAtSec,transition.endAtSec]){
    const before=trailTrainCameraPlan(segments,schedule,time-1e-5),after=trailTrainCameraPlan(segments,schedule,time+1e-5);
    assert.ok(Math.abs(before.target.lng-after.target.lng)<1e-5);
    assert.ok(Math.abs(before.target.lat-after.target.lat)<1e-5);
    assert.ok(Math.abs(shortestHeading(before.heading,after.heading)-before.heading)<.01);
    assert.ok(Math.abs(before.range-after.range)<.01);
   }
   const start=trailTrainCameraPlan(segments,schedule,transition.startAtSec),middle=trailTrainCameraPlan(segments,schedule,(transition.startAtSec+transition.endAtSec)/2),end=trailTrainCameraPlan(segments,schedule,transition.endAtSec);
   assert.ok(Math.abs(middle.target.lng-(start.target.lng+end.target.lng)/2)<1e-8);
  }
 }
});
test('station names survive JSON',()=>{
 const tracks=[0,1,2].map(lng=>({coordinates:[{lat:45,lng},{lat:45,lng:lng+.01}],durationSec:10}));
 const names={A:'  Paris  ',B:'Lyon',C:'Grenoble'};
 for(const outbound of [false,true]){
  const saved=JSON.parse(JSON.stringify({tracks,names})),segments=normalizeTrailTrain(saved.tracks,outbound);
  const labels=trailTrainStations(segments,trailTrainSchedule(segments),saved.names).map(station=>station.label);
  assert.deepEqual(labels,outbound?['Paris','Lyon','Lyon','Grenoble','Grenoble','Paris']:['Paris','Lyon','Lyon','Paris']);
 }
});
test('physio metrics use a trailing 20 second window and interpolate by route distance',()=>{const metrics=buildPhysioMetrics([{elapsedSec:0,sourceDistanceM:0,routeDistanceM:0,altitude:100,heartRate:120,cadenceSpm:160,speedMps:2,moving:true},{elapsedSec:10,sourceDistanceM:30,routeDistanceM:35,altitude:102,heartRate:130,cadenceSpm:164,speedMps:3,moving:true},{elapsedSec:20,sourceDistanceM:80,routeDistanceM:90,altitude:110,heartRate:140,cadenceSpm:168,speedMps:5,moving:true}],20);assert.equal(metrics[2].speedMps,4);assert.equal(metrics[2].paceSecPerKm,250);assert.equal(metrics[2].verticalSpeedMph,1800);const middle=physioAtDistance(metrics,62.5);assert.equal(middle.elapsedSec,15);assert.equal(middle.sourceDistanceM,55);assert.ok(middle.heartRate>130&&middle.heartRate<140)});
test('physio metrics support independent smoothing windows',()=>{const samples=[{elapsedSec:0,sourceDistanceM:0,routeDistanceM:0,altitude:100,heartRate:110,cadenceSpm:150,speedMps:2},{elapsedSec:10,sourceDistanceM:30,routeDistanceM:30,altitude:102,heartRate:130,cadenceSpm:164,speedMps:3},{elapsedSec:20,sourceDistanceM:80,routeDistanceM:80,altitude:110,heartRate:170,cadenceSpm:180,speedMps:5}],metrics=buildPhysioMetrics(samples,{pace:10,vertical:20,heart:10,cadence:20}),last=metrics.at(-1);assert.equal(last.paceSecPerKm,200);assert.equal(last.verticalSpeedMph,1800);assert.equal(last.heartRate,150);assert.equal(last.cadenceSpm,(150+164+180)/3)});
test('physio interpolation keeps cumulative elevation gain and power fluid',()=>{const sample=physioAtDistance([{routeDistanceM:0,cumulativeGainM:0,powerWatts:180},{routeDistanceM:100,cumulativeGainM:24,powerWatts:260}],50);assert.equal(sample.cumulativeGainM,12);assert.equal(sample.powerWatts,220)});
test('pace scale ignores stopped time over the configured rolling window',()=>{const range=movingPaceRange([{elapsedSec:0,sourceDistanceM:0,paceSecPerKm:240,moving:true},{elapsedSec:300,sourceDistanceM:1000,paceSecPerKm:300,moving:true},{elapsedSec:600,sourceDistanceM:1000,paceSecPerKm:3600,moving:false},{elapsedSec:601,sourceDistanceM:1000,paceSecPerKm:null,moving:true},{elapsedSec:900,sourceDistanceM:2000,paceSecPerKm:299,moving:true}],600);assert.equal(range.min,240);assert.equal(range.max,300);assert.equal(range.windowSec,600)});
test('pace scale maximum follows the selected smoothing duration',()=>{const samples=[{elapsedSec:0,sourceDistanceM:0,paceSecPerKm:240,moving:true},{elapsedSec:120,sourceDistanceM:400,paceSecPerKm:300,moving:true},{elapsedSec:240,sourceDistanceM:600,paceSecPerKm:600,moving:true}];assert.equal(movingPaceRange(samples,120).max,600);assert.equal(movingPaceRange(samples,240).max,400)});
test('invalid trace timing is rejected independently from POIs',()=>{const p={route:{traceStartAtSec:100,traceFinishAtSec:20,totalDistanceM:1000},pois:[]};assert.ok(buildAnchors(p).errors.some(error=>error.includes('Horaire')))});
test('projection handles zero length and returns passage candidates',()=>{const r=normalizeRoute([{lat:45,lng:6},{lat:45,lng:6},{lat:45,lng:6.01}]);const c=projectPoint(r.points,{lat:45,lng:6.005});assert.ok(c[0].distanceToRouteM<2);assert.ok(c.length>=1)});
test('position is interpolated by cumulative distance',()=>{const p=positionAtDistance(route.points,route.totalDistanceM/2);assert.ok(Math.abs(p.lng-.1)<1e-9)});
test('empty route elevations stay missing instead of becoming sea-level zero',()=>{const normalized=normalizeRoute([{lat:45,lng:6,altitude:''},{lat:45,lng:6.01,altitude:null},{lat:45,lng:6.02}]);assert.ok(normalized.points.every(point=>point.altitude===undefined))});
test('heading crosses 360 by shortest path',()=>{assert.equal(shortestHeading(359,1),361);assert.equal(shortestHeading(1,359),-1)});
test('camera follows the smoothed route direction deterministically',()=>{const noisy=normalizeRoute([{lat:45,lng:6,altitude:100},{lat:45.0002,lng:6.001,altitude:105},{lat:44.9998,lng:6.002,altitude:110},{lat:45,lng:6.003,altitude:115}]);const a=cameraPlanAt(noisy.points,noisy.totalDistanceM/2,12,{auto:true,lookAheadM:100,smoothingM:180,floatDeg:0,tilt:60,range:1000});const b=cameraPlanAt(noisy.points,noisy.totalDistanceM/2,12,{auto:true,lookAheadM:100,smoothingM:180,floatDeg:0,tilt:60,range:1000});assert.deepEqual(a,b);assert.ok(a.heading>70&&a.heading<110);assert.ok(a.tilt>60)});
test('camera float is bounded and seek-safe',()=>{const a=cameraPlanAt(route.points,1000,9,{auto:false,heading:350,tilt:65,range:2000,floatDeg:2,floatPeriodSec:8});const b=cameraPlanAt(route.points,1000,9,{auto:false,heading:350,tilt:65,range:2000,floatDeg:2,floatPeriodSec:8});assert.deepEqual(a,b);assert.ok(a.range>1900&&a.range<2100);assert.ok(a.tilt>=64&&a.tilt<=66)});
test('camera target blends the current trace point with nearby 3D route context',()=>{const elevated=normalizeRoute([{lat:45,lng:6,altitude:1200},{lat:45,lng:6.01,altitude:1600},{lat:45.001,lng:6.02,altitude:2200},{lat:45.002,lng:6.03,altitude:1800}]),distance=elevated.totalDistanceM*.38,head=positionAtDistance(elevated.points,distance),camera=cameraPlanAt(elevated.points,distance,1,{auto:true,lookAheadM:650,smoothingM:900,floatDeg:0,tilt:60,range:1000});assert.notDeepEqual(camera.target,head);assert.ok(Math.abs(camera.target.lng-head.lng)<.002);assert.ok(camera.target.altitude>1200&&camera.target.altitude<2200)});
test('camera keyframes are exact and interpolate heading by shortest path',()=>{const base={range:1000,tilt:60,heading:350,target:{lat:0,lng:0}},frames=[{timeSec:10,altitudeM:2000,tilt:70,heading:10},{timeSec:20,altitudeM:3000,tilt:50,heading:90}];const at10=evaluateCameraKeyframes(base,frames,10),at20=evaluateCameraKeyframes(base,frames,20),middle=evaluateCameraKeyframes(base,frames,15);assert.equal(at10.range,2000);assert.equal(at10.heading,10);assert.equal(at20.tilt,50);assert.equal(middle.range,2500);assert.equal(middle.heading,50);assert.deepEqual(middle.target,base.target)});
test('camera keyframes change pose without overriding the live trace pivot',()=>{const base={range:1000,tilt:60,heading:350,target:{lat:1,lng:2,altitude:1400}},frames=[{timeSec:10,altitudeM:2000,tilt:70,heading:10,target:{lat:3,lng:4,altitude:10}},{timeSec:20,altitudeM:3000,tilt:50,heading:90,target:{lat:5,lng:8,altitude:30}}];assert.deepEqual(evaluateCameraKeyframes(base,frames,10).target,base.target);assert.deepEqual(evaluateCameraKeyframes(base,frames,20).target,base.target);assert.deepEqual(evaluateCameraKeyframes(base,frames,15).target,base.target);assert.equal(evaluateCameraKeyframes(base,frames,15).range,2500)});
test('camera motions alternate smoothly within limits and preserve keyframe priority',()=>{
 const base={heading:350,range:1000,tilt:60,target:{lat:1,lng:2}},settings={headingOffsetDeg:30,motion:{
  heading:{enabled:true,periodSec:20},altitude:{enabled:true,min:800,max:1200,periodSec:20},tilt:{enabled:true,min:50,max:70,periodSec:40}}};
 assert.deepEqual(applyCameraMotion(base,{},5),base);
 const start=applyCameraMotion(base,settings,0),opposite=applyCameraMotion(base,settings,10),end=applyCameraMotion(base,settings,20);
 assert.ok(Math.abs(start.range-1000)<1e-8 && Math.abs(start.tilt-60)<1e-8);
 assert.equal(start.heading,350);
 assert.equal(opposite.heading,290);
 assert.equal(end.heading,350);
 for(let t=0;t<=100;t+=.25){
  const pose=applyCameraMotion(base,settings,t);
  assert.ok(pose.range>=800-1e-8&&pose.range<=1200+1e-8);
  assert.ok(pose.tilt>=50-1e-8&&pose.tilt<=70+1e-8);
 }
 const zero=applyCameraMotion(base,{...settings,headingOffsetDeg:0},10);
 assert.equal(zero.heading,base.heading);
 const fixed=applyCameraMotion(base,{motion:{altitude:{enabled:true,min:900,max:900,periodSec:20}}},10);
 assert.equal(fixed.range,900);
 assert.equal(fixed.heading,base.heading);
 assert.equal(fixed.tilt,base.tilt);
 assert.deepEqual(applyCameraMotion(base,settings,13),applyCameraMotion(base,settings,13));
 const frame={timeSec:10,altitudeM:2400,tilt:80,heading:15};
 const keyframe=evaluateCameraKeyframes(opposite,[frame],10);
 assert.equal(keyframe.range,2400);
 assert.equal(keyframe.tilt,80);
 assert.equal(keyframe.heading,15);
});
test('camera inertia moves continuously without locking directly on target',()=>{const previous={target:{lat:45,lng:6,altitude:0},heading:350,tilt:60,range:1800},desired={target:{lat:46,lng:7,altitude:0},heading:10,tilt:70,range:2400},next=smoothCameraPose(previous,desired,1/60);assert.ok(next.target.lat>45&&next.target.lat<46);assert.ok(next.heading>350||next.heading<10);assert.ok(next.tilt>60&&next.tilt<70);assert.ok(next.range>1800&&next.range<2400)});
test('drone roll follows turn direction, crosses north correctly and stays bounded',()=>{assert.ok(rollForTurn(10,20,1)>0);assert.ok(rollForTurn(20,10,1)<0);assert.ok(rollForTurn(359,1,1)>0);assert.equal(rollForTurn(0,180,.01),-15);assert.equal(rollForTurn(10,20,0),0)});
test('transcription words are normalized and standalone punctuation is attached',()=>{const words=normalizeTranscription({segments:[{words:[{text:'Bonjour',start_time:0,end_time:.4},{text:' ',start_time:.4,end_time:.41},{text:',',start_time:.41,end_time:.42},{text:'le',start_time:.5,end_time:.6},{text:'monde',start_time:.7,end_time:1}]}]});assert.deepEqual(words.map(word=>word.text),['Bonjour,','le','monde']);assert.equal(words[0].endTime,.42)});
test('subtitle cues respect the selected word count and leave long silences empty',()=>{const words=[{text:'Un',startTime:0,endTime:.2},{text:'petit',startTime:.25,endTime:.5},{text:'test',startTime:.55,endTime:.8},{text:'ici',startTime:3,endTime:3.2}],cues=buildSubtitleCues(words,3);assert.equal(cues.length,2);assert.equal(cues[0].text,'Un petit test');assert.ok(Math.abs(cues[0].endTime-1.45)<1e-9);assert.equal(cues[1].startTime,3)});


test('camera points suspend all automatic variations and restore them after removal',()=>{
 const base={heading:350,range:1000,tilt:60,target:{lat:45,lng:6,altitude:1200}};
 const settings={headingOffsetDeg:30,motion:{enabled:true,heading:{enabled:true,periodSec:20},altitude:{enabled:true,min:800,max:1200,periodSec:20},tilt:{enabled:true,min:50,max:70,periodSec:40}}};
 const original=structuredClone(settings);
 const frames=[{timeSec:10,heading:15,tilt:80,altitudeM:2400},{timeSec:20,heading:55,tilt:65,altitudeM:1400}];
 for(const t of [0,5,10,15,20,25]){
  assert.deepEqual(composeCameraPose(base,settings,t,frames),evaluateCameraKeyframes(base,frames,t));
  assert.deepEqual(composeCameraPose(base,{headingOffsetDeg:-75,motion:{enabled:false}},t,frames),evaluateCameraKeyframes(base,frames,t));
 }
 assert.deepEqual(settings,original,'Variation settings stay unchanged when points exist');
 assert.equal(composeCameraPose(base,settings,10,frames).heading,15);
 assert.equal(composeCameraPose(base,settings,15,frames).heading,35);
 assert.notDeepEqual(composeCameraPose(base,settings,10,[]),base);
 assert.deepEqual(composeCameraPose(base,{...settings,motion:{...settings.motion,enabled:false}},10,[]),base);
 assert.deepEqual(composeCameraPose(base,{...settings,motion:{...settings.motion,enabled:undefined}},10,[]),base);
 assert.deepEqual(composeCameraPose(base,settings,15,frames),composeCameraPose(base,settings,15,frames),'Seeking is deterministic');
});


test('follow prediction offsets camera lag during accelerated playback without snapping',()=>{
 const points=normalizeRoute([{lat:45,lng:6},{lat:45.09,lng:6}]).points;
 const options={auto:true,tilt:68,range:1800,lookAheadM:100,smoothingM:2200,smoothingPoints:50,floatDeg:0};
 const speed=120; // metres per second of video
 let compensated=null,old=null,last=null;
 for(let i=0;i<=300;i++){
  const t=i/30, distance=speed*t, future=speed*(t+CAMERA_FOLLOW_LEAD_SEC);
  const desired=planFollowingCamera(points,distance,future,t,options);
  const previousDesired=planFollowingCamera(points,distance,distance,t,options,null,false);
  if(i===0){compensated=desired;old=previousDesired;continue;}
  const next=smoothCameraPose(compensated,desired,1/30,{centerTau:CAMERA_FOLLOW_LEAD_SEC});
  if(last)assert.ok(haversine(next.target,compensated.target)<speed/30*1.1,'Position advances smoothly');
  last=compensated;compensated=next;old=smoothCameraPose(old,previousDesired,1/30,{centerTau:CAMERA_FOLLOW_LEAD_SEC});
 }
 const head=positionAtDistance(points,1200);
 assert.ok(haversine(compensated.target,head)<12,'Predicted camera stays close to the progressing head');
 assert.ok(haversine(old.target,head)>100,'The uncompensated filter falls far behind');
 const stopped=planFollowingCamera(points,1000,1000,20,options);
 assert.equal(stopped.target.lat,positionAtDistance(points,1000).lat);
});

test('triathlon camera follows the current discipline, including transitions and backward seeks',()=>{
 const a=normalizeRoute([{lat:45,lng:6},{lat:45.01,lng:6}]);
 const b=normalizeRoute([{lat:45.01,lng:6},{lat:45,lng:6}]);
 const c=normalizeRoute([{lat:45,lng:6},{lat:45,lng:6.01}]);
 const segments=[a,b,c].map((route,index,all)=>({index,coordinates:route.points,totalDistanceM:route.totalDistanceM,startDistanceM:all.slice(0,index).reduce((sum,item)=>sum+item.totalDistanceM,0)}));
 const timing={stages:[{segmentIndex:0,startAtSec:1,endAtSec:10},{segmentIndex:1,startAtSec:12,endAtSec:20},{segmentIndex:2,startAtSec:22,endAtSec:30}],transitions:[{previousIndex:0,nextIndex:1,startAtSec:10,endAtSec:12},{previousIndex:1,nextIndex:2,startAtSec:20,endAtSec:22}]};
 const select=time=>triathlonCameraSegment(segments,timing,time);
 assert.equal(select(0).index,0);assert.equal(select(10.5).index,0);assert.equal(select(12).index,1);
 assert.equal(select(20.5).index,1);assert.equal(select(22).index,2);assert.equal(select(40).index,2);assert.equal(select(5).index,0);
 const opts={auto:true,tilt:68,range:1800,lookAheadM:650,smoothingM:2200,smoothingPoints:50,floatDeg:0};
 const bicycle=segments[1], atStart=planFollowingCamera([...a.points,...b.points],bicycle.startDistanceM,bicycle.startDistanceM+100,12,opts,bicycle);
 assert.ok(atStart.heading>165&&atStart.heading<195,`Bicycle points south: ${atStart.heading}`);
 assert.ok(atStart.target.lat<45.01,'The target advances on bicycle, not on the previous swim track');
 const swim=segments[0], nearEnd=swim.totalDistanceM-20;
 const boundary=planFollowingCamera(a.points,nearEnd,swim.totalDistanceM+500,9.9,opts,swim);
 assert.ok(Math.abs(boundary.target.lat-a.points.at(-1).lat)<1e-10,'Prediction stays on the active discipline');
 assert.deepEqual(planFollowingCamera(a.points,nearEnd,swim.totalDistanceM+500,9.9,opts,swim),boundary);
});
