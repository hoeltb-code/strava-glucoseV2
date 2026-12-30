import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {mkdtemp,readFile,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {geographicPosition,geographicToEcef,ecefToGeographic,cameraPositionFromPose,readNativeCamera,createLocalReference,geographicToLocal,snapshotCamera,collectTrackingPois,resolveTrackingPois,hidePostproductionPois,trackingMetadata} from '../static/js/gps-3d-postproduction.js';
import {createTrackingWriter} from '../scripts/gps_3d_tracking_export.mjs';
import {captureTrackingFrame,sameTrackingPose} from '../scripts/gps_3d_tracking_capture.mjs';

const origin={lat:0,lng:0,altitude:0},reference=createLocalReference(origin);
function map(){return {center:origin,cameraPosition:{...origin,altitude:1000},heading:0,tilt:0,roll:0,range:1000,fov:40};}
const sample=index=>snapshotCamera({...map(),heading:index*10},reference,index,30,1920,1080);
const metadata=(createMovie=true,frameCount=3)=>trackingMetadata({reference,pois:[],width:1920,height:1080,frameRate:30,frameCount,createMovie});

test('geographic coordinates and local camera axes project fixed ground anchors correctly',()=>{
  assert.deepEqual(geographicToEcef(origin),[6378137,0,0]);
  assert.deepEqual(geographicToLocal({...origin,altitude:1000},reference),[0,0,1000]);
  const camera=sample(0),multiply=(matrix,p)=>[0,1,2,3].map(row=>matrix[row]*p[0]+matrix[4+row]*p[1]+matrix[8+row]*p[2]+matrix[12+row]*p[3]);
  const clip=point=>multiply(camera.projection_matrix,multiply(camera.view_matrix_enu,[...point,1]));
  const center=clip([0,0,0]),east=clip([100,0,0]),north=clip([0,100,0]);
  assert.ok(Math.abs(center[0])+Math.abs(center[1])<1e-10);
  assert.ok(east[0]/east[3]>0);
  assert.ok(north[1]/north[3]>0);
  const identity=[];
  for(let col=0;col<4;col++)identity.push(...multiply(camera.view_matrix_enu,camera.camera_to_world_enu.slice(col*4,col*4+4)));
  identity.forEach((value,index)=>assert.ok(Math.abs(value-(index%5===0?1:0))<1e-10));
  const distant=snapshotCamera({...map(),cameraPosition:{lat:1,lng:2,altitude:300000},heading:37,tilt:70,roll:12},reference,0,30,1920,1080);
  const focus=multiply(distant.projection_matrix,multiply(distant.view_matrix_enu,[0,0,0,1]));
  assert.ok(Math.abs(focus[0]/focus[3])+Math.abs(focus[1]/focus[3])<1e-10,'The native target remains centred for distant cameras too');
});

test('tracking records the native camera including roll and lens, without inventing missing values',()=>{
  const native=map();native.heading=123;native.tilt=120;native.roll=7;native.cameraPosition={lat:45,lng:6,altitude:1800};
  const frame=snapshotCamera(native,reference,12,30,1920,1080);
  assert.equal(frame.time_sec,.4);assert.equal(frame.native.heading_deg,123);assert.equal(frame.native.roll_deg,7);
  assert.equal(frame.native.tilt_deg,120);assert.equal(frame.native.vertical_fov_deg,40);
  assert.deepEqual(frame.native.position,native.cameraPosition);
  assert.equal(frame.native.position_source,'google_camera_position');
  for(const [field,value] of [['range',0],['heading',NaN],['fov',0]])assert.throws(()=>snapshotCamera({...native,[field]:value},reference,0,30,1920,1080));
  assert.throws(()=>geographicPosition({lat:0,lng:0,altitude:null}));
});

test('older Google camera getters derive the missing eye from the actual pose and document its source',()=>{
  const legacy={...map(),cameraPosition:undefined,fov:undefined};
  const frame=snapshotCamera(legacy,reference,0,30,1920,1080);
  assert.ok(Math.abs(frame.native.position.altitude-1000)<1e-6);
  assert.equal(frame.native.position_source,'derived_from_center_heading_tilt_range');
  assert.equal(frame.native.vertical_fov_deg,35);
  assert.equal(frame.native.vertical_fov_source,'google_documented_default');
  const explicit=readNativeCamera({...legacy,getAttribute:key=>key==='fov'?'45':null});
  assert.equal(explicit.vertical_fov_deg,45);assert.equal(explicit.vertical_fov_source,'google_fov_attribute');
  assert.throws(()=>readNativeCamera({...legacy,center:{lat:1,lng:2}}),/cible de caméra.*altitude/);
  const target=readNativeCamera({...legacy,center:{lat:1,lng:2}},{appliedTarget:{lat:1,lng:2,altitude:1234}});
  assert.equal(target.target.altitude,1234);assert.equal(target.target_source,'google_center_with_applied_altitude');
  assert.throws(()=>readNativeCamera({...legacy,center:{lat:1,lng:2}},{appliedTarget:{lat:3,lng:2,altitude:1234}}),/altitude/);
});

test('Google coordinates accept toJSON and accessor forms without substituting zero for missing data',()=>{
  const target={lat:45,lng:6,altitude:-12},eye={lat:45,lng:6,altitude:1000};
  assert.deepEqual(geographicPosition({toJSON:()=>target}),target);
  assert.deepEqual(geographicPosition({lat:()=>45,lng:()=>6,altitude:()=>-12}),target);
  const camera=readNativeCamera({...map(),center:{toJSON:()=>target},cameraPosition:{toJSON:()=>eye}});
  assert.deepEqual(camera.position,eye);assert.deepEqual(camera.target,target);
  assert.throws(()=>geographicPosition({lat:false,lng:0,altitude:100}),/lat/);
});

test('derived camera positions preserve range and direction near poles, the dateline and above the horizon',()=>{
  for(const target of [{lat:0,lng:0,altitude:0},{lat:45,lng:6,altitude:1500},{lat:-45,lng:179.999,altitude:-12},{lat:89.999,lng:-179,altitude:0}]){
    const local=createLocalReference(target);
    const roundtrip=ecefToGeographic(geographicToEcef(target));
    assert.ok(Math.abs(roundtrip.lat-target.lat)<1e-8&&Math.abs(roundtrip.altitude-target.altitude)<1e-5);
    for(const heading of [0,90,359])for(const tilt of [0,65,90,120,180])for(const range of [200,1800,3000000]){
      const eye=cameraPositionFromPose(target,heading,tilt,range),offset=geographicToLocal(eye,local),h=heading*Math.PI/180,t=tilt*Math.PI/180;
      const expected=[-range*Math.sin(t)*Math.sin(h),-range*Math.sin(t)*Math.cos(h),range*Math.cos(t)];
      assert.ok(Math.hypot(...offset.map((value,index)=>value-expected[index]))<1e-5);
    }
  }
});

test('POI catalog distinguishes kilometre markers from centres of interest with their details',async()=>{
  const project={durationSec:20,route:{style:{strokeColor:'#FFFF00'}},secret:'must-not-export',physio:{samples:[{glucose:999}]},
    pois:[{id:'p1',name:'Refuge',position:{lat:45,lng:6},elevationM:3,groundAltitudeM:1400,popupStartAtSec:2,popupEndAtSec:7,
      serviceType:'water',fontSizePx:18,panelHeading:30,color:'#FF0000'}]};
  const kilometers=[{id:'primary-1609.344',label:'1 MI',position:{lat:45.1,lng:6.1,altitude:1800},
    distanceM:1500,displayedDistanceM:1609.344,startAtSec:8,endAtSec:13,arrivalAtSec:9}];
  const rows=collectTrackingPois({project,kilometers,unit:'mi',kilometerHeightM:85});
  assert.equal(rows[0].kind,'point_of_interest');assert.equal(rows[0].service_type,'water');assert.equal(rows[0].style.panel_heading_deg,30);
  assert.equal(rows[1].kind,'kilometer_marker');assert.equal(rows[1].distance_unit,'mi');assert.equal(rows[1].distance_value,1);
  assert.equal(rows[1].track_id,'primary');assert.equal(rows[1].distance_m,1500);assert.equal(rows[1].displayed_distance_m,1609.344);
  const resolved=await resolveTrackingPois(rows,async locations=>locations.map(()=>1500),reference);
  assert.equal(resolved[0].position.altitude,1503);assert.equal(resolved[1].position.altitude,1585);
  assert.equal(resolved[0].start_sec,2);assert.equal(resolved[0].end_sec,7);
  assert.ok(!JSON.stringify(resolved).includes('must-not-export'));assert.ok(!JSON.stringify(resolved).includes('glucose'));
  const city=collectTrackingPois({project,citySchedule:[{poi:project.pois[0],arrivalAtSec:10,holdEndAtSec:15}]});
  assert.equal(city[0].start_sec,10);assert.equal(city[0].end_sec,15);
});

test('terrain resolution batches POIs and rejects incomplete altitude results',async()=>{
  const rows=Array.from({length:513},(_,index)=>({id:String(index),position:{lat:45,lng:6},height_above_ground_m:0}));
  const calls=[];
  const pois=await resolveTrackingPois(rows,async locations=>{calls.push(locations.length);return locations.map(()=>-12);},reference);
  assert.deepEqual(calls,[512,1]);assert.equal(pois[512].position.altitude,-12);
  await assert.rejects(resolveTrackingPois(rows,async()=>[],reference));
});

test('postproduction exports resolved common heights and explicit per-POI exceptions',async()=>{
  const project={durationSec:20,poiSettings:{elevationM:80},pois:[
    {id:'a',elevationM:0,elevationOverride:false},{id:'b',elevationM:0,elevationOverride:true},
    {id:'c',elevationM:120},{id:'d',elevationM:200,elevationOverride:false},
  ].map(poi=>({...poi,name:poi.id,position:{lat:45,lng:6}}))};
  const rows=collectTrackingPois({project});
  assert.deepEqual(rows.map(row=>row.height_above_ground_m),[80,0,120,80]);
  assert.deepEqual(rows.map(row=>row.height_mode),['default','custom','custom','default']);
  const resolved=await resolveTrackingPois(rows,async positions=>positions.map(()=>1000),reference);
  assert.deepEqual(resolved.map(row=>row.position.altitude),[1080,1000,1120,1080]);
  project.poiSettings.elevationM=300;
  assert.deepEqual(collectTrackingPois({project}).map(row=>row.height_above_ground_m),[300,0,120,300]);
});

test('clean render removes every static POI form while preserving trace and moving head',()=>{
  const node=()=>({attached:true,style:{},remove(){this.attached=false;}}),route=node(),head=node();
  const marker=node(),model=node(),line=node(),popover=node(),km=node(),transition=node(),checkpoint=node();
  const adapter={route,head,poiNodes:new Map([['p',{parts:[marker,line],marker,model,popover,visible:true}]]),
    kilometerNodes:new Map([['k',{marker:km}]]),transitionNodes:new Map([['t',{marker:transition}]]),checkpointNodes:new Map([['c',{marker:checkpoint}]])};
  hidePostproductionPois(adapter);hidePostproductionPois(adapter);
  assert.ok([marker,model,line,popover,km,transition,checkpoint].every(item=>!item.attached&&item.style.display==='none'));
  assert.ok(route.attached&&head.attached);assert.equal(adapter.poiNodes.get('p').visible,false);
});

for(const createMovie of [false,true])test(`tracking JSON matches ${createMovie?'MP4 first-frame replacement':'the image sequence'} and is published only when complete`,async()=>{
  const directory=await mkdtemp(join(tmpdir(),'gps-tracking-test-'));
  try{
    const writer=await createTrackingWriter(directory,metadata(createMovie),{width:1920,height:1080,frameRate:30,totalFrames:3});
    await assert.rejects(readFile(join(directory,'camera-tracking.json')));
    for(let index=0;index<3;index++)await writer.append(sample(index));
    await writer.finish();
    const result=JSON.parse(await readFile(writer.path,'utf8'));
    assert.equal(result.complete,true);assert.equal(result.frames.length,3);
    assert.equal(result.media.requested_type,createMovie?'video':'image_sequence');
    assert.equal(result.media.type,createMovie?null:'image_sequence');
    assert.equal(result.media.status,createMovie?'awaiting_video':'complete');
    assert.equal(result.media.images.pattern,'frame-%08d.png');
    assert.equal(result.media.images.count,3);
    assert.equal(result.source_frames_extra.length,createMovie?1:0);
    assert.equal(Object.keys(result).at(-1),'usage_guide');
    assert.equal(result.usage_guide.language,'fr');
    assert.ok(result.usage_guide.steps.some(step=>step.includes('point_of_interest')&&step.includes('kilometer_marker')));
    assert.ok((await readFile(writer.path,'utf8')).includes('\n"usage_guide":{\n'));
    assert.deepEqual(result.frames.map(frame=>frame.source_frame_index),createMovie?[1,1,2]:[0,1,2]);
    assert.deepEqual(result.frames.map(frame=>frame.native.heading_deg),createMovie?[10,10,20]:[0,10,20]);
    assert.deepEqual(result.frames.map(frame=>frame.frame_index),[0,1,2]);
    assert.deepEqual(result.frames.map(frame=>frame.time_sec),[0,1/30,2/30]);
    await assert.rejects(readFile(join(directory,'camera-tracking.partial.json')));
    await assert.rejects(createTrackingWriter(directory,metadata(createMovie),{width:1920,height:1080,frameRate:30,totalFrames:3}));
  }finally{await rm(directory,{recursive:true,force:true});}
});

test('missing, misordered and incomplete camera frames never produce a completed sidecar',async()=>{
  const directory=await mkdtemp(join(tmpdir(),'gps-tracking-test-'));
  try{
    const writer=await createTrackingWriter(directory,metadata(),{width:1920,height:1080,frameRate:30,totalFrames:3});
    await assert.rejects(writer.append(undefined));await assert.rejects(writer.append(sample(1)));
    await writer.append(sample(0));await assert.rejects(writer.finish());await writer.abort();
    await assert.rejects(readFile(join(directory,'camera-tracking.json')));
    assert.ok((await readFile(join(directory,'camera-tracking.partial.json'),'utf8')).length>0);
  }finally{await rm(directory,{recursive:true,force:true});}
});

test('a single-frame MP4 retains its only camera frame',async()=>{
  const directory=await mkdtemp(join(tmpdir(),'gps-tracking-test-'));
  try{
    const writer=await createTrackingWriter(directory,metadata(true,1),{width:1920,height:1080,frameRate:30,totalFrames:1});
    await writer.append(sample(0));await writer.finish();
    const result=JSON.parse(await readFile(writer.path,'utf8'));assert.equal(result.frames[0].source_frame_index,0);
  }finally{await rm(directory,{recursive:true,force:true});}
});

async function browserRenderFixture({postproduction=true,qualityMode='fast',cameraKeyframes=[]}={}){
  const source=readFileSync(new URL('../static/js/gps-3d-studio.js',import.meta.url),'utf8');
  const start=source.indexOf('async function preparePostproductionTracking('),end=source.indexOf('\nasync function init(',start);
  const nodes=new Map(),$=id=>{if(!nodes.has(id))nodes.set(id,{nextElementSibling:{},value:''});return nodes.get(id);};
  let settled=false;
  const metrics={strict:[],renders:0,poiWaits:0,animationFrames:0};
  const native={...map(),cameraPosition:undefined,fov:undefined,center:{lat:0,lng:0}};native.getBoundingClientRect=()=>({left:0,top:0,width:settled?1920:500,height:1080});
  const payload={project:{schemaVersion:'1.0',durationSec:4,pois:[],cameraKeyframes,route:{traceStartAtSec:0,traceFinishAtSec:4,style:{strokeWidth:7}}},
    width:1920,height:1080,total_frames:120,postproduction,create_movie:true,quality_mode:qualityMode};
  const adapter={map:native,setRoute(){},waitForTraceTerrain:async()=>{},waitForPoiModels:async()=>{metrics.poiWaits++;}};
  const renderAt=timeSec=>{metrics.renders++;adapter.cameraPose={target:origin};native.heading=123+timeSec*30;native.roll=7;};
  const context=vm.createContext({window:{},$,mapAdapter:adapter,clamp:(v,a,b)=>Math.max(a,Math.min(b,v)),
    fetch:async()=>({ok:true,json:async()=>payload}),invalidateSubtitleCache(){},normalizeRouteModel(){},kilometerSettings:()=>({unit:'km',elevationM:85}),normalizePoi(){},ensureTrailTrainStationPois(){},
    formatTime:String,cameraFrames:()=>cameraKeyframes,setPreviewAspectRatio(){},root:{style:{setProperty(){}},classList:{add(){}}},restoreCameraSettings(){},routePoints:()=>[],renderAll(){},renderAt,
    readNativeCamera,createLocalReference,collectTrackingPois,resolveTrackingPois,trackingMetadata,
    kilometerMarkerPositions:()=>[],isTriathlon:()=>false,isCityTour:()=>false,
    hidePostproductionPois,snapshotCamera,
    waitForStrictGoogleScene:async(timeSec,timeout,requireUnsteady,settleMs)=>{metrics.strict.push({timeSec,settleMs});settled=true;renderAt(timeSec);},requestAnimationFrame:callback=>{metrics.animationFrames++;callback();},setTimeout:callback=>callback(),performance:{}});
  vm.runInContext('let project,selectedPoiId,selectedCameraKeyframeId,frameCaptureJob;'+source.slice(start,end),context);
  await context.installBrowserRenderProject('test');
  return {context,metrics,payload,adapter,native};
}

test('the real browser render hook records each native pose without forcing a terrain wait',async()=>{
  const {context,metrics}=await browserRenderFixture();
  const result=await context.window.__gps3dRenderFrame(6,30);
  assert.equal(metrics.strict.length,1);assert.equal(result.strict,false);assert.equal(result.cameraTracking.frame_index,6);
  assert.equal(result.cameraTracking.native.heading_deg,129);assert.equal(result.cameraTracking.native.roll_deg,7);
  assert.equal(result.cameraTracking.native.position_source,'derived_from_center_heading_tilt_range');
  assert.equal(result.cameraTracking.native.target_source,'google_center_with_applied_altitude');
  assert.equal(context.window.__gps3dTrackingMetadata.video.frame_count,120);
  const renders=metrics.renders;
  assert.deepEqual(context.window.__gps3dReadTrackingFrame(6,30),result.cameraTracking);
  assert.equal(metrics.renders,renders,'Reading the pose must not advance camera smoothing');
  assert.throws(()=>context.window.__gps3dReadTrackingFrame(5,30),/image courante/);
  assert.equal(metrics.poiWaits,0,'Hidden POI models must not delay the render');
});

for(const qualityMode of ['quality','medium','fast'])test(`${qualityMode} retains the normal terrain-wait cadence while exporting all camera frames`,async()=>{
  const cameraKeyframes=[{timeSec:1.5},{timeSec:2.25}],normal=await browserRenderFixture({postproduction:false,qualityMode,cameraKeyframes}),clean=await browserRenderFixture({qualityMode,cameraKeyframes});
  const normalFlags=[],cleanFlags=[],poses=[];
  for(let index=0;index<120;index++){
    const a=await normal.context.window.__gps3dRenderFrame(index,30),b=await clean.context.window.__gps3dRenderFrame(index,30);
    normalFlags.push(a.strict);cleanFlags.push(b.strict);poses.push(b.cameraTracking);
    assert.equal(a.cameraTracking,undefined);
  }
  assert.deepEqual(cleanFlags,normalFlags);
  assert.deepEqual(clean.metrics.strict.slice(1),normal.metrics.strict,'Only the initial tracking preflight adds a scene wait');
  assert.ok(cleanFlags.filter(Boolean).length<35,'Full terrain waits must stay periodic');
  assert.ok(cleanFlags[45]&&cleanFlags[67]&&cleanFlags[68],'Camera keyframe waits are preserved');
  assert.ok(cleanFlags.slice(0,5).every(Boolean),'Initial image warmup is preserved');
  assert.deepEqual(poses.map(pose=>pose.frame_index),Array.from({length:120},(_,i)=>i));
  assert.deepEqual(poses.map(pose=>pose.native.heading_deg),Array.from({length:120},(_,i)=>123+i));
  assert.equal(clean.metrics.animationFrames,240,'Each JSON frame paints before its pose is read');
  assert.equal(clean.metrics.poiWaits,0);assert.equal(normal.metrics.poiWaits,120);
});

test('stable screenshot capture keeps the checked camera with one capture and one read',async()=>{
  let captures=0,reads=0;
  const before=sample(6),after={...sample(6),checked:true};
  const result=await captureTrackingFrame({before,capture:async()=>({data:String(++captures)}),readCamera:async()=>{reads++;return after;}});
  assert.equal(captures,1);assert.equal(reads,1);assert.equal(result.retries,0);
  assert.equal(result.screenshot.data,'1');assert.equal(result.cameraTracking,after);
  assert.ok(Number.isFinite(result.cameraReadMs));
});

test('a changing camera is recaptured without rendering or waiting for the terrain again',async()=>{
  let captures=0,reads=0;
  const before=sample(6),moved=snapshotCamera({...map(),heading:61},reference,6,30,1920,1080);
  const result=await captureTrackingFrame({before,capture:async()=>({data:String(++captures)}),readCamera:async()=>{reads++;return moved;}});
  assert.equal(captures,2);assert.equal(reads,2);assert.equal(result.retries,1);
  assert.equal(result.screenshot.data,'2');assert.equal(result.cameraTracking,moved);
});

test('capture retries are bounded and wrong-frame camera data is rejected',async()=>{
  let captures=0,reads=0;
  await assert.rejects(captureTrackingFrame({before:sample(6),capture:async()=>({data:String(++captures)}),readCamera:async()=>snapshotCamera({...map(),heading:61+reads++},reference,6,30,1920,1080)}),/caméra a changé/);
  assert.equal(captures,3);assert.equal(reads,3);
  for(const after of [undefined,sample(7),{...sample(6),time_sec:3}]){
    await assert.rejects(captureTrackingFrame({before:sample(6),capture:async()=>({}),readCamera:async()=>after}),/ne correspond pas/);
  }
  for(const options of [{before:undefined},{before:sample(6),maxAttempts:0},{before:sample(6),maxAttempts:4}]){
    await assert.rejects(captureTrackingFrame({...options,capture:async()=>{assert.fail('Invalid input must fail before capture');}}),/configuration invalide/);
  }
});

test('native pose comparison handles wrapped angles and detects every geometric change',()=>{
  const before=sample(6),wrapped=structuredClone(before);
  wrapped.native.heading_deg+=360;wrapped.native.roll_deg-=360;wrapped.native.position.lng+=360;
  assert.equal(sameTrackingPose(before,wrapped),true);
  for(const key of ['heading_deg','tilt_deg','roll_deg','range_m','vertical_fov_deg']){
    const after=structuredClone(before);after.native[key]+=.1;assert.equal(sameTrackingPose(before,after),false,key);
    after.native[key]=NaN;assert.equal(sameTrackingPose(before,after),false,key);
  }
  for(const key of ['position','target'])for(const axis of ['lat','lng','altitude']){
    const after=structuredClone(before);after.native[key][axis]+=.1;assert.equal(sameTrackingPose(before,after),false,`${key}.${axis}`);
  }
  assert.equal(sameTrackingPose(before,sample(7)),false);
});

test('Chrome reports page initialization errors immediately and still tolerates transient loading',async()=>{
  const source=readFileSync(new URL('../scripts/gps_3d_chrome_render.mjs',import.meta.url),'utf8');
  const start=source.indexOf('async function waitForRenderPage('),end=source.indexOf('\nconst options',start);
  let calls=0,delays=0;
  const context=vm.createContext({Date,setTimeout:callback=>{delays++;callback();},
    runtimeValue:async()=>{calls++;return {ready:false,error:'Cible de caméra : altitude absente.'};}});
  vm.runInContext(source.slice(start,end),context);
  await assert.rejects(context.waitForRenderPage({},'test'),/altitude absente/);
  assert.equal(calls,1);assert.equal(delays,0);
  calls=0;
  context.runtimeValue=async()=>{calls++;if(calls===1)throw Error('loading');return {ready:true,error:null};};
  await context.waitForRenderPage({},'test');
  assert.equal(calls,2);assert.equal(delays,1);
});
