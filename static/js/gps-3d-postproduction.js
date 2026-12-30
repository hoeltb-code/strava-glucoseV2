import {poiElevationM,poiHasCustomElevation} from './gps-3d-poi.js?v=3';

// Prefer native values. Older SDKs omit eye position: reconstruct it from the
// reported pose and label its source. Matrices are not Google's internal ones.
const DEG = Math.PI / 180;
const finite = value => (typeof value === 'number' || typeof value === 'string' && value.trim() !== '') && Number.isFinite(Number(value));
const dot = (a, b) => a.reduce((sum, value, index) => sum + value * b[index], 0);
const cross = (a, b) => [a[1]*b[2]-a[2]*b[1], a[2]*b[0]-a[0]*b[2], a[0]*b[1]-a[1]*b[0]];
const add = (a, b, scale = 1) => a.map((value, index) => value + b[index] * scale);
const unit = vector => {const length=Math.hypot(...vector);if(length<1e-8)throw Error('Direction de caméra indéterminée.');return vector.map(value=>value/length);};

function positionFields(value) {
  const json=typeof value?.toJSON==='function'?value.toJSON():null;
  const field=key=>json?.[key]!==undefined?json[key]:typeof value?.[key]==='function'?value[key]():value?.[key];
  return {lat:field('lat'),lng:field('lng'),altitude:field('altitude')};
}

export function geographicPosition(value, label='position géographique') {
  const {lat,lng,altitude}=positionFields(value);
  const invalid=Object.entries({lat,lng,altitude}).filter(([,field])=>!finite(field)).map(([key])=>key);
  if (Math.abs(Number(lat))>90&&!invalid.includes('lat'))invalid.push('lat');
  if (Math.abs(Number(lng))>180&&!invalid.includes('lng'))invalid.push('lng');
  if(invalid.length)throw Error(`Suivi caméra — ${label} : champs absents ou invalides (${invalid.join(', ')}).`);
  return {lat: Number(lat), lng: Number(lng), altitude: Number(altitude)};
}

export function geographicToEcef(position) {
  const {lat, lng, altitude} = geographicPosition(position), phi = lat * DEG, lambda = lng * DEG;
  const a = 6378137, e2 = 6.6943799901413165e-3, n = a / Math.sqrt(1 - e2 * Math.sin(phi) ** 2);
  return [(n + altitude)*Math.cos(phi)*Math.cos(lambda), (n + altitude)*Math.cos(phi)*Math.sin(lambda),
    (n*(1-e2) + altitude)*Math.sin(phi)];
}

export function ecefToGeographic([x,y,z]) {
  if(![x,y,z].every(finite)||Math.hypot(x,y,z)<1)throw Error('Position ECEF de caméra invalide.');
  const a=6378137,e2=6.6943799901413165e-3,p=Math.hypot(x,y),b=a*Math.sqrt(1-e2);
  if(p<1e-8)return {lat:z<0?-90:90,lng:0,altitude:Math.abs(z)-b};
  let phi=Math.atan2(z,p*(1-e2));
  for(let index=0;index<15;index++){
    const n=a/Math.sqrt(1-e2*Math.sin(phi)**2),next=Math.atan2(z+e2*n*Math.sin(phi),p);
    if(Math.abs(next-phi)<1e-14){phi=next;break;}phi=next;
  }
  const altitude=p*Math.cos(phi)+z*Math.sin(phi)-a*Math.sqrt(1-e2*Math.sin(phi)**2);
  return geographicPosition({lat:phi/DEG,lng:Math.atan2(y,x)/DEG,altitude},'position caméra reconstruite');
}

export function cameraPositionFromPose(target,heading,tilt,range) {
  target=geographicPosition(target,'cible de caméra');
  if(![heading,tilt,range].every(finite)||range<=0||tilt<0||tilt>180)throw Error('Paramètres de pose caméra invalides.');
  const {east,north,up}=earthBasis(target),h=heading*DEG,t=tilt*DEG;
  let eye=geographicToEcef(target);
  eye=add(eye,east,-range*Math.sin(t)*Math.sin(h));
  eye=add(eye,north,-range*Math.sin(t)*Math.cos(h));
  eye=add(eye,up,range*Math.cos(t));
  return ecefToGeographic(eye);
}

function earthBasis(position) {
  const phi = position.lat * DEG, lambda = position.lng * DEG;
  return {east: [-Math.sin(lambda), Math.cos(lambda), 0],
    north: [-Math.sin(phi)*Math.cos(lambda), -Math.sin(phi)*Math.sin(lambda), Math.cos(phi)],
    up: [Math.cos(phi)*Math.cos(lambda), Math.cos(phi)*Math.sin(lambda), Math.sin(phi)]};
}

export function createLocalReference(origin) {
  origin = geographicPosition(origin);
  return {origin, origin_ecef_m: geographicToEcef(origin), ...earthBasis(origin)};
}

function localVector(vector, reference) {
  return [dot(vector, reference.east), dot(vector, reference.north), dot(vector, reference.up)];
}

export function geographicToLocal(position, reference) {
  const ecef = geographicToEcef(position);
  return localVector(ecef.map((value, index) => value - reference.origin_ecef_m[index]), reference);
}

export function cameraMatrices(camera, reference, width, height) {
  const {east, north} = earthBasis(camera.target), h = camera.heading_deg*DEG, r = camera.roll_deg*DEG;
  const eye=geographicToEcef(camera.position),target=geographicToEcef(camera.target);
  const forward=unit(target.map((value,index)=>value-eye[index]));
  const headingRight=add(east.map(value=>value*Math.cos(h)),north,-Math.sin(h));
  const right0=unit(add(headingRight,forward,-dot(headingRight,forward)));
  const up0 = cross(right0, forward), right = localVector(add(right0.map(value => value*Math.cos(r)), up0, -Math.sin(r)), reference);
  const cameraUp = localVector(add(up0.map(value => value*Math.cos(r)), right0, Math.sin(r)), reference);
  const back = localVector(forward.map(value => -value), reference), p = geographicToLocal(camera.position, reference);
  const view = [right[0], cameraUp[0], back[0], 0, right[1], cameraUp[1], back[1], 0,
    right[2], cameraUp[2], back[2], 0, -dot(right,p), -dot(cameraUp,p), -dot(back,p), 1];
  const transform = [...right, 0, ...cameraUp, 0, ...back, 0, ...p, 1];
  const near = .1, far = 100000000, f = 1/Math.tan(camera.vertical_fov_deg*DEG/2), aspect = width/height;
  const projection = [f/aspect,0,0,0, 0,f,0,0, 0,0,(far+near)/(near-far),-1, 0,0,2*far*near/(near-far),0];
  return {position_enu_m: p, camera_to_world_enu: transform, view_matrix_enu: view, projection_matrix: projection, near_m: near, far_m: far};
}

export function readNativeCamera(map,{appliedTarget}={}) {
  let targetFields=positionFields(map.center),targetSource='google_center';
  if(map.center==null&&appliedTarget){targetFields=positionFields(appliedTarget);targetSource='last_applied_target';}
  else if(targetFields.altitude==null&&appliedTarget){
    const applied=geographicPosition(appliedTarget,'cible appliquée');
    const samePosition=finite(targetFields.lat)&&finite(targetFields.lng)
      &&Math.abs(Number(targetFields.lat)-applied.lat)<1e-8&&Math.abs(((Number(targetFields.lng)-applied.lng)%360+540)%360-180)<1e-8;
    if(samePosition){targetFields.altitude=applied.altitude;targetSource='google_center_with_applied_altitude';}
  }
  const target=geographicPosition(targetFields,'cible de caméra');
  const fields={heading:map.heading,tilt:map.tilt,roll:map.roll??0,range:map.range};
  const invalid=Object.entries(fields).filter(([,value])=>!finite(value)).map(([key])=>key);
  if(map.range<=0&&!invalid.includes('range'))invalid.push('range');
  if((map.tilt<0||map.tilt>180)&&!invalid.includes('tilt'))invalid.push('tilt');
  if(invalid.length)throw Error(`Suivi caméra — paramètres absents ou invalides (${invalid.join(', ')}).`);
  let fov=map.fov,fovSource='google_fov';
  if(fov==null){const attribute=map.getAttribute?.('fov');fov=attribute==null?35:attribute;fovSource=attribute==null?'google_documented_default':'google_fov_attribute';}
  if(!finite(fov)||fov<5||fov>80)throw Error('Champ de vision caméra absent ou invalide (5 à 80°).');
  const positionFieldsValue=positionFields(map.cameraPosition);
  const missingPosition=Object.values(positionFieldsValue).some(value=>value==null);
  const position=missingPosition?cameraPositionFromPose(target,Number(map.heading),Number(map.tilt),Number(map.range))
    :geographicPosition(positionFieldsValue,'position native de caméra');
  return {position, target, heading_deg: Number(map.heading), tilt_deg: Number(map.tilt), roll_deg: Number(map.roll ?? 0),
    range_m: Number(map.range), vertical_fov_deg: Number(fov),
    position_source:missingPosition?'derived_from_center_heading_tilt_range':'google_camera_position',
    target_source:targetSource,vertical_fov_source:fovSource};
}

export function snapshotCamera(map, reference, frameIndex, frameRate, width, height,options) {
  if (!Number.isInteger(frameIndex) || frameIndex < 0 || !finite(frameRate) || frameRate <= 0) throw Error('Index ou cadence caméra invalide.');
  const native = readNativeCamera(map,options);
  return {frame_index: frameIndex, time_sec: frameIndex/frameRate, native, ...cameraMatrices(native, reference, width, height)};
}

export function collectTrackingPois({project, kilometers = [], transitions = [], checkpoints = [], kilometerHeightM = 85, unit = 'km', citySchedule = []}) {
  const color = project.route?.style?.strokeColor || '#FBFF00';
  const rows = (project.pois || []).map(poi => {
    const visit = citySchedule.find(entry => entry.poi?.id === poi.id || entry.id === poi.id);
    return {id: `poi:${poi.id}`, source_id: poi.id, kind: 'point_of_interest', name: String(poi.name || ''),
      position: {lat: poi.position?.lat, lng: poi.position?.lng}, height_above_ground_m: poiElevationM(project,poi),
      height_mode: poiHasCustomElevation(poi) ? 'custom' : 'default',
      source_ground_altitude_m: finite(poi.groundAltitudeM) ? Number(poi.groundAltitudeM) : null,
      start_sec: visit?.arrivalAtSec ?? poi.popupStartAtSec ?? 0, end_sec: visit?.holdEndAtSec ?? poi.popupEndAtSec ?? project.durationSec,
      service_type: poi.serviceType || 'none', station_role: poi.trainStationRole || null,
      style: {color: poi.color || color, font_size_px: poi.fontSizePx, text_scale: poi.textScale, line_count: poi.lineCount, panel_heading_deg: poi.panelHeading || 0}};
  });
  for (const item of kilometers) rows.push({id: `kilometer:${item.id}`, source_id: item.id, kind: 'kilometer_marker', name: item.label,
    position: {lat: item.position.lat, lng: item.position.lng}, height_above_ground_m: kilometerHeightM,
    source_ground_altitude_m: finite(item.position.altitude) ? Number(item.position.altitude) : null,
    start_sec: item.startAtSec, end_sec: item.endAtSec, arrival_sec: item.arrivalAtSec,
    distance_m: item.distanceM, displayed_distance_m: item.displayedDistanceM, distance_unit: unit,
    distance_value: item.displayedDistanceM / (unit === 'mi' ? 1609.344 : 1000),
    track_id: String(item.id).slice(0, String(item.id).lastIndexOf('-')), style: {color: item.color || color}});
  for (const item of transitions) if (item.position) rows.push({id: `transition:${item.id}`, source_id: item.id, kind: 'transition',
    name: item.label || `Transition ${Number(item.previousIndex)+1} → ${Number(item.nextIndex)+1}`,
    position: {lat: item.position.lat, lng: item.position.lng}, height_above_ground_m: item.panelHeightM || 0,
    start_sec: item.startAtSec, end_sec: item.endAtSec, previous_segment: item.previousIndex, next_segment: item.nextIndex,
    style: {previous_color: item.previousColor, next_color: item.nextColor}});
  for (const item of checkpoints) if (item.position) rows.push({id: `checkpoint:${item.id}`, source_id: item.id, kind: 'checkpoint', name: item.name,
    position: {lat: item.position.lat, lng: item.position.lng}, height_above_ground_m: 12, start_sec: 0, end_sec: project.durationSec});
  const ids = new Set();
  for (const row of rows) {
    if (ids.has(row.id)) throw Error('Identifiant POI dupliqué dans le suivi caméra.');
    ids.add(row.id);
    if (![row.position.lat, row.position.lng, row.height_above_ground_m, row.start_sec, row.end_sec].every(finite)
      || Math.abs(row.position.lat)>90 || Math.abs(row.position.lng)>180) throw Error('Coordonnées ou horaires POI invalides pour la postproduction.');
  }
  return rows;
}

export async function resolveTrackingPois(rows, loadElevations, reference) {
  const result = [];
  for (let start=0; start<rows.length; start+=512) {
    const batch = rows.slice(start,start+512), heights = await loadElevations(batch.map(row=>({...row.position})));
    if (heights.length !== batch.length || !heights.every(finite)) throw Error('Altitudes des POI absentes ou incomplètes ; vérifiez Elevation API.');
    batch.forEach((row,index)=>{
      const ground = Number(heights[index]), position = {...row.position, altitude: ground + row.height_above_ground_m};
      result.push({...row, ground_altitude_m: ground, ground_altitude_source: 'google_elevation', position,
        position_enu_m: geographicToLocal(position,reference)});
    });
  }
  return result;
}

export function hidePostproductionPois(adapter) {
  for (const collection of [adapter.poiNodes, adapter.kilometerNodes, adapter.transitionNodes, adapter.checkpointNodes]) {
    for (const entry of collection?.values?.() || []) {
      const nodes = [...(entry.parts || []), entry.marker, entry.model, entry.popover, entry.line].filter(Boolean);
      for (const node of new Set(nodes)) {node.remove?.(); if (node.style) node.style.display='none';}
      entry.visible=false;
    }
  }
}

export function trackingMetadata({reference, pois, width, height, frameRate, frameCount, createMovie}) {
  return {schema: 'gps-3d-studio-camera-tracking', version: '1.0',
    video: {width, height, frame_rate: frameRate, frame_count: frameCount, duration_sec: frameCount/frameRate,
      output_type: createMovie ? 'mp4' : 'image_sequence', first_frame_policy: createMovie && frameCount>1 ? 'replace_first_with_second' : 'identity'},
    coordinates: {geographic: 'latitude/longitude degrees; absolute altitude from Google APIs in metres',
      local: 'ENU', axes: {x: 'east', y: 'north', z: 'up'}, units: 'metres', origin: reference.origin,
      reconstruction: 'WGS84 ellipsoid ECEF to ENU; Google absolute altitudes passed through without geoid correction',
      camera_axes: '+X right, +Y up, -Z forward', matrix_layout: 'column-major', clip_depth: 'OpenGL -1..1',
      matrix_source: 'derived_from_recorded_camera_parameters; inspect native.position_source; not renderer-provided matrices',
      calibration: 'Validate landmark alignment against the rendered video before final compositing.'},
    poi_types: {point_of_interest: 'Centre d’intérêt', kilometer_marker: 'Repère kilométrique', transition: 'Transition de discipline', checkpoint: 'Point de contrôle'},
    pois, occlusion: {depth_map_included: false, terrain_mesh_included: false},
    attribution: 'Keep Google and imagery-provider attribution visible in the final composition.'};
}
