import {clamp, haversine, normalizeRoute, positionAtDistance, cameraPlanAt, shortestHeading} from './gps-3d-core.js?v=24';
import {markerUnitKilometers} from './gps-3d-distance-units.js?v=1';

export const TRAIL_TRAIN_DEFAULTS = [
  {sport:'outbound', label:'Train aller', color:'#3985C6', durationSec:20},
  {sport:'trail', label:'Trail', color:'#48A77B', durationSec:60},
  {sport:'return', label:'Train retour', color:'#DA9941', durationSec:20}
];

export function normalizeTrailTrain(source, outboundEnabled = false, distanceUnit = 'km') {
  const unitKm = markerUnitKilometers(distanceUnit);
  const segments = TRAIL_TRAIN_DEFAULTS.map((defaults, index) => {
    const saved = Array.isArray(source) ? source[index] || {} : {};
    const route = normalizeRoute(Array.isArray(saved.coordinates) ? saved.coordinates : []);
    const duration = Number(saved.durationSec);
    return {
      ...defaults, sourceFilename:String(saved.sourceFilename || ''),
      color:/^#[0-9a-f]{6}$/i.test(saved.color || '') ? saved.color : defaults.color,
      durationSec:Number.isFinite(duration) && duration > 0 ? clamp(duration, .1, 3600) : defaults.durationSec,
      coordinates:route.points, totalDistanceM:route.totalDistanceM,
      gainM:route.gainM, lossM:route.lossM,
      cameraRangeM:Number(saved.cameraRangeM) || 1800, cameraTilt:Number(saved.cameraTilt) || 68,
      kilometerMarkersEnabled:index === 1 && saved.kilometerMarkersEnabled === true,
      kilometerIntervalKm:index === 1 && Number.isFinite(Number(saved.kilometerIntervalKm)) && Number(saved.kilometerIntervalKm) > 0 ? clamp(Number(saved.kilometerIntervalKm), .1 * unitKm, 100 * unitKm) : unitKm,
      durationPercent:1,
      referenceDistanceKm:null, finishAtSec:null,
      enabled:index !== 0 || outboundEnabled === true
    };
  });
  return segments;
}

export function trailTrainSchedule(segments, startAtSec = 0, transitionSec = 2) {
  let time = Math.max(0, Number(startAtSec) || 0), distance = 0;
  const stages = [], transitions = [], anchors = [{distanceM:0, timeSec:time, id:'start'}];
  const active = segments.map((segment, index) => ({...segment, index})).filter(segment => segment.enabled && segment.coordinates.length > 1 && segment.totalDistanceM > 0);
  active.forEach((segment, index) => {
    const startDistanceM = distance;
    distance += segment.totalDistanceM;
    const stage = {id:`train-${segment.sport}`, segmentIndex:segment.index, startAtSec:time, endAtSec:time + segment.durationSec, startDistanceM, endDistanceM:distance};
    stages.push(stage);
    time = stage.endAtSec;
    anchors.push({distanceM:distance, timeSec:time, id:`${stage.id}-end`});
    const next = active[index + 1];
    if (next) {
      transitions.push({id:`train-transition-${segment.index}-${next.index}`, previousIndex:segment.index, nextIndex:next.index, startAtSec:time, endAtSec:time + transitionSec, position:segment.coordinates.at(-1), previousColor:segment.color, nextColor:next.color});
      time += transitionSec;
      anchors.push({distanceM:distance, timeSec:time, id:`train-transition-${segment.index}-${next.index}-end`});
    }
  });
  return {stages, transitions, anchors, endAtSec:time};
}

export function trailTrainPosition(segments, schedule, timeSec) {
  const stages = schedule.stages;
  if (!stages.length) return null;
  const time = Number(timeSec) || 0;
  const stage = stages.find((item, index) => time < (stages[index + 1]?.startAtSec ?? Infinity)) || stages.at(-1);
  const segment = segments[stage.segmentIndex];
  const progress = clamp((time - stage.startAtSec) / Math.max(.001, stage.endAtSec - stage.startAtSec), 0, 1);
  const distanceProgress = segment.sport === 'trail' ? progress : progress * progress * (3 - 2 * progress);
  const localDistanceM = distanceProgress * segment.totalDistanceM;
  return {stage, segment, localDistanceM, distanceM:stage.startDistanceM + localDistanceM, point:positionAtDistance(segment.coordinates, localDistanceM)};
}

export function trailTrainTimeAtDistance(segments, schedule, distanceM) {
  const stages = schedule.stages;
  if (!stages.length) return 0;
  const distance = Math.max(0, Number(distanceM) || 0);
  const stage = stages.find(item => distance <= item.endDistanceM) || stages.at(-1);
  const ratio = clamp((distance - stage.startDistanceM) / Math.max(.000001, stage.endDistanceM - stage.startDistanceM), 0, 1);
  let progress = ratio;
  if (segments[stage.segmentIndex].sport !== 'trail') {
    let low = 0, high = 1;
    for (let index = 0; index < 32; index++) {
      const middle = (low + high) / 2;
      if (middle * middle * (3 - 2 * middle) < ratio) low = middle;
      else high = middle;
    }
    progress = ratio === 0 || ratio === 1 ? ratio : (low + high) / 2;
  }
  return stage.startAtSec + progress * (stage.endAtSec - stage.startAtSec);
}

export function trailTrainCameraPlan(segments, schedule, timeSec, options = {}) {
  const state = trailTrainPosition(segments, schedule, timeSec);
  if (!state) return null;
  const plan = (segment, distance) => cameraPlanAt(segment.coordinates, distance, timeSec, {
    ...options, tilt:segment.cameraTilt || options.tilt, range:segment.cameraRangeM || options.range
  });
  const transition = schedule.transitions.find(item => timeSec >= item.startAtSec && timeSec < item.endAtSec);
  if (!transition) return plan(state.segment, state.localDistanceM);
  const from = segments[transition.previousIndex], to = segments[transition.nextIndex];
  const a = plan(from, from.totalDistanceM), b = plan(to, 0);
  const progress = clamp((timeSec - transition.startAtSec) / Math.max(.001, transition.endAtSec - transition.startAtSec), 0, 1);
  const ratio = progress * progress * (3 - 2 * progress);
  const interpolate = (x, y) => x + (y - x) * ratio;
  return {
    target:a.target && b.target ? {lat:interpolate(a.target.lat,b.target.lat),lng:interpolate(a.target.lng,b.target.lng),altitude:interpolate(a.target.altitude || 0,b.target.altitude || 0)} : a.target || b.target,
    heading:(interpolate(a.heading,shortestHeading(a.heading,b.heading)) + 360) % 360,
    tilt:interpolate(a.tilt,b.tilt), range:interpolate(a.range,b.range)
  };
}

export function trailTrainGaps(segments) {
  const active = segments.filter(segment => segment.enabled);
  const loaded = segment => segment.coordinates.length > 1 && segment.totalDistanceM > 0;
  const gaps = active.slice(1).flatMap((next, index) => loaded(active[index]) && loaded(next) ? [{
    from:active[index].label, to:next.label,
    distanceM:haversine(active[index].coordinates.at(-1), next.coordinates[0])
  }] : []);
  if (active.length > 1 && loaded(active[0]) && loaded(active.at(-1)) && active.at(-1).sport === 'return') {
    gaps.push({from:active.at(-1).label, to:'gare de départ', distanceM:haversine(active.at(-1).coordinates.at(-1), active[0].coordinates[0])});
  }
  return gaps;
}

export function trailTrainStations(segments, schedule, names = {}) {
  const stages = schedule.stages, stations = [];
  if (!stages.length) return stations;
  const stationName = index => {
    const key = String.fromCharCode(65 + index), name = typeof names?.[key] === 'string' ? names[key].trim().slice(0,60) : '';
    return name || `GARE ${key}`;
  };
  const add = (id, label, subtitle, position, timeSec, color) => {
    if (position) stations.push({id, label, subtitle, position, color, startAtSec:Math.max(0, timeSec - 1), endAtSec:timeSec + 3});
  };
  const first = segments[stages[0].segmentIndex];
  add('start', stationName(0), first.sport === 'trail' ? 'DÉPART · TRAIL' : 'DÉPART · TRAIN', first.coordinates[0], stages[0].startAtSec, first.color);
  stages.forEach((stage, index) => {
    const segment = segments[stage.segmentIndex], next = stages[index + 1], label = stationName(next ? index + 1 : 0);
    const end = segment.coordinates.at(-1);
    const nextSegment = next && segments[next.segmentIndex];
    const subtitle = nextSegment?.sport === 'return' ? 'DÉPART · TRAIN' : segment.sport === 'trail' ? 'ARRIVÉE · TRAIL' : 'ARRIVÉE · TRAIN';
    add(`end-${index}`, label, subtitle, end, stage.endAtSec, segment.color);
    if (next) {
      const start = nextSegment.coordinates[0];
      if (end && start && haversine(end, start) > 100) add(`start-${index + 1}`, label, nextSegment.sport === 'trail' ? 'DÉPART · TRAIL' : 'DÉPART · TRAIN', start, next.startAtSec, nextSegment.color);
    }
  });
  return stations;
}
