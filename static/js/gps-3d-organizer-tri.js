export const TRIATHLON_SEGMENTS = [
  {sport: 'swim', label: 'Natation', color: '#20BCEB', durationPercent: 10, kmIntervalKm: 0.5, kmMin: 0.1, kmMax: 2, kmStep: 0.1},
  {sport: 'bike', label: 'Vélo', color: '#FBFF00', durationPercent: 55, kmIntervalKm: 10, kmMin: 1, kmMax: 50, kmStep: 1},
  {sport: 'run', label: 'Course à pied', color: '#FF3B30', durationPercent: 35, kmIntervalKm: 1, kmMin: 1, kmMax: 20, kmStep: 1},
];
export const TRANSITION_SEC = 2;

const clamp = (value, min, max) => Math.min(max, Math.max(min, value));

// Chains normalized routes into one continuous distance axis, keeping the
// original points of every segment so each one can be drawn separately.
export function combineSegments(routes) {
  let offset = 0;
  let gainM = 0;
  const points = [];
  const segments = routes.map((route, index) => {
    const startDistanceM = offset;
    for (const point of route.points) points.push({...point, distanceM: point.distanceM + offset, segmentIndex: index});
    offset += route.totalDistanceM;
    gainM += Number(route.gainM) || 0;
    return {index, route, startDistanceM, endDistanceM: offset, totalDistanceM: route.totalDistanceM};
  });
  return {points, totalDistanceM: offset, gainM, segments};
}

export function buildTimeline(segments, durationSec, weights = segments.map(() => 1)) {
  const duration = Math.max(0, Number(durationSec) || 0);
  const transitionCount = Math.max(0, segments.length - 1);
  const transitionSec = Math.min(TRANSITION_SEC, duration / (segments.length * 4 || 1));
  const motion = Math.max(0, duration - transitionCount * transitionSec);
  const weightTotal = weights.reduce((sum, weight) => sum + (Number(weight) || 0), 0) || 1;
  const stages = [];
  const transitions = [];
  let time = 0;
  segments.forEach((segment, index) => {
    const last = index === segments.length - 1;
    const endAtSec = last ? duration : time + motion * (Number(weights[index]) || 0) / weightTotal;
    stages.push({index, startAtSec: time, endAtSec, startDistanceM: segment.startDistanceM, endDistanceM: segment.endDistanceM});
    time = endAtSec;
    if (!last) {
      transitions.push({
        index,
        startAtSec: time,
        endAtSec: time + transitionSec,
        position: segment.route.points.at(-1),
      });
      time += transitionSec;
    }
  });
  return {duration, stages, transitions};
}

export function distanceAtTime(timeline, timeSec) {
  const {stages, transitions} = timeline;
  if (!stages.length) return {distanceM: 0, stageIndex: 0, transition: null};
  const time = clamp(Number(timeSec) || 0, 0, timeline.duration);
  const transition = transitions.find(item => time >= item.startAtSec && time < item.endAtSec) || null;
  if (transition) return {distanceM: stages[transition.index].endDistanceM, stageIndex: transition.index, transition};
  const stage = stages.find(item => time <= item.endAtSec) || stages.at(-1);
  const span = stage.endAtSec - stage.startAtSec;
  const ratio = span > 0 ? clamp((time - stage.startAtSec) / span, 0, 1) : 1;
  return {
    distanceM: stage.startDistanceM + ratio * (stage.endDistanceM - stage.startDistanceM),
    stageIndex: stage.index,
    transition: null,
  };
}

export function timeAtDistance(timeline, distanceM) {
  const stage = timeline.stages.find(item => distanceM <= item.endDistanceM) || timeline.stages.at(-1);
  if (!stage) return 0;
  const length = stage.endDistanceM - stage.startDistanceM;
  const ratio = length > 0 ? clamp((distanceM - stage.startDistanceM) / length, 0, 1) : 1;
  return stage.startAtSec + ratio * (stage.endAtSec - stage.startAtSec);
}

// Default camera height per stage: proportional to the on-screen speed
// (segment length / display time), so each discipline scrolls at a similar pace.
export const CAMERA_LOOKAHEAD_SEC = 3;
export function stageCameraRanges(timeline, {minM = 400, maxM = 80000} = {}) {
  return timeline.stages.map(stage => {
    const seconds = stage.endAtSec - stage.startAtSec;
    const length = stage.endDistanceM - stage.startDistanceM;
    if (!(seconds > 0) || !(length > 0)) return minM;
    return clamp(length / seconds * CAMERA_LOOKAHEAD_SEC, minM, maxM);
  });
}

// layout items: {startDistanceM, endDistanceM, distanceKm, gainM, gainAtLocal(localM), totalGainM}
export function displayedStatsAt(layout, distanceM) {
  let distanceKm = 0;
  let gainM = 0;
  for (const item of layout) {
    if (distanceM >= item.endDistanceM) {
      distanceKm += item.distanceKm;
      gainM += item.gainM;
      continue;
    }
    const length = item.endDistanceM - item.startDistanceM;
    const local = clamp(distanceM - item.startDistanceM, 0, length);
    if (local > 0 && length > 0) {
      distanceKm += item.distanceKm * local / length;
      const scale = item.totalGainM > 0 ? item.gainM / item.totalGainM : 0;
      gainM += item.gainAtLocal(local) * scale;
    }
    break;
  }
  return {distanceKm, gainM};
}
