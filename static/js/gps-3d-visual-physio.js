import { localSlopeClassifier, slopeBin, unknownSlopeBin, visualCourseSplits } from './gps-3d-visual-data.js?v=16';

const finite = Number.isFinite;
const gapSeconds = 60;
const windowSeconds = 300;
const splitCount = 5;
export const cadenceGaitThresholds = { jog: 125, run: 155 };
const grade = (dz, distance) => distance > 0 ? 100 * dz / distance : NaN;
const pace = (seconds, distance) => seconds > 0 && distance > 0 ? seconds * 1000 / distance : null;

function gait(cadence) {
  const displayed = Math.round(cadence);
  return displayed < cadenceGaitThresholds.jog ? 'walk' : displayed < cadenceGaitThresholds.run ? 'jog' : 'run';
}

const makeCell = () => ({ seconds: 0, distance: 0, steps: 0, cadenceTime: 0 });

function eachSplit(from, to, length, visit) {
  for (let col = Math.min(splitCount - 1, Math.floor(from * splitCount / length)); col < splitCount; col++) {
    const overlap = Math.min(to, length * (col + 1) / splitCount) - Math.max(from, length * col / splitCount);
    if (!(overlap > 0)) break;
    visit(col, overlap);
  }
}

export function analyzeVisualPhysio(samples) {
  const first = samples[0]?.[0], last = samples.at(-1)?.at(-1);
  if (!first || first === last) return null;
  const timeField = finite(first.elapsed) && finite(last.elapsed) && last.elapsed > first.elapsed ? 'elapsed' : 'clock';
  if (!finite(first[timeField]) || !finite(last[timeField]) || last[timeField] <= first[timeField]) return null;
  let previousDistance = -Infinity;
  const recordedDistance = last.distance > first.distance && samples.every(group => group.every(point => {
    if (!finite(point.distance) || point.distance < previousDistance) return false;
    previousDistance = point.distance;
    return true;
  }));
  const field = recordedDistance ? 'distance' : 'geo';
  const distance = last[field] - first[field], duration = last[timeField] - first[timeField];
  if (!(distance > 0)) return null;
  const rows = Array.from({ length: unknownSlopeBin }, () => ({
    ...makeCell(), bestPace: null, bestVam: null,
    cells: Array.from({ length: splitCount }, makeCell),
  }));
  const timedGroups = [], profileEdges = [];
  let gain = 0, completeAltitude = true;
  for (const group of samples) {
    let previous, timed;
    for (const point of group) {
      const p = { ...point, t: point[timeField] - first[timeField], d: point[field] - first[field] };
      if (!finite(p.altitude)) completeAltitude = false;
      if (previous && finite(p.altitude) && finite(previous.altitude)) gain += Math.max(0, p.altitude - previous.altitude);
      const dt = p.t - previous?.t, ds = p.d - previous?.d;
      if (ds > 0) profileEdges.push({ a: previous, b: p, start: previous.d, end: p.d });
      const valid = dt > 0 && dt <= gapSeconds && previous.t >= 0 && p.t <= duration
        && ds >= 0 && finite(previous.altitude) && finite(p.altitude);
      if (valid) {
        if (!timed) timedGroups.push(timed = [previous]);
        timed.push(p);
      } else timed = undefined;
      previous = p;
    }
  }
  for (const group of timedGroups) {
    const classify = localSlopeClassifier(group);
    for (let i = 0; i + 1 < group.length; i++) {
      const a = group[i], b = group[i + 1], seconds = b.t - a.t, ds = b.d - a.d;
      if (!b.moving || ds / seconds < .2) continue;
      const row = rows[classify(a.d, b.d)];
      row.seconds += seconds;
      row.distance += ds;
      if (b.cadence >= 30 && b.cadence <= 300) {
        eachSplit(a.d, b.d, distance, (col, overlap) => {
          const cell = row.cells[col], weight = seconds * overlap / ds;
          cell.seconds += weight;
          cell.distance += overlap;
          cell.steps += b.cadence * weight;
          cell.cadenceTime += weight;
        });
      }
    }
  }
  for (const group of timedGroups) {
    let end = 1;
    for (let i = 0; i + 1 < group.length; i++) {
      const a = group[i];
      const target = a.t + windowSeconds;
      while (end < group.length && group[end].t < target) end++;
      if (end === group.length) break;
      const x = group[end - 1], y = group[end], f = (target - x.t) / (y.t - x.t);
      const span = x.d + (y.d - x.d) * f - a.d;
      const dz = x.altitude + (y.altitude - x.altitude) * f - a.altitude;
      const bucket = rows[slopeBin(grade(dz, span))];
      if (!bucket) continue;
      const pace5 = pace(windowSeconds, span);
      if (bucket.bestPace === null || pace5 < bucket.bestPace) bucket.bestPace = pace5;
      const vam = dz * 3600 / windowSeconds;
      if (vam > 0 && (bucket.bestVam === null || vam > bucket.bestVam)) bucket.bestVam = vam;
    }
  }
  let hasCadence = false;
  for (const row of rows) {
    row.pace = pace(row.seconds, row.distance);
    for (const cell of row.cells) {
      cell.cadence = cell.cadenceTime ? cell.steps / cell.cadenceTime : null;
      cell.pace = pace(cell.seconds, cell.distance);
      if (cell.cadence !== null) hasCadence = true;
      cell.mode = cell.cadence === null ? null : gait(cell.cadence);
    }
  }
  return {
    distance, duration, gain: completeAltitude ? gain : null, pace: pace(duration, distance),
    recordedDistance, timeField, timedGroups, rows, hasCadence,
    profileRoute: { length: distance, edges: profileEdges },
  };
}

export function visualPhysioCourseSplits(route, analysis, distance = analysis.distance, officialGain = null, duration = analysis.duration) {
  const splits = visualCourseSplits(route, distance, officialGain), scale = distance / route.length;
  const origin = route.samples[0][0][analysis.timeField];
  const cells = splits.map(() => ({
    seconds: 0, covered: 0, complete: true,
    cadence: 0, cadenceTime: 0, heartRate: 0, heartRateTime: 0, power: 0, powerTime: 0,
  }));
  const at = position => {
    const index = splits.findIndex(split => position * scale < split.to - 1e-7);
    return index < 0 ? cells.length - 1 : index;
  };
  const add = (cell, seconds, point, moving) => {
    cell.seconds += seconds;
    for (const key of ['cadence', 'heartRate', 'power']) {
      const value = point[key];
      const valid = finite(value) && (key === 'power' ? value >= 0
        : key === 'cadence' ? moving && value >= 30 && value <= 300 : value > 0 && value <= 300);
      if (!valid) continue;
      cell[key] += value * seconds;
      cell[`${key}Time`] += seconds;
    }
  };
  let previousEnd;
  for (const group of route.samples) {
    const first = group[0];
    if (previousEnd && first && first[analysis.timeField] !== previousEnd[analysis.timeField]) {
      cells[at(first.geo)].complete = false;
    }
    for (let i = 1; i < group.length; i++) {
      const a = group[i - 1], b = group[i], span = b.geo - a.geo;
      const seconds = b[analysis.timeField] - a[analysis.timeField];
      if (span === 0 && seconds === 0) continue;
      const valid = finite(seconds) && seconds > 0 && seconds <= gapSeconds && span >= 0
        && a[analysis.timeField] >= origin && b[analysis.timeField] <= origin + analysis.duration;
      const movement = analysis.recordedDistance ? b.distance - a.distance : span;
      const moving = b.moving !== false && movement / seconds >= .2;
      if (span === 0) {
        const cell = cells[at(a.geo)];
        if (valid) add(cell, seconds, b, false);
        else cell.complete = false;
        continue;
      }
      for (let col = 0; col < splits.length; col++) {
        const overlap = Math.min(b.geo, splits[col].to / scale) - Math.max(a.geo, splits[col].from / scale);
        if (!(overlap > 0)) continue;
        const cell = cells[col];
        if (!valid) { cell.complete = false; continue; }
        cell.covered += overlap;
        add(cell, seconds * overlap / span, b, moving);
      }
    }
    previousEnd = group.at(-1) ?? previousEnd;
  }
  return splits.map((split, i) => {
    const cell = cells[i];
    const complete = cell.complete && Math.abs(cell.covered * scale - split.distance) < Math.max(1e-6, split.distance * 1e-9);
    const seconds = complete ? cell.seconds * duration / analysis.duration : null;
    const mean = key => cell[`${key}Time`] > 0 ? cell[key] / cell[`${key}Time`] : null;
    return {
      ...split, seconds, pace: seconds === null ? null : pace(seconds, split.distance),
      cadence: mean('cadence'), heartRate: mean('heartRate'), power: mean('power'),
    };
  });
}

export function visualPassageEffort(analysis, passage) {
  const { from, to } = passage;
  for (const points of analysis.timedGroups) {
    if (points[0].geo > from || points.at(-1).geo < to) continue;
    const at = distance => {
      for (let i = 1; i < points.length; i++) {
        const a = points[i - 1], b = points[i];
        if (b.geo <= a.geo || a.geo > distance || b.geo < distance) continue;
        const f = (distance - a.geo) / (b.geo - a.geo);
        return { t: a.t + f * (b.t - a.t), d: a.d + f * (b.d - a.d) };
      }
      return null;
    };
    const start = at(from), end = at(to);
    if (!start || !end || end.t <= start.t) return null;
    const seconds = end.t - start.t, distance = end.d - start.d;
    return {
      seconds, pace: pace(seconds, distance),
      vam: (passage.gain - passage.loss) * 3600 / seconds,
    };
  }
  return null;
}
