import { slopeBin, slopeLabels, unknownSlopeBin } from './gps-3d-visual-data.js?v=16';

const finite = Number.isFinite;
const maxGap = 30;

export const gradeLabels = slopeLabels.slice(0, unknownSlopeBin);

export function gradeIndex(grade) {
  const index = slopeBin(grade);
  return index === unknownSlopeBin ? null : index;
}

function average(cell, key) {
  return cell[`${key}Time`] > 0 ? cell[`${key}Sum`] / cell[`${key}Time`] : null;
}

function accumulate(cell, key, value, seconds) {
  if (!finite(value) || seconds <= 0) return;
  cell[`${key}Sum`] = (cell[`${key}Sum`] || 0) + value * seconds;
  cell[`${key}Time`] = (cell[`${key}Time`] || 0) + seconds;
}

function cadenceValue(value, sport) {
  if (!finite(value) || value < 0) return null;
  if (sport === 'run') return value > 0 && value <= 150 ? value * 2 : null;
  if (sport === 'ride') return value <= 250 ? value : null;
  return null;
}

function splitParts(from, to, length, splits) {
  const parts = [];
  const first = splits.length === 1 ? 0 : Math.max(0, Math.floor(from / splits[0].to) - 1);
  for (let index = first; index < splits.length && splits[index].from <= to; index++) {
    const split = splits[index];
    if (from === to && from >= split.from && (from < split.to || (from === length && split.to === length))) {
      return [{ index, from: 0, to: 1 }];
    }
    const lo = Math.max(from, split.from);
    const hi = Math.min(to, split.to);
    if (hi > lo) parts.push({ index, from: (lo - from) / (to - from), to: (hi - from) / (to - from) });
  }
  return parts;
}

export function analyzeActivity({ points = [], sport = 'other', glucose_intervals = [] }, splitCount = 5, selection = null, step = null) {
  const timed = points.filter(p => finite(p.time));
  const withDistance = timed.filter(p => finite(p.distance));
  const start = timed[0]?.time;
  const end = timed.at(-1)?.time;
  const origin = withDistance[0]?.distance;
  const length = withDistance.at(-1)?.distance - origin;
  const duration = end - start;
  if (step && length > 0) splitCount = Math.ceil(length / step);
  const metrics = () => ({
    seconds: 0, distance: 0, gain: 0, loss: 0, altitudeTime: 0,
  });
  const terrain = gradeLabels.map((label, index) => ({ ...metrics(), label, index }));
  const splits = selection ? [{ ...metrics(), from: selection.from, to: selection.to }] : Array.from({ length: splitCount }, (_, index) => ({
    ...metrics(), from: step ? index * step : length * index / splitCount,
    to: step ? Math.min(length, (index + 1) * step) : length * (index + 1) / splitCount,
  }));
  const cadence = gradeLabels.map(() => Array.from({ length: splitCount }, () => ({})));
  const comparisons = new Map();
  const scatterHeart = [], scatterCadence = [];
  let glucoseIndex = 0;
  const glucose = glucose_intervals.filter(g => finite(g.start) && finite(g.end) && finite(g.mgdl) && g.end > g.start);

  if (!(duration > 0 && length > 0)) return { splits: [], terrain: [], cadence, drift: null, scatterHeart, scatterCadence };
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1], b = points[i];
    if (!finite(a.time) || !finite(b.time)) continue;
    const dt = b.time - a.time;
    if (!(dt > 0 && dt <= maxGap && finite(a.distance) && finite(b.distance))) continue;
    const from = a.distance - origin, to = b.distance - origin, distance = to - from;
    if (from < 0 || to > length || distance < 0 || (selection && (to < selection.from || from > selection.to))) continue;
    const speed = distance / dt * 3.6;
    const hr = finite(b.heart) && b.heart >= 40 && b.heart <= 240 ? b.heart : null;
    const cad = cadenceValue(b.cadence, sport);
    const power = finite(b.power) && b.power >= 0 ? b.power : null;
    const grade = finite(a.grade) && finite(b.grade) ? (a.grade + b.grade) / 2 : null;
    const row = gradeIndex(grade);
    const moving = b.moving !== false && distance > 0 && speed >= 0.72;
    const progress = (b.time - start) / duration;

    if (!selection && !step && moving && hr !== null) scatterHeart.push({ x: speed, y: hr, time: b.time / 60, progress });
    if (!selection && !step && moving && cad !== null && row !== null) scatterCadence.push({ x: grade, y: cad, time: b.time / 60, progress });
    if (!selection && !step && moving && hr !== null && row !== null && duration >= 2700) {
      const ranges = [[start + duration * .15, start + duration * .48], [start + duration * .57, start + duration * .90]];
      for (let phase = 0; phase < ranges.length; phase++) {
        const seconds = Math.max(0, Math.min(b.time, ranges[phase][1]) - Math.max(a.time, ranges[phase][0]));
        if (!seconds) continue;
        const key = `${row}:${Math.floor(speed)}`;
        if (!comparisons.has(key)) comparisons.set(key, [{}, {}]);
        accumulate(comparisons.get(key)[phase], 'heart', hr, seconds);
        accumulate(comparisons.get(key)[phase], 'speed', speed, seconds);
      }
    }

    while (glucoseIndex < glucose.length && glucose[glucoseIndex].end * 60 <= a.time) glucoseIndex++;
    for (const part of splitParts(from, to, length, splits)) {
      const share = part.to - part.from, seconds = dt * share;
      const t0 = a.time + dt * part.from, t1 = a.time + dt * part.to;
      const cells = [splits[part.index]];
      if (moving && row !== null) cells.push(terrain[row]);
      for (const cell of cells) {
        if (cell.start == null) cell.start = t0;
        cell.end = t1;
        if (moving) cell.movingTime = (cell.movingTime || 0) + seconds;
        cell.seconds += seconds;
        cell.distance += distance * share;
        if (finite(a.altitude) && finite(b.altitude)) {
          const change = (b.altitude - a.altitude) * share;
          cell.gain += Math.max(change, 0);
          cell.loss += Math.max(-change, 0);
          accumulate(cell, 'altitude', a.altitude + (b.altitude - a.altitude) * (part.from + part.to) / 2, seconds);
        }
        accumulate(cell, 'heart', hr, seconds);
        accumulate(cell, 'power', power, seconds);
        if (moving) accumulate(cell, 'cadence', cad, seconds);
        for (let j = glucoseIndex; j < glucose.length && glucose[j].start * 60 < t1; j++) {
          const overlap = Math.max(0, Math.min(t1, glucose[j].end * 60) - Math.max(t0, glucose[j].start * 60));
          accumulate(cell, 'glucose', glucose[j].mgdl, overlap);
        }
      }
      if (moving && row !== null && cad !== null) {
        const target = cadence[row][part.index];
        accumulate(target, 'cadence', cad, seconds);
        target.seconds = (target.seconds || 0) + seconds;
        target.distance = (target.distance || 0) + distance * share;
      }
    }
  }
  for (const split of [...splits, ...terrain]) {
    for (const key of ['heart', 'cadence', 'power', 'glucose', 'altitude']) split[key] = average(split, key);
    split.speed = split.seconds > 0 ? split.distance / split.seconds * 3.6 : null;
  }
  for (const row of cadence) for (const cell of row) {
    cell.value = cell.cadenceTime >= 30 ? average(cell, 'cadence') : null;
    cell.speed = cell.seconds > 0 ? cell.distance / cell.seconds * 3.6 : null;
  }
  const matched = [];
  for (const [key, [early, late]] of comparisons) {
    if ((early.heartTime || 0) < 90 || (late.heartTime || 0) < 90) continue;
    const [row, band] = key.split(':').map(Number);
    const first = average(early, 'heart'), last = average(late, 'heart');
    matched.push({ row, band, first, last, change: last - first, weight: Math.min(early.heartTime, late.heartTime) });
  }
  const comparable = matched.reduce((sum, item) => sum + item.weight, 0);
  const drift = comparable >= 300 ? {
    change: matched.reduce((sum, item) => sum + item.change * item.weight, 0) / comparable,
    minutes: comparable / 60,
    rows: matched.sort((a, b) => a.row - b.row || a.band - b.band),
  } : null;
  return { splits, terrain: terrain.filter(cell => cell.seconds > 0), cadence, drift, scatterHeart, scatterCadence };
}
