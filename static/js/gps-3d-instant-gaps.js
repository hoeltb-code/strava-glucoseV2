import {haversine, positionAtDistance} from './gps-3d-core.js?v=23';
import {checkpointElapsedAtDistance} from './gps-3d-checkpoints-core.js?v=8';

const CELL_M = 100;
const radians = Math.PI / 180, radius = 6371008.8;

// Spatial buckets avoid scanning an entire GPX for each comparison. Very long
// sparse segments are indexed separately instead of filling millions of cells.
function segmentIndex(route, origin) {
  const xScale = radius * radians * Math.cos(origin.lat * radians), yScale = radius * radians;
  const xy = p => [(((p.lng - origin.lng + 540) % 360) - 180) * xScale, (p.lat - origin.lat) * yScale];
  const buckets = new Map(), long = [];
  for (let i = 0; i + 1 < route.length; i++) {
    const a = route[i], b = route[i + 1], [x, y] = xy(a), [bx, by] = xy(b);
    const segment = {i, x, y, dx: bx - x, dy: by - y, distanceM: a.distanceM, spanM: b.distanceM - a.distanceM};
    const x0 = Math.floor(Math.min(x, bx) / CELL_M), x1 = Math.floor(Math.max(x, bx) / CELL_M);
    const y0 = Math.floor(Math.min(y, by) / CELL_M), y1 = Math.floor(Math.max(y, by) / CELL_M);
    if ((x1 - x0 + 1) * (y1 - y0 + 1) > 256) {long.push(segment); continue;}
    for (let cx = x0; cx <= x1; cx++) for (let cy = y0; cy <= y1; cy++) {
      const key = `${cx},${cy}`; if (!buckets.has(key)) buckets.set(key, []); buckets.get(key).push(segment);
    }
  }
  return {
    visits(position, toleranceM) {
      const [px, py] = xy(position), nearby = new Set(long);
      for (let cx = Math.floor((px - toleranceM) / CELL_M); cx <= Math.floor((px + toleranceM) / CELL_M); cx++) {
        for (let cy = Math.floor((py - toleranceM) / CELL_M); cy <= Math.floor((py + toleranceM) / CELL_M); cy++) {
          for (const segment of buckets.get(`${cx},${cy}`) || []) nearby.add(segment);
        }
      }
      const candidates = [];
      for (const s of nearby) {
        const fraction = Math.max(0, Math.min(1, ((px - s.x) * s.dx + (py - s.y) * s.dy) / (s.dx * s.dx + s.dy * s.dy || 1)));
        const errorM = Math.hypot(px - s.x - fraction * s.dx, py - s.y - fraction * s.dy);
        if (errorM <= toleranceM) candidates.push({index: s.i, startsInside: Math.hypot(px - s.x, py - s.y) <= toleranceM, distanceM: s.distanceM + fraction * s.spanM, errorM});
      }
      candidates.sort((a, b) => a.index - b.index);
      const visits = []; let lastIndex = -2;
      for (const candidate of candidates) {
        if (candidate.index > lastIndex + 1 || !candidate.startsInside) visits.push(candidate);
        else if (candidate.errorM < visits.at(-1).errorM) visits[visits.length - 1] = candidate;
        lastIndex = candidate.index;
      }
      return visits;
    },
  };
}

function direction(route, distanceM) {
  const a = positionAtDistance(route, distanceM - 25), b = positionAtDistance(route, distanceM + 25);
  if (!a || !b || haversine(a, b) < 10) return null;
  const x = (b.lng - a.lng) * Math.cos(a.lat * radians), y = b.lat - a.lat, length = Math.hypot(x, y);
  return [x / length, y / length];
}

function buildCorrespondence(reference, runner, toleranceM) {
  const source = reference.coordinates, target = runner.coordinates;
  const total = source?.at(-1)?.distanceM || 0, targetTotal = target?.at(-1)?.distanceM || 0;
  if (!total || !targetTotal || source.length < 2 || target.length < 2) return null;
  const index = segmentIndex(target, source[0]);
  const count = Math.min(12000, Math.max(1, Math.ceil(total / 25))), anchors = [];
  let previous = null;
  for (let i = 0; i <= count; i++) {
    const distanceM = total * i / count, position = positionAtDistance(source, distanceM), heading = direction(source, distanceM);
    const expected = previous ? previous.targetM + (distanceM - previous.distanceM) * targetTotal / total : distanceM / total * targetTotal;
    let visits = index.visits(position, toleranceM).filter(visit => {
      const otherHeading = direction(target, visit.distanceM);
      return !heading || !otherHeading || heading[0] * otherHeading[0] + heading[1] * otherHeading[1] >= -.25;
    });
    if (previous) {
      // Keep the same visit through loops and nearby parallel sections. After a
      // GPS dropout the allowable advance grows with distance travelled.
      const allowance = Math.max(250, (distanceM - previous.distanceM) * 3 + toleranceM * 2);
      visits = visits.filter(visit => visit.distanceM >= previous.targetM - toleranceM && Math.abs(visit.distanceM - expected) <= allowance);
    }
    visits.sort((a, b) => Math.abs(a.distanceM - expected) - Math.abs(b.distanceM - expected));
    const ambiguous = visits.length > 1 && Math.abs(Math.abs(visits[0].distanceM - expected) - Math.abs(visits[1].distanceM - expected)) < Math.max(50, toleranceM * 2);
    const match = visits.length && !ambiguous ? visits[0] : null;
    const targetM = match && (!previous || match.distanceM >= previous.targetM - 2) ? Math.max(previous?.targetM || 0, match.distanceM) : null;
    const anchor = {distanceM, targetM}; anchors.push(anchor);
    if (targetM !== null) previous = anchor;
  }
  return {anchors, validAnchors: anchors.filter(anchor => anchor.targetM !== null), total, target};
}

function mappedDistance(mapping, distanceM, toleranceM, referenceRoute) {
  if (!mapping) return null;
  const at = Math.max(0, Math.min(mapping.anchors.length - 1, distanceM / mapping.total * (mapping.anchors.length - 1)));
  const a = mapping.anchors[Math.floor(at)], b = mapping.anchors[Math.ceil(at)];
  if (a.targetM === null || b.targetM === null || b.targetM - a.targetM > Math.max((b.distanceM - a.distanceM) * 3, toleranceM * 4)) return null;
  const targetM = a.targetM + (b.targetM - a.targetM) * (at - Math.floor(at));
  const position = positionAtDistance(referenceRoute, distanceM), other = positionAtDistance(mapping.target, targetM);
  return position && other && haversine(position, other) <= toleranceM ? targetM : null;
}

// Cache reliable time-gap anchors over the whole recording. Interpolating
// gaps in race time (rather than video time or watch distance) also works for
// pauses, different recording lengths and deterministic backward seeks.
function buildGapCurve(mapping, reference, runner, toleranceM) {
  if (!mapping) return [];
  const curve = [];
  for (const anchor of mapping.validAnchors) {
    const targetM = mappedDistance(mapping, anchor.distanceM, toleranceM, reference.coordinates);
    if (targetM === null) continue;
    const elapsedSec = checkpointElapsedAtDistance(reference.samples, anchor.distanceM);
    const passageSec = checkpointElapsedAtDistance(runner.samples, targetM);
    if (Number.isFinite(elapsedSec) && Number.isFinite(passageSec)) curve.push({elapsedSec, gapSec: passageSec - elapsedSec});
  }
  return curve;
}

export function interpolateInstantGap(curve, elapsedSec) {
  if (!curve?.length || !Number.isFinite(elapsedSec)) return null;
  if (elapsedSec <= curve[0].elapsedSec) return curve[0].gapSec;
  if (elapsedSec >= curve.at(-1).elapsedSec) return curve.at(-1).gapSec;
  let low = 1, high = curve.length - 1;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (curve[middle].elapsedSec < elapsedSec) low = middle + 1;
    else high = middle;
  }
  const a = curve[low - 1], b = curve[low];
  const ratio = (elapsedSec - a.elapsedSec) / (b.elapsedSec - a.elapsedSec);
  return a.gapSec + (b.gapSec - a.gapSec) * ratio;
}

// Invert the same correspondence to compare the runners' current course
// progress. Raw watch distances need not agree, and a recent overtake must
// count even if another runner passed the camera runner's position earlier.
function referenceProgress(mapping, targetM, toleranceM, referenceRoute) {
  const anchors = mapping?.validAnchors;
  if (!anchors?.length || !Number.isFinite(targetM) || targetM < anchors[0].targetM || targetM > anchors.at(-1).targetM) return null;
  let low = 0, high = anchors.length - 1;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (anchors[middle].targetM < targetM) low = middle + 1;
    else high = middle;
  }
  const b = anchors[low], a = b.targetM === targetM ? b : anchors[Math.max(0, low - 1)];
  if (b.distanceM - a.distanceM > mapping.total / (mapping.anchors.length - 1) * 1.01) return null;
  const ratio = b.targetM > a.targetM ? (targetM - a.targetM) / (b.targetM - a.targetM) : 0;
  const progressM = a.distanceM + ratio * (b.distanceM - a.distanceM);
  const position = positionAtDistance(mapping.target, targetM), referencePosition = positionAtDistance(referenceRoute, progressM);
  return position && referencePosition && haversine(position, referencePosition) <= toleranceM ? progressM : null;
}

export function instantRaceLeader(rows) {
  return rows.reduce((best, row) => {
    if (!Number.isFinite(row.progressM)) return best;
    if (!best || row.progressM > best.progressM + 1) return row;
    if (Math.abs(row.progressM - best.progressM) > 1) return best;
    const gap = row.isReference ? 0 : row.gapSec, bestGap = best.isReference ? 0 : best.gapSec;
    return Number.isFinite(gap) && (!Number.isFinite(bestGap) || gap < bestGap || gap === bestGap && row.isReference) ? row : best;
  }, null);
}

// Correspondences are cached independently of playback, so seeking and frame
// export produce identical estimates. Short spatial interpolation limits jitter.
export function createInstantGapMatcher() {
  let cache = null;
  return {
    clear() {cache = null;},
    rowsAt(state, toleranceM = 50) {
      const referenceEntry = state?.runners.find(item => item.runner.id === state.cameraRunner?.id);
      if (!referenceEntry?.sample) return [];
      const reference = referenceEntry.runner;
      const arrays = state.runners.flatMap(({runner}) => [runner.id, runner.coordinates, runner.samples]);
      if (!cache || cache.referenceId !== reference.id || cache.toleranceM !== toleranceM || arrays.length !== cache.arrays.length || arrays.some((value, i) => value !== cache.arrays[i])) {
        const mappings = new Map(state.runners.filter(({runner}) => runner.id !== reference.id).map(({runner}) => {
          const mapping = buildCorrespondence(reference, runner, toleranceM);
          if (mapping) mapping.gapCurve = buildGapCurve(mapping, reference, runner, toleranceM);
          return [runner.id, mapping];
        }));
        cache = {referenceId: reference.id, toleranceM, arrays, mappings};
      }
      return state.runners.map(({runner, sample, finished}) => {
        const isReference = runner.id === reference.id;
        const targetM = isReference ? referenceEntry.sample.routeDistanceM : mappedDistance(cache.mappings.get(runner.id), referenceEntry.sample.routeDistanceM, toleranceM, reference.coordinates);
        const progressM = isReference ? referenceEntry.sample.routeDistanceM : referenceProgress(cache.mappings.get(runner.id), sample?.routeDistanceM, toleranceM, reference.coordinates);
        const passage = targetM === null ? null : checkpointElapsedAtDistance(runner.samples, targetM);
        const measuredGap = passage === null ? null : isReference ? 0 : passage - referenceEntry.sample.elapsedSec;
        const estimatedGap = measuredGap ?? interpolateInstantGap(cache.mappings.get(runner.id)?.gapCurve, referenceEntry.sample.elapsedSec);
        return {runnerId: runner.id, isReference, progressM, distanceM: Number.isFinite(sample?.sourceDistanceM) ? sample.sourceDistanceM : sample?.routeDistanceM ?? null, gainM: sample?.cumulativeGainM ?? null, gapSec: !state.started || referenceEntry.sample.elapsedSec <= 0 ? null : estimatedGap, paceSecPerKm: !state.started || finished ? null : sample?.paceSecPerKm ?? null, status: measuredGap !== null ? 'matched' : estimatedGap !== null ? 'interpolated' : 'missing'};
      });
    },
  };
}
