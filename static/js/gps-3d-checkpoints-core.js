import {clamp, haversine, positionAtDistance} from './gps-3d-core.js?v=23';

export const CHECKPOINT_DEFAULTS = Object.freeze({mode: 'checkpoints', enabled: true, showMarkers: true, toleranceM: 50, durationSec: 8, xPercent: 50, yPercent: 16, scalePercent: 100, backgroundTransparencyPercent: 5, titleFontPercent: 100, nameFontPercent: 100, valueFontPercent: 100, labelFontPercent: 100});
const bounded = (value, fallback, min, max) => typeof value === 'number' && Number.isFinite(value) ? clamp(value, min, max) : fallback;
export function normalizeCheckpointSettings(source) {
  const value = source && typeof source === 'object' ? source : {};
  const ids = new Set();
  const points = (Array.isArray(value.points) ? value.points : []).filter(point => {
    if (!point || typeof point.id !== 'string' || ids.has(point.id) || !Number.isFinite(point.position?.lat) || !Number.isFinite(point.position?.lng) || Math.abs(point.position.lat) > 90 || Math.abs(point.position.lng) > 180) return false;
    ids.add(point.id); return true;
  }).map(point => ({...point, name: String(point.name || 'Point chrono').slice(0, 80), passages: {...point.passages}}));
  return {
    mode: value.mode === 'instant' ? 'instant' : 'checkpoints',
    enabled: value.enabled !== false, showMarkers: value.showMarkers !== false,
    toleranceM: bounded(value.toleranceM, 50, 5, 500), durationSec: bounded(value.durationSec, 8, 1, 30),
    xPercent: bounded(value.xPercent, 50, 5, 95), yPercent: bounded(value.yPercent, 16, 2, 85),
    scalePercent: bounded(value.scalePercent, 100, 50, 180),
    backgroundTransparencyPercent: bounded(value.backgroundTransparencyPercent, 5, 0, 100),
    ...Object.fromEntries(['title', 'name', 'value', 'label'].map(field => [`${field}FontPercent`, bounded(value[`${field}FontPercent`], 100, 50, 200)])), points,
  };
}

// First arrival at the requested distance. Stops must not be averaged away.
export function checkpointElapsedAtDistance(samples, distanceM) {
  if (!samples?.length || !Number.isFinite(distanceM) || distanceM < samples[0].routeDistanceM - .01 || distanceM > samples.at(-1).routeDistanceM + .01) return null;
  let low = 0, high = samples.length - 1;
  while (low < high) {const middle = (low + high) >> 1; if (samples[middle].routeDistanceM < distanceM) low = middle + 1; else high = middle;}
  const to = samples[low], from = samples[Math.max(0, low - 1)];
  const span = to.routeDistanceM - from.routeDistanceM;
  return span > 0 ? from.elapsedSec + (to.elapsedSec - from.elapsedSec) * clamp((distanceM - from.routeDistanceM) / span, 0, 1) : to.elapsedSec;
}

// One closest approach per visit to the tolerance circle, rather than one per
// GPS vertex. Separate visits (loops / out-and-back routes) remain selectable.
export function checkpointPassages(runner, position, toleranceM) {
  const coordinates = runner.coordinates || [], visits = [];
  const radians = Math.PI / 180, radius = 6371008.8, latitudeScale = radius * radians, longitudeScale = latitudeScale * Math.cos(position.lat * radians);
  let visit = null;
  for (let index = 0; index + 1 < coordinates.length; index++) {
    const a = coordinates[index], b = coordinates[index + 1];
    const ax = (a.lng - position.lng) * longitudeScale, ay = (a.lat - position.lat) * latitudeScale;
    const dx = (b.lng - a.lng) * longitudeScale, dy = (b.lat - a.lat) * latitudeScale;
    const fraction = clamp(-(ax * dx + ay * dy) / (dx * dx + dy * dy || 1), 0, 1);
    const errorM = Math.hypot(ax + fraction * dx, ay + fraction * dy);
    if (errorM > toleranceM) {visit = null; continue;}
    if (Math.hypot(ax, ay) > toleranceM) visit = null;
    const routeDistanceM = a.distanceM + fraction * (b.distanceM - a.distanceM);
    const elapsedSec = checkpointElapsedAtDistance(runner.samples, routeDistanceM);
    if (elapsedSec === null) {visit = null; continue;}
    const candidate = {routeDistanceM, elapsedSec, errorM};
    if (!visit) {visit = {...candidate}; visits.push(visit);}
    else if (errorM < visit.errorM - .001) Object.assign(visit, candidate);
  }
  return visits;
}

function matchPassage(runner, point, toleranceM) {
  const candidates = checkpointPassages(runner, point.position, toleranceM);
  // The creation runner has an exact anchor, even if it visits this place twice.
  if (point.runnerId === runner.id && Number.isFinite(point.routeDistanceM)) {
    const position = positionAtDistance(runner.coordinates, point.routeDistanceM);
    const elapsedSec = checkpointElapsedAtDistance(runner.samples, point.routeDistanceM);
    if (position && elapsedSec !== null && haversine(position, point.position) <= toleranceM) return {status: 'matched', elapsedSec, routeDistanceM: point.routeDistanceM, errorM: haversine(position, point.position), candidates};
  }
  const selected = point.passages?.[runner.id];
  const match = Number.isInteger(selected) ? candidates[selected] : candidates.length === 1 ? candidates[0] : null;
  return match ? {status: 'matched', ...match, candidates} : {status: candidates.length ? 'ambiguous' : 'missing', elapsedSec: null, candidates};
}

export function compileCheckpoints(runners, points, referenceId, toleranceM = 50) {
  const reference = runners.find(runner => runner.id === referenceId);
  if (!reference) return [];
  const compiled = points.map(point => ({point, referenceId, rows: runners.map(runner => ({runnerId: runner.id, ...matchPassage(runner, point, toleranceM)}))}));
  const referenceRow = entry => entry.rows.find(row => row.runnerId === referenceId);
  compiled.sort((a, b) => (referenceRow(a).elapsedSec ?? Infinity) - (referenceRow(b).elapsedSec ?? Infinity));
  const lastKnown = new Map();
  for (const [index, entry] of compiled.entries()) {
    const ref = referenceRow(entry), previous = compiled[index - 1];
    entry.previous = previous?.point ?? null;
    for (const row of entry.rows) {
      if (row.elapsedSec !== null && row.elapsedSec <= (lastKnown.get(row.runnerId) ?? -1)) {row.status = 'out-of-order'; row.elapsedSec = null;}
      if (row.elapsedSec !== null) lastKnown.set(row.runnerId, row.elapsedSec);
    }
    for (const row of entry.rows) {
      const previousRow = previous?.rows.find(item => item.runnerId === row.runnerId), previousRef = previous && referenceRow(previous);
      row.gapSec = row.elapsedSec !== null && ref.elapsedSec !== null ? row.elapsedSec - ref.elapsedSec : null;
      row.sectionGapSec = row.gapSec !== null && (!previous || previousRow.elapsedSec !== null && previousRef.elapsedSec !== null)
        ? row.gapSec - (previous ? previousRow.elapsedSec - previousRef.elapsedSec : 0) : null;
      row.previousGapSec = !previous ? 0 : previousRow.elapsedSec !== null && previousRef.elapsedSec !== null ? previousRow.elapsedSec - previousRef.elapsedSec : null;
      row.previousPassedAtSec = !previous ? 0 : row.previousGapSec !== null ? Math.max(previousRow.elapsedSec, previousRef.elapsedSec) : null;
    }
  }
  return compiled;
}

// Only the first passage at each point changes the display. Later runners at
// an older point never bring it back. Selection is deterministic when seeking.
export function checkpointPopupAt(compiled, videoTime, startAtSec, finishAtSec, timingDurationSec) {
  if (!Number.isFinite(videoTime) || timingDurationSec <= 0 || finishAtSec <= startAtSec || videoTime < startAtSec) return null;
  let latest = null;
  for (const entry of compiled) {
    const first = entry.rows.reduce((best, row) => Number.isFinite(row.elapsedSec) && row.elapsedSec >= 0 && row.elapsedSec <= timingDurationSec && (!best || row.elapsedSec < best.elapsedSec) ? row : best, null);
    if (!first) continue;
    const atSec = startAtSec + first.elapsedSec / timingDurationSec * (finishAtSec - startAtSec);
    if (videoTime >= atSec && (!latest || atSec >= latest.atSec)) latest = {entry, runnerId: first.runnerId, atSec};
  }
  return latest;
}

// Clamp each stopwatch to the passages actually reached in race time. GPX
// timestamps in the future must not reveal a final gap ahead of the animation.
export function checkpointLiveGapsAt(entry, elapsedSec) {
  const reference = entry.rows.find(row => row.runnerId === entry.referenceId);
  return entry.rows.map(row => {
    const passed = Number.isFinite(row.elapsedSec) && row.elapsedSec <= elapsedSec;
    const referencePassed = Number.isFinite(reference?.elapsedSec) && reference.elapsedSec <= elapsedSec;
    const measurable = Number.isFinite(row.elapsedSec) && Number.isFinite(reference?.elapsedSec) && (passed || referencePassed);
    const live = measurable && passed !== referencePassed;
    let gapSec = measurable ? Math.min(row.elapsedSec, elapsedSec) - Math.min(reference.elapsedSec, elapsedSec) : null;
    // At the instant a stopwatch starts, leave both cells empty.
    if (live && Math.round(Math.abs(gapSec)) === 0) gapSec = null;
    // The section is a final result, never a running stopwatch.
    const sectionGapSec = passed && referencePassed && gapSec !== null && Number.isFinite(row.previousGapSec) && Number.isFinite(row.previousPassedAtSec) && row.previousPassedAtSec <= elapsedSec
      ? gapSec - row.previousGapSec : null;
    return {...row, passed, live, gapSec, sectionGapSec};
  });
}

// Each runner reveals the map flag from 2 video seconds before their passage
// until 3 seconds after it. Overlapping windows naturally stay visible.
export function checkpointMarkerVisibleAt(entry, videoTime, startAtSec, finishAtSec, timingDurationSec) {
  if (!Number.isFinite(videoTime) || timingDurationSec <= 0 || finishAtSec <= startAtSec) return false;
  return entry.rows.some(row => {
    if (!Number.isFinite(row.elapsedSec) || row.elapsedSec < 0 || row.elapsedSec > timingDurationSec) return false;
    const atSec = startAtSec + row.elapsedSec / timingDurationSec * (finishAtSec - startAtSec);
    return videoTime >= atSec - 2 && videoTime < atSec + 3;
  });
}
