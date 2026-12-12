import {clamp} from './gps-3d-core.js?v=23';

export function runnerDuration(runner) {
  return Math.max(0, Number(runner?.samples?.at(-1)?.elapsedSec) || 0);
}

export function referenceRunner(runners, selectedId) {
  const usable = (runners || []).filter(runner => runner.samples?.length > 1 && runnerDuration(runner) > 0);
  return usable.find(runner => runner.id === selectedId)
    || usable.reduce((fastest, runner) => !fastest || runnerDuration(runner) < runnerDuration(fastest) ? runner : fastest, null);
}

// Search by elapsed time, not distance: a stationary runner must keep their stops.
export function sampleAtElapsed(samples, elapsedSec) {
  if (!samples?.length) return null;
  const time = Math.max(0, Number(elapsedSec) || 0);
  if (time <= samples[0].elapsedSec) return samples[0];
  if (time >= samples.at(-1).elapsedSec) return samples.at(-1);
  let low = 1, high = samples.length - 1;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (samples[middle].elapsedSec <= time) low = middle + 1;
    else high = middle;
  }
  const to = samples[low], from = samples[low - 1];
  const ratio = clamp((time - from.elapsedSec) / Math.max(.000001, to.elapsedSec - from.elapsedSec), 0, 1);
  const sample = {...from, elapsedSec: time};
  for (const key of ['routeDistanceM', 'sourceDistanceM', 'cumulativeGainM', 'paceSecPerKm', 'altitude']) {
    const a = from[key], b = to[key];
    sample[key] = Number.isFinite(a) && Number.isFinite(b) ? a + (b - a) * ratio : ratio < .5 ? a ?? null : b ?? null;
  }
  return sample;
}

export function raceElapsedAtVideoTime(reference, videoTime, startAtSec, finishAtSec) {
  return runnerDuration(reference) * clamp((videoTime - startAtSec) / Math.max(.001, finishAtSec - startAtSec), 0, 1);
}

export function raceStatesAtTime(runners, selectedId, videoTime, startAtSec, finishAtSec, cameraId = '') {
  const reference = referenceRunner(runners, selectedId);
  const elapsedSec = raceElapsedAtVideoTime(reference, videoTime, startAtSec, finishAtSec);
  return {
    reference, cameraRunner: referenceRunner(runners, cameraId), elapsedSec, started: videoTime >= startAtSec,
    runners: (runners || []).map(runner => ({
      runner, sample: sampleAtElapsed(runner.samples, elapsedSec),
      finished: elapsedSec >= runnerDuration(runner),
    })),
  };
}

export function raceVideoTimeAtDistance(reference, distanceM, startAtSec, finishAtSec, timingReference = reference) {
  const samples = reference?.samples;
  if (!samples?.length || runnerDuration(timingReference) <= 0) return startAtSec;
  let low = 0, high = samples.length - 1;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (samples[middle].routeDistanceM < distanceM) low = middle + 1;
    else high = middle;
  }
  const to = samples[low], from = samples[Math.max(0, low - 1)];
  const ratio = clamp((distanceM - from.routeDistanceM) / Math.max(.000001, to.routeDistanceM - from.routeDistanceM), 0, 1);
  const elapsed = from.elapsedSec + (to.elapsedSec - from.elapsedSec) * ratio;
  return startAtSec + clamp(elapsed / runnerDuration(timingReference), 0, 1) * (finishAtSec - startAtSec);
}


export function parseRacePaceBound(value) {
  const text = String(value ?? '').trim().replace(',', '.');
  const parts = /^(\d{1,3}):(\d{2})$/.exec(text);
  const seconds = parts ? Number(parts[2]) < 60 ? Number(parts[1]) * 60 + Number(parts[2]) : NaN
    : /^\d+(?:\.\d+)?$/.test(text) ? Math.round(Number(text) * 60) : NaN;
  return Number.isFinite(seconds) && seconds >= 30 && seconds <= 7200 ? seconds : null;
}

export const formatRacePaceBound = seconds => `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`;

export function normalizeRacePaceScale(source) {
  const min = source?.minSecPerKm, max = source?.maxSecPerKm;
  const valid = Number.isInteger(min) && Number.isInteger(max) && min >= 30 && max <= 7200 && min < max;
  return {enabled: source?.enabled === true && valid, minSecPerKm: valid ? min : 180, maxSecPerKm: valid ? max : 900};
}

export function runnerPaceGaugeLevel(pace, autoRange, sharedScale) {
  if (!Number.isFinite(pace) || pace <= 0) return 0;
  const range = sharedScale?.enabled ? {min: sharedScale.minSecPerKm, max: sharedScale.maxSecPerKm} : autoRange || {min: 0, max: 1};
  return clamp((range.max - pace) / Math.max(1, range.max - range.min), 0, 1);
}
