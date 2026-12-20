import {clamp} from './gps-3d-core.js?v=23';
import {triathlonCameraSegment} from './gps-3d-camera-motion.js?v=3';

const swimmingProfiles = new WeakMap();
function flatSwimmingProfile(source) {
  const total = Number(source.at(-1)?.distanceM) || 0;
  let cached = swimmingProfiles.get(source);
  if (cached?.total === total && cached.length === source.length) return cached;
  // Use a stable water-level reference, without retaining GPX altitude noise.
  const altitudes = source.map(point => point.altitude).filter(Number.isFinite).sort((a, b) => a - b);
  const middle = Math.floor(altitudes.length / 2);
  const altitude = altitudes.length ? altitudes.length % 2 ? altitudes[middle] : (altitudes[middle - 1] + altitudes[middle]) / 2 : null;
  cached = {total, length: source.length, altitude, points: [{distanceM: 0, altitude: altitude ?? 0}, {distanceM: total, altitude: altitude ?? 0}]};
  swimmingProfiles.set(source, cached);
  return cached;
}

export function triathlonElevationState(segments, timing, timeSec, distanceM) {
  // Time, rather than geographic proximity or distance alone, distinguishes
  // the end of one sport from the start of the next at the same distance.
  const segment = triathlonCameraSegment(segments, timing, timeSec);
  if (!segment || segment.coordinates?.length < 2) return null;
  const source = segment.coordinates || [], total = Number(source.at(-1)?.distanceM) || 0;
  if (total <= 0) return null;
  const flat = segment.sport === 'swim', swimming = flat ? flatSwimmingProfile(source) : null;
  return {
    points: swimming?.points || source,
    distanceM: clamp((Number(distanceM) || 0) - (Number(segment.startDistanceM) || 0), 0, total),
    label: segment.label, sport: segment.sport, color: segment.color, flat, triathlon: true,
    altitudeUnknown: flat && swimming.altitude === null,
    referenceDistanceKm: Number(segment.referenceDistanceKm) > 0 ? Number(segment.referenceDistanceKm) : null,
  };
}
