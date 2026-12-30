const altitudeCoverage = new WeakMap();

export function normalizeTraceAltitude(route) {
  if (!['terrain', 'gpx', 'flight'].includes(route.altitudeMode)) route.altitudeMode = 'terrain';
  route.altitudeOffsetM = traceAltitudeOffset(route);
  return route;
}

export function traceAltitudeOffset(route) {
  return typeof route.altitudeOffsetM === 'number' && Number.isFinite(route.altitudeOffsetM)
    ? Math.max(0, Math.min(20, route.altitudeOffsetM)) : 3;
}

export function hasTraceAltitudes(points) {
  if (!points?.length) return false;
  let entry = altitudeCoverage.get(points);
  if (!entry || entry.length !== points.length) {
    entry = {length: points.length, complete: points.every(point => Number.isFinite(point.altitude))};
    altitudeCoverage.set(points, entry);
  }
  return entry.complete;
}

export function traceAltitudeOptions(project, points = project.route.coordinates) {
  const route = project.route;
  const altitudeOffsetM = traceAltitudeOffset(route);
  if (['gpx', 'flight'].includes(route.altitudeMode) && hasTraceAltitudes(points)) return {altitudeMode: 'ABSOLUTE', altitudeOffsetM};
  // An incomplete GPX stays on the terrain instead of dropping missing heights
  // to sea level. The selector explains this fallback for the affected tracks.
  return altitudeOffsetM > 0 ? {altitudeMode: 'RELATIVE_TO_GROUND', altitude: 0, altitudeOffsetM} : {altitudeMode: 'CLAMP_TO_GROUND', altitudeOffsetM};
}

export function traceMapPosition(point, altitudeMode = 'RELATIVE_TO_GROUND', altitude, altitudeOffsetM = 0) {
  const position = {lat: point.lat, lng: point.lng};
  if (altitudeMode === 'ABSOLUTE') position.altitude = point.altitude + altitudeOffsetM;
  else if (altitudeMode !== 'CLAMP_TO_GROUND' && (altitude !== undefined || altitudeOffsetM)) position.altitude = (altitude ?? 0) + altitudeOffsetM;
  return position;
}
