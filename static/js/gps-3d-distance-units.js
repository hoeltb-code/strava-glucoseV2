export const MILE_IN_METERS = 1609.344;

export function markerUnitKilometers(unit) {
  return unit === 'mi' ? MILE_IN_METERS / 1000 : 1;
}

export function formatMarkerDistance(distanceM, unit = 'km') {
  const resolved = unit === 'mi' ? 'mi' : 'km';
  return `${(distanceM / (markerUnitKilometers(resolved) * 1000)).toLocaleString('fr-FR', {maximumFractionDigits: 1})} ${resolved}`;
}

export function setMarkerDistanceUnit(project, value) {
  const settings = project.route.kilometerMarkers ||= {};
  const unit = value === 'mi' ? 'mi' : 'km', previous = settings.unit === 'mi' ? 'mi' : 'km';
  if (unit !== previous) {
    const ratio = markerUnitKilometers(unit) / markerUnitKilometers(previous);
    // Keep saved distances in km for legacy projects and reference-distance
    // calibration. Preserve the number chosen in each interval control when
    // switching units: every 1 km becomes every 1 mi, and conversely.
    settings.intervalKm = (Number(settings.intervalKm) || markerUnitKilometers(previous)) * ratio;
    const segments = [project.route.segments, project.route.trainSegments].filter(Array.isArray).flat();
    for (const segment of segments) {
      if (!segment) continue;
      const interval = Number(segment.kilometerIntervalKm);
      if (Number.isFinite(interval) && interval > 0) segment.kilometerIntervalKm = interval * ratio;
    }
  }
  settings.unit = unit;
}
