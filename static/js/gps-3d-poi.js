// Shared POI service labels for project files, map panels and exports.
const SERVICE_LABELS = Object.freeze({standard: '', 'base-vie': 'Base vie', ravitaillement: 'Ravitaillement'});

export function normalizePoiServiceType(value) {
  return typeof value === 'string' && Object.hasOwn(SERVICE_LABELS, value) ? value : 'standard';
}

export function poiServiceLabel(poi) {
  return SERVICE_LABELS[normalizePoiServiceType(poi?.serviceType)];
}

export function poiServiceFontRatio(scale = 1) {
  const normalized = typeof scale === 'number' && Number.isFinite(scale) ? Math.max(.5, Math.min(2.5, scale)) : 1;
  return .55 * normalized;
}

function normalizedElevation(value) {
  const numeric = typeof value === 'number' || typeof value === 'string' && value.trim() !== '' ? Number(value) : 0;
  return Number.isFinite(numeric) ? Math.max(0, Math.min(3000, numeric)) : 0;
}

export function defaultPoiElevationM(project) {
  return normalizedElevation(project?.poiSettings?.elevationM);
}

export function poiHasCustomElevation(poi) {
  if (typeof poi?.elevationOverride === 'boolean') return poi.elevationOverride;
  // Older projects saved 0 for every new POI, without an inheritance flag.
  // Preserve their nonzero heights as explicit individual choices.
  return normalizedElevation(poi?.elevationM) > 0;
}

export function normalizePoiElevation(poi) {
  poi.elevationOverride = poiHasCustomElevation(poi);
  poi.elevationM = normalizedElevation(poi.elevationM);
  return poi;
}

export function poiElevationM(project, poi) {
  return poiHasCustomElevation(poi) ? normalizedElevation(poi.elevationM) : defaultPoiElevationM(project);
}
