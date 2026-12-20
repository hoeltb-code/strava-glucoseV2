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
