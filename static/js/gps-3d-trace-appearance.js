// Appearance is stored separately from GPX data. Colors remain in their original
// models so HUDs, kilometer markers and saved projects use one source of truth.
export const TRACE_STYLES = Object.freeze([
  {id: 'classic', name: 'Classique'},
  {id: 'minimal', name: 'Minimal'},
  {id: 'neon', name: 'Néon'},
  {id: 'comet', name: 'Comète'},
]);
export const RUNNER_COLORS = ['#28D7FF', '#FF4D8D', '#9EFF67', '#F9D423', '#B48AFF', '#FF975C'];
const TRI_COLORS = {swim: '#20BCEB', bike: '#F9D423', run: '#FF4D8D'};
const TRAIN_COLORS = {outbound: '#3985C6', trail: '#48A77B', return: '#DA9941'};
const validStyle = value => TRACE_STYLES.some(style => style.id === value) ? value : 'classic';
export const traceStyleName = value => TRACE_STYLES.find(style => style.id === value)?.name || 'Classique';
export function traceAppearance(project) {
  const source = project.traceAppearance;
  if (!source || typeof source !== 'object' || Array.isArray(source)) project.traceAppearance = {};
  const config = project.traceAppearance;
  config.version = 1;
  config.sharedStyle = config.sharedStyle !== false;
  config.globalStyle = validStyle(config.globalStyle);
  config.cometLengthM = cometLength(project);
  config.neonIntensityPercent = neonIntensity(project);
  if (config.headSizePx != null) {
    const size = Number(config.headSizePx);
    if (Number.isFinite(size) && size > 0) config.headSizePx = Math.max(6, Math.min(80, size));
    else delete config.headSizePx;
  }
  if (!config.tracks || typeof config.tracks !== 'object' || Array.isArray(config.tracks)) config.tracks = {};
  return config;
}
export function cometLength(project) {
  return Math.max(50, Math.min(20000, Number(project.traceAppearance?.cometLengthM) || 2000));
}
export function neonIntensity(project) {
  return Math.max(50, Math.min(200, Number(project.traceAppearance?.neonIntensityPercent) || 100));
}
export function transitionPanelHeight(project, previousIndex) {
  const key = previousIndex === 0 ? 't1' : 't2';
  const value = project.traceAppearance?.transitionHeightsM?.[key];
  return typeof value === 'number' && Number.isFinite(value) ? Math.max(0, Math.min(500, value)) : previousIndex === 0 ? .5 : 2;
}
export function transitionStemLength(project, previousIndex) {
  const key = previousIndex === 0 ? 't1' : 't2';
  const saved = project.traceAppearance?.transitionStemLengthsM?.[key];
  if (typeof saved === 'number' && Number.isFinite(saved)) return Math.max(0, Math.min(500, saved));
  // Earlier projects stored the panel altitude; convert it to a support length.
  const baseAltitude = previousIndex === 0 ? 0 : 1.5;
  return Math.max(0, transitionPanelHeight(project, previousIndex) - baseAltitude);
}
export function traceHeadColor(project, baseColor) {
  const config = project.traceAppearance;
  return config?.headColorEnabled === true && /^#[0-9a-f]{6}$/i.test(config.headColor || '') ? config.headColor : baseColor;
}
export function traceHeadMetrics(project, cameraRange = 1800, width = project.route.style.strokeWidth, style = 'classic') {
  const requested = Number(project.traceAppearance?.headSizePx);
  const manualSize = Number.isFinite(requested) && requested > 0 ? Math.max(6, Math.min(80, requested)) : null;
  const legacyWidth = style === 'minimal' ? Math.max(3, width * .7) : Math.max(10, width * (style === 'classic' ? 1.6 : 1.7));
  return {
    radiusM: Math.max(3, Math.min(22, (cameraRange || 1800) * .003)) * (manualSize == null ? 1 : manualSize / 14),
    strokeWidth: manualSize ?? legacyWidth,
  };
}
export function traceTracks(project) {
  const route = project.route;
  const make = (id, name, model, colorKey, defaultColor, coordinates, extra = {}) => ({
    id, name, model, colorKey, defaultColor, coordinates: coordinates || [], ...extra,
  });
  if (route.mode === 'runners') return (project.race?.runners || []).map((runner, index) =>
    make(runner.id, runner.name || `Coureur ${index + 1}`, runner, 'color', RUNNER_COLORS[index % RUNNER_COLORS.length], runner.coordinates, {index}));
  if (route.mode === 'triathlon' || route.mode === 'trail-train') {
    const train = route.mode === 'trail-train';
    return (train ? route.trainSegments || [] : route.segments || []).flatMap((segment, index) =>
      train && segment.enabled === false ? [] : [make(`${train ? 'train' : 'tri'}-${segment.sport}`, segment.label, segment, 'color', (train ? TRAIN_COLORS : TRI_COLORS)[segment.sport], segment.coordinates, {index})]);
  }
  if (route.mode === 'city' && project.cityTour?.traceEnabled !== true) return [];
  const tracks = [make('primary', route.mode === 'comparison' ? route.comparison?.stats?.primaryName || 'Trace 1' : 'Trace principale', route.style, 'strokeColor', '#F9D423', route.coordinates)];
  if (route.mode === 'comparison' && route.comparison) {
    const comparison = route.comparison;
    tracks.push(make('comparison', comparison.stats?.secondaryName || 'Trace 2', comparison.style, 'strokeColor', '#20BCEB', comparison.coordinates, {comparison: true}));
  }
  return tracks;
}
export function resolvedTraceStyle(project, id) {
  const config = project.traceAppearance;
  if (!config || config.sharedStyle !== false) return validStyle(config?.globalStyle);
  return validStyle(config.tracks?.[id]?.style ?? config.globalStyle);
}
export function setSharedTraceStyle(project, shared) {
  const config = traceAppearance(project);
  if (!shared) for (const track of traceTracks(project)) {
    // Existing choices survive toggling shared mode and adding new runners.
    if (!Object.hasOwn(config.tracks, track.id)) config.tracks[track.id] = {style: config.globalStyle};
  }
  config.sharedStyle = shared;
}
export function setTraceStyle(project, id, style) {
  const config = traceAppearance(project);
  config.tracks[id] = {...config.tracks[id], style: validStyle(style)};
}
export function pruneTraceAppearance(project) {
  // Keep settings for inactive modes; remove only genuinely removed runners.
  if (!project.traceAppearance?.tracks) return;
  const retained = new Set(['primary', 'comparison', ...Object.keys(TRI_COLORS).map(sport => `tri-${sport}`), ...Object.keys(TRAIN_COLORS).map(sport => `train-${sport}`), ...(project.race?.runners || []).map(runner => runner.id)]);
  for (const id of Object.keys(project.traceAppearance.tracks)) if (!retained.has(id)) delete project.traceAppearance.tracks[id];
}
export function traceColor(track) { return track.model[track.colorKey]; }
export function setTraceColor(track, value) { if (/^#[0-9a-f]{6}$/i.test(value)) track.model[track.colorKey] = value; }
export function rgba(color, opacity = 1) {
  const match = /^#([0-9a-f]{6})$/i.exec(color || '');
  const value = parseInt(match?.[1] || 'f9d423', 16);
  return `rgba(${value >> 16},${value >> 8 & 255},${value & 255},${opacity})`;
}
export function lightTraceColor(color) {
  const value = parseInt((/^#[0-9a-f]{6}$/i.test(color || '') ? color : '#f9d423').slice(1), 16);
  return `#${[value >> 16, value >> 8 & 255, value & 255].map(channel => Math.round(channel + (255 - channel) * .78).toString(16).padStart(2, '0')).join('')}`;
}
export function traceLayers(style, color, width, opacity = 1, intensityPercent = 100) {
  const intensity = Math.max(.5, Math.min(2, intensityPercent / 100));
  if (style === 'neon') return [
    {strokeColor: rgba(color, Math.min(.65, .25 * intensity) * opacity), strokeWidth: width * (3 + 2.5 * intensity)},
    {strokeColor: rgba(color, Math.min(.85, .5 * intensity) * opacity), strokeWidth: width * (2 + 1.2 * intensity)},
    {strokeColor: rgba(color, opacity), strokeWidth: width},
    {strokeColor: rgba(lightTraceColor(color), opacity), strokeWidth: Math.max(1, width * .45)},
  ].map(layer => ({outerWidth: 0, ...layer}));
  if (style === 'minimal') {
    const value = parseInt(String(color).slice(1), 16);
    const light = ((value >> 16) * .2126 + (value >> 8 & 255) * .7152 + (value & 255) * .0722) > 145;
    return [{strokeColor: rgba(color, opacity), strokeWidth: width, outerColor: light ? '#18212B' : '#FFFFFF', outerWidth: .2}];
  }
  return [{strokeColor: rgba(color, (style === 'comet' ? .14 : 1) * opacity), strokeWidth: width, outerWidth: 0}];
}
