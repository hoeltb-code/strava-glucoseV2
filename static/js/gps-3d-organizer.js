import {bearingDegrees, cameraPlanAt, clamp, haversine, normalizeRoute, positionAtDistance, shortestHeading, smoothCameraPose} from './gps-3d-core.js?v=23';
import {createProgressiveLine} from './gps-3d-progressive-line.js?v=1';
import {TRIATHLON_SEGMENTS, buildTimeline, combineSegments, displayedStatsAt, distanceAtTime, stageCameraRanges, timeAtDistance} from './gps-3d-organizer-tri.js?v=3';

const $ = id => document.getElementById(id);
const MAX_KILOMETER_MARKERS = 250;
const DEFAULT_TRACE_COLOR = '#FBFF00';
const KILOMETER_MARKER_ELEVATION_M = 35;
const CAMERA_LOOK_AHEAD_M = 10;
const CAMERA_SMOOTHING_POINTS = 350;
const CAMERA_RANGE_MIN_M = 200;
const CAMERA_RANGE_MAX_M = 3000000;
const CAMERA_RANGE_SLIDER_MAX = 1000;
const TRIATHLON_ALTITUDE_OFFSETS = [undefined, 1.5, 7];
// Short side of the 9:16 preview frame: overlays drawn in pixels are scaled
// from it so a 2K/4K render keeps the proportions validated by the organizer.
const PREVIEW_SHORT_SIDE_PX = 382;
const state = {
  groups: [],
  route: null,
  map: null,
  mapsLibrary: null,
  routeLine: null,
  progressiveRoute: null,
  routeHead: null,
  markers: [],
  filename: '',
  singleName: '',
  titleEdited: false,
  progress: 0,
  playing: false,
  playbackStartedAt: 0,
  animationFrame: 0,
  lastTraceUpdate: 0,
  cameraPose: null,
  lastCameraFrame: 0,
  lastCameraMode: null,
  activeStep: 1,
  unlockedStep: 1,
  sport: '',
  singleRoute: null,
  tri: TRIATHLON_SEGMENTS.map(() => ({route: null, name: '', filename: ''})),
  layout: [],
  triCameraEdited: TRIATHLON_SEGMENTS.map(() => false),
  lines: [],
  transitionMarkers: [],
  aspect: '9:16',
  overlayScale: 1,
  renderStepSec: null,
};

function parseGpx(text) {
  const documentXml = new DOMParser().parseFromString(text, 'application/xml');
  if (documentXml.querySelector('parsererror')) throw Error('Le fichier GPX est XML invalide.');

  const elementsByLocalName = (root, names) => [...root.getElementsByTagName('*')]
    .filter(element => names.includes(element.localName || element.nodeName.split(':').at(-1)));
  const groups = elementsByLocalName(documentXml, ['trk', 'rte']).map((element, index) => {
    const points = elementsByLocalName(element, ['trkpt', 'rtept']).map(point => ({
      lat: point.getAttribute('lat'),
      lng: point.getAttribute('lon'),
      altitude: elementsByLocalName(point, ['ele'])[0]?.textContent,
    }));
    return {
      name: elementsByLocalName(element, ['name'])[0]?.textContent?.trim() || `Trace ${index + 1}`,
      points,
    };
  }).filter(group => group.points.length > 1);

  if (groups.length) return groups;

  const points = elementsByLocalName(documentXml, ['trkpt', 'rtept', 'wpt']).map(point => ({
    lat: point.getAttribute('lat'),
    lng: point.getAttribute('lon'),
    altitude: elementsByLocalName(point, ['ele'])[0]?.textContent,
  }));
  return points.length > 1 ? [{name: 'Parcours', points}] : [];
}

function parseDecimal(id) {
  const value = $(id).value.trim().replace(',', '.');
  return value === '' ? null : Number(value);
}

function cameraRangeFromSlider(value) {
  const ratio = clamp((Number(value) || 0) / CAMERA_RANGE_SLIDER_MAX, 0, 1);
  return CAMERA_RANGE_MIN_M * Math.pow(CAMERA_RANGE_MAX_M / CAMERA_RANGE_MIN_M, ratio);
}

function formatCameraRange(meters) {
  const value = clamp(Number(meters) || CAMERA_RANGE_MIN_M, CAMERA_RANGE_MIN_M, CAMERA_RANGE_MAX_M);
  return value < 1000
    ? `${Math.round(value)} m`
    : `${(value / 1000).toLocaleString('fr-FR', {minimumFractionDigits: 1, maximumFractionDigits: 1})} km`;
}

function formatNumber(value, digits = 1) {
  return Number(value).toLocaleString('fr-FR', {maximumFractionDigits: digits});
}

function selectedTraceColor() {
  return $('organizer-trace-color').value || DEFAULT_TRACE_COLOR;
}

function traceWidthPx() {
  return Number($('organizer-trace-width').value) * state.overlayScale;
}

// Width of the 9:16 area inside the frame: in 16:9 the title and profile keep
// the size they have in the vertical preview relative to the frame height.
function frameBaseWidth() {
  const frame = document.querySelector('.organizer-map-frame');
  return Math.max(1, Math.min(frame.clientWidth, frame.clientHeight * 9 / 16));
}

function setStatus(message, isError = false) {
  const status = $('organizer-gpx-status');
  status.textContent = message;
  status.classList.toggle('is-error', isError);
}

function renderWizardSteps() {
  for (const section of document.querySelectorAll('.organizer-step')) {
    const step = Number(section.dataset.step);
    const trigger = section.querySelector('.organizer-step-trigger');
    const panel = section.querySelector('.organizer-step-panel');
    const active = step === state.activeStep;
    trigger.disabled = step > state.unlockedStep;
    trigger.setAttribute('aria-expanded', String(active));
    panel.hidden = !active;
    section.classList.toggle('is-open', active);
    section.classList.toggle('is-done', !active && step < state.unlockedStep);
  }
  const total = document.querySelectorAll('.organizer-step').length;
  $('organizer-progress-label').textContent = `Étape ${state.activeStep} sur ${total}`;
  $('organizer-progress-fill').style.width = `${(state.unlockedStep / total) * 100}%`;
  if (state.activeStep === total) renderSubmissionSummary();
}

function openWizardStep(step, unlock = false) {
  if (unlock) state.unlockedStep = Math.max(state.unlockedStep, step);
  if (step > state.unlockedStep) return;
  state.activeStep = step;
  renderWizardSteps();
}

const isTriathlon = () => state.sport === 'triathlon';
const triEl = (className, index) => document.querySelector(`.${className}[data-segment="${index}"]`);

function parseInputDecimal(input) {
  const value = String(input?.value ?? '').trim().replace(',', '.');
  return value === '' ? null : Number(value);
}

function segmentSettings() {
  if (!isTriathlon()) {
    return [{
      label: '',
      color: selectedTraceColor(),
      distanceOverride: parseDecimal('organizer-distance-override'),
      gainOverride: parseDecimal('organizer-gain-override'),
      kmEnabled: $('organizer-km-enabled').checked,
      kmInterval: parseDecimal('organizer-km-interval'),
    }];
  }
  return TRIATHLON_SEGMENTS.map((defaults, index) => ({
    label: defaults.label,
    color: triEl('organizer-tri-color', index)?.value || defaults.color,
    distanceOverride: parseInputDecimal(triEl('organizer-tri-distance', index)),
    gainOverride: parseInputDecimal(triEl('organizer-tri-gain', index)),
    kmEnabled: !!triEl('organizer-tri-km-enabled', index)?.checked,
    kmInterval: parseInputDecimal(triEl('organizer-tri-km-interval', index)),
  }));
}

// One entry per drawn trace: GPX geometry, chained offsets and official figures.
function segmentEntries() {
  const settings = segmentSettings();
  return state.layout.map((segment, index) => {
    const setting = settings[index] || settings[0];
    const distanceValid = Number.isFinite(setting.distanceOverride) && setting.distanceOverride > 0;
    const gainValid = Number.isFinite(setting.gainOverride) && setting.gainOverride >= 0;
    return {
      ...segment,
      ...setting,
      distanceKm: distanceValid ? setting.distanceOverride : segment.totalDistanceM / 1000,
      gainM: gainValid ? setting.gainOverride : segment.route.gainM,
    };
  });
}

function currentStats() {
  if (!state.route) return {distanceKm: null, gainM: null};
  return segmentEntries().reduce((total, entry) => ({
    distanceKm: total.distanceKm + entry.distanceKm,
    gainM: total.gainM + entry.gainM,
  }), {distanceKm: 0, gainM: 0});
}

function currentTimeline() {
  const weights = isTriathlon() ? TRIATHLON_SEGMENTS.map(segment => segment.durationPercent) : [1];
  return buildTimeline(state.layout, validDuration() || 45, weights);
}

function currentFrame() {
  const elapsedSec = state.progress * (validDuration() || 45);
  if (!state.route) return {elapsedSec, distanceM: 0, stageIndex: 0, transition: null};
  return {elapsedSec, ...distanceAtTime(currentTimeline(), elapsedSec)};
}

function sliderFromCameraRange(range) {
  const ratio = Math.log(clamp(range, CAMERA_RANGE_MIN_M, CAMERA_RANGE_MAX_M) / CAMERA_RANGE_MIN_M)
    / Math.log(CAMERA_RANGE_MAX_M / CAMERA_RANGE_MIN_M);
  return Math.round(ratio * CAMERA_RANGE_SLIDER_MAX);
}

function cameraTiltForStage(index) {
  const slider = isTriathlon() && triEl('organizer-tri-camera-tilt', index);
  return Number((slider || $('organizer-camera-tilt')).value);
}

function cameraRangeForStage(index) {
  const slider = isTriathlon() && triEl('organizer-tri-camera-height', index);
  return cameraRangeFromSlider((slider || $('organizer-camera-height')).value);
}

// Fills the per-discipline heights the organizer has not adjusted by hand.
function applyTriathlonCameraDefaults({force = false} = {}) {
  if (!state.route || !isTriathlon()) return;
  if (force) state.triCameraEdited = state.triCameraEdited.map(() => false);
  stageCameraRanges(currentTimeline()).forEach((range, index) => {
    const slider = triEl('organizer-tri-camera-height', index);
    if (slider && !state.triCameraEdited[index]) slider.value = String(sliderFromCameraRange(range));
  });
}

function stageColor(index) {
  return segmentSettings()[index]?.color || selectedTraceColor();
}

function validDuration() {
  const duration = Number($('organizer-duration').value);
  return Number.isFinite(duration) && duration >= 10 && duration <= 300 ? duration : null;
}

function formatClock(seconds) {
  const total = Math.max(0, Math.floor(Number(seconds) || 0));
  const minutes = Math.floor(total / 60);
  return `${String(minutes).padStart(2, '0')}:${String(total % 60).padStart(2, '0')}`;
}

function traceHeadCircle(center, radiusM, segments = 24) {
  const latScale = 111320;
  const lngScale = latScale * Math.max(0.2, Math.cos(center.lat * Math.PI / 180));
  return Array.from({length: segments + 1}, (_, index) => {
    const angle = 2 * Math.PI * index / segments;
    return {
      lat: center.lat + Math.cos(angle) * radiusM / latScale,
      lng: center.lng + Math.sin(angle) * radiusM / lngScale,
      altitude: 2,
    };
  });
}

function verticalMarkerPath(position, heightM = KILOMETER_MARKER_ELEVATION_M) {
  const leanM = 0.35;
  const path = [
    {lat: position.lat, lng: position.lng, altitude: 0.5},
    {lat: position.lat + leanM / 111320 * clamp(heightM / KILOMETER_MARKER_ELEVATION_M, 0, 1), lng: position.lng, altitude: Math.max(0.6, heightM)},
  ];
  return path;
}

function escapeSvgText(value) {
  return String(value).replace(/[&<>"']/g, char => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[char]));
}

function kilometerLabelTemplate(label, color) {
  const width = Math.max(58, Math.round(22 + label.length * 9.6));
  const height = 32;
  const template = document.createElement('template');
  const scale = state.overlayScale;
  template.innerHTML = `<svg xmlns="http://www.w3.org/2000/svg" width="${width * scale}" height="${height * scale}" viewBox="0 0 ${width} ${height}">
<rect x="1" y="1" width="${width - 2}" height="${height - 2}" rx="5" fill="${color}" fill-opacity="0.5" stroke="${color}" stroke-width="2"/>
<text x="${width / 2}" y="${height / 2 + 6}" text-anchor="middle" font-family="Manrope,Arial,sans-serif" font-size="16" font-weight="700" fill="#ffffff" stroke="rgba(0,0,0,0.55)" stroke-width="2.5" paint-order="stroke">${escapeSvgText(label)}</text>
</svg>`;
  return template;
}

function easedProgress(value) {
  const progress = clamp(value, 0, 1);
  return progress * progress * (3 - 2 * progress);
}

function updateKilometerMarkerAnimation(entry, timeSec) {
  const elapsed = timeSec - entry.startAtSec;
  const rise = Math.round(easedProgress(elapsed / 0.3) * 20) / 20;
  if (entry.rise !== rise) {
    entry.rise = rise;
    entry.line.path = verticalMarkerPath(entry.position, KILOMETER_MARKER_ELEVATION_M * rise);
  }
  setOverlayAttached(entry.marker, rise >= 1);
}

function setOverlayAttached(node, attached) {
  if (!node || !state.map) return false;
  const wasAttached = node.isConnected;
  node.style.display = attached ? '' : 'none';
  if (attached && !wasAttached) state.map.append(node);
  else if (!attached && wasAttached) node.remove();
  return wasAttached !== attached;
}

function clearMarkers() {
  for (const entry of state.markers) {
    for (const node of [entry.line, entry.marker]) if (node) node.style.display = 'none';
    entry.line?.remove();
    entry.marker?.remove();
  }
  state.markers = [];
}

function clearTransitionMarkers() {
  for (const entry of state.transitionMarkers) {
    entry.line.style.display = 'none';
    entry.marker.style.display = 'none';
    entry.line.remove();
    entry.marker.remove();
  }
  state.transitionMarkers = [];
}

let transitionGradientId = 0;
function transitionLabelTemplate(before, after) {
  const id = `organizer-transition-${++transitionGradientId}`;
  const template = document.createElement('template');
  template.innerHTML = `<svg xmlns="http://www.w3.org/2000/svg" width="${138 * state.overlayScale}" height="${36 * state.overlayScale}" viewBox="0 0 138 36">
<defs><linearGradient id="${id}" x1="0" y1="0" x2="1" y2="1"><stop offset="0.494" stop-color="${before}"/><stop offset="0.506" stop-color="${after}"/></linearGradient></defs>
<rect x="1.5" y="1.5" width="135" height="33" rx="6" fill="url(#${id})" stroke="#ffffff" stroke-opacity="0.85" stroke-width="2"/>
<text x="69" y="24" text-anchor="middle" font-family="Manrope,Arial,sans-serif" font-size="15" font-weight="800" letter-spacing="0.6" fill="#ffffff" stroke="rgba(0,0,0,0.6)" stroke-width="2.5" paint-order="stroke">TRANSITION</text>
</svg>`;
  return template;
}

function renderTransitionMarkers() {
  clearTransitionMarkers();
  if (!state.map || !state.route || !isTriathlon()) return;
  const settings = segmentSettings();
  for (const transition of currentTimeline().transitions) {
    const position = transition.position;
    if (!position) continue;
    const before = settings[transition.index].color;
    const after = settings[transition.index + 1].color;
    const marker = new state.mapsLibrary.Marker3DElement({
      position: {lat: position.lat, lng: position.lng, altitude: KILOMETER_MARKER_ELEVATION_M * 1.4},
      altitudeMode: 'RELATIVE_TO_GROUND',
      collisionBehavior: 'REQUIRED',
      drawsWhenOccluded: true,
      extruded: false,
      sizePreserved: true,
      zIndex: 30,
    });
    marker.append(transitionLabelTemplate(before, after));
    const line = new state.mapsLibrary.Polyline3DElement({
      altitudeMode: 'RELATIVE_TO_GROUND',
      strokeColor: before,
      strokeWidth: 3 * state.overlayScale,
      drawsOccludedSegments: false,
      geodesic: false,
      zIndex: 28,
    });
    line.path = verticalMarkerPath(position, KILOMETER_MARKER_ELEVATION_M * 1.4);
    state.transitionMarkers.push({index: transition.index, marker, line});
  }
}

function renderKilometerMarkers() {
  clearMarkers();
  const singleInterval = parseDecimal('organizer-km-interval');
  const note = $('organizer-km-note');
  $('organizer-km-interval-value').value = `${formatNumber(singleInterval || 1, 0)} km`;
  note.textContent = $('organizer-km-enabled').checked ? 'Les bornes apparaissent au passage pendant la lecture.' : '';
  TRIATHLON_SEGMENTS.forEach((_, index) => {
    const enabled = !!triEl('organizer-tri-km-enabled', index)?.checked;
    const field = triEl('organizer-tri-km-field', index);
    if (field) field.hidden = !enabled;
    const output = triEl('organizer-tri-km-value', index);
    if (output) output.value = `${formatNumber(parseInputDecimal(triEl('organizer-tri-km-interval', index)) || 0)} km`;
  });
  if (!state.map || !state.route) return;

  const timeline = currentTimeline();
  for (const entry of segmentEntries()) {
    if (!entry.kmEnabled) continue;
    const intervalKm = entry.kmInterval;
    if (!Number.isFinite(intervalKm) || intervalKm <= 0) {
      if (!isTriathlon()) note.textContent = 'Saisissez un intervalle positif pour afficher les repères.';
      continue;
    }
    const referenceDistanceM = entry.distanceKm * 1000;
    if (!Number.isFinite(referenceDistanceM) || referenceDistanceM <= 0) continue;
    const requestedCount = Math.floor((referenceDistanceM + 1) / (intervalKm * 1000));
    const markerCount = Math.min(requestedCount, MAX_KILOMETER_MARKERS);
    const stage = timeline.stages[entry.index] || timeline.stages[0];
    const stepM = intervalKm * 1000 / referenceDistanceM * entry.totalDistanceM;
    const stepSec = entry.totalDistanceM > 0 ? (stage.endAtSec - stage.startAtSec) * stepM / entry.totalDistanceM : 5;
    // Markers pop up shortly before the head reaches them; on fast segments the
    // window shrinks with the marker spacing so only ~2 stay on screen.
    const leadSec = clamp(stepSec * 0.75, 0.4, 1);
    const afterSec = clamp(stepSec * 1.25, 0.6, 4);
    for (let index = 1; index <= markerCount; index++) {
      const displayedDistanceKm = index * intervalKm;
      const localDistanceM = displayedDistanceKm * 1000 / referenceDistanceM * entry.totalDistanceM;
      const routePosition = positionAtDistance(entry.route.points, localDistanceM);
      if (!routePosition) continue;

      const label = `${formatNumber(displayedDistanceKm)} km`;
      const marker = new state.mapsLibrary.Marker3DElement({
        position: {
          lat: routePosition.lat + 0.35 / 111320,
          lng: routePosition.lng,
          altitude: KILOMETER_MARKER_ELEVATION_M,
        },
        altitudeMode: 'RELATIVE_TO_GROUND',
        collisionBehavior: 'REQUIRED',
        drawsWhenOccluded: false,
        extruded: false,
        sizePreserved: true,
        zIndex: 20,
      });
      marker.append(kilometerLabelTemplate(label, entry.color));
      const line = new state.mapsLibrary.Polyline3DElement({
        altitudeMode: 'RELATIVE_TO_GROUND',
        strokeColor: entry.color,
        strokeWidth: 3 * state.overlayScale,
        drawsOccludedSegments: false,
        geodesic: false,
        zIndex: 18,
      });
      line.path = verticalMarkerPath(routePosition, 0);
      const arrivalAtSec = timeAtDistance(timeline, entry.startDistanceM + localDistanceM);
      const startAtSec = Math.max(0, arrivalAtSec - leadSec);
      state.markers.push({
        marker, line, position: routePosition, rise: 0,
        startAtSec, endAtSec: Math.min(arrivalAtSec + afterSec, Math.max(stage.endAtSec, arrivalAtSec + 0.6)),
      });
    }
    if (isTriathlon()) continue;
    if (requestedCount > MAX_KILOMETER_MARKERS) {
      note.textContent = `Aperçu limité aux ${MAX_KILOMETER_MARKERS} premiers repères. Augmentez l’intervalle pour afficher le reste.`;
    } else if (requestedCount === 0) {
      note.textContent = 'La distance officielle est plus courte que l’intervalle choisi : aucune borne ne sera placée.';
    }
  }
}

function updateStats() {
  const checks = isTriathlon()
    ? TRIATHLON_SEGMENTS.map((segment, index) => ({
      label: `${segment.label} : `,
      distance: parseInputDecimal(triEl('organizer-tri-distance', index)),
      gain: parseInputDecimal(triEl('organizer-tri-gain', index)),
    }))
    : [{label: '', distance: parseDecimal('organizer-distance-override'), gain: parseDecimal('organizer-gain-override')}];
  const invalid = checks.map(check => ({
    distance: check.distance !== null && (!Number.isFinite(check.distance) || check.distance <= 0),
    gain: check.gain !== null && (!Number.isFinite(check.gain) || check.gain < 0),
  }));
  const messages = checks.flatMap((check, index) => {
    if (invalid[index].distance) return [`${check.label}la distance doit être un nombre positif.`];
    if (invalid[index].gain) return [`${check.label}le D+ doit être un nombre supérieur ou égal à zéro.`];
    return [];
  }).map(message => message.charAt(0).toLocaleUpperCase('fr-FR') + message.slice(1));
  const error = $('organizer-stats-error');
  error.hidden = !messages.length;
  error.textContent = messages.join(' ');

  const entries = state.route ? segmentEntries() : [];
  const show = (element, entry, invalidValue, value) => {
    if (element) element.textContent = !entry || invalidValue || !Number.isFinite(value) ? '—' : element.dataset.unit === 'km'
      ? `${formatNumber(value, 2)} km` : `${formatNumber(value, 0)} m`;
  };
  if (isTriathlon()) {
    TRIATHLON_SEGMENTS.forEach((_, index) => {
      const entry = entries[index];
      show(triEl('organizer-tri-stat-distance', index), entry, invalid[index].distance, entry?.distanceKm);
      show(triEl('organizer-tri-stat-gain', index), entry, invalid[index].gain, entry?.gainM);
    });
  } else {
    const entry = entries[0];
    show($('organizer-stat-distance'), entry, invalid[0].distance, entry?.distanceKm);
    show($('organizer-stat-gain'), entry, invalid[0].gain, entry?.gainM);
  }
  renderKilometerMarkers();
}

function updateTraceStyle() {
  $('organizer-trace-width-value').value = `${$('organizer-trace-width').value} px`;
  const width = traceWidthPx();
  $('organizer-trace-color-value').value = selectedTraceColor().toUpperCase();
  document.querySelectorAll('.organizer-single-card').forEach(card => card.style.setProperty('--segment-color', selectedTraceColor()));
  const settings = segmentSettings();
  TRIATHLON_SEGMENTS.forEach((segment, index) => {
    const color = triEl('organizer-tri-color', index)?.value || segment.color;
    const output = triEl('organizer-tri-color-value', index);
    if (output) output.value = color.toUpperCase();
    document.querySelectorAll(`.organizer-tri-card[data-segment="${index}"]`)
      .forEach(card => card.style.setProperty('--segment-color', color));
  });
  state.lines.forEach((entry, index) => {
    entry.line.strokeWidth = width;
    entry.line.strokeColor = settings[index]?.color || selectedTraceColor();
  });
  if (state.routeHead) state.routeHead.strokeWidth = Math.max(10 * state.overlayScale, width * 1.6);
  renderKilometerMarkers();
  renderTransitionMarkers();
  if (state.route && state.map) {
    state.lastTraceUpdate = 0;
    renderProgress(state.progress);
  }
}

function updateRouteHead(distanceM, color = selectedTraceColor(), visible = true) {
  if (!state.routeHead || !state.route) return;
  state.routeHead.style.display = visible ? '' : 'none';
  const head = positionAtDistance(state.route.points, distanceM);
  if (!head) return;
  const range = state.cameraPose?.range || state.map?.range || cameraRangeFromSlider($('organizer-camera-height').value);
  state.routeHead.path = traceHeadCircle(head, clamp(range * 0.003, 3, 22));
  state.routeHead.strokeWidth = Math.max(10 * state.overlayScale, traceWidthPx() * 1.6);
  state.routeHead.strokeColor = color;
}

function updateMapCamera(distanceM, elapsedSec, range = cameraRangeFromSlider($('organizer-camera-height').value), tilt = Number($('organizer-camera-tilt').value)) {
  if (!state.map || !state.route) return;
  const mode = 'follow';
  const pose = cameraPlanAt(state.route.points, distanceM, elapsedSec, {
    auto: true,
    heading: 35,
    tilt,
    range,
    // Near-zero anticipation: the camera stays on the head; only the heading
    // window scales with the camera height.
    lookAheadM: CAMERA_LOOK_AHEAD_M,
    smoothingM: clamp(range * 0.6, 500, 9000),
    smoothingPoints: CAMERA_SMOOTHING_POINTS,
    floatDeg: 0,
  });
  // Low camera: look straight along the local trace direction and keep the
  // head centred, otherwise it quickly leaves the frame. Blends back to the
  // smoother wide-view plan as the camera climbs.
  const wide = clamp((range - 250) / (1500 - 250), 0, 1);
  const head = positionAtDistance(state.route.points, distanceM);
  let heading = pose.heading;
  let target = pose.target || head;
  if (wide < 1 && head) {
    const total = state.route.totalDistanceM;
    const windowM = clamp(range * 0.35, 25, 450);
    const behind = positionAtDistance(state.route.points, clamp(distanceM - windowM * 0.5, 0, total));
    const ahead = positionAtDistance(state.route.points, clamp(distanceM + windowM, 0, total));
    if (behind && ahead && haversine(behind, ahead) > 2) {
      const local = bearingDegrees(behind, ahead);
      heading = (local + (shortestHeading(local, pose.heading) - local) * wide + 360) % 360;
    }
    if (target) {
      target = {
        lat: head.lat + (target.lat - head.lat) * wide,
        lng: head.lng + (target.lng - head.lng) * wide,
        altitude: (Number(head.altitude) || 0) + ((Number(target.altitude) || 0) - (Number(head.altitude) || 0)) * wide,
      };
    }
  }
  const desired = {
    target: target ? {lat: target.lat, lng: target.lng, altitude: Number(target.altitude) || 0} : null,
    range: pose.range,
    tilt: pose.tilt,
    heading,
  };
  const now = performance.now();
  // Frame-by-frame render: the smoothing advances exactly one video frame.
  const stepSec = state.renderStepSec;
  const dt = stepSec ?? (state.lastCameraFrame ? Math.min(0.1, Math.max(0.001, (now - state.lastCameraFrame) / 1000)) : 0);
  const snap = stepSec == null
    ? !state.playing || !state.cameraPose || state.lastCameraMode !== mode
    : !state.cameraPose;
  state.cameraPose = snap ? desired : smoothCameraPose(state.cameraPose, desired, dt, {
    centerTau: 0.3 + 0.7 * wide,
    angleTau: 0.5 + 0.55 * wide,
    zoomTau: 1.5,
  });
  state.lastCameraFrame = now;
  state.lastCameraMode = mode;
  if (state.cameraPose.target) state.map.center = state.cameraPose.target;
  state.map.range = state.cameraPose.range;
  state.map.tilt = state.cameraPose.tilt;
  state.map.heading = state.cameraPose.heading;
}

function renderTriathlonCameraOutputs() {
  TRIATHLON_SEGMENTS.forEach((_, index) => {
    const output = triEl('organizer-tri-camera-value', index);
    if (output) output.value = formatCameraRange(cameraRangeForStage(index));
    const tiltOutput = triEl('organizer-tri-tilt-value', index);
    if (tiltOutput) tiltOutput.value = `${cameraTiltForStage(index)}°`;
  });
}

function updateCamera() {
  const range = cameraRangeFromSlider($('organizer-camera-height').value);
  $('organizer-camera-height-value').value = formatCameraRange(range);
  renderTriathlonCameraOutputs();
  if (!state.map) return;
  if (!state.route) {
    state.cameraPose = null;
    state.lastCameraMode = 'follow';
    state.map.range = range;
    state.map.tilt = cameraTiltForStage(0);
    return;
  }
  const frame = currentFrame();
  updateMapCamera(frame.distanceM, frame.elapsedSec, cameraRangeForStage(frame.stageIndex), cameraTiltForStage(frame.stageIndex));
  updateRouteHead(frame.distanceM, stageColor(frame.stageIndex), !frame.transition);
}

function disposeRouteLines() {
  for (const entry of state.lines) entry.progressive.dispose();
  state.lines = [];
  state.routeHead?.remove();
  state.routeHead = null;
  clearTransitionMarkers();
}

function setupRouteMap() {
  if (!state.map || !state.route) return;
  disposeRouteLines();
  const width = traceWidthPx();
  state.lines = segmentEntries().map((entry, index) => {
    const line = new state.mapsLibrary.Polyline3DElement({
      strokeColor: entry.color,
      outerWidth: 0,
      strokeWidth: width,
      altitudeMode: 'RELATIVE_TO_GROUND',
      drawsOccludedSegments: false,
      geodesic: true,
      zIndex: 2 + index * 2,
    });
    state.map.append(line);
    return {line, progressive: createProgressiveLine({lib: state.mapsLibrary, setOverlayAttached}, line)};
  });
  state.routeHead = new state.mapsLibrary.Polyline3DElement({
    strokeColor: stageColor(0),
    strokeWidth: Math.max(10 * state.overlayScale, width * 1.6),
    outerWidth: 0,
    altitudeMode: 'RELATIVE_TO_GROUND',
    drawsOccludedSegments: false,
    geodesic: true,
    zIndex: 10,
  });
  state.map.append(state.routeHead);
  renderTransitionMarkers();
  state.lastTraceUpdate = 0;
  renderProgress(state.progress);
}

const PROFILE_LAYOUT = {xPercent: 51, yPercent: 75, widthPercent: 70, heightPercent: 18, fontSizePercent: 113};
const PROFILE_LAYOUT_LANDSCAPE = {xPercent: 50, yPercent: 79, widthPercent: 44, heightPercent: 25, fontSizePercent: 113};
const profileCache = new WeakMap();

function profileData(points) {
  if (!points?.length) return null;
  if (profileCache.has(points)) return profileCache.get(points);
  const total = Number(points.at(-1)?.distanceM) || 0;
  const count = Math.min(600, Math.max(2, points.length));
  const samples = [];
  for (let index = 0; index < count; index++) {
    const distance = total * index / (count - 1);
    const altitude = Number(positionAtDistance(points, distance)?.altitude);
    if (Number.isFinite(altitude)) samples.push({distance, altitude});
  }
  const hasAltitude = points.some(point => Number.isFinite(point.altitude));
  if (!hasAltitude || samples.length < 2 || total <= 0) {
    profileCache.set(points, null);
    return null;
  }
  const rawMin = Math.min(...samples.map(sample => sample.altitude));
  const rawMax = Math.max(...samples.map(sample => sample.altitude));
  const padding = Math.max(8, (rawMax - rawMin) * 0.08);
  const min = rawMin - padding;
  const span = Math.max(1, rawMax + padding - min);
  const x = distance => 1000 * clamp(distance / total, 0, 1);
  const y = altitude => 8 + (rawMax + padding - altitude) / span * 222;
  const line = samples.map((sample, index) => `${index ? 'L' : 'M'}${x(sample.distance).toFixed(2)} ${y(sample.altitude).toFixed(2)}`).join(' ');
  const area = `M0 238 ${line.replace(/^M/, 'L')} L1000 238 Z`;
  let gain = 0;
  const cumulativeGain = points.map((point, index) => {
    if (index) {
      const from = Number(points[index - 1].altitude);
      const to = Number(point.altitude);
      if (Number.isFinite(from) && Number.isFinite(to) && to > from) gain += to - from;
    }
    return gain;
  });
  const data = {total, rawMin, rawMax, x, y, line, area, cumulativeGain, totalGain: gain};
  profileCache.set(points, data);
  return data;
}

function gainAtDistance(points, data, distanceM) {
  let low = 0;
  let high = points.length - 1;
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if ((Number(points[middle].distanceM) || 0) <= distanceM) low = middle;
    else high = middle - 1;
  }
  return data.cumulativeGain[low] || 0;
}

function profileSparkleProgress(timeSec) {
  const random = index => {
    const value = Math.sin((index + 1) * 78.233) * 43758.5453;
    return value - Math.floor(value);
  };
  const duration = 1.45;
  const time = Math.max(0, Number(timeSec) || 0);
  let start = 5 + random(0) * 4;
  for (let index = 1; start <= time && index < 1000; index++) {
    if (time < start + duration) return (time - start) / duration;
    start += 9 + random(index) * 9;
  }
  return null;
}

function renderProfileSparkle(hud, timeSec) {
  const star = $('organizer-profile-star');
  const progress = profileSparkleProgress(timeSec);
  if (progress === null || hud.clientWidth < 2 || hud.clientHeight < 2) {
    star.style.opacity = '0';
    return;
  }
  const inset = 4;
  const width = Math.max(1, hud.clientWidth - inset * 2);
  const height = Math.max(1, hud.clientHeight - inset * 2);
  let distance = progress * 2 * (width + height);
  let x = inset;
  let y = inset;
  if (distance <= width) x += distance;
  else if ((distance -= width) <= height) { x += width; y += distance; }
  else if ((distance -= height) <= width) { x += width - distance; y += height; }
  else { distance -= width; y += height - distance; }
  const glow = Math.sin(Math.PI * progress);
  const pulse = 1 + 0.28 * Math.sin(progress * Math.PI * 10);
  star.style.left = `${x}px`;
  star.style.top = `${y}px`;
  star.style.opacity = String(Math.pow(Math.max(0, glow), 0.65));
  star.style.transform = `translate(-50%,-50%) scale(${pulse.toFixed(3)}) rotate(${(progress * 540).toFixed(1)}deg)`;
}

function renderProfileHud() {
  const hud = $('organizer-profile-hud');
  const enabled = $('organizer-profile-enabled').checked;
  $('organizer-profile-controls').hidden = !enabled;
  const points = state.route?.points;
  const data = enabled ? profileData(points) : null;
  $('organizer-profile-note').textContent = enabled && state.route && !data
    ? 'Cette trace GPX ne contient pas d’altitude : le profil ne peut pas être affiché.' : '';
  if (!data) {
    hud.hidden = true;
    return;
  }
  const frameWidth = frameBaseWidth();
  const layout = state.aspect === '16:9' ? PROFILE_LAYOUT_LANDSCAPE : PROFILE_LAYOUT;
  const fontScale = layout.fontSizePercent / 100;
  const frame = currentFrame();
  hud.hidden = false;
  hud.style.left = `${layout.xPercent}%`;
  hud.style.top = `${layout.yPercent}%`;
  hud.style.width = `${layout.widthPercent}%`;
  hud.style.height = `${layout.heightPercent}%`;
  hud.style.setProperty('--profile-color', stageColor(frame.stageIndex));
  hud.style.setProperty('--profile-value-font-size', `${frameWidth * 0.053 * fontScale}px`);
  hud.style.setProperty('--profile-label-font-size', `${frameWidth * 0.0175 * fontScale}px`);
  hud.style.setProperty('--profile-meta-font-size', `${frameWidth * 0.015 * fontScale}px`);
  if (hud.profileData !== data) {
    hud.profileData = data;
    for (const id of ['organizer-profile-area', 'organizer-profile-area-progress']) $(id).setAttribute('d', data.area);
    for (const id of ['organizer-profile-line', 'organizer-profile-line-progress']) $(id).setAttribute('d', data.line);
    $('organizer-profile-min').textContent = `${Math.round(data.rawMin).toLocaleString('fr-FR')} M`;
    $('organizer-profile-max').textContent = `${Math.round(data.rawMax).toLocaleString('fr-FR')} M`;
  }
  const distanceM = frame.distanceM;
  const x = data.x(distanceM);
  const displayed = displayedStatsAt(segmentEntries().map(entry => {
    const segmentData = profileData(entry.route.points);
    return {
      startDistanceM: entry.startDistanceM,
      endDistanceM: entry.endDistanceM,
      distanceKm: entry.distanceKm,
      gainM: entry.gainM,
      totalGainM: segmentData?.totalGain || 0,
      gainAtLocal: localM => segmentData ? gainAtDistance(entry.route.points, segmentData, localM) : 0,
    };
  }), distanceM);
  $('organizer-profile-progress-rect').setAttribute('width', String(1000 * clamp(distanceM / data.total, 0, 1)));
  $('organizer-profile-cursor').setAttribute('x1', String(x));
  $('organizer-profile-cursor').setAttribute('x2', String(x));
  $('organizer-profile-distance').textContent = displayed.distanceKm.toLocaleString('fr-FR', {minimumFractionDigits: 1, maximumFractionDigits: 1});
  $('organizer-profile-gain').textContent = Math.round(displayed.gainM).toLocaleString('fr-FR');
  renderProfileSparkle(hud, state.progress * (validDuration() || 45));
}

function renderProgress(progress) {
  state.progress = clamp(Number(progress) || 0, 0, 1);
  if (!state.playing) updatePlaybackButton();
  const duration = validDuration();
  $('organizer-progress').value = String(Math.round(state.progress * 1000));
  renderProfileHud();
  $('organizer-duration-value').value = formatClock(duration || 45);
  $('organizer-playback-time').value = duration
    ? `${formatClock(state.progress * duration)} / ${formatClock(duration)}`
    : 'Durée : 10 à 300 s';
  if (!state.route || !state.map) return;

  const frame = currentFrame();
  const {distanceM, elapsedSec} = frame;
  const now = performance.now();
  const refresh = !state.playing || !state.lastTraceUpdate || now - state.lastTraceUpdate >= 50;
  const width = traceWidthPx();
  segmentEntries().forEach((entry, index) => {
    const lineEntry = state.lines[index];
    if (!lineEntry) return;
    const localDistanceM = clamp(distanceM - entry.startDistanceM, 0, entry.totalDistanceM);
    const visible = localDistanceM > 0 && entry.route.points.length > 1;
    lineEntry.line.style.display = visible ? '' : 'none';
    if (!refresh) return;
    lineEntry.progressive.update(entry.route.points, localDistanceM, {
      visible,
      optimize: true,
      altitude: isTriathlon() ? TRIATHLON_ALTITUDE_OFFSETS[index] : undefined,
      style: {strokeColor: entry.color, strokeWidth: width, outerWidth: 0, zIndex: 2 + index * 2},
    });
  });
  if (refresh) state.lastTraceUpdate = now;
  for (const entry of state.transitionMarkers) {
    const visible = frame.transition?.index === entry.index;
    setOverlayAttached(entry.line, visible);
    setOverlayAttached(entry.marker, visible);
  }
  for (const entry of state.markers) {
    const visible = elapsedSec >= entry.startAtSec && elapsedSec <= entry.endAtSec;
    setOverlayAttached(entry.line, visible);
    if (visible) updateKilometerMarkerAnimation(entry, elapsedSec);
    else setOverlayAttached(entry.marker, false);
  }
  updateMapCamera(distanceM, elapsedSec, cameraRangeForStage(frame.stageIndex), cameraTiltForStage(frame.stageIndex));
  updateRouteHead(distanceM, stageColor(frame.stageIndex), !frame.transition);
}

function updatePlaybackButton() {
  const button = $('organizer-play');
  button.textContent = state.playing
    ? '❚❚ Pause'
    : state.progress >= 1 ? '↻ Rejouer' : state.progress > 0 ? '▶ Reprendre' : '▶ Lire le parcours';
}

function pausePlayback() {
  state.playing = false;
  if (state.animationFrame) cancelAnimationFrame(state.animationFrame);
  state.animationFrame = 0;
  updatePlaybackButton();
}

// Replays start from a clean map: km and transition markers are rebuilt.
function restartOverlays() {
  state.progress = 0;
  renderKilometerMarkers();
  renderTransitionMarkers();
  state.lastTraceUpdate = 0;
  renderProgress(0);
}

function startPlayback() {
  if (!state.route) return;
  if (state.playing) {
    pausePlayback();
    return;
  }
  const duration = validDuration();
  if (!duration) {
    $('organizer-duration').reportValidity();
    return;
  }
  if (state.progress >= 1) restartOverlays();
  state.playing = true;
  state.playbackStartedAt = performance.now() - state.progress * duration * 1000;
  updatePlaybackButton();

  const tick = now => {
    if (!state.playing) return;
    const progress = (now - state.playbackStartedAt) / (duration * 1000);
    renderProgress(progress);
    if (state.progress >= 1) {
      state.playing = false;
      state.animationFrame = 0;
      updatePlaybackButton();
      return;
    }
    state.animationFrame = requestAnimationFrame(tick);
  };
  state.animationFrame = requestAnimationFrame(tick);
}

function updateTitle() {
  const enabled = $('organizer-title-enabled').checked;
  $('organizer-title-controls').hidden = !enabled;
  const title = $('organizer-title').value.trim().toLocaleUpperCase('fr-FR');
  const subtitle = $('organizer-subtitle').value.trim().toLocaleUpperCase('fr-FR');
  $('organizer-title-preview').textContent = title;
  $('organizer-subtitle-preview').textContent = subtitle;
  $('organizer-title-preview').hidden = !title;
  $('organizer-subtitle-preview').hidden = !subtitle;
  $('organizer-title-overlay').hidden = !(enabled && (title || subtitle));
  requestAnimationFrame(fitOrganizerTitle);
  document.fonts?.ready.then(fitOrganizerTitle);
}

// Same fitting as GPS 3D Studio's fitCityTourTitle() in 9:16.
function fitOrganizerTitle() {
  const overlay = $('organizer-title-overlay');
  const frame = document.querySelector('.organizer-map-frame');
  if (overlay.hidden || !frame.clientWidth) return;
  const title = $('organizer-title-preview');
  const subtitle = $('organizer-subtitle-preview');
  const frameWidth = frameBaseWidth();
  const maxWidth = frameWidth * 0.655;
  const baseSize = frameWidth * 0.105;
  overlay.style.setProperty('--organizer-title-size', `${baseSize}px`);
  const titleWidth = title.textContent ? title.scrollWidth : 0;
  const subtitleWidth = subtitle.textContent ? subtitle.scrollWidth : 0;
  const scale = Math.min(1, titleWidth ? maxWidth / titleWidth : 1, subtitleWidth ? maxWidth / subtitleWidth : 1);
  overlay.style.setProperty('--organizer-title-size', `${Math.max(12, baseSize * scale)}px`);
}

function resetPlaybackState() {
  pausePlayback();
  state.progress = 0;
  state.cameraPose = null;
  state.lastCameraFrame = 0;
  state.lastCameraMode = null;
}

// Rebuilds the drawn route from the GPX traces of the current sport mode.
function applyRoutes({openNextStep = true} = {}) {
  resetPlaybackState();
  const routes = isTriathlon() ? state.tri.map(segment => segment.route) : [state.singleRoute];
  const complete = routes.every(Boolean);
  for (const id of ['organizer-play', 'organizer-restart', 'organizer-progress']) $(id).disabled = !complete;
  if (!complete) {
    state.route = null;
    state.layout = [];
    disposeRouteLines();
    clearMarkers();
    $('organizer-map-empty').hidden = false;
    state.unlockedStep = 1;
    state.activeStep = 1;
    renderWizardSteps();
    updateStats();
    updateCamera();
    renderProgress(0);
    return;
  }
  const combined = combineSegments(routes);
  state.route = combined;
  state.layout = combined.segments;
  const landing = $('organizer-landing');
  const enteringEditor = landing && !landing.hidden;
  if (enteringEditor) {
    $('organizer-import-step').append($('organizer-import-controls'));
    landing.hidden = true;
    $('organizer-showcase').hidden = true;
    $('organizer-demo-video').src = 'about:blank';
    document.querySelector('.gps-organizer').classList.remove('is-landing');
  }
  applyTriathlonCameraDefaults();
  $('organizer-map-empty').hidden = true;
  if (state.map) setupRouteMap();
  else renderProgress(0);
  updateStats();
  updateCamera();
  if (openNextStep) {
    state.unlockedStep = 2;
    openWizardStep(2);
    if (enteringEditor) document.querySelector('.organizer-step[data-step="2"] .organizer-step-trigger').focus();
  } else {
    state.unlockedStep = Math.max(state.unlockedStep, 2);
    renderWizardSteps();
  }
}

function setRoute(group, filename) {
  const route = normalizeRoute(group.points);
  if (route.points.length < 2 || route.totalDistanceM <= 0) {
    throw Error('La trace sélectionnée ne contient pas assez de points GPS valides.');
  }
  state.singleRoute = route;
  state.singleName = group.name;
  $('organizer-single-card').classList.add('is-loaded');
  if (!state.titleEdited) $('organizer-title').value = group.name;
  updateTitle();
  const hasElevation = route.points.some(point => Number.isFinite(point.altitude));
  setStatus(
    `${filename ? `${filename} · ` : ''}${group.name} · ${(route.totalDistanceM / 1000).toLocaleString('fr-FR', {maximumFractionDigits: 2})} km` +
      (hasElevation ? '' : ' · pas d’altitude GPS, indiquez le D+ officiel manuellement'),
  );
  applyRoutes();
}

async function loadTriathlonGpx(index, file) {
  const status = triEl('organizer-tri-status', index);
  const fail = message => {
    status.textContent = message;
    status.classList.add('is-error');
  };
  if (!file || !file.name.toLowerCase().endsWith('.gpx')) {
    fail('Veuillez choisir un fichier .gpx.');
    return;
  }
  try {
    const groups = parseGpx(await file.text());
    if (!groups.length) throw Error('Aucune trace exploitable trouvée dans ce fichier GPX.');
    const route = normalizeRoute(groups[0].points);
    if (route.points.length < 2 || route.totalDistanceM <= 0) {
      throw Error('La trace ne contient pas assez de points GPS valides.');
    }
    state.tri[index] = {route, name: groups[0].name, filename: file.name};
    state.triCameraEdited[index] = false;
    for (const className of ['organizer-tri-distance', 'organizer-tri-gain']) triEl(className, index).value = '';
    status.classList.remove('is-error');
    status.textContent = `${file.name} · ${(route.totalDistanceM / 1000).toLocaleString('fr-FR', {maximumFractionDigits: 2})} km`;
    triEl('organizer-tri-card', index)?.classList.add('is-loaded');
    const missing = TRIATHLON_SEGMENTS.filter((_, segmentIndex) => !state.tri[segmentIndex].route).map(segment => segment.label);
    if (missing.length) {
      $('organizer-tri-missing').textContent = `Encore à importer : ${missing.join(', ')}.`;
      return;
    }
    $('organizer-tri-missing').textContent = 'Les 3 traces sont prêtes : elles s’enchaînent avec une transition entre chaque discipline.';
    applyRoutes();
  } catch (error) {
    fail(error instanceof Error ? error.message : 'Import GPX impossible.');
  }
}

function buildTriathlonControls() {
  const dot = '<i class="organizer-tri-dot" aria-hidden="true"></i>';
  $('organizer-tri-imports').innerHTML = TRIATHLON_SEGMENTS.map((segment, index) => `
    <div class="organizer-tri-card" data-segment="${index}">
      <label class="gpx-drop-zone organizer-tri-drop" data-segment="${index}">
        <strong>${dot}${segment.label}</strong>
        <span>Choisir ou déposer le GPX</span>
        <input class="organizer-tri-file" data-segment="${index}" type="file" accept=".gpx,application/gpx+xml">
      </label>
      <p class="organizer-help organizer-tri-status" data-segment="${index}" role="status" aria-live="polite">Aucune trace chargée.</p>
    </div>`).join('') + '<p id="organizer-tri-missing" class="organizer-help">Importez les 3 traces : natation, vélo puis course à pied.</p>';
  $('organizer-tri-stats').innerHTML = TRIATHLON_SEGMENTS.map((segment, index) => `
    <div class="organizer-tri-card" data-segment="${index}">
      <p class="organizer-tri-title">${dot}${segment.label}</p>
      <div class="organizer-stats" aria-live="polite">
        <div><strong class="organizer-tri-stat-distance" data-segment="${index}" data-unit="km">—</strong><span>Distance</span></div>
        <div><strong class="organizer-tri-stat-gain" data-segment="${index}" data-unit="m">—</strong><span>D+</span></div>
      </div>
      <div class="organizer-tri-fields">
        <label class="organizer-field">Distance officielle (km)<input class="organizer-tri-distance" data-segment="${index}" type="text" inputmode="decimal" placeholder="GPX"></label>
        <label class="organizer-field">D+ officiel (m)<input class="organizer-tri-gain" data-segment="${index}" type="text" inputmode="decimal" placeholder="GPX"></label>
      </div>
    </div>`).join('');
  $('organizer-tri-km').innerHTML = TRIATHLON_SEGMENTS.map((segment, index) => `
    <div class="organizer-tri-card" data-segment="${index}">
      <label class="organizer-toggle"><input class="organizer-tri-km-enabled" data-segment="${index}" type="checkbox"><span>${dot}${segment.label} · afficher les repères</span></label>
      <label class="organizer-field organizer-tri-km-field" data-segment="${index}" hidden>
        <span class="organizer-range-label">Intervalle <output class="organizer-tri-km-value" data-segment="${index}">${formatNumber(segment.kmIntervalKm)} km</output></span>
        <input class="organizer-tri-km-interval" data-segment="${index}" type="range" min="${segment.kmMin}" max="${segment.kmMax}" step="${segment.kmStep}" value="${segment.kmIntervalKm}">
      </label>
    </div>`).join('');
  $('organizer-tri-camera').innerHTML = TRIATHLON_SEGMENTS.map((segment, index) => `
    <div class="organizer-tri-card" data-segment="${index}">
      <p class="organizer-tri-title">${dot}${segment.label}</p>
      <label class="organizer-field">
        <span class="organizer-range-label">Hauteur <output class="organizer-tri-camera-value" data-segment="${index}">—</output></span>
        <input class="organizer-tri-camera-height" data-segment="${index}" type="range" min="0" max="${CAMERA_RANGE_SLIDER_MAX}" step="1" value="${$('organizer-camera-height').value}">
      </label>
      <label class="organizer-field">
        <span class="organizer-range-label">Inclinaison <output class="organizer-tri-tilt-value" data-segment="${index}">${$('organizer-camera-tilt').value}°</output></span>
        <input class="organizer-tri-camera-tilt" data-segment="${index}" type="range" min="20" max="85" step="1" value="${$('organizer-camera-tilt').value}">
      </label>
    </div>`).join('');
  $('organizer-tri-colors').innerHTML = TRIATHLON_SEGMENTS.map((segment, index) => `
    <label class="organizer-field organizer-trace-color-field organizer-tri-card" data-segment="${index}">
      <span class="organizer-tri-title">${dot}Couleur · ${segment.label}</span>
      <span><input class="organizer-tri-color" data-segment="${index}" type="color" value="${segment.color}"><output class="organizer-tri-color-value" data-segment="${index}">${segment.color}</output></span>
    </label>`).join('');
}

const SPORT_LABELS = {trail: 'Trail', running: 'Running', gravel: 'Gravel', vtt: 'VTT', cyclo: 'Cyclo'};

function setSport(sport) {
  const wasTriathlon = isTriathlon();
  state.sport = sport;
  document.querySelector('.gps-organizer').dataset.sport = sport;
  $('organizer-sport-name').textContent = SPORT_LABELS[sport] || 'Trace GPX';
  document.querySelectorAll('.organizer-sport-label').forEach(label => { label.textContent = SPORT_LABELS[sport] || 'Trace GPX'; });
  const mode = isTriathlon() ? 'tri' : 'single';
  document.querySelectorAll('[data-mode]').forEach(element => { element.hidden = element.dataset.mode !== mode; });
  if (wasTriathlon !== isTriathlon()) applyRoutes({openNextStep: false});
}

function confirmDistanceStep() {
  if (!state.route) return;
  updateStats();
  if (!$('organizer-stats-error').hidden) return;
  openWizardStep(3, true);
}

function confirmKilometerStep() {
  renderKilometerMarkers();
  openWizardStep(4, true);
}

function confirmDurationStep() {
  if (!validDuration()) {
    $('organizer-duration').reportValidity();
    return;
  }
  renderKilometerMarkers();
  openWizardStep(5, true);
}

function confirmCameraStep() {
  openWizardStep(6, true);
}

function confirmStyleStep() {
  openWizardStep(7, true);
}

function confirmProfileStep() {
  openWizardStep(8, true);
}

function confirmTitleStep() {
  renderSubmissionSummary();
  openWizardStep(9, true);
}

const EXPORT_SCHEMA_VERSION = 1;
const round = (value, digits) => Number.isFinite(value) ? Number(value.toFixed(digits)) : null;

function segmentMeta(index) {
  if (isTriathlon()) {
    const defaults = TRIATHLON_SEGMENTS[index];
    return {sport: defaults.sport, label: defaults.label, name: state.tri[index].name, filename: state.tri[index].filename};
  }
  return {sport: state.sport, label: SPORT_LABELS[state.sport] || 'Parcours', name: state.singleName, filename: state.filename};
}

// Settings file: everything the admin recording needs except the GPS geometry.
function buildSettingsExport() {
  const timeline = currentTimeline();
  const segments = segmentEntries().map((entry, index) => {
    const meta = segmentMeta(index);
    const stage = timeline.stages[index];
    return {
      index,
      sport: meta.sport,
      label: meta.label,
      gpxFilename: meta.filename || '',
      gpxTrackName: meta.name || '',
      color: entry.color.toUpperCase(),
      measured: {distanceKm: round(entry.totalDistanceM / 1000, 3), gainM: Math.round(entry.route.gainM || 0)},
      displayed: {distanceKm: round(entry.distanceKm, 3), gainM: Math.round(entry.gainM)},
      overrides: {distanceKm: entry.distanceOverride ?? null, gainM: entry.gainOverride ?? null},
      kilometerMarkers: {enabled: !!entry.kmEnabled, intervalKm: entry.kmInterval ?? null},
      camera: {rangeM: Math.round(cameraRangeForStage(index)), tiltDeg: cameraTiltForStage(index)},
      timing: {startAtSec: round(stage.startAtSec, 3), endAtSec: round(stage.endAtSec, 3)},
    };
  });
  const title = $('organizer-title').value.trim();
  const subtitle = $('organizer-subtitle').value.trim();
  return {
    schema: 'gps-3d-organizer/settings',
    version: EXPORT_SCHEMA_VERSION,
    sport: state.sport,
    triathlon: isTriathlon(),
    video: {durationSec: validDuration() || 45, aspectRatio: '9:16'},
    trace: {widthPx: Number($('organizer-trace-width').value)},
    camera: {
      mode: 'follow',
      lookAheadM: CAMERA_LOOK_AHEAD_M,
      smoothingPoints: CAMERA_SMOOTHING_POINTS,
      rangeM: Math.round(cameraRangeFromSlider($('organizer-camera-height').value)),
      tiltDeg: Number($('organizer-camera-tilt').value),
    },
    transitions: timeline.transitions.map(transition => ({
      afterSegment: transition.index,
      startAtSec: round(transition.startAtSec, 3),
      endAtSec: round(transition.endAtSec, 3),
    })),
    profile: {enabled: $('organizer-profile-enabled').checked, layout: PROFILE_LAYOUT},
    title: {enabled: $('organizer-title-enabled').checked && !!(title || subtitle), text: title, subtitle},
    totals: (({distanceKm, gainM}) => ({distanceKm: round(distanceKm, 3), gainM: Math.round(gainM)}))(currentStats()),
    segments,
    contact: {
      firstName: $('organizer-contact-firstname').value.trim(),
      lastName: $('organizer-contact-lastname').value.trim(),
      email: $('organizer-contact-email').value.trim(),
      phone: $('organizer-contact-phone').value.trim(),
      message: $('organizer-contact-message').value.trim(),
    },
    event: {
      raceName: $('organizer-event-race').value.trim(),
      eventName: $('organizer-event-name').value.trim(),
      raceDate: $('organizer-event-date').value,
      startTime: $('organizer-event-start').value,
      publishDate: $('organizer-event-publish').value,
    },
    // Placeholder until the payment step exists.
    payment: {status: 'not_required'},
  };
}

// Course file: GPS points of each trace, kept apart because it can be large.
function buildRouteExport() {
  return {
    schema: 'gps-3d-organizer/route',
    version: EXPORT_SCHEMA_VERSION,
    pointFormat: ['lat', 'lng', 'altitude', 'distanceM'],
    segments: state.layout.map((segment, index) => {
      const meta = segmentMeta(index);
      return {
        index,
        sport: meta.sport,
        label: meta.label,
        gpxFilename: meta.filename || '',
        totalDistanceM: round(segment.totalDistanceM, 1),
        gainM: round(segment.route.gainM, 1),
        points: segment.route.points.map(point => [
          round(point.lat, 6), round(point.lng, 6), round(point.altitude, 1), round(point.distanceM, 1),
        ]),
      };
    }),
  };
}

function renderSubmissionSummary() {
  const list = $('organizer-summary');
  if (!state.route) {
    list.replaceChildren();
    return;
  }
  const items = segmentEntries().map((entry, index) => {
    const item = document.createElement('li');
    item.style.setProperty('--segment-color', entry.color);
    const km = entry.kmEnabled ? `bornes tous les ${formatNumber(entry.kmInterval)} km` : 'sans bornes';
    item.textContent = `${segmentMeta(index).label} · ${formatNumber(entry.distanceKm, 2)} km · ${Math.round(entry.gainM)} m D+ · ${km}`;
    return item;
  });
  const extra = document.createElement('li');
  const title = $('organizer-title-enabled').checked ? $('organizer-title').value.trim() : '';
  extra.textContent = `Film de ${validDuration() || 45} s${title ? ` · « ${title} »` : ''}${$('organizer-profile-enabled').checked ? ' · profil affiché' : ''}`;
  list.replaceChildren(...items, extra);
  const race = $('organizer-event-race');
  if (!race.value.trim() && !race.dataset.edited) race.value = $('organizer-title').value.trim();
  updateSubmitAvailability();
}

const REQUIRED_CONTACT_FIELDS = ['organizer-contact-firstname', 'organizer-contact-lastname', 'organizer-contact-email', 'organizer-contact-phone', 'organizer-event-race'];

export function isValidPhone(value) {
  const text = String(value || '').trim();
  return /^\+?[0-9 .()-]+$/.test(text) && text.replace(/\D/g, '').length >= 10 && text.replace(/\D/g, '').length <= 15;
}

function invalidContactFields() {
  return REQUIRED_CONTACT_FIELDS.map(id => $(id)).filter(input => {
    const value = input.value.trim();
    if (!value) return true;
    if (input.type === 'email') return !input.checkValidity();
    if (input.type === 'tel') return !isValidPhone(value);
    return false;
  });
}

function updateSubmitAvailability() {
  const invalid = invalidContactFields();
  for (const id of REQUIRED_CONTACT_FIELDS) {
    const input = $(id);
    input.setAttribute('aria-invalid', String(!!input.dataset.touched && invalid.includes(input)));
  }
  const missing = $('organizer-submit-missing');
  missing.textContent = invalid.length ? `À compléter : ${invalid.map(input => input.dataset.label).join(', ')}.` : '';
  missing.hidden = !invalid.length;
  $('organizer-submit').disabled = !state.route || invalid.length > 0;
  return invalid;
}

function setSubmitStatus(message, isError = false) {
  const status = $('organizer-submit-status');
  status.textContent = message;
  status.classList.toggle('is-error', isError);
  status.hidden = !message;
}

async function submitOrganizerProject() {
  if (!state.route) {
    setSubmitStatus('Importez d’abord la trace GPX.', true);
    return;
  }
  const invalid = updateSubmitAvailability();
  if (invalid.length) {
    invalid.forEach(input => { input.dataset.touched = '1'; });
    updateSubmitAvailability();
    setSubmitStatus(`Complétez les champs obligatoires : ${invalid.map(input => input.dataset.label).join(', ')}.`, true);
    invalid[0].focus();
    return;
  }
  const button = $('organizer-submit');
  button.disabled = true;
  setSubmitStatus('Envoi en cours…');
  try {
    const response = await fetch('/ui/gps-3d-studio-organizer/submit', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({settings: buildSettingsExport(), route: buildRouteExport()}),
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok) throw Error(result.detail || 'L’envoi a échoué.');
    setSubmitStatus(result.routeSent
      ? `Parcours envoyé (référence ${result.submissionId}). Notre équipe revient vers vous rapidement.`
      : `Paramétrage envoyé (référence ${result.submissionId}), mais les traces GPX n’ont pas pu partir : nous vous recontacterons.`);
  } catch (error) {
    setSubmitStatus(error instanceof Error ? error.message : 'L’envoi a échoué.', true);
  } finally {
    updateSubmitAvailability();
  }
}

export function setOrganizerAspect(aspect) {
  state.aspect = aspect === '16:9' ? '16:9' : '9:16';
  document.querySelector('.organizer-map-frame').classList.toggle('is-landscape', state.aspect === '16:9');
  const chip = $('organizer-aspect-chip');
  if (chip) chip.textContent = state.aspect === '16:9' ? 'Horizontal 16:9' : 'Vertical 9:16';
  requestAnimationFrame(() => {
    fitOrganizerTitle();
    renderProfileHud();
  });
}

const inputValue = value => (value === null || value === undefined ? '' : String(value));

function routeFromExport(segment) {
  if (!Array.isArray(segment?.points)) throw Error('Fichier de parcours invalide : points manquants.');
  const route = normalizeRoute(segment.points.map(([lat, lng, altitude]) => ({lat, lng, altitude})));
  if (route.points.length < 2 || route.totalDistanceM <= 0) throw Error(`La trace « ${segment.label || segment.index} » est inexploitable.`);
  if (Number.isFinite(segment.gainM)) route.gainM = segment.gainM;
  return route;
}

// Inverse of buildSettingsExport()/buildRouteExport(): restores the organizer
// setup exactly as it was validated, for the admin preview and the render.
export function applyOrganizerProject(settings, routeData) {
  if (settings?.schema !== 'gps-3d-organizer/settings') throw Error('Ce fichier n’est pas un paramétrage de parcours organisateur.');
  if (routeData?.schema !== 'gps-3d-organizer/route') throw Error('Ce fichier n’est pas un parcours organisateur (traces GPX).');
  if (settings.version > EXPORT_SCHEMA_VERSION || routeData.version > EXPORT_SCHEMA_VERSION) throw Error('Version de fichier trop récente pour cette page.');
  if (settings.submissionId && routeData.submissionId && settings.submissionId !== routeData.submissionId) {
    throw Error(`Les deux fichiers ne correspondent pas (${settings.submissionId} / ${routeData.submissionId}).`);
  }
  const triathlon = !!settings.triathlon;
  const segments = Array.isArray(settings.segments) ? settings.segments : [];
  const expected = triathlon ? TRIATHLON_SEGMENTS.length : 1;
  if (segments.length !== expected || routeData.segments?.length !== expected) throw Error('Nombre de traces incohérent entre les deux fichiers.');
  const routes = routeData.segments.map(routeFromExport);

  pausePlayback();
  const sport = triathlon ? 'triathlon' : settings.sport || 'trail';
  document.querySelectorAll('input[name="organizer-sport"]').forEach(input => { input.checked = input.value === sport; });
  setSport(sport);

  $('organizer-duration').value = String(settings.video?.durationSec || 45);
  $('organizer-trace-width').value = String(settings.trace?.widthPx || 7);
  $('organizer-profile-enabled').checked = !!settings.profile?.enabled;
  $('organizer-title-enabled').checked = !!settings.title?.enabled;
  $('organizer-title').value = settings.title?.text || '';
  $('organizer-subtitle').value = settings.title?.subtitle || '';
  state.titleEdited = true;
  const sliderFor = segment => String(sliderFromCameraRange(Number(segment.camera?.rangeM) || 5000));
  if (triathlon) {
    segments.forEach((segment, index) => {
      triEl('organizer-tri-distance', index).value = inputValue(segment.overrides?.distanceKm);
      triEl('organizer-tri-gain', index).value = inputValue(segment.overrides?.gainM);
      triEl('organizer-tri-km-enabled', index).checked = !!segment.kilometerMarkers?.enabled;
      if (segment.kilometerMarkers?.intervalKm) triEl('organizer-tri-km-interval', index).value = String(segment.kilometerMarkers.intervalKm);
      triEl('organizer-tri-color', index).value = (segment.color || TRIATHLON_SEGMENTS[index].color).toLowerCase();
      triEl('organizer-tri-camera-tilt', index).value = String(segment.camera?.tiltDeg ?? 68);
      state.tri[index] = {route: routes[index], name: segment.gpxTrackName || '', filename: segment.gpxFilename || ''};
    });
    state.triCameraEdited = TRIATHLON_SEGMENTS.map(() => true);
  } else {
    const [segment] = segments;
    $('organizer-distance-override').value = inputValue(segment.overrides?.distanceKm);
    $('organizer-gain-override').value = inputValue(segment.overrides?.gainM);
    $('organizer-km-enabled').checked = !!segment.kilometerMarkers?.enabled;
    if (segment.kilometerMarkers?.intervalKm) $('organizer-km-interval').value = String(segment.kilometerMarkers.intervalKm);
    $('organizer-trace-color').value = (segment.color || DEFAULT_TRACE_COLOR).toLowerCase();
    $('organizer-camera-height').value = sliderFor(segment);
    $('organizer-camera-tilt').value = String(segment.camera?.tiltDeg ?? 68);
    $('organizer-camera-tilt-value').value = `${$('organizer-camera-tilt').value}°`;
    state.singleRoute = routes[0];
    state.singleName = segment.gpxTrackName || '';
    state.filename = segment.gpxFilename || '';
  }
  applyRoutes({openNextStep: false});
  if (triathlon) segments.forEach((segment, index) => { triEl('organizer-tri-camera-height', index).value = sliderFor(segment); });
  state.unlockedStep = document.querySelectorAll('.organizer-step').length;
  renderWizardSteps();
  updateTitle();
  updateTraceStyle();
  updateStats();
  restartOverlays();
  updateCamera();
  return {
    sport,
    title: settings.title?.text || '',
    durationSec: validDuration() || 45,
    segments: segmentEntries().map((entry, index) => ({
      label: segmentMeta(index).label, color: entry.color, distanceKm: entry.distanceKm, gainM: entry.gainM,
      kmEnabled: entry.kmEnabled, kmInterval: entry.kmInterval,
    })),
  };
}

function waitForSteadyScene(apply, settleMs, timeoutMs = 90000) {
  const map = state.map;
  if (!map) return Promise.reject(Error('La carte Google 3D n’est pas disponible.'));
  return new Promise((resolve, reject) => {
    let finished = false;
    let sawUnsteady = false;
    let applied = false;
    let settleTimer = null;
    let quietTimer = null;
    const cleanup = () => {
      clearTimeout(timeoutId);
      clearTimeout(settleTimer);
      clearTimeout(quietTimer);
      map.removeEventListener('gmp-steadychange', onSteady);
    };
    const finish = error => {
      if (finished) return;
      finished = true;
      cleanup();
      if (error) reject(error);
      else resolve();
    };
    const settle = () => {
      clearTimeout(settleTimer);
      settleTimer = setTimeout(() => finish(), settleMs);
    };
    const onSteady = event => {
      if (event.isSteady === false) {
        sawUnsteady = true;
        clearTimeout(quietTimer);
        clearTimeout(settleTimer);
        return;
      }
      if (event.isSteady === true && applied) settle();
    };
    const timeoutId = setTimeout(() => finish(Error('Google Maps 3D n’a pas stabilisé l’image à temps.')), timeoutMs);
    map.addEventListener('gmp-steadychange', onSteady);
    requestAnimationFrame(() => {
      applied = true;
      apply();
      quietTimer = setTimeout(() => { if (!sawUnsteady) settle(); }, 250);
    });
  });
}

const nextFrames = () => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));

// Page opened by the GPS 3D Studio Chrome renderer (scripts/gps_3d_chrome_render.mjs).
async function installRenderProject(jobId) {
  const response = await fetch(`/ui/gps-3d-studio/organizer-render/${jobId}/project`);
  const payload = await response.json().catch(() => ({}));
  if (!response.ok) throw Error(payload.detail || 'Projet de rendu organisateur indisponible.');
  setOrganizerAspect(payload.aspect_ratio);
  state.overlayScale = clamp(Math.min(Number(payload.width), Number(payload.height)) / PREVIEW_SHORT_SIDE_PX, 1, 12);
  applyOrganizerProject(payload.settings, payload.route);
  await Promise.race([document.fonts?.ready, new Promise(resolve => setTimeout(resolve, 3000))]);
  fitOrganizerTitle();
  const qualityMode = ['quality', 'medium', 'fast'].includes(payload.quality_mode) ? payload.quality_mode : 'quality';
  const strictInterval = qualityMode === 'quality' ? 10 : qualityMode === 'medium' ? 30 : 60;
  const fourK = Math.max(Number(payload.width), Number(payload.height)) >= 3000;
  window.__gps3dRenderFrame = async (index, frameRate = 30) => {
    const duration = validDuration() || 45;
    const timeSec = Math.min(duration, index / frameRate);
    if (index === 0) state.cameraPose = null;
    state.renderStepSec = index === 0 ? null : 1 / frameRate;
    const initialization = index < 5;
    const strict = initialization || index % strictInterval === 0;
    const apply = () => renderProgress(timeSec / duration);
    if (strict) {
      const settleMs = initialization
        ? (fourK ? [6000, 5000, 4500, 4000, 3500] : [4500, 3800, 3200, 2600, 2200])[index]
        : qualityMode === 'quality' ? 40 : qualityMode === 'medium' ? 20 : 10;
      await waitForSteadyScene(apply, settleMs);
      await nextFrames();
    } else {
      apply();
      await new Promise(resolve => requestAnimationFrame(() => setTimeout(resolve, qualityMode === 'quality' ? 24 : 0)));
    }
    return {index, timeSec, strict, heapBytes: performance.memory?.usedJSHeapSize || 0};
  };
  window.__gps3dRenderReady = true;
}

async function loadGpx(file) {
  if (!file || !file.name.toLowerCase().endsWith('.gpx')) {
    setStatus('Veuillez choisir un fichier .gpx.', true);
    return;
  }
  try {
    const groups = parseGpx(await file.text());
    if (!groups.length) throw Error('Aucune trace exploitable trouvée dans ce fichier GPX.');
    state.groups = groups;
    state.filename = file.name;
    $('organizer-distance-override').value = '';
    $('organizer-gain-override').value = '';
    const selector = $('organizer-track');
    selector.replaceChildren(...groups.map((group, index) => new Option(
      `${group.name} · ${group.points.length} points`, String(index),
    )));
    $('organizer-track-wrap').hidden = groups.length < 2;
    setRoute(groups[0], file.name);
  } catch (error) {
    setStatus(error instanceof Error ? error.message : 'Import GPX impossible.', true);
  }
}

async function initializeMap() {
  const key = document.querySelector('.gps-organizer').dataset.apiKey;
  if (!key) throw Error('La clé Google Maps 3D n’est pas configurée.');
  await Promise.race([
    customElements.whenDefined('gmp-map-3d'),
    new Promise((_, reject) => setTimeout(() => reject(Error('Google Maps 3D ne répond pas.')), 12000)),
  ]);
  const library = await google.maps.importLibrary('maps3d');
  state.mapsLibrary = library;
  state.map = $('organizer-map');
  state.map.defaultUIHidden = true;
  state.map.range = 5000;
  state.map.tilt = 65;
  state.map.heading = 35;
  updateCamera();
  window.gm_authFailure = () => {
    $('organizer-map-message').textContent = 'Google Maps a refusé la clé API. Vérifiez la configuration Maps 3D.';
    $('organizer-map-message').hidden = false;
  };
  if (state.route) setupRouteMap();
  renderKilometerMarkers();
  const renderJobId = document.querySelector('.gps-organizer').dataset.renderJob;
  if (renderJobId) await installRenderProject(renderJobId);
}

$('organizer-gpx').addEventListener('change', event => {
  loadGpx(event.target.files?.[0]);
  event.target.value = '';
});

const dropZone = $('organizer-gpx-drop');
dropZone.addEventListener('dragover', event => {
  event.preventDefault();
  dropZone.classList.add('is-dragging');
});
dropZone.addEventListener('dragleave', () => dropZone.classList.remove('is-dragging'));
dropZone.addEventListener('drop', event => {
  event.preventDefault();
  dropZone.classList.remove('is-dragging');
  loadGpx(event.dataTransfer?.files?.[0]);
});

$('organizer-track').addEventListener('change', event => {
  const group = state.groups[Number(event.target.value)];
  if (group) {
    try {
      setRoute(group, state.filename);
    } catch (error) {
      setStatus(error instanceof Error ? error.message : 'Trace invalide.', true);
    }
  }
});

for (const id of ['organizer-distance-override', 'organizer-gain-override']) {
  $(id).addEventListener('input', updateStats);
}
$('organizer-km-enabled').addEventListener('change', event => {
  $('organizer-km-controls').hidden = !event.target.checked;
  renderKilometerMarkers();
});
$('organizer-km-interval').addEventListener('input', renderKilometerMarkers);
$('organizer-confirm-distance').addEventListener('click', confirmDistanceStep);
$('organizer-confirm-km').addEventListener('click', confirmKilometerStep);
$('organizer-confirm-duration').addEventListener('click', confirmDurationStep);
$('organizer-confirm-camera').addEventListener('click', confirmCameraStep);
$('organizer-confirm-style').addEventListener('click', confirmStyleStep);
$('organizer-confirm-profile').addEventListener('click', confirmProfileStep);
$('organizer-confirm-title').addEventListener('click', confirmTitleStep);
$('organizer-submit').addEventListener('click', submitOrganizerProject);
for (const id of REQUIRED_CONTACT_FIELDS) {
  $(id).addEventListener('input', updateSubmitAvailability);
  $(id).addEventListener('blur', () => { $(id).dataset.touched = '1'; updateSubmitAvailability(); });
}
$('organizer-event-race').addEventListener('input', () => { $('organizer-event-race').dataset.edited = '1'; });
updateSubmitAvailability();
$('organizer-profile-enabled').addEventListener('change', renderProfileHud);
for (const id of ['organizer-distance-override', 'organizer-gain-override', 'organizer-trace-color']) {
  $(id).addEventListener('input', renderProfileHud);
}
document.querySelectorAll('.organizer-step-trigger').forEach(button => {
  button.addEventListener('click', () => {
    const step = Number(button.closest('.organizer-step').dataset.step);
    openWizardStep(step);
  });
});
$('organizer-title-enabled').addEventListener('change', updateTitle);
document.querySelectorAll('input[name="organizer-sport"]').forEach(input => {
  input.addEventListener('change', () => setSport(input.value));
});
const triImports = $('organizer-tri-imports');
triImports.addEventListener('change', event => {
  const input = event.target.closest('.organizer-tri-file');
  if (!input) return;
  loadTriathlonGpx(Number(input.dataset.segment), input.files?.[0]);
  input.value = '';
});
triImports.addEventListener('dragover', event => {
  const zone = event.target.closest('.organizer-tri-drop');
  if (!zone) return;
  event.preventDefault();
  zone.classList.add('is-dragging');
});
triImports.addEventListener('dragleave', event => event.target.closest('.organizer-tri-drop')?.classList.remove('is-dragging'));
triImports.addEventListener('drop', event => {
  const zone = event.target.closest('.organizer-tri-drop');
  if (!zone) return;
  event.preventDefault();
  zone.classList.remove('is-dragging');
  loadTriathlonGpx(Number(zone.dataset.segment), event.dataTransfer?.files?.[0]);
});
$('organizer-tri-stats').addEventListener('input', () => {
  updateStats();
  renderProfileHud();
});
$('organizer-tri-km').addEventListener('input', renderKilometerMarkers);
$('organizer-tri-km').addEventListener('change', renderKilometerMarkers);
$('organizer-tri-colors').addEventListener('input', () => {
  updateTraceStyle();
  renderProfileHud();
});
for (const id of ['organizer-title', 'organizer-subtitle']) {
  $(id).addEventListener('input', () => {
    state.titleEdited = true;
    updateTitle();
  });
}
window.addEventListener('resize', fitOrganizerTitle);
$('organizer-camera-height').addEventListener('input', updateCamera);
$('organizer-tri-camera').addEventListener('input', event => {
  if (event.target.closest('.organizer-tri-camera-tilt')) {
    updateCamera();
    return;
  }
  const slider = event.target.closest('.organizer-tri-camera-height');
  if (!slider) return;
  state.triCameraEdited[Number(slider.dataset.segment)] = true;
  updateCamera();
});
$('organizer-tri-camera-reset').addEventListener('click', () => {
  applyTriathlonCameraDefaults({force: true});
  updateCamera();
});
$('organizer-trace-width').addEventListener('input', updateTraceStyle);
$('organizer-trace-color').addEventListener('input', updateTraceStyle);
$('organizer-camera-tilt').addEventListener('input', event => {
  $('organizer-camera-tilt-value').value = `${event.target.value}°`;
  updateCamera();
});
$('organizer-play').addEventListener('click', startPlayback);
$('organizer-restart').addEventListener('click', () => {
  pausePlayback();
  restartOverlays();
});
$('organizer-progress').addEventListener('input', event => {
  pausePlayback();
  renderProgress(Number(event.target.value) / 1000);
});
$('organizer-duration').addEventListener('input', () => {
  const duration = validDuration();
  if (state.playing) {
    if (!duration) {
      pausePlayback();
    } else {
      state.playbackStartedAt = performance.now() - state.progress * duration * 1000;
    }
  }
  $('organizer-duration-value').value = formatClock(duration || 45);
  applyTriathlonCameraDefaults();
  updateCamera();
  renderKilometerMarkers();
  renderTransitionMarkers();
  renderProgress(state.progress);
});

window.gm_authFailure = () => {
  $('organizer-map-message').textContent = 'Google Maps a refusé la clé API. Vérifiez la configuration Maps 3D.';
  $('organizer-map-message').hidden = false;
};
initializeMap().catch(error => {
  window.__gps3dRenderError = error instanceof Error ? error.message : String(error);
  $('organizer-map-message').textContent = error instanceof Error ? error.message : 'Carte 3D indisponible.';
  $('organizer-map-message').hidden = false;
});

if ($('organizer-landing')) {
  $('organizer-landing-import').append($('organizer-import-controls'));
  const demo = $('organizer-demo-video');
  demo.src = window.matchMedia('(prefers-reduced-motion: reduce)').matches
    ? demo.dataset.src.replace('autoplay=1', 'autoplay=0')
    : demo.dataset.src;
}
buildTriathlonControls();
setSport('');
updateCamera();
updateTraceStyle();
renderWizardSteps();
renderProgress(0);
