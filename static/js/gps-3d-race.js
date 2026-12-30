import {RUNNER_COLORS,resolvedTraceStyle,traceHeadMetrics,traceHeadColor} from './gps-3d-trace-appearance.js?v=6';
import {clamp, normalizeRoute, positionAtDistance, movingPaceRange} from './gps-3d-core.js?v=23';
import {createProgressiveLine} from './gps-3d-progressive-line.js?v=4';
import {traceAltitudeOptions, traceMapPosition} from './gps-3d-altitude.js?v=2';
import {referenceRunner, runnerDuration, raceStatesAtTime, raceVideoTimeAtDistance, normalizeRacePaceScale, parseRacePaceBound, formatRacePaceBound, runnerPaceGaugeLevel} from './gps-3d-race-core.js?v=5';

const COLORS = RUNNER_COLORS;
const FONT_FIELDS = ['name', 'totals', 'pace', 'labels'];
const validColor = value => /^#[0-9a-f]{6}$/i.test(String(value || ''));
const km = value => (Math.max(0, Number(value) || 0) / 1000).toLocaleString('fr-FR', {minimumFractionDigits: 1, maximumFractionDigits: 1});
const raceTime = value => {
  const seconds = Math.max(0, Math.floor(Number(value) || 0));
  return [Math.floor(seconds / 3600), Math.floor(seconds / 60) % 60, seconds % 60].map(part => String(part).padStart(2, '0')).join(':');
};

export function createRaceMode(api) {
  const $ = id => document.getElementById(id);
  const hudNodes = new Map();
  let controlsKey = null, busy = false;
  const active = () => api.getProject().route.mode === 'runners';
  function settings() {
    const project = api.getProject();
    if (!project.race || typeof project.race !== 'object') project.race = {runners: [], referenceId: ''};
    if (!Array.isArray(project.race.runners)) project.race.runners = [];
    return project.race;
  }
  const reference = () => referenceRunner(settings().runners, settings().referenceId);
  const cameraRunner = () => referenceRunner(settings().runners, settings().cameraId);

  function fontSettings() {
    const race = settings();
    if (!race.fonts || typeof race.fonts !== 'object' || Array.isArray(race.fonts)) race.fonts = {};
    for (const field of FONT_FIELDS) {
      const value = Number(race.fonts[field]);
      race.fonts[field] = Number.isFinite(value) && value > 0 ? clamp(value, 25, 300) : 100;
    }
    return race.fonts;
  }

  function syncReference() {
    if (!active()) return;
    const project = api.getProject(), runner = cameraRunner();
    project.route.coordinates = runner?.coordinates || [];
    project.route.totalDistanceM = runner?.totalDistanceM || 0;
    project.route.gainM = runner?.gainM || 0;
    project.route.lossM = runner?.lossM || 0;
    project.route.sourceFilename = runner?.filename || '';
    if (runner) project.route.style.strokeColor = runner.color;
  }

  function normalize() {
    const race = settings(), ids = new Set();
    race.paceScale = normalizeRacePaceScale(race.paceScale);
    race.runners = race.runners.filter(runner => runner && typeof runner === 'object');
    race.runners.forEach((runner, index) => {
      if (!runner.id || ids.has(runner.id)) runner.id = `runner-${crypto.randomUUID()}`;
      ids.add(runner.id);
      runner.name = String(runner.name || `Coureur ${index + 1}`).slice(0, 60);
      runner.color = validColor(runner.color) ? runner.color : COLORS[index % COLORS.length];
      runner.smoothingSec = clamp(Math.round(Number(runner.smoothingSec) || 20), 1, 300);
      runner.showLabel = runner.showLabel !== false;
      runner.showHud = runner.showHud !== false;
      runner.xPercent = clamp(Number(runner.xPercent) || 24, 5, 95);
      runner.yPercent = clamp(Number(runner.yPercent) || 60 + index % 4 * 9, 5, 95);
      runner.scalePercent = clamp(Number(runner.scalePercent) || 100, 50, 180);
      const normalized = normalizeRoute(runner.coordinates || []);
      Object.assign(runner, {coordinates: normalized.points, totalDistanceM: normalized.totalDistanceM, gainM: normalized.gainM, lossM: normalized.lossM});
      const samples = Array.isArray(runner.samples) ? runner.samples : [];
      runner.samples = samples.filter(sample => Number.isFinite(sample.elapsedSec) && Number.isFinite(sample.routeDistanceM));
      if (runner.samples.some((sample, i) => i && sample.elapsedSec < runner.samples[i - 1].elapsedSec)) throw Error(`Les temps du GPX de ${runner.name} ne sont pas croissants.`);
      runner.ranges = movingPaceRange(runner.samples, runner.smoothingSec);
    });
    controlsKey = null;
    syncReference();
  }

  function enter() {
    const project = api.getProject(), race = settings();
    // A physio GPX already loaded can serve as the first runner.
    if (!race.runners.length && project.physio?.samples?.length > 1 && project.physio.filename === project.route.sourceFilename) {
      race.runners.push({id: `runner-${crypto.randomUUID()}`, name: project.physio.filename.replace(/\.[^.]+$/, '').slice(0, 60), filename: project.physio.filename, coordinates: project.route.coordinates, samples: project.physio.samples, color: project.route.style.strokeColor, smoothingSec: project.physio.settings?.paceWindowSec || 20});
    }
    normalize();
  }

  function refresh({map = false} = {}) {
    syncReference();
    api.changed();
    if (map) api.routeChanged();
    api.renderAll();
  }

  async function importFiles(files) {
    if (busy) return;
    busy = true;
    const errors = [];
    try {
      for (const file of files) {
        try {
          api.notice(`Analyse de « ${file.name} »…`);
          await new Promise(resolve => setTimeout(resolve, 0));
          const records = api.parseGpx(await file.text());
          const normalized = normalizeRoute(records.map(record => record.point));
          if (normalized.points.length !== records.length) throw Error('Coordonnées GPX invalides.');
          if (records.some(record => !Number.isFinite(record.elapsedSec) || !Number.isFinite(record.sourceDistanceM))) throw Error('Chaque mesure doit contenir elapsedSeconds et distanceMeters.');
          if (records.some((record, index) => index && record.elapsedSec < records[index - 1].elapsedSec)) throw Error('Les temps doivent être croissants.');
          if (records.some((record, index) => index && record.sourceDistanceM < records[index - 1].sourceDistanceM)) throw Error('La distance cumulée doit être croissante.');
          const first = records[0], duration = records.at(-1).elapsedSec - first.elapsedSec;
          if (duration <= 0) throw Error('Le GPX doit contenir une durée de course positive.');
          const race = settings(), index = race.runners.length, smoothingSec = 20;
          const raw = records.map((record, i) => ({
            routeDistanceM: normalized.points[i].distanceM, elapsedSec: record.elapsedSec - first.elapsedSec,
            sourceDistanceM: Math.max(0, record.sourceDistanceM - first.sourceDistanceM), altitude: record.point.altitude,
            speedMps: Number.isFinite(record.speedMps) ? Math.max(0, record.speedMps) : 0,
            heartRate: record.heartRate, powerWatts: record.powerWatts, cadenceSpm: record.cadenceSpm, moving: record.moving,
          }));
          const samples = api.buildMetrics(raw, {pace: smoothingSec, vertical: smoothingSec, heart: smoothingSec, cadence: smoothingSec});
          race.runners.push({id: `runner-${crypto.randomUUID()}`, name: file.name.replace(/\.[^.]+$/, '').slice(0, 60), filename: file.name,
            coordinates: normalized.points, totalDistanceM: normalized.totalDistanceM, gainM: normalized.gainM, lossM: normalized.lossM,
            samples, ranges: movingPaceRange(samples, smoothingSec), color: COLORS[index % COLORS.length], smoothingSec,
            xPercent: 24, yPercent: 60 + index % 4 * 9, scalePercent: 100, showHud: true, showLabel: true});
        } catch (error) { errors.push(`${file.name} : ${error.message}`); }
      }
      controlsKey = null;
      refresh({map: true});
      api.notice(errors.length ? errors.join(' · ') : `${settings().runners.length} coureurs chargés. Modifiez leurs noms et leurs blocs dans le panneau de gauche.`, errors.length ? 'error' : 'info');
    } finally { busy = false; $('race-files').value = ''; }
  }

  function renderPaceControls() {
    const config = settings().paceScale = normalizeRacePaceScale(settings().paceScale);
    $('race-pace-enabled').checked = config.enabled;
    $('race-pace-min').value = formatRacePaceBound(config.minSecPerKm);
    $('race-pace-max').value = formatRacePaceBound(config.maxSecPerKm);
    for (const id of ['race-pace-min', 'race-pace-max']) {
      $(id).disabled = !config.enabled; $(id).setAttribute('aria-invalid', 'false');
    }
    $('race-pace-error').hidden = true;
  }
  function bind() {
    $('race-pace-enabled').onchange = event => {
      settings().paceScale = {...normalizeRacePaceScale(settings().paceScale), enabled: event.target.checked};
      renderPaceControls(); api.changed(); api.renderAt();
    };
    const updatePaceBounds = () => {
      const min = parseRacePaceBound($('race-pace-min').value), max = parseRacePaceBound($('race-pace-max').value);
      const valid = min !== null && max !== null && min < max;
      for (const id of ['race-pace-min', 'race-pace-max']) $(id).setAttribute('aria-invalid', String(!valid));
      $('race-pace-error').hidden = valid;
      if (!valid) {
        $('race-pace-error').textContent = 'Indiquez deux allures entre 0:30 et 120:00, avec une allure mini plus rapide que la maxi.';
        return;
      }
      settings().paceScale = {enabled: $('race-pace-enabled').checked, minSecPerKm: min, maxSecPerKm: max};
      api.changed(); api.renderAt();
    };
    for (const id of ['race-pace-min', 'race-pace-max']) $(id).addEventListener('change', updatePaceBounds);

    $('race-font-settings').addEventListener('input', event => {
      const field = event.target.dataset.raceFont;
      if (!FONT_FIELDS.includes(field)) return;
      fontSettings()[field] = clamp(Number(event.target.value) || 100, 25, 300);
      event.target.nextElementSibling.value = `${fontSettings()[field]} %`;
      api.changed();
      api.renderAt();
    });
    $('race-add').onclick = () => $('race-files').click();
    $('race-files').onchange = event => void importFiles([...event.target.files]);
    $('race-reference').onchange = event => {
      settings().referenceId = event.target.value;
      refresh({map: true});
    };
    $('race-camera').onchange = event => {
      settings().cameraId = event.target.value;
      refresh({map: true});
    };
    $('race-runner-list').addEventListener('input', event => {
      const input = event.target, card = input.closest('[data-runner-id]');
      const runner = settings().runners.find(item => item.id === card?.dataset.runnerId), field = input.dataset.field;
      if (!runner || !field) return;
      if (input.type === 'checkbox') runner[field] = input.checked;
      else if (input.type === 'range') { runner[field] = Number(input.value); input.nextElementSibling.value = `${input.value}${field === 'smoothingSec' ? ' s' : ' %'}`; }
      else runner[field] = field === 'name' ? input.value.slice(0, 60) : input.value;
      if (field === 'smoothingSec') return;
      if (field === 'name') { card.querySelector('.race-runner-title').textContent = runner.name || 'Coureur'; updateReferenceOptions(); api.appearanceChanged?.(); }
      if (cameraRunner()?.id === runner.id && field === 'color') syncReference();
      api.changed();
      api.renderAt();
    });
    $('race-runner-list').addEventListener('change', event => {
      if (event.target.dataset.field !== 'smoothingSec') return;
      const runner = settings().runners.find(item => item.id === event.target.closest('[data-runner-id]')?.dataset.runnerId);
      if (!runner) return;
      runner.smoothingSec = Number(event.target.value);
      runner.samples = api.buildMetrics(runner.samples, {pace: runner.smoothingSec, vertical: runner.smoothingSec, heart: runner.smoothingSec, cadence: runner.smoothingSec});
      runner.ranges = movingPaceRange(runner.samples, runner.smoothingSec);
      api.changed(); api.renderAt();
    });
    $('race-runner-list').addEventListener('click', event => {
      const button = event.target.closest('[data-remove-runner]');
      if (!button) return;
      const race = settings();
      race.runners = race.runners.filter(runner => runner.id !== button.dataset.removeRunner);
      if (!race.runners.some(runner => runner.id === race.referenceId)) race.referenceId = '';
      if (!race.runners.some(runner => runner.id === race.cameraId)) race.cameraId = '';
      controlsKey = null;
      refresh({map: true});
    });
  }

  function updateReferenceOptions() {
    const race = settings();
    for (const [id, field] of [['race-reference', 'referenceId'], ['race-camera', 'cameraId']]) {
      const select = $(id);
      select.replaceChildren(new Option('Automatique · arrivée la plus rapide', ''));
      for (const runner of race.runners) select.add(new Option(`${runner.name || 'Coureur'} · ${raceTime(runnerDuration(runner))}`, runner.id));
      select.value = race.runners.some(runner => runner.id === race[field]) ? race[field] : '';
    }
  }

  function renderControls() {
    const enabled = active();
    $('race-settings').hidden = !enabled;
    $('trace-finish').disabled = false;
    if (!enabled) return;
    renderPaceControls();
    const fonts = fontSettings();
    for (const field of FONT_FIELDS) {
      const input = $(`race-font-${field}`);
      input.value = fonts[field];
      input.nextElementSibling.value = `${fonts[field]} %`;
    }
    syncReference();
    for (const id of ['single-route-import', 'triathlon-route-import', 'reverse-route', 'track-picker-wrap', 'physio-settings']) $(id).hidden = true;
    $('trace-finish').value = api.formatTime(api.getProject().route.traceFinishAtSec);
    const race = settings(), ref = reference(), followed = cameraRunner();
    const route = api.getProject().route;
    $('race-summary').textContent = ref ? `Caméra : ${followed.name}. ${raceTime(runnerDuration(ref))} de course représentées entre ${api.formatTime(route.traceStartAtSec)} et ${api.formatTime(route.traceFinishAtSec)} : arrivée de ${ref.name} à la fin de trace. Tous les coureurs partagent ce même temps de course.` : 'Ajoutez les GPX physio des coureurs. Ils partent tous au temps de course 00:00:00.';
    const key = race.runners.map(runner => runner.id).join('|');
    updateReferenceOptions();
    if (key === controlsKey) return;
    controlsKey = key;
    const list = $('race-runner-list'); list.replaceChildren();
    for (const runner of race.runners) {
      const card = document.createElement('article'); card.className = 'race-runner-settings'; card.dataset.runnerId = runner.id;
      // Only static markup is inserted; names and filenames are assigned as text.
      card.innerHTML = '<strong class="race-runner-title"></strong><small class="race-runner-file"></small><label>Nom du coureur<input data-field="name" maxlength="60"></label><span class="trace-route-swatch" aria-hidden="true"></span><label class="option-toggle"><input data-field="showLabel" type="checkbox"> Nom sur la carte</label><label class="option-toggle"><input data-field="showHud" type="checkbox"> Afficher son bloc de données</label><label>Position horizontale<span class="range-field"><input data-field="xPercent" type="range" min="5" max="95"><output></output></span></label><label>Position verticale<span class="range-field"><input data-field="yPercent" type="range" min="5" max="95"><output></output></span></label><label>Taille du bloc<span class="range-field"><input data-field="scalePercent" type="range" min="50" max="180"><output></output></span></label><label>Lissage de l’allure<span class="range-field"><input data-field="smoothingSec" type="range" min="1" max="300"><output></output></span></label><button type="button" class="danger" data-remove-runner>Retirer ce coureur</button>';
      card.querySelector('.race-runner-title').textContent = runner.name;
      card.querySelector('.trace-route-swatch').style.backgroundColor = runner.color;
      card.querySelector('.race-runner-file').textContent = `${runner.filename} · ${km(runner.totalDistanceM)} km · ${raceTime(runnerDuration(runner))}`;
      for (const input of card.querySelectorAll('[data-field]')) {
        const field = input.dataset.field;
        if (input.type === 'checkbox') input.checked = runner[field];
        else input.value = runner[field];
        if (input.type === 'range') input.nextElementSibling.value = `${runner[field]}${field === 'smoothingSec' ? ' s' : ' %'}`;
      }
      card.querySelector('[data-remove-runner]').dataset.removeRunner = runner.id;
      list.append(card);
    }
  }

  function stateAt(time) {
    if (!active()) return null;
    const project = api.getProject(), race = settings();
    return raceStatesAtTime(race.runners, race.referenceId, time, project.route.traceStartAtSec, project.route.traceFinishAtSec, race.cameraId);
  }

  function renderHud(state) {
    const compact = settings().checkpoints?.mode === 'instant' && settings().checkpoints?.enabled !== false;
    const layer = $('race-hud-layer'); layer.hidden = !state || compact;
    if (state) {
      const fonts = fontSettings();
      for (const field of FONT_FIELDS) layer.style.setProperty(`--runner-${field}-font`, fonts[field] / 100);
    }
    const ids = new Set(state?.runners.map(entry => entry.runner.id) || []);
    for (const [id, node] of hudNodes) if (!ids.has(id)) {node.remove(); hudNodes.delete(id);}
    if (!state || compact) return;
    for (const {runner, sample, finished} of state.runners) {
      let node = hudNodes.get(runner.id);
      if (!node) {
        node = document.createElement('article'); node.className = 'race-runner-hud';
        node.innerHTML = '<header><div class="race-runner-identity"><strong></strong><time class="race-runner-clock"></time></div><small></small></header><div class="race-runner-totals"><span class="race-runner-km"></span><span class="race-runner-gain"></span></div><div class="race-runner-pace"><i></i><span>ALLURE</span><strong></strong><small>MIN/KM</small></div>';
        layer.append(node); hudNodes.set(runner.id, node);
      }
      node.hidden = !runner.showHud || !sample;
      if (!sample) continue;
      node.style.left = `${runner.xPercent}%`; node.style.top = `${runner.yPercent}%`;
      node.style.setProperty('--runner-color', runner.color); node.style.setProperty('--runner-scale', runner.scalePercent / 100);
      node.querySelector('header strong').textContent = runner.name;
      node.querySelector('.race-runner-clock').textContent = raceTime(sample.elapsedSec);
      node.querySelector('header small').textContent = finished ? 'ARRIVÉE' : '';
      node.querySelector('.race-runner-km').textContent = `${km(sample.sourceDistanceM)} KM`;
      node.querySelector('.race-runner-gain').textContent = `D+ ${Math.round(sample.cumulativeGainM || 0).toLocaleString('fr-FR')} M`;
      node.querySelector('.race-runner-pace strong').textContent = api.formatPace(sample.paceSecPerKm);
      const level = runnerPaceGaugeLevel(sample.paceSecPerKm, runner.ranges, settings().paceScale);
      node.querySelector('.race-runner-pace i').style.width = `${level * 100}%`;
    }
  }

  function renderMap(adapter, state, cameraRange, time) {
    adapter.raceNodes ||= new Map();
    const ids = new Set(state?.runners.map(entry => entry.runner.id) || []);
    for (const [id, entry] of adapter.raceNodes) if (!ids.has(id)) {entry.progressive.dispose(); entry.head.remove(); entry.marker?.remove(); adapter.raceNodes.delete(id);}
    if (!state || !adapter.lib?.Polyline3DElement) return;
    const full = api.getProject().route.fullTraceVisible === true;
    for (const {runner, sample} of state.runners) {
      const {altitudeMode, altitude, altitudeOffsetM} = traceAltitudeOptions(api.getProject(), runner.coordinates);
      const renderPoints = adapter.traceRenderPoints?.(api.getProject(), runner.coordinates) || runner.coordinates;
      let entry = adapter.raceNodes.get(runner.id);
      if (!entry) {
        const common = {outerWidth: 0, altitudeMode, drawsOccludedSegments: false, geodesic: true};
        entry = {line: new adapter.lib.Polyline3DElement({...common, zIndex: 4}), head: new adapter.lib.Polyline3DElement({...common, zIndex: 14})};
        entry.progressive = createProgressiveLine(adapter, entry.line);
        if (adapter.lib.MarkerElement) {
          entry.marker = new adapter.lib.MarkerElement({position: {lat: 0, lng: 0, altitude: 8}, altitudeMode: 'RELATIVE_TO_GROUND', collisionBehavior: 'REQUIRED', anchorLeft: '-50%', anchorTop: '-100%'});
          entry.marker.classList.add('race-runner-map-marker');
          entry.label = document.createElement('div'); entry.label.className = 'race-runner-map-label';
          entry.label.append(document.createElement('span'), document.createElement('i')); entry.marker.append(entry.label);
        }
        adapter.raceNodes.set(runner.id, entry);
      }
      const distance = Number(sample?.routeDistanceM) || 0, position = sample && positionAtDistance(renderPoints, distance);
      const visible = sample && (state.started || full);
      const width = api.getProject().route.style.strokeWidth;
      const headColor = traceHeadColor(api.getProject(), runner.color);
      if (entry.headColor !== headColor) { entry.head.strokeColor = headColor; entry.headColor = headColor; }
      const headMetrics = traceHeadMetrics(api.getProject(), cameraRange, width);
      if (entry.headWidth !== headMetrics.strokeWidth) { entry.head.strokeWidth = headMetrics.strokeWidth; entry.headWidth = headMetrics.strokeWidth; }
      const now = performance.now();
      if (!visible || resolvedTraceStyle(api.getProject(), runner.id) !== 'classic') entry.progressive.hide();
      else if (!entry.line.isConnected || !api.isPlaying() || !entry.lastUpdate || now - entry.lastUpdate >= 50 || entry.line.altitudeMode !== altitudeMode || entry.altitudeOffsetM !== altitudeOffsetM || entry.renderPoints !== renderPoints) {
        entry.progressive.update(renderPoints, distance, {full, optimize: api.getProject().route.longTraceOptimization !== false, altitudeMode, altitude, altitudeOffsetM, style: {strokeColor: runner.color, strokeWidth: width, outerWidth: 0, zIndex: 4}});
        entry.lastUpdate = now;
        entry.renderPoints = renderPoints;
      }
      const showHead = !!position && state.started;
      adapter.setOverlayAttached(entry.head, showHead);
      if (showHead) {
        const radius = headMetrics.radiusM;
        if (entry.headLat !== position.lat || entry.headLng !== position.lng || entry.headRadius !== radius || entry.headAltitude !== position.altitude || entry.head.altitudeMode !== altitudeMode || entry.altitudeOffsetM !== altitudeOffsetM) {
          entry.head.altitudeMode = altitudeMode;
          entry.head.path = api.headCircle(position, radius).map(point => traceMapPosition({...point, altitude: position.altitude}, altitudeMode, altitude, altitudeOffsetM));
          entry.headLat = position.lat; entry.headLng = position.lng; entry.headRadius = radius;
          entry.headAltitude = position.altitude;
        }
      }
      if (entry.marker) {
        adapter.setOverlayAttached(entry.marker, showHead && runner.showLabel);
        if (showHead) {
          const markerMode = altitudeMode === 'ABSOLUTE' ? 'ABSOLUTE' : 'RELATIVE_TO_GROUND';
          const markerAltitude = (markerMode === 'ABSOLUTE' ? position.altitude : 0) + altitudeOffsetM + 8;
          if (entry.markerLat !== position.lat || entry.markerLng !== position.lng || entry.markerAltitude !== markerAltitude || entry.marker.altitudeMode !== markerMode) {
            entry.marker.altitudeMode = markerMode;
            entry.marker.position = {lat: position.lat, lng: position.lng, altitude: markerAltitude};
            entry.markerLat = position.lat; entry.markerLng = position.lng;
            entry.markerAltitude = markerAltitude;
          }
          if (entry.labelColor !== runner.color) { entry.label.style.setProperty('--runner-color', runner.color); entry.labelColor = runner.color; }
          if (entry.labelName !== runner.name) { entry.label.firstElementChild.textContent = runner.name; entry.labelName = runner.name; }
        }
      }
      entry.altitudeOffsetM = altitudeOffsetM;
    }
  }

  function validation() {
    const project = api.getProject(), {traceStartAtSec: start, traceFinishAtSec: finish} = project.route;
    if (!Number.isFinite(start) || !Number.isFinite(finish) || start < 0 || finish <= start || finish > project.durationSec) return ['Réglez le début et la fin de trace dans la durée de la vidéo, avec un début précédant la fin.'];
    if (!settings().runners.length) return ['Ajoutez au moins un GPX physio pour le mode plusieurs coureurs.'];
    if (!reference()) return ['Aucun coureur ne possède de chronologie exploitable.'];
    if (settings().runners.some(runner => runner.samples.length < 2 || runner.coordinates.length < 2 || runnerDuration(runner) <= 0)) return ['Chaque coureur doit posséder un GPX avec des coordonnées et des temps exploitables.'];
    return [];
  }

  return {active, settings, normalize, enter, bind, syncReference, reference, renderControls, stateAt, renderHud, renderMap, validation,
    timeAtDistance: distance => raceVideoTimeAtDistance(cameraRunner(), distance, api.getProject().route.traceStartAtSec, api.getProject().route.traceFinishAtSec, reference())};
}
