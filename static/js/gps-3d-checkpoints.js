import {createInstantGapMatcher, instantRaceLeader} from './gps-3d-instant-gaps.js?v=4';
import {positionAtDistance} from './gps-3d-core.js?v=23';
import {runnerDuration, runnerPaceGaugeLevel} from './gps-3d-race-core.js?v=5';
import {normalizeCheckpointSettings, compileCheckpoints, checkpointPopupAt, checkpointMarkerVisibleAt, checkpointLiveGapsAt} from './gps-3d-checkpoints-core.js?v=8';

const clock = seconds => {
  const value = Math.max(0, Math.round(seconds));
  return [Math.floor(value / 3600), Math.floor(value / 60) % 60, value % 60].map(part => String(part).padStart(2, '0')).join(':');
};
const distance = meters => `${(meters / 1000).toLocaleString('fr-FR', {maximumFractionDigits: 2})} KM`;
const runnerDistance = meters => Number.isFinite(meters) ? `${(Math.round(meters / 100 + 1e-9) / 10).toLocaleString('fr-FR', {minimumFractionDigits: 1, maximumFractionDigits: 1})} KM` : '—';
const delta = seconds => {
  if (seconds === null) return '—';
  const magnitude = Math.round(Math.abs(seconds));
  const formatted = magnitude >= 3600 ? clock(magnitude).replace(/^0/, '') : `${Math.floor(magnitude / 60)}:${String(magnitude % 60).padStart(2, '0')}`;
  return `${magnitude === 0 ? '' : seconds < 0 ? '−' : '+'}${formatted}`;
};
const SLIDERS = [['x', 'xPercent'], ['y', 'yPercent'], ['scale', 'scalePercent'], ['transparency', 'backgroundTransparencyPercent'], ...['title', 'name', 'value', 'label'].map(field => [`${field}-font`, `${field}FontPercent`])];
const statusLabel = status => ({missing: 'Hors tolérance', ambiguous: 'Choisir un passage', 'out-of-order': 'Ordre des passages à vérifier'}[status] || '');

export function createRaceCheckpoints(api) {
  const $ = id => document.getElementById(id);
  const hudRows = new Map(), instantMatcher = createInstantGapMatcher();
  let cache = null, controlsKey = '', hudKey = '', preview = false;
  const active = () => api.getProject().route.mode === 'runners';
  function settings() {
    const race = api.getProject().race;
    if (!race) return normalizeCheckpointSettings();
    if (!race.checkpoints) race.checkpoints = normalizeCheckpointSettings();
    return race.checkpoints;
  }
  function normalize() {
    const race = api.getProject().race;
    if (race) race.checkpoints = normalizeCheckpointSettings(race.checkpoints);
    cache = null; controlsKey = ''; hudKey = ''; instantMatcher.clear();
  }
  function compiled() {
    const project = api.getProject(), runners = project.race?.runners || [], config = settings();
    const referenceId = api.getState(api.getTime())?.cameraRunner?.id;
    const key = JSON.stringify([referenceId, config.toleranceM, config.points.map(point => [point.id, point.runnerId, point.routeDistanceM, point.position, point.passages])]);
    const arrays = [...runners.flatMap(runner => [runner.id, runner.coordinates, runner.samples]), ...config.points];
    if (!cache || cache.key !== key || arrays.length !== cache.arrays.length || arrays.some((value, index) => value !== cache.arrays[index])) {
      cache = {key, arrays, entries: compileCheckpoints(runners, config.points, referenceId, config.toleranceM)};
    }
    return cache.entries;
  }
  function refresh() {controlsKey = ''; hudKey = ''; api.changed(); api.renderAll();}
  function locationHere() {
    api.pause();
    const state = api.getState(api.getTime()), entry = state?.runners.find(item => item.runner.id === state.cameraRunner?.id);
    if (!entry?.sample || entry.runner.coordinates.length < 2) {api.notice('Chargez un GPX physio et sélectionnez le coureur suivi par la caméra.', 'error'); return null;}
    const routeDistanceM = entry.sample.routeDistanceM, position = positionAtDistance(entry.runner.coordinates, routeDistanceM);
    if (!position) return null;
    return {runnerId: entry.runner.id, routeDistanceM, sourceDistanceM: entry.sample.sourceDistanceM ?? routeDistanceM, position: {lat: position.lat, lng: position.lng}, passages: {}};
  }
  function addHere() {
    if (!active()) return;
    const location = locationHere(); if (!location) return;
    const config = settings();
    if (config.points.some(point => point.runnerId === location.runnerId && Math.abs(point.routeDistanceM - location.routeDistanceM) < 2)) {api.notice('Un point chrono existe déjà à cette position.'); return;}
    config.points.push({id: crypto.randomUUID(), name: `Passage ${config.points.length + 1}`, ...location});
    refresh();
    const last = $('race-checkpoint-list').querySelector(`[data-checkpoint-id="${config.points.at(-1).id}"] input`);
    last?.focus(); last?.select();
    api.notice('Point chronométrique ajouté sur la trace du coureur suivi. Vous pouvez le renommer.');
  }
  function bind() {
    $('race-timing-mode').onchange = event => {
      settings().mode = event.target.value === 'instant' ? 'instant' : 'checkpoints';
      preview = false; refresh();
    };
    $('race-checkpoint-add').onclick = addHere;
    $('race-checkpoints-preview').onclick = () => {
      api.pause(); preview = !preview; renderControls(); api.renderAt();
    };
    for (const [suffix, field] of SLIDERS) {
      $(`race-checkpoints-${suffix}`).addEventListener('input', event => {
        const config = settings();
        // Preserve point identities so dragging a slider never reprojects GPX geometry.
        config[field] = normalizeCheckpointSettings({[field]: Number(event.target.value)})[field];
        event.target.nextElementSibling.value = `${config[field]} %`;
        api.changed(); api.renderAt();
      });
    }
    for (const [id, field] of [['race-checkpoints-enabled', 'enabled'], ['race-checkpoints-markers', 'showMarkers'], ['race-checkpoints-tolerance', 'toleranceM']]) {
      $(id).addEventListener('change', event => {
        const input = event.target, config = settings();
        config[field] = normalizeCheckpointSettings({[field]: input.type === 'checkbox' ? input.checked : Number(input.value)})[field];
        refresh();
      });
    }
    $('race-checkpoint-list').addEventListener('input', event => {
      if (!event.target.matches('[data-checkpoint-name]')) return;
      const point = settings().points.find(item => item.id === event.target.closest('[data-checkpoint-id]')?.dataset.checkpointId);
      if (!point) return;
      point.name = event.target.value.slice(0, 80); hudKey = ''; api.changed(); api.renderAt();
    });
    $('race-checkpoint-list').addEventListener('change', event => {
      const runnerId = event.target.dataset.checkpointRunner;
      if (!runnerId) return;
      const point = settings().points.find(item => item.id === event.target.closest('[data-checkpoint-id]')?.dataset.checkpointId);
      if (!point) return;
      if (event.target.value === '') delete point.passages[runnerId];
      else point.passages[runnerId] = Number(event.target.value);
      refresh();
    });
    $('race-checkpoint-list').addEventListener('click', event => {
      const button = event.target.closest('[data-checkpoint-action]'); if (!button) return;
      const pointId = button.closest('[data-checkpoint-id]')?.dataset.checkpointId, config = settings();
      const point = config.points.find(item => item.id === pointId); if (!point) return;
      if (button.dataset.checkpointAction === 'remove') config.points = config.points.filter(item => item.id !== pointId);
      if (button.dataset.checkpointAction === 'move') {
        const location = locationHere(); if (!location) return;
        Object.assign(point, location);
      }
      if (button.dataset.checkpointAction === 'seek') {
        const entry = compiled().find(item => item.point.id === pointId), row = entry?.rows.find(item => item.runnerId === entry.referenceId);
        const state = api.getState(api.getTime()), route = api.getProject().route;
        if (row?.elapsedSec != null && state?.reference) api.seek(route.traceStartAtSec + row.elapsedSec / runnerDuration(state.reference) * (route.traceFinishAtSec - route.traceStartAtSec));
        return;
      }
      refresh();
    });
  }
  function renderControls() {
    if (!active()) return;
    const config = settings(), state = api.getState(api.getTime()), instant = config.mode === 'instant';
    const entries = instant ? [] : compiled(), runners = api.getProject().race.runners;
    $('race-timing-mode').value = config.mode;
    $('race-timing-instant-hint').hidden = !instant;
    for (const id of ['race-checkpoint-add', 'race-checkpoints-markers-control', 'race-checkpoints-markers-hint', 'race-checkpoints-passage-hint', 'race-checkpoints-detection-hint', 'race-checkpoint-list', 'race-checkpoints-preview']) $(id).hidden = instant;
    $('race-checkpoint-add').disabled = !state?.cameraRunner;
    $('race-checkpoints-reference').textContent = state?.cameraRunner ? `Écarts comparés à ${state.cameraRunner.name}, le coureur suivi par la caméra.` : 'Ajoutez les coureurs pour créer un point chrono.';
    for (const [id, field] of [['race-checkpoints-enabled', 'enabled'], ['race-checkpoints-markers', 'showMarkers']]) $(id).checked = config[field];
    for (const [id, field] of [['race-checkpoints-tolerance', 'toleranceM']]) $(id).value = String(config[field]);
    for (const [suffix, field] of SLIDERS) {
      const input = $(`race-checkpoints-${suffix}`); input.value = String(config[field]); input.nextElementSibling.value = `${config[field]} %`;
    }
    const previewButton = $('race-checkpoints-preview');
    previewButton.disabled = !entries.length || !config.enabled;
    previewButton.setAttribute('aria-pressed', String(preview));
    previewButton.textContent = preview ? 'Fermer l’aperçu chrono' : 'Aperçu du bloc chrono';
    const timingDuration = runnerDuration(state?.reference);
    if (instant) return;
    const key = JSON.stringify([cache.key, timingDuration, runners.map(runner => [runner.id, runner.name]), entries.map(entry => [entry.point.id, entry.point.name, entry.rows.map(row => [row.status, row.elapsedSec])])]);
    if (controlsKey === key) return;
    controlsKey = key;
    const list = $('race-checkpoint-list'); list.replaceChildren();
    if (!entries.length) {const hint = document.createElement('p'); hint.className = 'panel-hint'; hint.textContent = 'Arrêtez la lecture au lieu voulu, puis cliquez sur « Point chrono ici ». Les POI restent indépendants.'; list.append(hint);}
    for (const entry of entries) {
      const point = entry.point, card = document.createElement('article'); card.className = 'checkpoint-editor'; card.dataset.checkpointId = point.id;
      card.innerHTML = '<label>Nom du point chrono<input data-checkpoint-name maxlength="80"></label><small class="checkpoint-location"></small><div class="checkpoint-matches"></div><div class="checkpoint-actions"><button type="button" data-checkpoint-action="seek">Voir</button><button type="button" data-checkpoint-action="move">Replacer ici</button><button type="button" data-checkpoint-action="remove">Retirer</button></div>';
      card.querySelector('input').value = point.name;
      const source = runners.find(runner => runner.id === point.runnerId);
      card.querySelector('.checkpoint-location').textContent = `${distance(point.sourceDistanceM ?? point.routeDistanceM)} · trace ${source?.name || 'd’origine'} · point chronométrique`;
      for (const row of entry.rows) {
        const runner = runners.find(item => item.id === row.runnerId), detail = document.createElement('label'); detail.className = 'checkpoint-match';
        const text = document.createElement('span'); text.textContent = `${runner?.name || 'Coureur'} · ${row.elapsedSec === null ? statusLabel(row.status) : `${clock(row.elapsedSec)} · à ${Math.round(row.errorM)} m${row.elapsedSec > timingDuration ? ' · après la fin simulée' : ''}`}`; detail.append(text);
        if (row.candidates.length > 1 && point.runnerId !== row.runnerId) {
          const select = document.createElement('select'); select.dataset.checkpointRunner = row.runnerId; select.setAttribute('aria-label', `Passage de ${runner?.name} à ${point.name}`);
          select.add(new Option('Choisir le bon passage', ''));
          row.candidates.forEach((candidate, index) => select.add(new Option(`${index + 1} · ${clock(candidate.elapsedSec)} · ${distance(candidate.routeDistanceM)}`, String(index))));
          select.value = Number.isInteger(point.passages?.[row.runnerId]) ? String(point.passages[row.runnerId]) : ''; detail.append(select);
        }
        card.querySelector('.checkpoint-matches').append(detail);
      }
      list.append(card);
    }
  }
  function renderHud(state, videoTime) {
    const hud = $('race-checkpoint-hud'), config = settings(), project = api.getProject();
    const instant = config.mode === 'instant';
    let popup = state && config.enabled && !instant ? checkpointPopupAt(compiled(), videoTime, project.route.traceStartAtSec, project.route.traceFinishAtSec, runnerDuration(state.reference)) : null;
    const previewing = !instant && preview && !api.isCapturing?.() && !api.isPlaying?.();
    if (!popup && previewing && state && config.enabled) {
      const entries = compiled();
      const entry = entries.findLast(item => item.rows.some(row => row.elapsedSec !== null && row.elapsedSec <= state.elapsedSec)) || entries[0];
      if (entry) popup = {entry, runnerId: null};
    }
    if (!popup && !instant && state?.cameraRunner && config.enabled && config.points.length) {
      popup = {initial: true, runnerId: null, entry: {
        point: {id: 'departure', name: 'Départ', sourceDistanceM: 0}, referenceId: state.cameraRunner.id,
        rows: project.race.runners.map(runner => ({runnerId: runner.id, elapsedSec: null, gapSec: null, sectionGapSec: null})),
      }};
    }
    if (instant && config.enabled && state?.cameraRunner) {
      const rows = instantMatcher.rowsAt(state, config.toleranceM);
      const leader = instantRaceLeader(rows);
      popup = {instant: true, runnerId: null, entry: {
        point: {id: 'instant', name: '1er', sourceDistanceM: leader?.distanceM ?? 0, gainM: leader?.gainM ?? null, leaderId: leader?.runnerId},
        referenceId: state.cameraRunner.id, rows,
      }};
    }
    hud.dataset.timingMode = instant ? 'instant' : 'checkpoints';
    hud.hidden = !popup;
    if (!popup) {hudKey = ''; return;}
    hud.style.setProperty('--checkpoint-x', `${config.xPercent}%`); hud.style.top = `${config.yPercent}%`;
    hud.style.setProperty('--checkpoint-y-shift', `${-config.yPercent}%`);
    for (const field of ['title', 'name', 'value', 'label']) hud.style.setProperty(`--checkpoint-${field}-font`, String(config[`${field}FontPercent`] / 100));
    hud.style.setProperty('--checkpoint-scale', String(config.scalePercent / 100));
    hud.style.setProperty('--checkpoint-background-opacity', String(1 - config.backgroundTransparencyPercent / 100));
    hud.style.setProperty('--checkpoint-color', state.cameraRunner?.color || '#f9d423');
    const {entry} = popup, runners = project.race.runners;
    const key = JSON.stringify([instant, popup.initial === true, entry.point.id, entry.point.name, entry.previous?.name, entry.referenceId, instant ? null : entry.point.sourceDistanceM, entry.point.routeDistanceM, previewing, entry.rows.map(row => [row.runnerId, instant ? null : row.status]), runners.map(runner => [runner.name, runner.color])]);
    if (key !== hudKey) {
      hudKey = key;
      $('checkpoint-hud-name').textContent = entry.point.name;
      $('checkpoint-hud-distance').textContent = distance(entry.point.sourceDistanceM ?? entry.point.routeDistanceM);
      $('checkpoint-hud-reference').hidden = instant;
      $('checkpoint-hud-reference').textContent = instant ? '' : `Réf. ${state.cameraRunner?.name || ''}${popup.initial ? '' : ` · depuis ${entry.previous?.name || 'le départ'}`}`;
      $('checkpoint-hud-last-label').textContent = instant ? 'Allure' : 'Section';
      $('checkpoint-hud-pace-unit').hidden = !instant;
      const body = $('checkpoint-hud-rows'); body.replaceChildren(); hudRows.clear();
      for (const row of entry.rows) {
        if (!instant && row.runnerId === entry.referenceId) continue;
        const runner = runners.find(item => item.id === row.runnerId), tr = document.createElement('tr');
        tr.style.setProperty('--checkpoint-runner-color', runner?.color || '#fff');
        const cells = [runner?.name || 'Coureur', '—', '—'].map(value => {
          const td = document.createElement('td'); td.textContent = value; tr.append(td); return td;
        });
        let distanceNode = null;
        if (instant) {
          cells[2].classList.toggle('checkpoint-pace-cell', true);
          const identity = document.createElement('div'), name = document.createElement('span');
          identity.className = 'checkpoint-runner-identity'; name.textContent = runner?.name || 'Coureur';
          distanceNode = document.createElement('span'); distanceNode.className = 'checkpoint-runner-distance';
          identity.append(name, distanceNode); cells[0].textContent = ''; cells[0].append(identity);
        }
        if (row.elapsedSec === null) cells[0].title = statusLabel(row.status);
        body.append(tr); hudRows.set(row.runnerId, {tr, cells, distanceNode});
      }
    }
    if (instant) {
      const stats = $('checkpoint-hud-distance');
      stats.textContent = `${runnerDistance(entry.point.sourceDistanceM)} · D+ ${Number.isFinite(entry.point.gainM) ? Math.round(entry.point.gainM).toLocaleString('fr-FR') : '—'} M`;
      stats.title = `En tête : ${runners.find(runner => runner.id === entry.point.leaderId)?.name || '—'}`;
    }
    const rows = instant || popup.initial || previewing ? entry.rows : checkpointLiveGapsAt(entry, state.elapsedSec);
    for (const row of rows) {
      const node = hudRows.get(row.runnerId); if (!node) continue;
      node.tr.classList.toggle('is-passage', row.runnerId === popup.runnerId);
      node.tr.classList.toggle('is-live', row.live === true);
      if (instant) {
        const label = runnerDistance(row.distanceM);
        if (node.distanceNode.textContent !== label) node.distanceNode.textContent = label;
        const runner = runners.find(item => item.id === row.runnerId);
        const level = runnerPaceGaugeLevel(row.paceSecPerKm, runner?.ranges, project.race.paceScale);
        node.cells[2].style.setProperty('--checkpoint-pace-level', String(level));
      }
      const values = [instant && row.isReference ? 'Réf.' : delta(row.gapSec), instant ? api.formatPace(row.paceSecPerKm) : delta(row.sectionGapSec)];
      values.forEach((value, index) => {
        const td = node.cells[index + 1];
        if (td.textContent !== value) {
          td.textContent = value;
          td.style.setProperty('--checkpoint-gap-chars', String(Math.max(5, value.length)));
        }
        const gap = index === 0 ? row.gapSec : row.sectionGapSec;
        if (instant && index === 1) delete td.dataset.gap;
        else td.dataset.gap = gap === null || Math.round(Math.abs(gap)) === 0 ? 'equal' : gap < 0 ? 'ahead' : 'behind';
      });
    }
  }
  function visibleMarkerIds(state, videoTime) {
    if (!state || settings().mode === 'instant' || !settings().showMarkers) return new Set();
    const route = api.getProject().route;
    return new Set(compiled().filter(entry => checkpointMarkerVisibleAt(entry, videoTime, route.traceStartAtSec, route.traceFinishAtSec, runnerDuration(state.reference))).map(entry => entry.point.id));
  }
  function renderMap(adapter, state, videoTime = api.getTime()) {
    adapter.checkpointNodes ||= new Map();
    const config = settings(), points = state && config.mode !== 'instant' && config.showMarkers ? config.points : [], ids = new Set(points.map(point => point.id));
    const visibleIds = visibleMarkerIds(state, videoTime);
    for (const [id, entry] of adapter.checkpointNodes) if (!ids.has(id)) {entry.marker.remove(); adapter.checkpointNodes.delete(id);}
    if (!adapter.lib?.MarkerElement) return;
    for (const point of points) {
      let entry = adapter.checkpointNodes.get(point.id);
      if (!entry) {
        const marker = new adapter.lib.MarkerElement({position: {...point.position, altitude: 12}, altitudeMode: 'RELATIVE_TO_GROUND', collisionBehavior: 'REQUIRED', anchorLeft: '-50%', anchorTop: '-100%', title: point.name});
        const label = document.createElement('div'); label.className = 'checkpoint-map-label';
        label.innerHTML = '<small>CHRONO</small><strong></strong><i></i>'; marker.append(label);
        entry = {marker, label}; adapter.checkpointNodes.set(point.id, entry);
      }
      const color = api.getProject().race.runners.find(runner => runner.id === point.runnerId)?.color || '#f9d423';
      const contentKey = JSON.stringify([color, point.name, point.position]);
      if (entry.contentKey !== contentKey) {
        entry.label.style.setProperty('--checkpoint-color', color); entry.label.querySelector('strong').textContent = point.name;
        entry.marker.position = {...point.position, altitude: 12}; entry.contentKey = contentKey;
      }
      entry.visible = visibleIds.has(point.id);
      if (entry.visible && !entry.marker.isConnected) adapter.map.append(entry.marker);
      else if (!entry.visible && entry.marker.isConnected) entry.marker.remove();
    }
  }
  function drawFallback(context, xy) {
    if (!active() || settings().mode === 'instant' || !settings().showMarkers) return;
    const videoTime = api.getTime(), visibleIds = visibleMarkerIds(api.getState(videoTime), videoTime);
    context.save();
    for (const point of settings().points) {
      if (!visibleIds.has(point.id)) continue;
      const [x, y] = xy(point.position), name = point.name.toLocaleUpperCase('fr-FR');
      context.font = '700 12px Arial'; const width = Math.max(76, context.measureText(name).width + 20);
      context.fillStyle = '#101b24'; context.strokeStyle = '#f9d423'; context.lineWidth = 2;
      context.fillRect(x - width / 2, y - 52, width, 38); context.strokeRect(x - width / 2, y - 52, width, 38);
      context.beginPath(); context.moveTo(x, y - 14); context.lineTo(x, y); context.stroke();
      context.fillStyle = '#f9d423'; context.textAlign = 'center'; context.font = '700 8px Arial'; context.fillText('CHRONO', x, y - 39);
      context.fillStyle = '#fff'; context.font = '700 12px Arial'; context.fillText(name, x, y - 23);
    }
    context.restore();
  }
  return {bind, normalize, renderControls, renderHud, renderMap, drawFallback};
}
