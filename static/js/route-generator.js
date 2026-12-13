import {routeGpx, routeGeoJson, routeFilename} from './route-generator-export.js?v=1';

const $ = id => document.getElementById(id);
const form = $('rg-form');
const state = {start: null, end: null, via: [], routes: [], selected: null, original: null, history: [],
  pois: [], excluded: new Set(), preferred: new Set(), controller: null, pick: 'start', dirty: false, editingRouteId: null};
let map, loaded = false, hoverMarker;
const markers = [], poiMarkers = [], colors = ['#354bbf', '#287366', '#647ca0', '#a77a35', '#76599a'];
const format = (value, digits = 0) => Number.isFinite(value) ? value.toLocaleString('fr-FR', {maximumFractionDigits: digits}) : 'Inconnu';
const node = (tag, text, cls) => {
  const element = document.createElement(tag);
  if (text != null) element.textContent = String(text);
  if (cls) element.className = cls;
  return element;
};
function button(text, action) {
  const element = node('button', text);
  element.type = 'button'; element.addEventListener('click', action); return element;
}
function status(text, error = false) {
  $('rg-status').textContent = text; $('rg-status').dataset.error = String(error);
}
function journal(text) {
  $('rg-log').append(node('li', text));
}
function setGenerating(active) {
  $('rg-generate').disabled = active;
  $('route-generator').classList.toggle('is-generating', active);
}
function mapHint() {
  $('rg-map-status').textContent = 'Cliquez pour placer un point. Les traits affichés proviennent uniquement du routage IGN.';
}
function cancel(notify = true) {
  state.controller?.abort(); state.controller = null;
  $('rg-cancel').disabled = true;
  setGenerating(false);
  if (notify) status('Génération annulée. Les parcours déjà vérifiés restent disponibles.');
}
function history() {
  state.history.push(structuredClone({start: state.start, end: state.end, via: state.via}));
  if (state.history.length > 20) state.history.shift();
  $('rg-undo').disabled = false;
}
function changed() {
  if (state.controller) cancel(false);
  state.dirty = true;
  $('rg-export-gpx').disabled = $('rg-export-json').disabled = true;
  $('rg-recalculate').disabled = !state.start;
  status('Paramètres modifiés : recalculez pour vérifier le parcours. Les anciens indicateurs ne sont plus à jour.');
}
function snapshot() {
  return structuredClone({start: state.start, end: state.end, via: state.via});
}
function setPoint(role, point) {
  history();
  if (role === 'via') {
    if (state.via.length >= 15) { status('Maximum de 15 passages atteint pour IGN.', true); return; }
    state.via.push(point);
  } else state[role] = point;
  changed(); updatePoints();
}
function updatePoints() {
  for (const role of ['start', 'end']) {
    const host = form.querySelector(`[data-role="${role}"]`);
    const point = state[role];
    const altitude = state.dirty ? null : role === 'start' ? state.selected?.profile[0].altitude : state.selected?.profile.at(-1).altitude;
    const altitudeLabel = Number.isFinite(altitude) ? `altitude du point routé : ${format(altitude)} m` : 'altitude : calculée au routage';
    host.querySelector('.rg-search').value = point?.name || '';
    host.querySelector('.rg-point').textContent = point ? `${point.name} · ${point.lat.toFixed(5)}, ${point.lon.toFixed(5)} · ${altitudeLabel}` : role === 'end' && form.elements.mode.value === 'loop' ? 'Identique au départ.' : 'Point non sélectionné.';
    host.hidden = role === 'end' && form.elements.mode.value === 'loop';
  }
  const list = $('rg-vias'); list.replaceChildren();
  state.via.forEach((point, index) => {
    const item = node('li');
    item.append(node('span', `${index + 1}. ${point.name} (${point.lat.toFixed(4)}, ${point.lon.toFixed(4)})`),
      button('Supprimer', () => {history(); state.via.splice(index, 1); changed(); updatePoints();}));
    list.append(item);
  });
  markers.forEach(marker => marker.remove()); markers.length = 0;
  if (!map) return;
  for (const [point, role, index] of [[state.start, 'start', 0], [form.elements.mode.value === 'loop' ? null : state.end, 'end', 0], ...state.via.map((point, index) => [point, 'via', index])]) {
    if (!point) continue;
    const marker = new maplibregl.Marker({element: node('div', role === 'start' ? 'D' : role === 'end' ? 'A' : index + 1, `rg-map-marker ${role}`), draggable: true}).setLngLat([point.lon, point.lat]).addTo(map);
    marker.on('dragend', () => {
      const position = marker.getLngLat();
      history();
      const next = {name: 'Point déplacé', lat: position.lat, lon: position.lng, kind: 'manual', codes: []};
      if (role === 'via') state.via[index] = next; else state[role] = next;
      changed(); updatePoints();
    });
    markers.push(marker);
  }
}
async function post(url, body, signal) {
  const response = await fetch(url, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body), cache: 'no-store', signal});
  if (!response.ok) {
    const payload = await response.json();
    throw Error(typeof payload.detail === 'string' ? payload.detail : payload.detail?.map(item => item.msg).join(' · ') || 'Requête refusée.');
  }
  return response;
}
function bindPlaceSearch(host, select, invalidate) {
  const input = host.querySelector('.rg-search'), options = host.querySelector('.rg-suggestions');
  const feedback = host.querySelector('.rg-search-status') || host.appendChild(node('p', '', 'rg-search-status'));
  feedback.setAttribute('role', 'status'); feedback.setAttribute('aria-live', 'polite');
  let timer, controller;
  function searchStatus(text, phase) {
    feedback.textContent = text; feedback.dataset.phase = phase;
    input.setAttribute('aria-busy', String(phase === 'loading'));
  }
  async function search() {
    clearTimeout(timer); controller?.abort();
    const query = input.value.trim();
    options.hidden = true;
    if (query.length < 2) {searchStatus('Saisissez au moins deux lettres.', 'idle'); return;}
    const request = new AbortController(); controller = request;
    searchStatus('Recherche des lieux…', 'loading');
    try {
      const response = await post('/ui/route-generator/api/places', {q: query, kind: 'place'}, request.signal);
      const payload = await response.json();
      if (request.signal.aborted || controller !== request || input.value.trim() !== query) return;
      options.replaceChildren();
      for (const point of payload.points) {
        const choice = button('', () => {
          input.value = point.name;
          select({lat: point.lat, lon: point.lon, name: point.name, kind: point.kind || 'manual'});
          options.hidden = true; searchStatus(`Lieu sélectionné : ${point.name}.`, 'selected');
          if (map) map.flyTo({center: [point.lon, point.lat], zoom: 12});
        });
        choice.append(node('strong', point.name));
        options.append(choice);
      }
      if (payload.points.length) {
        searchStatus('Choisissez un lieu dans la liste ci-dessous.', 'ready');
        options.hidden = false;
      } else searchStatus(`Aucun lieu trouvé pour « ${query} ».`, 'empty');
    } catch (error) {
      if (error.name !== 'AbortError' && !request.signal.aborted && controller === request && input.value.trim() === query) {
        searchStatus(error.message, 'error'); status(error.message, true);
      }
    } finally {
      if (controller === request) input.setAttribute('aria-busy', 'false');
    }
  }
  input.addEventListener('input', () => {
    clearTimeout(timer); controller?.abort(); controller = null; options.hidden = true; invalidate();
    if (input.value.trim().length < 2) {searchStatus('Saisissez au moins deux lettres.', 'idle'); return;}
    searchStatus('Recherche en cours…', 'loading');
    timer = setTimeout(search, 350);
  });
  input.addEventListener('keydown', event => {
    if (event.key === 'Enter') {event.preventDefault(); search();}
    if (event.key === 'Escape') options.hidden = true;
    if (event.key === 'ArrowDown') {event.preventDefault(); options.querySelector('button')?.focus();}
  });
  host.querySelector('.rg-search-submit')?.addEventListener('click', search);
}
for (const role of ['start', 'end']) {
  const host = form.querySelector(`[data-role="${role}"]`);
  bindPlaceSearch(host,
    point => setPoint(role, point), () => {state[role] = null; changed();});
  host.querySelector('.rg-pick').addEventListener('click', () => {
    state.pick = role; status(`Cliquez sur la carte pour choisir le ${role === 'start' ? 'départ' : 'point d’arrivée'}.`);
  });
}
document.querySelector('.route-generator').addEventListener('toggle', event => {
  if (event.target.matches('details[name="rg-panels"]') && event.target.open) {
    document.querySelectorAll('details[name="rg-panels"]').forEach(panel => {
      if (panel !== event.target) panel.open = false;
    });
  }
}, true);
form.querySelectorAll('[data-sync]').forEach(range => {
  const input = form.elements[range.dataset.sync];
  range.addEventListener('input', () => {input.value = range.value; changed();});
  input.addEventListener('input', () => {range.value = input.value;});
});
form.addEventListener('change', event => {
  if (event.target.name === 'mode') updatePoints();
  changed();
});
$('rg-apply-tolerance').addEventListener('click', () => {
  const target = Number(form.elements.distance_km.value), percent = Number($('rg-tolerance').value);
  if (!Number.isFinite(percent) || percent < 0 || percent > 100) {status('Tolérance invalide.', true); return;}
  form.elements.distance_min.value = Math.max(0, target * (1 - percent / 100)).toFixed(1);
  form.elements.distance_max.value = Math.min(100, target * (1 + percent / 100)).toFixed(1);
  changed();
});
$('rg-location').addEventListener('click', () => {
  if (!navigator.geolocation) {status('Géolocalisation indisponible.', true); return;}
  navigator.geolocation.getCurrentPosition(position => setPoint('start', {lat: position.coords.latitude, lon: position.coords.longitude, name: 'Ma position', kind: 'manual'}), error => status(error.message, true), {timeout: 10000, maximumAge: 0});
});
$('rg-coordinate-add').addEventListener('click', () => {
  const latInput = $('rg-lat'), lonInput = $('rg-lon');
  if (!latInput.value || !lonInput.value || !latInput.checkValidity() || !lonInput.checkValidity()) {status('Saisissez des coordonnées valides.', true); return;}
  const role = $('rg-coordinate-role').value;
  setPoint(role, {lat: Number(latInput.value), lon: Number(lonInput.value), name: 'Coordonnées manuelles', kind: 'manual'});
});
$('rg-add-via').addEventListener('click', () => {state.pick = 'via'; status('Cliquez sur la carte pour imposer un passage.');});
$('rg-invert').addEventListener('click', () => {history(); [state.start, state.end] = form.elements.mode.value === 'loop' ? [state.start, state.end] : [state.end, state.start]; state.via.reverse(); changed(); updatePoints();});
$('rg-undo').addEventListener('click', () => {
  const previous = state.history.pop(); if (!previous) return;
  Object.assign(state, previous); changed(); updatePoints(); $('rg-undo').disabled = !state.history.length;
});
$('rg-restore').addEventListener('click', () => {
  if (!state.original) return;
  history(); Object.assign(state, structuredClone(state.original)); changed(); updatePoints();
});
$('rg-recalculate').addEventListener('click', () => generate(true));
$('rg-cancel').addEventListener('click', () => cancel());
form.addEventListener('reset', () => {
  cancel(false);
  Object.assign(state, {start: null, end: null, via: [], routes: [], selected: null, original: null, history: [], pois: [], dirty: false, editingRouteId: null});
  state.excluded.clear(); state.preferred.clear();
  $('rg-log').replaceChildren(); $('rg-progress').textContent = '';
  $('rg-undo').disabled = $('rg-restore').disabled = $('rg-recalculate').disabled = true;
  $('rg-export-gpx').disabled = $('rg-export-json').disabled = true;
  queueMicrotask(() => {
    updatePoints(); drawRoutes(); drawResults(); drawProfile(null); showPois();
    status('Définissez vos points et vos objectifs.');
  });
});
function configuration(recalculate) {
  const config = {start: state.start, end: state.end, via: state.via, recalculate,
    categories: [...form.querySelectorAll('[name=categories]:checked')].map(input => input.value),
    excluded_pois: [...state.excluded], preferred_pois: [...state.preferred]};
  for (const control of form.elements) {
    if (!control.name || control.name === 'categories') continue;
    if (control.type === 'checkbox') config[control.name] = control.checked;
    else if (control.type === 'number') config[control.name] = control.value === '' ? null : Number(control.value);
    else if (control.name === 'departure_time') config.departure_time = control.value ? new Date(control.value).toISOString() : null;
    else if (control.tagName === 'SELECT') config[control.name] = ['count', 'difficulty_max'].includes(control.name) ? Number(control.value) : control.value;
  }
  return config;
}
form.addEventListener('submit', event => {event.preventDefault(); generate(false);});
async function generate(recalculate) {
  if (!form.reportValidity()) return;
  if (!state.start || form.elements.mode.value !== 'loop' && !state.end) {status('Sélectionnez les points dans les suggestions ou sur la carte.', true); return;}
  cancel(false);
  const controller = new AbortController(); state.controller = controller;
  const config = configuration(recalculate);
  if (!recalculate) state.editingRouteId = null;
  $('rg-cancel').disabled = false; setGenerating(true);
  $('rg-log').replaceChildren(); state.routes = []; state.selected = null; state.pois = []; state.dirty = true;
  $('rg-export-gpx').disabled = $('rg-export-json').disabled = true;
  drawRoutes(); drawResults(); drawProfile(null); showPois();
  try {
    const response = await post('/ui/route-generator/api/generate', config, controller.signal);
    const reader = response.body.getReader(), decoder = new TextDecoder();
    let buffer = '', completed = false;
    while (true) {
      const {done, value} = await reader.read();
      buffer += decoder.decode(value, {stream: !done});
      const lines = buffer.split('\n'); buffer = lines.pop();
      for (const line of lines) {
        if (!line.trim()) continue;
        const event = JSON.parse(line);
        if (state.controller !== controller) return;
        if (event.type === 'error') throw Error(event.message);
        if (event.phase) status(event.phase);
        if (event.requests != null) $('rg-progress').textContent = `${event.pois} POI · ${event.combinations} combinaisons · ${event.requests} requêtes · ${event.calculated} parcours analysés · ${event.excluded} exclus · ${event.retained} retenus`;
        if (event.type === 'warning') journal(event.message);
        if (event.type === 'pois') {state.pois = event.pois; showPois();}
        if (event.routes) {
          state.routes = event.routes;
          if (!state.routes.some(route => route.id === state.selected?.id)) state.selected = state.routes[0] || null;
          else state.selected = state.routes.find(route => route.id === state.selected.id);
          state.dirty = false; updatePoints(); drawRoutes(); drawResults(); drawProfile(state.selected);
          $('rg-export-gpx').disabled = $('rg-export-json').disabled = !state.selected;
          if (state.selected) {
            $('rg-recalculate').disabled = false;
            $('rg-restore').disabled = false;
            if (!state.original) state.original = snapshot();
          }
        }
        if (event.type === 'done') {completed = true; status(event.message, !event.routes.length); fit();}
      }
      if (done) break;
    }
    if (!completed) throw Error('Le flux de génération a été interrompu avant la fin.');
  } catch (error) {
    if (error.name !== 'AbortError') status(error.message, true);
  } finally {
    if (state.controller === controller) {state.controller = null; $('rg-cancel').disabled = true; setGenerating(false);}
  }
}
function selectRoute(route, redraw = true) {
  const switching = state.editingRouteId !== route.id;
  if (switching) history();
  state.selected = route;
  state.start = route.start; state.end = route.end; state.via = structuredClone(route.via);
  if (switching || !state.original) state.original = snapshot();
  state.editingRouteId = route.id; state.dirty = false;
  updatePoints(); drawRoutes(); if (redraw) drawResults(); drawProfile(route);
  $('rg-export-gpx').disabled = $('rg-export-json').disabled = false;
  $('rg-recalculate').disabled = $('rg-restore').disabled = false;
}
function profilePath(profile, width, height) {
  const minimum = Math.min(...profile.map(p => p.altitude)), maximum = Math.max(...profile.map(p => p.altitude));
  return profile.map((point, i) => `${i ? 'L' : 'M'}${(point.distance_m / profile.at(-1).distance_m * (width - 40) + 20).toFixed(1)},${(height - 25 - (point.altitude - minimum) / (maximum - minimum || 1) * (height - 50)).toFixed(1)}`).join(' ');
}
function svgPath(svg, path, color) {
  const element = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  element.setAttribute('d', path); element.setAttribute('fill', 'none'); element.setAttribute('stroke', color);
  element.setAttribute('stroke-width', '2'); svg.append(element);
}
function drawProfile(route) {
  const svg = $('rg-profile'); svg.replaceChildren();
  $('rg-profile-value').textContent = route ? `Altitude ${format(route.metrics.altitude_min)}–${format(route.metrics.altitude_max)} m · ${format(route.metrics.distance_km, 1)} km` : 'Sélectionnez un parcours.';
  if (!route) {hoverMarker?.remove(); return;}
  svgPath(svg, profilePath(route.profile, 800, 200), '#354bbf');
  for (const poi of route.pois) {
    const point = route.profile.reduce((best, p) => (p.lat - poi.lat) ** 2 + (p.lon - poi.lon) ** 2 < (best.lat - poi.lat) ** 2 + (best.lon - poi.lon) ** 2 ? p : best);
    const mark = document.createElementNS('http://www.w3.org/2000/svg', 'line');
    const x = point.distance_m / route.profile.at(-1).distance_m * 760 + 20;
    for (const [key, value] of Object.entries({x1: x, x2: x, y1: 15, y2: 175, stroke: '#cfd7ed'})) mark.setAttribute(key, value);
    const title = document.createElementNS('http://www.w3.org/2000/svg', 'title'); title.textContent = poi.name; mark.append(title); svg.append(mark);
  }
}
$('rg-profile').addEventListener('pointermove', event => {
  const route = state.selected; if (!route) return;
  const bounds = event.currentTarget.getBoundingClientRect();
  const distance = Math.max(0, Math.min(1, ((event.clientX - bounds.left) / bounds.width * 800 - 20) / 760)) * route.profile.at(-1).distance_m;
  const point = route.profile.reduce((best, p) => Math.abs(p.distance_m - distance) < Math.abs(best.distance_m - distance) ? p : best);
  $('rg-profile-value').textContent = `${format(point.distance_m / 1000, 2)} km · ${format(point.altitude)} m`;
  if (map) {hoverMarker ||= new maplibregl.Marker({color: '#354bbf', scale: .6}); hoverMarker.setLngLat([point.lon, point.lat]).addTo(map);}
});
function drawResults() {
  const host = $('rg-results'), opened = host.querySelector('.rg-result[open]')?.dataset.routeId;
  $('rg-profile-home').append($('rg-profile-panel'));
  host.replaceChildren();
  const sort = $('rg-sort').value;
  const value = route => sort === 'target' ? Math.abs(route.metrics.distance_km - Number(form.elements.distance_km.value)) + Math.abs(route.metrics.gain_m - Number(form.elements.gain_target.value)) / 100 : route.metrics[sort] ?? route.terrain[sort] ?? route[sort];
  const routes = [...state.routes].sort((a, b) => {
    const first = value(a), second = value(b);
    if (first == null) return second == null ? 0 : 1;
    if (second == null) return -1;
    return ['score', 'paths_percent'].includes(sort) ? second - first : first - second;
  });
  if (!routes.length) host.append(node('p', 'Aucun parcours vérifié disponible.', 'rg-help'));
  for (const [index, route] of routes.entries()) {
    const card = node('details', null, `rg-result${state.selected?.id === route.id ? ' is-selected' : ''}`);
    card.name = 'rg-panels'; card.dataset.routeId = route.id;
    const summary = node('summary'), body = node('div');
    const heading = node('div', null, 'rg-heading');
    heading.append(node('h3', `Variante ${index + 1} · ${route.name}`));
    summary.append(heading, node('p', `${format(route.metrics.distance_km, 1)} km · ${format(route.metrics.gain_m)} m D+ · ${format(route.metrics.duration_minutes)} min à pied`, 'rg-result-summary'));
    card.append(summary, body);
    const stats = node('div', null, 'rg-stats');
    const metrics = route.metrics, terrain = route.terrain;
    for (const [label, text] of [
      ['Distance', `${format(metrics.distance_km, 1)} km`], ['D+ / D−', `${format(metrics.gain_m)} / ${format(metrics.loss_m)} m`],
      ['Temps total estimé', `${format(metrics.duration_minutes)} min`], ['Score', `${format(route.score, 1)} / 100`],
      ['Chemins', `${format(terrain.paths_percent, 1)} %`], ['Bitume', format(terrain.asphalt_percent)],
      ['Altitude maximale', `${format(metrics.altitude_max)} m`], ['Couverture des voies', `${format(terrain.way_coverage)} %`],
    ]) {const item = node('div', null, 'rg-stat'); item.append(node('strong', text), node('small', label)); stats.append(item);}
    body.append(stats);
    body.append(node('p', `Difficulté : inconnue · Balisage : inconnu · ${format(metrics.moving_minutes)} min de déplacement + ${format(metrics.pause_minutes)} min de pauses`, 'rg-help'));
    if (metrics.arrival_time) body.append(node('p', `Arrivée estimée : ${new Date(metrics.arrival_time).toLocaleString('fr-FR')}`, 'rg-help'));
    if (route.pois.length) body.append(node('p', 'POI proches du parcours : ' + route.pois.map(p => p.name).join(' · '), 'rg-help'));
    const details = node('details'); details.append(node('summary', 'Indicateurs, score et limites'));
    const table = node('table');
    const rows = [
      ['Sentiers / pistes / routes', `${format(terrain.trails_percent, 1)} / ${format(terrain.tracks_percent, 1)} / ${format(terrain.roads_percent, 1)} %`],
      ['Nature de voie inconnue', `${format(terrain.unknown_percent, 1)} %`], ['Revêtement inconnu', '100 %'],
      ['Montée / descente / plat', `${format(metrics.uphill_km, 1)} / ${format(metrics.downhill_km, 1)} / ${format(metrics.flat_km, 1)} km`],
      ['Pente max sur 100 m', `${format(metrics.slope_max_100m, 1)} %`], ['Kilomètres-effort', format(metrics.effort_km, 1)],
      ['Portions répétées', `${format(metrics.repetition_percent, 1)} %`], ['Couverture du score', `${format(route.score_coverage)} / 100`],
      ...Object.entries(route.score_details).map(([key, item]) => [{
        paths: 'Chemins', distance: 'Objectif distance', gain: 'Objectif D+', pois: 'Points d’intérêt',
        asphalt: 'Faible bitume', marked: 'Balisage', diversity: 'Diversité des POI',
        repetition: 'Faible répétition', major_roads: 'Éloignement des grands axes',
      }[key] || key, `${item.points} / ${item.maximum}${item.known ? '' : ' · inconnu, aucun point attribué'}`]),
    ];
    for (const [label, text] of rows) {const row = node('tr'); row.append(node('th', label), node('td', text)); table.append(row);}
    details.append(table, node('p', route.warnings.join(' '), 'rg-help')); body.append(details); host.append(card);
    card.addEventListener('toggle', () => {
      if (!card.isConnected) return;
      if (card.open) {
        if (state.dirty) {state.selected = route; drawRoutes(); drawProfile(route);}
        else selectRoute(route, false);
        body.prepend($('rg-profile-panel'));
        host.querySelectorAll('.rg-result').forEach(item => item.classList.toggle('is-selected', item === card));
      } else if ($('rg-profile-panel').parentElement === body) $('rg-profile-home').append($('rg-profile-panel'));
    });
    if (opened === route.id) card.open = true;
  }
}
$('rg-sort').addEventListener('change', drawResults);
function showPois() {
  poiMarkers.forEach(marker => marker.remove()); poiMarkers.length = 0;
  const host = $('rg-pois'); host.replaceChildren();
  if (!state.pois.length) host.append(node('p', 'Aucun POI trouvé ou source indisponible. La génération géométrique reste possible.', 'rg-help'));
  for (const poi of state.pois) {
    const item = node('div', null, 'rg-poi');
    item.append(node('strong', poi.name), node('p', `${poi.category} · altitude source : ${poi.altitude || 'inconnue'} · accès : ${poi.access || 'inconnu'}${poi.warning ? ' · ' + poi.warning : ''}`, 'rg-help'));
    const actions = node('div', null, 'rg-actions');
    const required = button('Imposer', () => setPoint('via', {lat: poi.lat, lon: poi.lon, name: poi.name, kind: 'poi'}));
    required.disabled = !poi.routable;
    actions.append(required, button(state.preferred.has(poi.id) ? 'Ne plus favoriser' : 'Favoriser', () => {
      if (state.preferred.has(poi.id)) state.preferred.delete(poi.id); else state.preferred.add(poi.id);
      changed(); showPois();
    }), button(state.excluded.has(poi.id) ? 'Réinclure' : 'Exclure des variantes', () => {
      if (state.excluded.has(poi.id)) state.excluded.delete(poi.id); else state.excluded.add(poi.id);
      changed(); showPois();
    }));
    item.append(actions); host.append(item);
    if (map) {
      const marker = new maplibregl.Marker({element: node('div', '·', 'rg-map-marker poi')}).setLngLat([poi.lon, poi.lat]).setPopup(new maplibregl.Popup().setText(`${poi.name} · ${poi.category}`)).addTo(map); poiMarkers.push(marker);
    }
  }
}
function drawRoutes() {
  if (!loaded) return;
  const features = state.routes.map((route, i) => ({type: 'Feature', geometry: route.geometry, properties: {id: route.id, color: colors[i % colors.length], selected: route.id === state.selected?.id}}));
  map.getSource('rg-routes').setData({type: 'FeatureCollection', features});
}
function fit() {
  if (!map) return;
  const coordinates = state.routes.flatMap(route => route.geometry.coordinates);
  if (!coordinates.length) coordinates.push(...[state.start, state.end].filter(Boolean).map(point => [point.lon, point.lat]));
  if (!coordinates.length) return;
  const bounds = coordinates.reduce((extent, point) => extent.extend(point), new maplibregl.LngLatBounds(coordinates[0], coordinates[0]));
  map.fitBounds(bounds, {padding: 45, maxZoom: 14});
}
$('rg-center').addEventListener('click', fit);
$('rg-toggle').addEventListener('click', () => {
  const collapsed = document.querySelector('.rg-layout').classList.toggle('is-collapsed');
  $('rg-toggle').textContent = collapsed ? 'Afficher les réglages' : 'Masquer les réglages';
  $('rg-toggle').setAttribute('aria-expanded', String(!collapsed)); requestAnimationFrame(() => map?.resize());
});
$('rg-fullscreen').addEventListener('click', async () => {
  try {
    if (document.fullscreenElement) await document.exitFullscreen(); else await document.querySelector('.rg-map-panel').requestFullscreen();
    map?.resize();
  } catch (error) {status('Plein écran indisponible : ' + error.message, true);}
});
document.addEventListener('fullscreenchange', () => map?.resize());
for (const [id, type, serialize] of [['rg-export-gpx', 'application/gpx+xml', routeGpx], ['rg-export-json', 'application/geo+json', route => JSON.stringify(routeGeoJson(route), null, 2)]]) {
  $(id).addEventListener('click', () => {
    if (!state.selected || state.dirty) return;
    const url = URL.createObjectURL(new Blob([serialize(state.selected)], {type}));
    const link = node('a'); link.href = url; link.download = routeFilename(state.selected, id === 'rg-export-gpx' ? 'gpx' : 'geojson');
    link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000);
  });
}
if (!window.maplibregl) $('rg-map-status').textContent = 'Carte indisponible. La recherche de lieux et le routage restent accessibles.';
else {
  try {
    map = new maplibregl.Map({container: 'rg-map', style: 'https://tiles.openfreemap.org/styles/liberty', center: [6.12, 45.9], zoom: 10});
    map.addControl(new maplibregl.NavigationControl(), 'top-right');
    map.on('error', () => {$('rg-map-status').textContent = 'Certaines données du fond de carte sont indisponibles. Les indicateurs et exports restent accessibles.';});
    map.on('load', () => {
      loaded = true;
      map.addSource('rg-routes', {type: 'geojson', data: {type: 'FeatureCollection', features: []}});
      map.addLayer({id: 'rg-routes', type: 'line', source: 'rg-routes', paint: {'line-color': ['get', 'color'], 'line-width': ['case', ['get', 'selected'], 5, 3], 'line-opacity': ['case', ['get', 'selected'], 1, .35]}});
      mapHint();
      drawRoutes(); updatePoints(); showPois();
    });
    map.on('click', event => {
      if (!state.pick) return;
      setPoint(state.pick, {lat: event.lngLat.lat, lon: event.lngLat.lng, name: 'Point sur la carte', kind: 'manual'});
      state.pick = null;
    });
  } catch (error) {$('rg-map-status').textContent = 'Carte indisponible : ' + error.message;}
}
updatePoints();
