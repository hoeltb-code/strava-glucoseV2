import {routeGpx, routeGeoJson, routeFilename} from './route-generator-export.js?v=1';
import {outingTimes} from './route-generator-schedule.js?v=1';

const $ = id => document.getElementById(id);
const form = $('rg-form');
const state = {start: null, end: null, via: [], routes: [], selected: null, original: null, history: [],
  pois: [], excluded: new Set(), preferred: new Set(), controller: null, pick: 'start', dirty: false, editingRouteId: null};
const guided = {enabled: true, origin: null, journey: null, maxStep: 1, directOnly: true,
  walkMode: null, returnOnly: false, anyGain: false, travelController: null};
const outing = {key: null, journeys: null, controller: null, error: null};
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
  $('rg-generate').disabled = $('rg-guided-generate').disabled = active;
  $('route-generator').classList.toggle('is-generating', active);
}
function mapHint() {
  $('rg-map-status').textContent = guided.enabled
    ? 'Choisissez une variante pour explorer sa trace.'
    : 'Cliquez pour placer un point. Les traits affichés proviennent uniquement du routage IGN.';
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
  clearOuting();
  $('rg-export-gpx').disabled = $('rg-export-json').disabled = true;
  $('rg-recalculate').disabled = !state.start;
  status(guided.enabled
    ? state.routes.length ? 'Vos choix ont changé : relancez la recherche de parcours.' : 'Continuez les étapes pour préparer votre sortie.'
    : 'Paramètres modifiés : recalculez pour vérifier le parcours. Les anciens indicateurs ne sont plus à jour.');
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
    host.querySelector('.rg-point').textContent = point ? `${point.name} · ${point.lat.toFixed(5)}, ${point.lon.toFixed(5)} · ${point.kind === 'station' ? 'Gare SNCF' : 'Point manuel'} · ${altitudeLabel}` : role === 'end' && form.elements.mode.value === 'loop' ? 'Identique au départ.' : 'Point non sélectionné.';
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
      if ((guided.enabled || form.elements.mode.value === 'stations') && role !== 'via') {marker.setLngLat([point.lon, point.lat]); status('Sélectionnez une gare dans le référentiel : son emplacement ne peut pas être déplacé.', true); return;}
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
function bindPlaceSearch(host, kind, select, invalidate) {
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
    const station = kind() === 'station';
    searchStatus(station ? 'Recherche des gares SNCF…' : 'Recherche des lieux…', 'loading');
    try {
      const response = await post('/ui/route-generator/api/places', {q: query, kind: station ? 'station' : 'place'}, request.signal);
      const payload = await response.json();
      if (request.signal.aborted || controller !== request || input.value.trim() !== query) return;
      options.replaceChildren();
      for (const point of payload.points) {
        const choice = button('', () => {
          input.value = point.name;
          select({lat: point.lat, lon: point.lon, name: point.name, kind: point.kind || 'manual', codes: point.codes || []});
          options.hidden = true; searchStatus(`${station ? 'Gare sélectionnée' : 'Lieu sélectionné'} : ${point.name}.`, 'selected');
          if (map) map.flyTo({center: [point.lon, point.lat], zoom: 12});
        });
        choice.append(node('strong', point.name));
        if (station) choice.append(node('small', 'Gare voyageurs · SNCF'));
        options.append(choice);
      }
      if (payload.points.length) {
        searchStatus(station ? 'Choisissez votre gare dans la liste ci-dessous.' : 'Choisissez un lieu dans la liste ci-dessous.', 'ready');
        options.hidden = false;
      } else searchStatus(station
        ? `Aucune gare trouvée pour « ${query} ». Essayez un autre nom de gare ou de ville.`
        : `Aucun lieu trouvé pour « ${query} ».`, 'empty');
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
  if (host.dataset.role === 'origin') {
    searchStatus('Saisissez une ville ou le nom d’une gare.', 'idle');
    if (input.value.trim().length >= 2) search();
  }
}
for (const role of ['start', 'end']) {
  const host = form.querySelector(`[data-role="${role}"]`);
  bindPlaceSearch(host, () => form.elements.mode.value === 'stations' ? 'station' : 'place',
    point => setPoint(role, point), () => {state[role] = null; changed();});
  host.querySelector('.rg-pick').addEventListener('click', () => {
    if (form.elements.mode.value === 'stations') {status('Utilisez la recherche de gares officielles.', true); return;}
    state.pick = role; status(`Cliquez sur la carte pour choisir le ${role === 'start' ? 'départ' : 'point d’arrivée'}.`);
  });
}
function parisDay(offset = 0) {
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Europe/Paris', year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(new Date()).map(part => [part.type, part.value]));
  return new Date(Date.UTC(Number(parts.year), Number(parts.month) - 1, Number(parts.day) + offset)).toISOString().slice(0, 10);
}
function resetDeparture() {
  $('rg-departure-date').min = parisDay();
  $('rg-departure-date').value = $('rg-departure-date').defaultValue = parisDay(1);
  $('rg-departure-hour').value = $('rg-departure-hour').defaultValue = '08:00';
  $('rg-departure-status').textContent = '';
}
function requestedDeparture() {
  return `${$('rg-departure-date').value}T${$('rg-departure-hour').value}`;
}
function validDeparture() {
  const day = $('rg-departure-date'), hour = $('rg-departure-hour');
  if (!day.reportValidity() || !hour.reportValidity()) return false;
  const currentHour = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Europe/Paris', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
  }).format(new Date());
  if (day.value < parisDay() || day.value === parisDay() && hour.value <= currentHour) {
    $('rg-departure-status').textContent = 'Choisissez une date et une heure à venir, en heure de France.';
    return false;
  }
  $('rg-departure-status').textContent = '';
  return true;
}
function trainInstant(value) {
  return new Date(value).toLocaleString('fr-FR', {timeZone: 'Europe/Paris', day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit'});
}
function updateGuide() {
  document.querySelector('[data-next="2"]').disabled = !guided.origin;
  const summaries = [
    guided.origin?.name || 'D’où partez-vous ?',
    guided.maxStep >= 3 ? `${$('rg-departure-date').value.split('-').reverse().join('/')} à ${$('rg-departure-hour').value}` : 'Demain ou une autre date',
    guided.maxStep >= 4 ? `Jusqu’à ${$('rg-train-minutes').value} min` : 'Choisissez une durée',
    guided.maxStep >= 5 ? guided.directOnly ? 'Train direct' : 'Une correspondance possible' : 'Direct ou une correspondance',
    guided.journey ? `${guided.journey.station.name} · ${format(guided.journey.duration_minutes)} min` : 'Les gares atteignables en train',
    guided.walkMode === 'loop' ? 'Boucle depuis la gare atteinte' : guided.walkMode === 'return' ? 'Retour à pied à la gare d’origine' : 'Retour à pied ou boucle',
    guided.returnOnly ? 'Simplement le chemin de retour' : guided.maxStep >= 8 ? `Environ ${$('rg-walk-distance').value} km` : 'Une envie, pas une limite',
    guided.returnOnly ? 'Non demandé pour le retour simple' : guided.anyGain ? 'Pas de préférence' : guided.maxStep >= 9 ? `Environ ${$('rg-walk-gain').value} m de D+` : 'Un D+ approximatif',
    'Votre sortie en un coup d’œil',
  ];
  summaries.forEach((text, index) => {$(`rg-step-summary-${index + 1}`).textContent = text;});
  document.querySelectorAll('.rg-step').forEach(panel => {
    const disabled = Number(panel.dataset.step) > guided.maxStep || guided.returnOnly && panel.dataset.step === '8';
    panel.querySelector('summary').setAttribute('aria-disabled', String(disabled));
    panel.classList.toggle('is-complete', Number(panel.dataset.step) < guided.maxStep);
  });
  if (guided.journey) {
    const train = `${guided.origin.name} → ${guided.journey.station.name} · départ le ${trainInstant(guided.journey.departure)}, arrivée le ${trainInstant(guided.journey.arrival)} · ${format(guided.journey.duration_minutes)} min · ${guided.journey.transfers ? '1 correspondance' : 'direct'} · horaires prévisionnels`;
    const walk = guided.walkMode === 'loop' ? `boucle depuis ${guided.journey.station.name}, retour à cette gare` : `${guided.journey.station.name} → ${guided.origin.name}`;
    $('rg-trip-summary').textContent = `Train : ${train}. Randonnée : ${walk}. ${guided.returnOnly ? 'Le chemin de retour, sans objectif de distance ou de D+.' : `Environ ${$('rg-walk-distance').value} km ; ${guided.anyGain ? 'D+ libre' : `environ ${$('rg-walk-gain').value} m de D+`}.`}`;
  } else $('rg-trip-summary').textContent = 'Choisissez vos gares pour préparer votre sortie.';
  $('rg-return-only').hidden = guided.walkMode !== 'return';
}
function openStep(step) {
  if (!guided.enabled) return;
  const panel = document.querySelector(`.rg-step[data-step="${Math.min(step, guided.maxStep)}"]`);
  panel.open = true;
  $('rg-step-progress').textContent = `Étape ${panel.dataset.step} sur 9`;
  requestAnimationFrame(() => panel.scrollIntoView({block: 'nearest'}));
}
function invalidateTravel(step) {
  guided.travelController?.abort(); guided.travelController = null; guided.journey = null;
  guided.walkMode = null;
  guided.maxStep = Math.min(guided.maxStep, step);
  state.start = null; state.end = guided.origin; state.via = [];
  form.elements.mode.value = 'stations';
  $('rg-train-proposals').replaceChildren(); $('rg-train-retry').disabled = false;
  clearGeneratedRoutes(); updateGuide();
}
function clearGeneratedRoutes() {
  state.via = [];
  state.routes = []; state.selected = null; state.original = null; state.history = []; state.editingRouteId = null;
  $('rg-undo').disabled = $('rg-restore').disabled = true;
  changed(); updatePoints(); drawRoutes(); drawResults(); drawProfile(null);
}
resetDeparture();
bindPlaceSearch(form.querySelector('[data-role="origin"]'), () => 'station', point => {
  guided.origin = point; invalidateTravel(1); guided.maxStep = 2; updateGuide(); openStep(2);
}, () => {guided.origin = null; invalidateTravel(1);});
document.querySelectorAll('.rg-step').forEach(panel => {
  panel.querySelector('summary').addEventListener('click', event => {
    if (Number(panel.dataset.step) > guided.maxStep || guided.returnOnly && panel.dataset.step === '8') {
      event.preventDefault(); status('Terminez la question en cours avant de continuer.', true);
    }
  });
  panel.addEventListener('toggle', () => {
    if (panel.open) $('rg-step-progress').textContent = `Étape ${panel.dataset.step} sur 9`;
  });
});
document.querySelector('.route-generator').addEventListener('toggle', event => {
  if (event.target.matches('details[name="rg-panels"]') && event.target.open) {
    document.querySelectorAll('details[name="rg-panels"]').forEach(panel => {
      if (panel !== event.target) panel.open = false;
    });
  }
}, true);
function advanceGuide(next) {
  if (next === 2 && !guided.origin) {status('Sélectionnez votre gare dans les propositions.', true); return;}
  if (next === 3 && !validDeparture()) return;
  if (next === 4 && (!$('rg-train-minutes').value || !$('rg-train-minutes').reportValidity())) return;
  if (next === 6 && !guided.journey) {status('Choisissez une gare atteignable avant de continuer.', true); return;}
  if (next === 7 && !guided.walkMode) {status('Choisissez un retour à pied ou une boucle.', true); return;}
  if (next === 8) {
    if (!$('rg-walk-distance').value || !$('rg-walk-distance').reportValidity()) return;
    guided.returnOnly = false;
  }
  if (next === 9) {
    if (!$('rg-walk-gain').value || !$('rg-walk-gain').reportValidity()) return;
    guided.anyGain = false;
  }
  guided.maxStep = Math.max(guided.maxStep, next); updateGuide(); openStep(next);
}
document.querySelectorAll('[data-next]').forEach(control => {
  control.addEventListener('click', () => advanceGuide(Number(control.dataset.next)));
});
for (const id of ['rg-departure-date', 'rg-departure-hour']) {
  $(id).addEventListener('input', () => {
    $('rg-departure-status').textContent = ''; invalidateTravel(2);
  });
}
document.querySelectorAll('[data-departure-day]').forEach(control => {
  control.addEventListener('click', () => {
    $('rg-departure-date').value = parisDay(Number(control.dataset.departureDay));
    $('rg-departure-status').textContent = ''; invalidateTravel(2);
  });
});
document.querySelectorAll('[data-train-minutes]').forEach(control => {
  control.addEventListener('click', () => {
    $('rg-train-minutes').value = control.dataset.trainMinutes;
    invalidateTravel(3); advanceGuide(4);
  });
});
$('rg-train-minutes').addEventListener('input', () => {invalidateTravel(3);});
document.querySelectorAll('[data-direct]').forEach(control => {
  control.addEventListener('click', () => {
    guided.directOnly = control.dataset.direct === 'true';
    invalidateTravel(4); guided.maxStep = 5; updateGuide(); openStep(5); loadTrainProposals();
  });
});
async function loadTrainProposals() {
  if (!guided.origin || guided.maxStep < 5) return;
  if (!validDeparture()) {invalidateTravel(2); openStep(2); return;}
  invalidateTravel(5);
  const controller = new AbortController(); guided.travelController = controller;
  $('rg-train-status').textContent = 'Recherche des gares atteignables…';
  $('rg-train-retry').disabled = true;
  try {
    const response = await post('/ui/train-rando/api/reachable', {
      origin: guided.origin.codes.join(','), max_minutes: Number($('rg-train-minutes').value), direct_only: guided.directOnly,
      departure_at: requestedDeparture(),
    }, controller.signal);
    const payload = await response.json();
    if (controller !== guided.travelController || controller.signal.aborted) return;
    if (payload.mode !== 'scheduled') throw Error('La recherche prévisionnelle n’est pas disponible sur cette version du serveur. Redémarrez le serveur puis actualisez la page.');
    $('rg-train-notice').textContent = payload.notice;
    $('rg-train-status').textContent = payload.journeys.length
      ? `${payload.journeys.length} gare(s) proposée(s). Choisissez votre point de départ à pied.`
      : 'Aucun train proposé à cette date et à cette heure avec ces critères. Essayez une autre heure, une autre durée ou une correspondance.';
    if (payload.unlocated_count) $('rg-train-status').textContent += ` ${payload.unlocated_count} gare(s) non localisée(s) ne sont pas proposées.`;
    for (const trip of payload.journeys) {
      const choice = button('', () => {
        guided.journey = trip; guided.walkMode = null; guided.maxStep = 6;
        state.start = trip.station; state.end = null; state.via = [];
        changed(); updatePoints(); fit(); updateGuide(); openStep(6);
      });
      choice.className = 'rg-train-choice';
      choice.append(node('strong', trip.station.name), node('span',
        `${format(trip.duration_minutes)} min · ${trip.transfers ? `1 correspondance à ${trip.transfer_name}` : 'Direct'} · départ ${trainInstant(trip.departure)}, arrivée ${trainInstant(trip.arrival)} · prévisionnel`));
      $('rg-train-proposals').append(choice);
    }
  } catch (error) {
    if (error.name !== 'AbortError' && controller === guided.travelController) {
      $('rg-train-status').textContent = error.message; status(error.message, true);
    }
  } finally {
    if (controller === guided.travelController) {guided.travelController = null; $('rg-train-retry').disabled = false;}
  }
}
$('rg-train-retry').addEventListener('click', loadTrainProposals);
document.querySelectorAll('[data-walk-mode]').forEach(control => {
  control.addEventListener('click', () => {
    if (!guided.journey) {status('Choisissez d’abord la gare atteinte en train.', true); return;}
    guided.walkMode = control.dataset.walkMode;
    guided.returnOnly = false; guided.anyGain = false; guided.maxStep = 7;
    form.elements.mode.value = guided.walkMode === 'loop' ? 'loop' : 'stations';
    state.start = guided.journey.station; state.end = guided.walkMode === 'loop' ? null : guided.origin;
    clearGeneratedRoutes(); updateGuide(); openStep(7);
  });
});
document.querySelectorAll('[data-walk-distance]').forEach(control => {
  control.addEventListener('click', () => {
    $('rg-walk-distance').value = control.dataset.walkDistance; changed(); advanceGuide(8);
  });
});
document.querySelectorAll('[data-walk-gain]').forEach(control => {
  control.addEventListener('click', () => {
    $('rg-walk-gain').value = control.dataset.walkGain; changed(); advanceGuide(9);
  });
});
$('rg-return-only').addEventListener('click', () => {
  if (guided.walkMode !== 'return') {status('Choisissez une distance pour votre boucle.', true); return;}
  guided.returnOnly = true; guided.anyGain = true; guided.maxStep = 9; changed(); updateGuide(); openStep(9);
});
$('rg-walk-distance').addEventListener('input', () => {
  if (guided.returnOnly) {guided.returnOnly = false; guided.maxStep = Math.min(guided.maxStep, 8);}
  changed(); updateGuide();
});
$('rg-walk-gain').addEventListener('input', () => {guided.anyGain = false; changed(); updateGuide();});
$('rg-any-gain').addEventListener('click', () => {
  guided.anyGain = true; guided.maxStep = 9; changed(); updateGuide(); openStep(9);
});
function readyGuide() {
  if (!guided.origin || !guided.journey || !guided.walkMode || guided.maxStep < 9) {
    openStep(guided.maxStep); status('Terminez les questions pour préparer votre randonnée.', true); return false;
  }
  if (!validDeparture()) {invalidateTravel(2); openStep(2); return false;}
  if (!guided.returnOnly && (!$('rg-walk-distance').value || !$('rg-walk-distance').reportValidity())) {openStep(7); return false;}
  if (!guided.returnOnly && !guided.anyGain && (!$('rg-walk-gain').value || !$('rg-walk-gain').reportValidity())) {openStep(8); return false;}
  return true;
}
$('rg-mode-switch').addEventListener('click', () => {
  guided.enabled = !guided.enabled;
  guided.travelController?.abort();
  $('rg-wizard').hidden = !guided.enabled; $('rg-advanced').hidden = guided.enabled;
  for (const id of ['rg-departure-date', 'rg-departure-hour']) $(id).disabled = !guided.enabled;
  $('route-generator').classList.toggle('is-guided', guided.enabled);
  $('rg-mode-switch').textContent = guided.enabled ? 'Parcours libre' : 'Train + randonnée guidée';
  if (guided.enabled) {
    document.querySelector('.rg-layout').classList.remove('is-collapsed');
    $('rg-toggle').textContent = 'Masquer les étapes'; $('rg-toggle').setAttribute('aria-expanded', 'true');
    form.elements.mode.value = 'stations'; guided.origin = null; $('rg-origin-search').value = '';
    invalidateTravel(1); openStep(1);
  } else {
    if (!state.start && !state.end) form.elements.mode.value = 'loop';
    $('rg-advanced').open = true; changed();
  }
  map?.resize();
  if (loaded) mapHint();
});
form.elements.mode.value = 'stations'; updateGuide();
form.querySelectorAll('[data-sync]').forEach(range => {
  const input = form.elements[range.dataset.sync];
  range.addEventListener('input', () => {input.value = range.value; changed();});
  input.addEventListener('input', () => {range.value = input.value;});
});
form.addEventListener('change', event => {
  if (event.target.name === 'mode') updatePoints();
  changed();
  updateGuide();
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
  if (form.elements.mode.value === 'stations') {status('Pour le mode gare à gare, sélectionnez une gare officielle.', true); return;}
  navigator.geolocation.getCurrentPosition(position => setPoint('start', {lat: position.coords.latitude, lon: position.coords.longitude, name: 'Ma position', kind: 'manual'}), error => status(error.message, true), {timeout: 10000, maximumAge: 0});
});
$('rg-coordinate-add').addEventListener('click', () => {
  const latInput = $('rg-lat'), lonInput = $('rg-lon');
  if (!latInput.value || !lonInput.value || !latInput.checkValidity() || !lonInput.checkValidity()) {status('Saisissez des coordonnées valides.', true); return;}
  const role = $('rg-coordinate-role').value;
  if (form.elements.mode.value === 'stations' && role !== 'via') {status('Choisissez une gare officielle dans les suggestions.', true); return;}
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
  guided.travelController?.abort();
  Object.assign(guided, {origin: null, journey: null, maxStep: 1, directOnly: true, walkMode: null, returnOnly: false, anyGain: false, travelController: null});
  clearOuting();
  $('rg-origin-search').value = ''; $('rg-train-proposals').replaceChildren();
  $('rg-origin-search').setAttribute('aria-busy', 'false');
  $('rg-origin-status').textContent = 'Saisissez une ville ou le nom d’une gare.';
  $('rg-origin-status').dataset.phase = 'idle';
  form.querySelector('[data-role="origin"] .rg-suggestions').hidden = true;
  queueMicrotask(() => {
    resetDeparture();
    if (guided.enabled) form.elements.mode.value = 'stations';
    updatePoints(); drawRoutes(); drawResults(); drawProfile(null); showPois(); updateGuide(); openStep(1);
    status(guided.enabled ? 'Commencez par votre gare d’origine.' : 'Définissez vos points et vos objectifs.');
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
  if (guided.enabled) {
    Object.assign(config, {
      mode: guided.walkMode === 'loop' ? 'loop' : 'stations', return_only: guided.returnOnly, distance_km: guided.returnOnly ? 15 : Number($('rg-walk-distance').value),
      distance_min: 0, distance_max: 100, gain_target: guided.anyGain || guided.returnOnly ? null : Number($('rg-walk-gain').value),
      gain_min: 0, gain_max: 10000, loss_max: 10000, altitude_max: 9000,
      paths_min: 0, asphalt_max: 100, repetition_max: 100, slope_max: 200,
      require_known_difficulty: false, duration_max: null,
      departure_time: guided.journey?.arrival || null,
    });
    if (guided.returnOnly) config.categories = [];
  }
  return config;
}
form.addEventListener('submit', event => {event.preventDefault(); generate(false);});
async function generate(recalculate) {
  if (guided.enabled && !readyGuide()) return;
  if (!form.reportValidity()) return;
  if (guided.enabled && !recalculate) {
    state.start = guided.journey.station; state.end = guided.walkMode === 'loop' ? null : guided.origin; state.via = []; state.original = null;
    updatePoints();
  }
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
  drawOuting();
}
function clearOuting() {
  outing.controller?.abort();
  Object.assign(outing, {key: null, journeys: null, controller: null, error: null});
  $('rg-day-summary').hidden = true; $('rg-day-table-wrap').hidden = true;
  $('rg-day-rows').replaceChildren(); $('rg-day-retry').hidden = true;
}
async function drawOuting() {
  if (!guided.enabled || !guided.journey || !state.selected || state.dirty) {clearOuting(); return;}
  const body = {
    origin: guided.origin.codes.join(','), destination: guided.journey.station.codes.join(','),
    date: $('rg-departure-date').value, max_minutes: Number($('rg-train-minutes').value), direct_only: guided.directOnly,
  };
  const key = JSON.stringify(body);
  $('rg-day-summary').hidden = false;
  $('rg-day-description').textContent = `${state.selected.name} · ${format(state.selected.metrics.distance_km, 1)} km · ${format(state.selected.metrics.duration_minutes)} min, pauses comprises. Train : ${guided.origin.name} → ${guided.journey.station.name}. Fin à ${state.selected.end.name}.`;
  if (key !== outing.key) {
    outing.controller?.abort();
    Object.assign(outing, {key, journeys: null, error: null, controller: new AbortController()});
    const controller = outing.controller;
    $('rg-day-status').textContent = 'Recherche des trains de toute la journée…';
    $('rg-day-status').dataset.error = 'false';
    $('rg-day-table-wrap').hidden = true; $('rg-day-retry').hidden = true;
    try {
      const response = await post('/ui/train-rando/api/day-journeys', body, controller.signal);
      const payload = await response.json();
      if (outing.controller !== controller || controller.signal.aborted) return;
      if (payload.mode !== 'scheduled' || payload.date !== body.date || !Array.isArray(payload.journeys)) {
        throw Error('Le serveur n’a pas fourni les horaires prévisionnels de cette journée. Actualisez la page ou redémarrez le serveur.');
      }
      outing.journeys = payload.journeys; outing.controller = null;
    } catch (error) {
      if (controller.signal.aborted || outing.controller !== controller) return;
      outing.error = error.message; outing.controller = null;
    }
  }
  if (outing.controller) return;
  $('rg-day-retry').hidden = !outing.error;
  if (outing.error) {
    $('rg-day-status').textContent = outing.error; $('rg-day-status').dataset.error = 'true';
    return;
  }
  const rows = document.createDocumentFragment();
  try {
    for (const trip of outing.journeys) {
      const times = outingTimes(trip, state.selected.metrics.duration_minutes);
      const row = node('tr');
      const chosen = Date.parse(trip.departure) === Date.parse(guided.journey.departure) &&
        Date.parse(trip.arrival) === Date.parse(guided.journey.arrival);
      const past = Date.parse(trip.departure) < Date.now();
      row.classList.toggle('is-chosen', chosen);
      const trains = trip.trains.map(number => number || 'N° non communiqué').join(' → ');
      for (const text of [
        `${trains} · ${trip.transfers ? `via ${trip.transfer_name}` : 'direct'}`,
        trainInstant(trip.departure), trainInstant(times.hikeStart), trainInstant(times.hikeEnd),
        [chosen ? 'Train choisi' : '', past ? 'Horaire passé' : 'Prévisionnel'].filter(Boolean).join(' · '),
      ]) row.append(node('td', text));
      rows.append(row);
    }
  } catch (error) {
    $('rg-day-status').textContent = error.message; $('rg-day-status').dataset.error = 'true';
    $('rg-day-table-wrap').hidden = true; $('rg-day-retry').hidden = false; return;
  }
  $('rg-day-rows').replaceChildren(rows);
  $('rg-day-status').textContent = outing.journeys.length
    ? `${outing.journeys.length} trajet(s) publié(s) pour la journée. La fin de randonnée est estimée pour ce parcours, pas garantie.`
    : 'Aucun train publié avec ces critères pour cette journée. Aucun horaire n’a été inventé.';
  $('rg-day-status').dataset.error = 'false';
  $('rg-day-table-wrap').hidden = !outing.journeys.length;
}
$('rg-day-retry').addEventListener('click', () => {clearOuting(); drawOuting();});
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
  drawOuting();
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
  $('rg-toggle').textContent = collapsed ? 'Afficher les étapes' : 'Masquer les étapes';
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
      if (form.elements.mode.value === 'stations' && state.pick !== 'via') {status('Sélectionnez une gare officielle dans la recherche.', true); return;}
      setPoint(state.pick, {lat: event.lngLat.lat, lon: event.lngLat.lng, name: 'Point sur la carte', kind: 'manual'});
      state.pick = null;
    });
  } catch (error) {$('rg-map-status').textContent = 'Carte indisponible : ' + error.message;}
}
updatePoints();
