(() => {
  const $ = id => document.getElementById(id);
  const form = $('train-search'), status = $('train-status'), results = $('train-results');
  const fields = {
    origin: {input: $('train-origin'), list: $('origin-options'), value: null, controller: null, timer: null},
    destination: {input: $('train-destination'), list: $('destination-options'), value: null, controller: null, timer: null}
  };
  let active = false, controller = null, data = null, refreshed = null, nextRefresh = null;
  const parisTime = new Intl.DateTimeFormat('fr-FR', {timeZone: 'Europe/Paris', hour: '2-digit', minute: '2-digit'});
  const parisDate = new Intl.DateTimeFormat('fr-FR', {timeZone: 'Europe/Paris', day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit'});
  const displayTime = value => {
    const date = value ? new Date(value) : null;
    return date && !Number.isNaN(date.getTime()) ? parisTime.format(date) : '—';
  };
  const displayDate = value => {
    const date = value ? new Date(value) : null;
    return date && !Number.isNaN(date.getTime()) ? parisDate.format(date) : '—';
  };
  const element = (tag, content, className) => {
    const node = document.createElement(tag);
    if (content !== undefined && content !== null) node.textContent = String(content);
    if (className) node.className = className;
    return node;
  };
  function message(value, error = false) {
    status.textContent = value;
    status.dataset.error = String(error);
  }
  async function post(url, body, signal) {
    const response = await fetch(url, {method: 'POST', cache: 'no-store', signal, headers: {'Accept': 'application/json', 'Content-Type': 'application/json'}, body: JSON.stringify(body)});
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.detail || 'Service indisponible.');
    return payload;
  }
  function invalidate() {
    active = false;
    controller?.abort();
    controller = null;
    nextRefresh = null;
    data = null;
    refreshed = null;
    results.hidden = true;
    $('train-detail').hidden = true;
  }
  function closeOptions(field) {
    field.list.hidden = true;
    field.input.setAttribute('aria-expanded', 'false');
  }
  function selectStation(field, station) {
    field.value = station;
    field.input.value = station.name;
    field.input.setCustomValidity('');
    closeOptions(field);
    invalidate();
    message('Gare sélectionnée. Lance la recherche pour consulter les trains.');
  }
  function showStations(field, stations) {
    field.list.replaceChildren();
    if (!stations.length) {
      field.list.append(element('p', 'Aucune gare trouvée.', 'train-hint'));
    } else {
      for (const station of stations) {
        const label = station.distance_km == null ? station.name : `${station.name} · ${station.distance_km.toLocaleString('fr-FR')} km`;
        const button = element('button', label);
        button.type = 'button';
        button.setAttribute('role', 'option');
        button.addEventListener('click', () => selectStation(field, station));
        field.list.append(button);
      }
    }
    field.list.hidden = false;
    field.input.setAttribute('aria-expanded', 'true');
  }
  async function loadStations(field, params) {
    field.controller?.abort();
    const current = new AbortController();
    field.controller = current;
    try {
      const payload = await post('/ui/train-rando/api/stations', params, current.signal);
      if (field.controller === current) showStations(field, payload.stations);
    } catch (error) {
      if (error.name !== 'AbortError') message(`Recherche de gare impossible : ${error.message}`, true);
    }
  }
  for (const field of Object.values(fields)) {
    field.input.addEventListener('input', () => {
      field.value = null;
      field.controller?.abort();
      clearTimeout(field.timer);
      closeOptions(field);
      invalidate();
      const query = field.input.value.trim();
      if (query.length >= 2) field.timer = setTimeout(() => loadStations(field, {q: query}), 300);
    });
    field.input.addEventListener('keydown', event => {
      if (event.key === 'Escape') closeOptions(field);
      if (event.key === 'ArrowDown' && !field.list.hidden) {
        event.preventDefault();
        field.list.querySelector('button')?.focus();
      }
    });
    field.list.addEventListener('keydown', event => {
      const buttons = [...field.list.querySelectorAll('button')], index = buttons.indexOf(document.activeElement);
      if (event.key === 'Escape') { closeOptions(field); field.input.focus(); }
      if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
        event.preventDefault();
        buttons[Math.max(0, Math.min(buttons.length - 1, index + (event.key === 'ArrowDown' ? 1 : -1)))]?.focus();
      }
    });
  }
  document.addEventListener('click', event => {
    for (const field of Object.values(fields)) if (!field.input.parentElement.contains(event.target)) closeOptions(field);
  });
  $('train-swap').addEventListener('click', () => {
    const origin = fields.origin.value, destination = fields.destination.value;
    const originText = fields.origin.input.value, destinationText = fields.destination.input.value;
    fields.origin.value = destination; fields.destination.value = origin;
    fields.origin.input.value = destinationText; fields.destination.input.value = originText;
    for (const field of Object.values(fields)) {
      field.controller?.abort(); clearTimeout(field.timer); field.input.setCustomValidity(''); closeOptions(field);
    }
    invalidate();
    message('Gares inversées. Lance la recherche pour consulter les trains.');
  });
  $('train-locate').addEventListener('click', () => {
    if (!navigator.geolocation) { message('La géolocalisation n’est pas disponible.', true); return; }
    message('Recherche des gares proches…');
    navigator.geolocation.getCurrentPosition(position => {
      message('Choisis une gare de départ dans la liste.');
      loadStations(fields.origin, {lat: position.coords.latitude, lon: position.coords.longitude});
    }, error => message(`Géolocalisation impossible : ${error.message}`, true), {timeout: 10000, maximumAge: 0});
  });
  form.addEventListener('submit', event => {
    event.preventDefault();
    for (const field of Object.values(fields)) field.input.setCustomValidity('');
    if (!fields.origin.value) {
      fields.origin.input.setCustomValidity('Sélectionne une gare dans les suggestions.');
      fields.origin.input.reportValidity();
      return;
    }
    if (fields.destination.input.value.trim() && !fields.destination.value) {
      fields.destination.input.setCustomValidity('Sélectionne une gare dans les suggestions.');
      fields.destination.input.reportValidity();
      return;
    }
    if (fields.destination.value && fields.origin.value.codes.some(code => fields.destination.value.codes.includes(code))) {
      fields.destination.input.setCustomValidity('Choisis une gare différente du départ.');
      fields.destination.input.reportValidity();
      return;
    }
    active = true;
    refresh();
  });
  form.addEventListener('reset', () => {
    for (const field of Object.values(fields)) {
      field.value = null; field.controller?.abort(); clearTimeout(field.timer);
      field.input.setCustomValidity(''); closeOptions(field);
    }
    invalidate();
    message('Sélectionne une gare de départ pour commencer.');
  });
  $('train-refresh').addEventListener('click', () => { if (active) refresh(); });
  document.querySelectorAll('.train-filters input').forEach(input => input.addEventListener('change', () => { if (data) render(); }));
  async function refresh() {
    if (!active || document.hidden) return;
    controller?.abort();
    const current = new AbortController();
    controller = current;
    nextRefresh = null;
    message('Chargement des données SNCF…');
    const params = {origin: fields.origin.value.codes.join(',')};
    if (fields.destination.value) params.destination = fields.destination.value.codes.join(',');
    try {
      const payload = await post('/ui/train-rando/api/departures', params, current.signal);
      if (controller !== current || !active) return;
      data = payload; refreshed = new Date(); nextRefresh = Date.now() + 120000;
      results.hidden = false;
      message(payload.alerts_error ? 'Circulations disponibles ; perturbations indisponibles.' : 'Service temps réel disponible.', !!payload.alerts_error);
      render();
    } catch (error) {
      if (error.name === 'AbortError') return;
      message(`Actualisation impossible : ${error.message}`, true);
      nextRefresh = Date.now() + 120000;
      updateClock();
    }
  }
  function metric(label, value) {
    const card = element('div', null, 'train-metric');
    card.append(element('strong', value), element('span', label));
    return card;
  }
  function cell(row, label, value, note) {
    const td = element('td');
    td.dataset.label = label;
    const content = element('div', value ?? '—');
    if (note) content.append(element('small', note));
    td.append(content); row.append(td);
    return content;
  }
  function render() {
    const filters = [...document.querySelectorAll('.train-filters input:checked')].map(input => input.value);
    const trains = data.trains.filter(train => !filters.length || filters.includes(train.category));
    const fastest = trains.map(train => train.duration_minutes).filter(value => value != null);
    const next = trains.find(train => train.status !== 'cancelled');
    const nextTime = next?.departure.expected_departure || next?.departure.aimed_departure;
    const wait = nextTime ? Math.max(0, Math.ceil((new Date(nextTime).getTime() - Date.now()) / 60000)) : null;
    $('train-metrics').replaceChildren(
      metric('Prochain départ identifié', displayTime(nextTime)),
      metric('Temps restant', wait == null ? '—' : `${wait} min`),
      metric('Trains identifiés', trains.length),
      metric('Trajet le plus rapide (estimé ou théorique)', fastest.length ? `${Math.min(...fastest)} min` : '—'),
      metric('Retards identifiés', trains.filter(train => train.status === 'delayed').length),
      metric('Suppressions identifiées', trains.filter(train => train.status === 'cancelled').length)
    );
    const body = $('train-list'); body.replaceChildren();
    $('train-empty').hidden = trains.length > 0;
    const labels = {on_time: 'À l’heure', delayed: 'Retard', cancelled: 'Supprimé', unknown: 'Non communiqué'};
    for (const train of trains) {
      const row = element('tr');
      cell(row, 'Train', [train.category, train.number].filter(Boolean).join(' · ') || '—', train.line ? `Ligne ${train.line}` : null);
      cell(row, 'Départ estimé', displayTime(train.departure.expected_departure), `Théorique : ${displayTime(train.departure.aimed_departure)} · ${train.departure.name || '—'}`);
      cell(row, 'Arrivée estimée', displayTime(train.arrival?.expected_arrival), train.arrival ? `Théorique : ${displayTime(train.arrival.aimed_arrival)} · ${train.arrival.name || '—'}` : null);
      cell(row, 'Destination finale', train.destination || '—');
      const durationNote = [train.duration_basis === 'estimated' ? 'Estimée' : train.duration_basis === 'scheduled' ? 'Théorique' : null,
        train.intermediate_stops == null ? null : `${train.intermediate_stops} arrêt(s) intermédiaire(s)`].filter(Boolean).join(' · ');
      cell(row, 'Durée', train.duration_minutes == null ? '—' : `${train.duration_minutes} min`, durationNote);
      cell(row, 'Voie', train.departure.platform || '—');
      const badgeCell = cell(row, 'Statut', null);
      badgeCell.textContent = '';
      badgeCell.append(element('span', `${labels[train.status]}${train.status === 'delayed' ? ` · +${train.delay_minutes} min` : ''}`, `train-badge ${train.status}`));
      const detailCell = cell(row, 'Parcours', null); detailCell.textContent = '';
      const button = element('button', 'Détails'); button.type = 'button'; button.addEventListener('click', () => showDetail(train));
      detailCell.append(button); body.append(row);
    }
    $('train-coverage').textContent = data.coverage_start ? `Départs identifiés dans cette recherche : ${displayDate(data.coverage_start)} – ${displayDate(data.coverage_end)} (heure de Paris). Couverture non exhaustive.` : 'Aucun horaire identifié : la couverture réelle de cette recherche ne peut pas être déterminée.';
    renderAlerts(trains);
    updateClock();
  }
  function renderAlerts(trains) {
    const box = $('train-alerts'); box.replaceChildren();
    if (data.alerts_error) { box.append(element('p', `Service indisponible : ${data.alerts_error}`, 'train-hint')); return; }
    const alerts = data.alerts.filter(alert => trains.some(train => alertApplies(alert, train)));
    if (!alerts.length) { box.append(element('p', 'Aucune perturbation associée avec certitude aux trains identifiés. D’autres perturbations peuvent exister.', 'train-hint')); return; }
    for (const alert of alerts) {
      const card = element('article', null, 'train-alert');
      card.append(element('h3', alert.summary || 'Perturbation signalée'));
      card.append(element('p', alert.description || 'Description non disponible.'));
      card.append(element('small', `Train(s) ${alert.trains.join(', ')} · Du ${displayDate(alert.start)} au ${displayDate(alert.end)} · Gravité : ${alert.severity || '—'}`));
      box.append(card);
    }
  }
  function alertApplies(alert, train) {
    const departure = new Date(train.departure.expected_departure || train.departure.aimed_departure).getTime();
    const start = new Date(alert.start).getTime();
    const end = alert.end ? new Date(alert.end).getTime() : Infinity;
    return alert.trains.includes(train.number) && Number.isFinite(departure) && Number.isFinite(start) && start <= departure && departure <= end;
  }
  function showDetail(train) {
    const panel = $('train-detail'); panel.replaceChildren();
    const heading = element('div', null, 'train-section-heading');
    heading.append(element('h2', `Parcours · ${train.category || 'Train'} ${train.number || ''}`));
    const close = element('button', 'Fermer'); close.type = 'button'; close.addEventListener('click', () => { panel.hidden = true; });
    heading.append(close); panel.append(heading);
    if (!train.complete_stops) panel.append(element('p', 'La liste des arrêts peut être incomplète.', 'train-hint'));
    const list = element('ol', null, 'train-stops');
    for (const [index, call] of train.calls.entries()) {
      const item = element('li');
      const selected = index === train.departure_index ? ' · DÉPART' : index === train.arrival_index ? ' · ARRIVÉE' : '';
      item.append(element('strong', `${call.name || 'Gare non précisée'}${selected}${call.cancelled ? ' · ARRÊT SUPPRIMÉ' : ''}`));
      const aimed = call.aimed_departure || call.aimed_arrival, expected = call.expected_departure || call.expected_arrival;
      const delay = aimed && expected && !call.inaccurate ? Math.round((new Date(expected) - new Date(aimed)) / 60000) : null;
      item.append(element('small', `Théorique ${displayTime(aimed)} · Estimé ${displayTime(expected)} · Retard ${delay == null || !Number.isFinite(delay) ? '—' : `${delay} min`}${call.inaccurate ? ' · prévision incertaine' : ''}`));
      list.append(item);
    }
    panel.append(list);
    const alerts = data.alerts.filter(alert => alertApplies(alert, train));
    if (alerts.length) {
      panel.append(element('h3', 'Perturbations associées'));
      for (const alert of alerts) panel.append(element('p', alert.summary || alert.description || 'Perturbation signalée.'));
    } else if (data.alerts_error) {
      panel.append(element('p', 'Perturbations indisponibles pour ce train.', 'train-hint'));
    } else {
      panel.append(element('p', 'Aucune perturbation associée avec certitude à ce train.', 'train-hint'));
    }
    panel.hidden = false; panel.scrollIntoView({behavior: 'smooth', block: 'start'});
  }
  function updateClock() {
    if (!refreshed) return;
    const remaining = nextRefresh ? Math.max(0, Math.ceil((nextRefresh - Date.now()) / 1000)) : null;
    $('train-refresh-info').textContent = `Dernière actualisation réussie : ${displayTime(refreshed)} · Source : ${displayDate(data?.source_time)} · ${remaining == null ? 'Actualisation en cours' : `prochaine actualisation dans ${remaining} s`}`;
    const filters = [...document.querySelectorAll('.train-filters input:checked')].map(input => input.value);
    const next = data?.trains.find(train => train.status !== 'cancelled' && (!filters.length || filters.includes(train.category)));
    const nextTime = next?.departure.expected_departure || next?.departure.aimed_departure;
    const wait = nextTime ? Math.max(0, Math.ceil((new Date(nextTime).getTime() - Date.now()) / 60000)) : null;
    const waitMetric = $('train-metrics').children[1]?.querySelector('strong');
    if (waitMetric) waitMetric.textContent = wait == null || !Number.isFinite(wait) ? '—' : `${wait} min`;
  }
  setInterval(() => {
    if (!active || document.hidden) return;
    updateClock();
    if (nextRefresh && Date.now() >= nextRefresh) refresh();
  }, 1000);
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) { controller?.abort(); controller = null; nextRefresh = null; }
    else if (active) refresh();
  });
})();
