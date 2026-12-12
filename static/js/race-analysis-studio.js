import { canvasPng, downloadBlob, drawText, loadVisualArtwork, loadVisualFonts } from './gps-3d-visual-brand.js?v=7';
import { createRaceConfig, createRaceProject, parseRaceProject, raceCardData, raceDiagnostics, raceModel, raceModels, raceNumber, racePercent, raceSexLabels, validateRaceConfig } from './race-analysis-data.js?v=12';
import { renderRaceCard } from './race-analysis-render.js?v=27';
import { raceZip } from './race-analysis-zip.js?v=1';
import { followCounts } from './gps-3d-visual-follow-studio.js?v=1';
import { renderFollowCard } from './gps-3d-visual-follow.js?v=1';

const $ = id => document.getElementById(`race-${id}`);
const statusNames = { AVAILABLE: 'Disponible', PARTIAL: 'Partiel', UNAVAILABLE: 'Indisponible', NOT_APPLICABLE: 'Non applicable', NOT_EVALUATED: 'Non évalué' };
const tabs = ['studio-preview-tab', 'studio-race-tab'].map(id => document.getElementById(id));
function selectTab(index) {
  tabs.forEach((tab, i) => {
    tab.setAttribute('aria-selected', String(index === i));
    tab.tabIndex = index === i ? 0 : -1;
    document.getElementById(tab.getAttribute('aria-controls')).hidden = index !== i;
  });
}
tabs.forEach((tab, index) => {
  tab.addEventListener('click', () => selectTab(index));
  tab.addEventListener('keydown', event => {
    if (!['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) return;
    event.preventDefault();
    const next = event.key === 'Home' ? 0 : event.key === 'End' ? 1 : 1 - index;
    selectTab(next);
    tabs[next].focus();
  });
});

const artwork = loadVisualArtwork();
let raceDocument, sourceReference, config, currentData, worker, cards = [], activeIndex = null;
let importing = false, exporting = false, resourcesReady = false, validConfig = false, frame;
let thumbnailCache = new WeakMap(), dragging = null, projectVersion = 0;
const resources = Promise.all([loadVisualFonts(), artwork.ready]).then(() => {
  resourcesReady = true;
  thumbnailCache = new WeakMap();
  schedule();
  return true;
}, error => {
  $('artwork-status').textContent = `Les polices ou images de marque n’ont pas chargé. Rechargez la page pour exporter. ${error.message}`;
  schedule();
  return false;
});

function message(id, text, error = false) {
  $(id).textContent = text;
  $(id).dataset.error = String(error);
}
function options(select, choices) {
  select.replaceChildren(...choices.map(([value, name]) => {
    const option = document.createElement('option');
    option.value = value;
    option.textContent = name;
    return option;
  }));
}
options($('model'), raceModels.map(model => [model.id, `${model.id} · ${model.name}`]));

function populateControls() {
  if (!config || !raceDocument) return;
  const model = raceModel(config.modelId);
  options($('course'), raceDocument.races.map(race => [race.id, race.name]));
  options($('sex'), model.sexes.map(sex => [sex, raceSexLabels[sex]]));
  const views = model.id === 'R06' ? [['chart', 'Courbe et dispersion'], ['table', 'Tableau']]
    : [['summary', 'Effectifs et synthèse'], ['times', 'Chronos min / médian / max'], ['index', 'Index min / médian / max']];
  options($('view'), views);
  for (const [id, key] of Object.entries({
    course: 'raceId', model: 'modelId', sex: 'sex', metric: 'metric', view: 'view', 'age-mode': 'ageMode',
    sort: 'sort', 'min-count': 'minCount', title: 'title', subtitle: 'subtitle', 'title-size': 'titleSize', accent: 'accent',
  })) $(id).value = config[key];
  for (const [id, key] of [['logo', 'showLogo'], ['mascot', 'showMascot'], ['number', 'showNumber']]) $(id).checked = config[key];
  showControls();
  updateCatalogue();
}

function showControls() {
  const id = config.modelId, groups = ['R15', 'R16', 'R17'].includes(id);
  $('title').placeholder = raceDocument.races.find(race => race.id === config.raceId)?.name || 'Nom de la course';
  $('subtitle').placeholder = raceModel(id).title.toLocaleUpperCase('fr-FR');
  $('metric-field').hidden = id !== 'R05';
  $('view-field').hidden = id !== 'R06' && !groups;
  $('age-field').hidden = id !== 'R16';
  $('sort-field').hidden = !groups;
  $('min-field').hidden = id !== 'R17' || config.sort === 'count';
  $('title-size-value').textContent = `${Math.round(config.titleSize / 78 * 100)} %`;
  $('title-size').setAttribute('aria-valuetext', $('title-size-value').textContent);
  $('sex').disabled = id === 'R05' && config.metric === 'sexes';
}

function modelConfig(id) {
  const next = createRaceConfig(id, config.raceId);
  for (const key of ['accent', 'titleSize', 'showLogo', 'showMascot', 'showNumber']) next[key] = config[key];
  if (raceModel(id).sexes.includes(config.sex)) next.sex = config.sex;
  return next;
}

function updateCatalogue() {
  if (!raceDocument || !config) return;
  if (!raceDocument.races.some(race => race.id === config.raceId)) return;
  try { validateRaceConfig(config); }
  catch (error) { message('validation-status', error.message, true); return; }
  for (const option of $('model').options) {
    const model = raceModel(option.value), next = model.id === config.modelId ? config : modelConfig(model.id);
    const data = raceCardData(raceDocument, next);
    option.textContent = `${model.id} · ${model.name} · ${statusNames[data.status]}`;
  }
}

function diagnostics() {
  const race = raceDocument.races.find(race => race.id === config.raceId);
  const result = raceDiagnostics(raceDocument, race);
  $('diagnostics').hidden = false;
  $('diagnostic-title').textContent = `Diagnostic ${result.status} · ${result.issues.length} signalement(s)`;
  $('issues').replaceChildren(...result.issues.map(issue => {
    const li = document.createElement('li');
    li.textContent = issue;
    return li;
  }));
}

function schedule() {
  if (frame !== undefined) cancelAnimationFrame(frame);
  frame = requestAnimationFrame(draw);
}

function draw() {
  frame = undefined;
  validConfig = false;
  currentData = null;
  if (raceDocument && config) {
    try {
      validateRaceConfig(config);
      validConfig = true;
      currentData = renderRaceCard($('poster'), raceDocument, config, artwork, { number: activeIndex === null ? cards.length + 1 : activeIndex + 1 });
      message('validation-status', '');
      const data = currentData;
      message('availability', `${data.model.id} · ${statusNames[data.status]}${raceNumber(data.coverage?.rate) !== null ? ` · couverture ${racePercent(data.coverage.rate)}` : ''}${['R07', 'R10', 'R11', 'R12', 'R13'].includes(data.model.id) && data.available ? ` · Finishers uniquement · ${data.points.length} ${['R12', 'R13'].includes(data.model.id) ? 'tronçons' : 'POI'} sur ${data.pointCount}` : ''}${!data.available && data.reason ? ` — ${data.reason}` : ''}`);
      $('pagination').hidden = data.pages <= 1;
      $('page').textContent = `Page ${data.page + 1} / ${data.pages}`;
      $('previous').disabled = data.page === 0;
      $('next').disabled = data.page + 1 >= data.pages;
      diagnostics();
    } catch (error) {
      validConfig = false;
      message('validation-status', error.message, true);
    }
  } else {
    const canvas = $('poster'), g = canvas.getContext('2d');
    g.fillStyle = '#fff'; g.fillRect(0, 0, canvas.width, canvas.height);
    drawText(g, 'VOS RÉSULTATS, EN VISUELS.', 72, 570, { size: 44, color: '#3157e8', width: 936, family: 'Russo One', weight: 400 });
    drawText(g, 'Importez un JSON de résultats pour commencer.', 72, 640, { size: 29, color: '#4a5568', width: 936 });
  }
  $('controls').disabled = !raceDocument || importing;
  $('export').disabled = !currentData?.available || !resourcesReady || importing || exporting;
  $('add').disabled = $('export').disabled;
  $('save').disabled = !raceDocument || !validConfig || importing || exporting;
  $('apply').disabled = !raceDocument || !validConfig || !cards.length || importing || exporting;
  renderCarousel();
}

function thumbnail(card, index) {
  const cached = thumbnailCache.get(card);
  if (cached?.document === raceDocument && cached.index === index) return cached;
  const canvas = document.createElement('canvas'), small = document.createElement('canvas');
  let result;
  try {
    if (!raceDocument) throw new Error('Importez le JSON de référence.');
    const data = renderRaceCard(canvas, raceDocument, card, artwork, { number: index + 1 });
    small.width = 180; small.height = 225;
    small.getContext('2d').drawImage(canvas, 0, 0, 180, 225);
    result = { url: small.toDataURL('image/png'), available: data.available, reason: data.available ? '' : data.reason || statusNames[data.status] };
  } catch (error) {
    result = { available: false, reason: error.message };
  }
  thumbnailCache.set(card, { ...result, document: raceDocument, index });
  return result;
}

function action(label, title, callback, disabled = false) {
  const button = document.createElement('button');
  button.type = 'button';
  button.textContent = label;
  button.setAttribute('aria-label', title);
  button.disabled = disabled;
  button.addEventListener('click', callback);
  return button;
}

function moveCard(from, to) {
  if (from === to || to < 0 || to >= cards.length) return;
  const selected = activeIndex === null ? null : cards[activeIndex];
  cards.splice(to, 0, cards.splice(from, 1)[0]);
  activeIndex = selected ? cards.indexOf(selected) : null;
  schedule();
}

function renderCarousel() {
  let invalid = 0;
  const items = cards.map((card, index) => {
    const item = document.createElement('li'), controls = document.createElement('div'), thumb = thumbnail(card, index);
    if (!thumb.available) invalid++;
    item.setAttribute('aria-current', String(index === activeIndex));
    item.draggable = true;
    const select = action('', `Modifier la carte ${index + 1}`, () => {
      activeIndex = index;
      config = { ...card };
      populateControls();
      schedule();
    });
    select.className = 'race-card-select';
    if (thumb.url) {
      const image = document.createElement('img');
      image.src = thumb.url;
      image.alt = '';
      select.append(image);
    }
    const title = document.createElement('span');
    title.textContent = `${index + 1}. ${card.title || raceModel(card.modelId).name}${thumb.available ? '' : ` — ${thumb.reason}`}`;
    select.append(title);
    controls.className = 'visual-actions';
    controls.append(
      action('↑', `Monter la carte ${index + 1}`, () => moveCard(index, index - 1), index === 0),
      action('↓', `Descendre la carte ${index + 1}`, () => moveCard(index, index + 1), index === cards.length - 1),
      action('Copier', `Dupliquer la carte ${index + 1}`, () => {
        cards.splice(index + 1, 0, { ...card });
        if (activeIndex !== null && activeIndex > index) activeIndex++;
        schedule();
      }),
      action('×', `Supprimer la carte ${index + 1}`, () => {
        cards.splice(index, 1);
        if (activeIndex === index) activeIndex = null;
        else if (activeIndex > index) activeIndex--;
        schedule();
      }),
    );
    item.append(select, controls);
    item.addEventListener('dragstart', event => { dragging = index; event.dataTransfer.setData('text/plain', String(index)); });
    item.addEventListener('dragover', event => { if (dragging !== null) event.preventDefault(); });
    item.addEventListener('drop', event => { event.preventDefault(); if (dragging !== null) moveCard(dragging, index); dragging = null; });
    item.addEventListener('dragend', () => { dragging = null; });
    return item;
  });
  $('cards').replaceChildren(...items);
  $('card-count').textContent = `(${cards.length})`;
  $('zip').disabled = !cards.length || invalid > 0 || importing || exporting || !resourcesReady;
}

$('controls').addEventListener('input', event => {
  if (!config) return;
  if (event.target === $('model')) {
    config = modelConfig($('model').value);
    activeIndex = null;
    populateControls();
  } else {
    config = {
      ...config, raceId: $('course').value, sex: $('sex').value, metric: $('metric').value,
      view: ['R06', 'R15', 'R16', 'R17'].includes(config.modelId) ? $('view').value : config.view,
      ageMode: $('age-mode').value, sort: $('sort').value, minCount: Number($('min-count').value),
      title: $('title').value, subtitle: $('subtitle').value, titleSize: Number($('title-size').value),
      accent: $('accent').value, showLogo: $('logo').checked, showMascot: $('mascot').checked, showNumber: $('number').checked, page: 0,
    };
    if (config.modelId === 'R05' && config.metric === 'sexes') { config.sex = 'ALL'; $('sex').value = 'ALL'; }
    showControls();
    try {
      validateRaceConfig(config);
      if (activeIndex !== null) cards[activeIndex] = { ...config };
      if (['race-course', 'race-sex', 'race-age-mode', 'race-metric'].includes(event.target.id)) updateCatalogue();
    } catch (error) {
      message('validation-status', error.message, true);
    }
  }
  schedule();
});

for (const [id, delta] of [['previous', -1], ['next', 1]]) $(id).addEventListener('click', () => {
  if (!currentData) return;
  config.page = currentData.page + delta;
  if (activeIndex !== null) cards[activeIndex] = { ...config };
  schedule();
});

$('file').addEventListener('change', () => {
  const file = $('file').files[0];
  if (!file) return;
  $('file').value = '';
  worker?.terminate();
  importing = true;
  message('import-status', `Lecture locale de ${file.name} (${(file.size / 1e6).toLocaleString('fr-FR', { maximumFractionDigits: 1 })} Mo)…`);
  schedule();
  try {
    worker = new Worker(new URL('./race-analysis-worker.js?v=12', import.meta.url), { type: 'module' });
    const activeWorker = worker;
    const finish = error => {
      activeWorker.terminate();
      worker = null;
      importing = false;
      if (error) message('import-status', `${error}${raceDocument ? ' Les données précédentes sont conservées.' : ''}`, true);
      schedule();
    };
    activeWorker.onmessage = ({ data }) => {
      if (data.error) { finish(data.error); return; }
      raceDocument = data.document;
      sourceReference = { name: file.name, size: file.size, lastModified: file.lastModified, schemaVersion: raceDocument.metadata.schemaVersion, eventId: raceDocument.event.id };
      thumbnailCache = new WeakMap();
      const retained = config && raceDocument.races.some(race => race.id === config.raceId);
      if (!config) config = createRaceConfig('R01', raceDocument.races[0].id);
      else if (!retained) config = { ...config, raceId: raceDocument.races[0].id, page: 0 };
      activeIndex = null;
      populateControls();
      const missing = cards.filter(card => !raceDocument.races.some(race => race.id === card.raceId)).length;
      message('import-status', `${file.name} · ${raceDocument.races.length} course(s) chargée(s).${missing ? ` ${missing} carte(s) à réaffecter avec « Appliquer les cartes à cette course ».` : ''}`);
      finish();
    };
    activeWorker.onerror = event => {
      event.preventDefault();
      finish(`Import impossible : ${event.message || 'le worker de lecture a échoué.'}`);
    };
    activeWorker.postMessage(file);
  } catch (error) {
    worker?.terminate();
    worker = null;
    importing = false;
    message('import-status', `Import impossible : ${error.message}`, true);
    schedule();
  }
});

$('add').addEventListener('click', () => {
  if (!currentData?.available || !validConfig) return;
  cards.push({ ...config });
  activeIndex = cards.length - 1;
  message('project-status', `Carte ${cards.length} ajoutée.`);
  schedule();
});

$('apply').addEventListener('click', () => {
  cards = cards.map(card => ({ ...card, raceId: config.raceId, page: 0 }));
  config = activeIndex === null ? { ...config, page: 0 } : { ...cards[activeIndex] };
  populateControls();
  message('project-status', `${cards.length} carte(s) appliquée(s) à ${raceDocument.races.find(race => race.id === config.raceId).name}. Les cartes sans données restent indisponibles.`);
  schedule();
});

const stem = value => String(value).normalize('NFD').replace(/\p{Diacritic}/gu, '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 80) || 'race';
const pngName = (card, index, data) => `${String(index + 1).padStart(2, '0')}-${stem(data.race.name)}-${card.modelId.toLowerCase()}-p${data.page + 1}.png`;

$('export').addEventListener('click', async () => {
  if (!currentData?.available || !validConfig || exporting) return;
  const document = raceDocument, card = { ...config }, index = activeIndex ?? cards.length;
  exporting = true;
  schedule();
  try {
    if (!await resources) throw new Error('Les ressources de marque ne sont pas prêtes.');
    const canvas = window.document.createElement('canvas'), data = renderRaceCard(canvas, document, card, artwork, { number: index + 1 });
    if (!data.available) throw new Error(data.reason || 'Carte indisponible.');
    downloadBlob(await canvasPng(canvas), pngName(card, index, data));
    message('export-status', 'PNG prêt · 1080 × 1350.');
  } catch (error) {
    message('export-status', error.message, true);
  } finally { exporting = false; schedule(); }
});

$('zip').addEventListener('click', async () => {
  if (!raceDocument || !cards.length || exporting) return;
  const document = raceDocument, snapshot = cards.map(card => ({ ...card })), files = [];
  const includeFollow = $('include-follow').checked;
  exporting = true;
  schedule();
  try {
    const counts = includeFollow ? followCounts() : null;
    if (!await resources) throw new Error('Les ressources de marque ne sont pas prêtes.');
    for (let i = 0; i < snapshot.length; i++) {
      const canvas = window.document.createElement('canvas'), card = snapshot[i];
      const data = renderRaceCard(canvas, document, card, artwork, { number: i + 1 });
      if (!data.available) throw new Error(`Carte ${i + 1} : ${data.reason || statusNames[data.status]}`);
      message('export-status', `Préparation du carrousel : ${i + 1}/${snapshot.length}…`);
      files.push({ name: pngName(card, i, data), blob: await canvasPng(canvas) });
    }
    if (includeFollow) {
      const canvas = window.document.createElement('canvas');
      renderFollowCard(canvas, counts, artwork, 'RUNNING DATA TECH');
      files.push({ name: `${String(snapshot.length + 1).padStart(2, '0')}-carte-finale-abonnements.png`, blob: await canvasPng(canvas) });
    }
    downloadBlob(await raceZip(files), `${stem(document.event.name)}-carrousel.zip`);
    message('export-status', `${files.length} PNG dans le ZIP.`);
  } catch (error) {
    message('export-status', `Export interrompu : ${error.message}`, true);
  } finally { exporting = false; schedule(); }
});

$('save').addEventListener('click', () => {
  try {
    const project = createRaceProject(sourceReference, config, cards, $('include-follow').checked);
    downloadBlob(new Blob([JSON.stringify(project, null, 2)], { type: 'application/json' }), `${stem(raceDocument.event.name)}-carrousel.json`);
    message('project-status', 'Configuration sauvegardée. Le fichier de résultats reste séparé.');
  } catch (error) { message('project-status', error.message, true); }
});

$('project-file').addEventListener('change', async () => {
  const file = $('project-file').files[0];
  if (!file) return;
  $('project-file').value = '';
  const version = ++projectVersion;
  try {
    const project = parseRaceProject(await file.text());
    if (version !== projectVersion) return;
    config = { ...project.draft };
    cards = project.cards.map(card => ({ ...card }));
    $('include-follow').checked = project.includeFollowCard ?? true;
    activeIndex = null;
    let remapped = false;
    if (raceDocument && !raceDocument.races.some(race => race.id === config.raceId)) {
      config.raceId = raceDocument.races[0].id;
      config.page = 0;
      remapped = true;
    }
    populateControls();
    message('project-status', `${cards.length} carte(s) rechargée(s). ${raceDocument
      ? remapped ? 'Brouillon appliqué à la première course. Réaffectez les cartes avec le bouton ci-dessus.' : 'Les données du JSON actuellement importé sont utilisées.'
      : `Importez le fichier de résultats ${typeof project.source?.name === 'string' ? project.source.name : 'associé'}, ou un autre export RDT.`}`);
    schedule();
  } catch (error) { message('project-status', error.message, true); }
});

schedule();
