import { demoVisualRoute, parseVisualGpx, slopeLabels, unknownSlopeBin, visualCourseSplits, visualPresentedGain, visualPresentedLoss, visualProfileBands, visualRouteHighlights, visualRouteKml, visualSection, visualTerrainBins } from './gps-3d-visual-data.js?v=16';
import { analyzeVisualPhysio, cadenceGaitThresholds, visualPassageEffort, visualPhysioCourseSplits } from './gps-3d-visual-physio.js?v=13';
import { loadTopoTiles, topoLayout } from './gps-3d-visual-topo.js?v=1';
import { createGooglePreview } from './gps-3d-visual-google.js?v=2';
import { parseTime } from './gps-3d-core.js?v=23';
import { canvasPng, downloadBlob as download, drawFigures, drawLine as line, drawTableHeader, drawText as text, drawVisualHeader, drawVisualMascot, drawVisualSignature, loadVisualArtwork, loadVisualFonts, visualPalette as palette } from './gps-3d-visual-brand.js?v=4';

const $ = id => document.getElementById(`visual-${id}`);
const maxGpxSizeMb = 100;
const models = {
  cover: { label: 'Couverture', title: '' },
  profile: { label: 'Profil', title: 'Le profil du tronçon' },
  terrain: { label: 'Terrain', title: 'Le terrain en chiffres' },
  splits: { label: 'Tronçons', title: 'La course par tronçons' },
  map: { label: 'Trace', title: 'La trace du parcours' },
  story: { label: 'Story', title: '' },
  'physio-summary': { label: '01 / Physio', title: 'La course en chiffres' },
  'physio-splits': { label: 'Tronçons / Physio', title: 'Les tronçons en chiffres' },
  climb1: { label: 'Montée 1', title: 'La montée au plus fort D+' },
  climb2: { label: 'Montée 2', title: 'La deuxième montée en D+' },
  descent: { label: 'Descente', title: 'La descente la plus raide' },
  hardest: { label: 'Difficulté', title: 'La montée la plus difficile' },
  'physio-cadence': { label: '04 / Physio', title: 'Cadence et foulée' },
  'physio-pace': { label: '05 / Physio', title: 'Les allures par pente' },
};
const colors = ['#153c75', '#14876d', '#567390', '#3157e8', '#9150d4', '#a31746', '#8993a5'];
const profileColors = ['#153c75', '#6fb9ed', '#66c993', '#ffd462', '#f28178', '#a31746', '#d2dbe7'];
const km = value => (value / 1000).toLocaleString('fr-FR', { maximumFractionDigits: 2 });
const meters = value => Math.round(value).toLocaleString('fr-FR');
const clamp = (value, min, max) => Math.min(max, Math.max(min, value));
const ctx = $('poster').getContext('2d');
const artwork = loadVisualArtwork();
let route, full, fileLabel, drag, frame, importVersion = 0;
let physio, highlights;
let model = 'profile', start = 230, end = 540;
const headings = {};
const topoMaps = new Map();
const hasMap = () => ['cover', 'map', 'story'].includes(model);
const mapHeight = () => model === 'story' ? 564 : 535;
const mapRect = () => [72, model === 'story' ? 510 : 407, 936, mapHeight()];
let googleState = 'off', googleRoute, googleSelection;
const googleFrame = $('google-frame');
const googleHint = $('google-status').textContent;
const googleReadyMessage = 'Aperçu satellite interactif. Cette carte ne figure pas dans le PNG.';
const googlePreview = createGooglePreview(googleFrame, () => {
  googleFrame.dataset.ready = 'true';
  if (googleState === 'ready') $('google-status').textContent = googleReadyMessage;
}, googleError);

function googleError(error) {
  googleState = 'error';
  googleRoute = null;
  delete googleFrame.dataset.ready;
  googleFrame.hidden = true;
  $('google-toggle').setAttribute('aria-pressed', 'false');
  $('google-toggle').disabled = false;
  $('google-status').textContent = `${error.message} L’aperçu du PNG reste disponible.`;
}

function syncGoogle(section) {
  googleFrame.hidden = googleState !== 'ready' || !hasMap();
  if (googleFrame.hidden) return;
  const [x, y, w, h] = mapRect(), height = $('poster').height;
  Object.assign(googleFrame.style, {
    left: `${x / 10.8}%`, top: `${100 * y / height}%`, width: `${w / 10.8}%`, height: `${100 * h / height}%`,
  });
  const selection = model === 'map' ? `${start}:${end}` : '';
  if (googleRoute === route && googleSelection === selection) return;
  try {
    googlePreview.render(full.edges, model === 'map' ? section.edges : null, googleRoute !== route);
    googleRoute = route;
    googleSelection = selection;
  } catch (error) {
    googleError(error);
  }
}

function syncTopo() {
  const visible = hasMap();
  const enabled = visible && $('topo').checked;
  $('topo-controls').hidden = !visible;
  const height = mapHeight();
  if (enabled && !topoMaps.has(height)) {
    const entry = { status: 'loading' };
    topoMaps.set(height, entry);
    Promise.resolve().then(async () => {
      const layout = topoLayout(full.edges, 936, height);
      const tiles = await loadTopoTiles(layout);
      Object.assign(entry, { status: 'ready', layout, tiles });
    }).catch(error => Object.assign(entry, { status: 'error', message: error.message }))
      .then(() => { if (topoMaps.get(height) === entry) syncTopo(); });
  }
  const entry = enabled ? topoMaps.get(height) : null;
  $('topo-status').textContent = entry?.status === 'loading' ? 'Chargement du fond topo…'
    : entry?.status === 'error' ? `${entry.message} Décochez l’option pour exporter sans carte, ou réessayez.`
    : entry?.status === 'ready' ? 'Fond topo prêt à exporter.' : '';
  $('export').disabled = Boolean(entry && entry.status !== 'ready');
  queueDraw();
}

function activeTopo() {
  const entry = $('topo').checked && hasMap() ? topoMaps.get(mapHeight()) : null;
  return entry?.status === 'ready' ? entry : null;
}

function plot(g, section, rect, palette, stroke, weight, grid = true) {
  const [x, y, w, h] = rect;
  if (grid) {
    for (let i = 0; i <= 4; i++) line(g, x, y + h * i / 4, x + w, y + h * i / 4, palette.grid, 1);
  }
  if (!section.hasAltitude) {
    text(g, 'Altitude non disponible', x + 12, y + h / 2, { color: palette.soft, width: w - 24 });
    return;
  }
  let lo = Infinity, hi = -Infinity;
  for (const edge of section.edges) {
    if (edge.bin === unknownSlopeBin) continue;
    lo = Math.min(lo, edge.a.altitude, edge.b.altitude);
    hi = Math.max(hi, edge.a.altitude, edge.b.altitude);
  }
  const pad = Math.max(5, (hi - lo) * .1);
  const px = distance => x + (distance - section.from) / (section.to - section.from) * w;
  const py = altitude => y + h - (altitude - lo + pad) / (hi - lo + pad * 2) * h;
  for (const edge of section.edges) {
    if (edge.bin !== unknownSlopeBin) line(g, px(edge.start), py(edge.a.altitude), px(edge.end), py(edge.b.altitude), stroke[edge.bin], weight);
  }
}

function plotProfileBands(section, p, emphasis = null) {
  const x = 172, y = 832, w = 824, h = 268, bottom = y + h;
  if (!section.hasAltitude) {
    text(ctx, 'Altitude non disponible', x, y + h / 2, { color: p.soft });
    return;
  }
  const bands = visualProfileBands(section);
  let low = Infinity, high = -Infinity;
  for (const { runs } of bands) for (const run of runs) for (const [, altitude] of run) {
    low = Math.min(low, altitude);
    high = Math.max(high, altitude);
  }
  const rawStep = Math.max(5, (high - low) / 4);
  const magnitude = 10 ** Math.floor(Math.log10(rawStep));
  const step = [1, 2, 5, 10].find(value => value * magnitude >= rawStep) * magnitude;
  const min = Math.floor((low - step * .14) / step) * step;
  const max = Math.ceil((high + step * .1) / step) * step;
  const px = distance => x + (distance - section.from) / (section.to - section.from) * w;
  const py = altitude => bottom - (altitude - min) / (max - min) * h;
  ctx.fillStyle = p.panel;
  ctx.fillRect(x, y, w, h);
  for (const band of bands) for (const run of band.runs) {
    ctx.beginPath();
    ctx.moveTo(px(run[0][0]), bottom);
    for (const [distance, altitude] of run) ctx.lineTo(px(distance), py(altitude));
    ctx.lineTo(px(run.at(-1)[0]), bottom);
    ctx.closePath();
    ctx.fillStyle = profileColors[band.colored ? band.bin : unknownSlopeBin];
    ctx.fill();
    ctx.beginPath();
    ctx.moveTo(px(run[0][0]), py(run[0][1]));
    for (const [distance, altitude] of run.slice(1)) ctx.lineTo(px(distance), py(altitude));
    ctx.strokeStyle = p.ink;
    ctx.lineWidth = 2.5;
    ctx.stroke();
  }
  if (emphasis) {
    ctx.fillStyle = '#4054db22';
    ctx.fillRect(px(emphasis.from), y, px(emphasis.to) - px(emphasis.from), h);
    for (const distance of [emphasis.from, emphasis.to]) line(ctx, px(distance), y, px(distance), bottom, p.accent, 2);
  }
  const axis = { size: 20, family: 'DM Mono', weight: 500, color: p.soft };
  text(ctx, 'ALT. (m)', 72, y - 10, { ...axis, size: 17 });
  ctx.textAlign = 'right';
  for (let altitude = min; altitude <= max; altitude += step) {
    const pos = py(altitude);
    line(ctx, x, pos, x + w, pos, '#0f172a26', 1);
    text(ctx, meters(altitude), x - 12, pos + 7, axis, 84);
  }
  ctx.textAlign = 'center';
  for (const band of bands) {
    const left = px(band.from), right = px(band.to), width = right - left;
    if (width < 54) continue;
    const value = Math.abs(band.slope).toLocaleString('fr-FR', { maximumFractionDigits: 1 });
    const label = band.slope === null ? '—' : `${value !== '0' ? (band.slope < 0 ? '−' : '+') : ''}${value} %`;
    const center = (left + right) / 2;
    ctx.fillStyle = '#fffffff0';
    ctx.fillRect(left + 3, bottom - 36, width - 6, 32);
    text(ctx, label, center, bottom - 12, { size: 22, color: p.ink, width: width - 10 });
  }
  const ticks = Math.min(4, Math.max(1, Math.ceil(section.length / 500)));
  for (let i = 0; i <= ticks; i++) {
    const pos = x + w * i / ticks;
    line(ctx, pos, bottom, pos, bottom + 7, p.soft, 1);
    text(ctx, km(section.length * i / ticks), pos, bottom + 32, axis);
  }
  ctx.textAlign = 'left';
  text(ctx, 'km', x + w - 24, bottom + 59, axis);
  const legend = ['Desc. < −12 %', 'Descente', 'Roulant', 'Montée', 'Raide', 'Très raide > 20 %', 'Non classé'];
  const count = bands.some(band => !band.colored) ? legend.length : unknownSlopeBin;
  for (let i = 0; i < count; i++) {
    const left = 72 + 936 * i / count;
    ctx.fillStyle = profileColors[i];
    ctx.fillRect(left, 1169, 19, 19);
    text(ctx, legend[i], left + 28, 1186, { size: 22, color: p.soft, width: 936 / count - 33 });
  }
}

function trace(section, [x, y, w, h], palette, showSection, topo) {
  ctx.fillStyle = palette.panel;
  ctx.fillRect(x, y, w, h);
  if (topo) {
    ctx.save();
    ctx.beginPath();
    ctx.rect(x, y, w, h);
    ctx.clip();
    for (const tile of topo.tiles) ctx.drawImage(tile.image, x + tile.x, y + tile.y, tile.size, tile.size);
    ctx.restore();
  } else {
    for (let i = 1; i < 10; i++) line(ctx, x + w * i / 10, y, x + w * i / 10, y + h, palette.grid, 1);
    for (let i = 1; i < 7; i++) line(ctx, x, y + h * i / 7, x + w, y + h * i / 7, palette.grid, 1);
  }
  let left = Infinity, right = -Infinity, bottom = Infinity, top = -Infinity;
  for (const { a, b } of full.edges) {
    left = Math.min(left, a.lng, b.lng); right = Math.max(right, a.lng, b.lng);
    bottom = Math.min(bottom, a.lat, b.lat); top = Math.max(top, a.lat, b.lat);
  }
  const cos = Math.max(.001, Math.cos((top + bottom) * Math.PI / 360));
  const scale = Math.min((w - 112) / Math.max(1e-8, (right - left) * cos), (h - 104) / Math.max(1e-8, top - bottom));
  const project = topo ? topo.layout.point : p => [w / 2 + (p.lng - (right + left) / 2) * cos * scale,
    h / 2 - (p.lat - (top + bottom) / 2) * scale];
  const path = (edges, color, weight) => {
    for (const { a, b } of edges) {
      const [ax, ay] = project(a), [bx, by] = project(b);
      line(ctx, x + ax, y + ay, x + bx, y + by, color, weight);
    }
  };
  if (topo) path(full.edges, '#fff', showSection ? 10 : 14);
  path(full.edges, showSection ? palette.soft : palette.accent, topo && !showSection ? 9 : 6);
  if (showSection) {
    if (topo) path(section.edges, '#fff', 16);
    path(section.edges, palette.accent, 10);
  }
  const first = full.edges[0].a, last = full.edges.at(-1).b;
  for (const [point, radius, color] of [[last, 14, palette.ink], [first, 8, palette.accent]]) {
    ctx.beginPath();
    const [px, py] = project(point);
    ctx.arc(x + px, y + py, radius, 0, 2 * Math.PI);
    ctx.fillStyle = color;
    ctx.fill();
  }
  if (topo) {
    ctx.fillStyle = '#fffffff5';
    ctx.fillRect(x, y + h - 58, w, 58);
    const options = { size: 19, color: palette.ink, weight: 700 };
    text(ctx, 'Carte modifiée · © OpenTopoMap · opentopomap.org · CC BY-SA 3.0', x + 14, y + h - 33, options);
    text(ctx, 'Données © contributeurs OpenStreetMap · SRTM · openstreetmap.org/copyright', x + 14, y + h - 10, options);
  }
}

const figures = (values, y, p) => drawFigures(ctx, values, y, p);

const physioMode = () => model.startsWith('physio-');
const highlightMode = () => ['climb1', 'climb2', 'descent', 'hardest'].includes(model);
const gradeLabel = value => `${value.toLocaleString('fr-FR', { maximumFractionDigits: 1 })} %`;
const minutes = seconds => {
  const total = Math.round(seconds);
  return `${Math.floor(total / 60)}:${String(total % 60).padStart(2, '0')}`;
};
const paceLabel = seconds => Number.isFinite(seconds) ? `${minutes(seconds)}/km` : '—';
const timeLabel = seconds => seconds >= 3600
  ? `${Math.floor(seconds / 3600)} h ${String(Math.floor(seconds / 60) % 60).padStart(2, '0')}`
  : `${minutes(seconds)} min`;
const vamLabel = value => Number.isFinite(value) ? `${meters(value)} m/h` : '—';
const gradeRows = ['< −12 %', '−12 à < −3 %', '−3 à 3 %', '> 3 à 10 %', '> 10 à 20 %', '> 20 %'];
const gaitColors = { walk: '#ff948c', jog: '#ffdb52', run: '#76d99b' };

const correctionFields = ['distance', 'gain', 'time'];

function courseValues() {
  const [distanceInput, gainInput, timeInput] = correctionFields.map($);
  const parsedTime = parseTime(timeInput.value);
  const timeValid = Boolean(physio) && timeInput.validity.valid && parsedTime > 0;
  const distance = distanceInput.validity.valid && distanceInput.value ? distanceInput.valueAsNumber * 1000 : physio?.distance ?? route.length;
  const officialGain = gainInput.validity.valid && gainInput.value !== '' ? gainInput.valueAsNumber : null;
  const gain = officialGain ?? (physio ? physio.gain : full.complete ? full.gain : null);
  const duration = timeValid ? parsedTime : physio?.duration ?? null;
  const error = !distanceInput.validity.valid ? 'Saisis une distance d’au moins 0,01 km.'
    : !gainInput.validity.valid ? 'Saisis un D+ entier et positif ou nul.'
      : physio && timeInput.value && !timeValid ? 'Saisis un chrono supérieur à zéro au format h:mm:ss ou m:ss.' : '';
  distanceInput.setAttribute('aria-invalid', String(!distanceInput.validity.valid));
  gainInput.setAttribute('aria-invalid', String(!gainInput.validity.valid));
  timeInput.setAttribute('aria-invalid', String(Boolean(physio && timeInput.value && !timeValid)));
  return {
    distance, gain, officialGain, duration, error, pace: duration === null ? null : duration * 1000 / distance,
    correctedTime: timeValid, correctedGain: officialGain !== null,
  };
}

function summaryTime(seconds) {
  const total = Math.round(seconds);
  if (total < 3600) return timeLabel(total);
  return `${Math.floor(total / 3600)}:${minutes(total % 3600).padStart(5, '0')}`;
}

function renderSplits(p, course) {
  const splits = visualCourseSplits(route, course.distance, course.officialGain);
  const labelWidth = 230, left = 72 + labelWidth, column = (936 - labelWidth) / splits.length;
  const axis = { size: 23, family: 'DM Mono', weight: 500, color: p.soft };
  drawTableHeader(ctx, 410, 68, p);
  text(ctx, 'TRONÇON', 88, 448, { ...axis, color: '#fff' });
  ctx.textAlign = 'center';
  splits.forEach((split, i) => {
    const x = left + column * (i + .5);
    text(ctx, `${km(split.from)}–${km(split.to)}`, x, 436, { ...axis, size: 25, color: '#fff', width: column - 10 });
    text(ctx, 'km', x, 466, { ...axis, color: '#fff' });
  });
  ctx.textAlign = 'left';
  const gainValue = split => split.gain === null ? '—' : `+${meters(split.gain)}`;
  const lossValue = split => split.loss === null ? '—' : `−${meters(split.loss)}`;
  const row = (label, values, y, index, color = null) => {
    ctx.fillStyle = index % 2 ? p.bg : p.panel;
    ctx.fillRect(72, y, 936, 62);
    if (color) {
      ctx.fillStyle = color;
      ctx.fillRect(72, y, 7, 62);
    }
    text(ctx, label, 88, y + 40, { ...axis, width: labelWidth - 28 });
    ctx.textAlign = 'center';
    values.forEach((value, i) => text(ctx, value, left + column * (i + .5), y + 40, {
      size: 29, color: p.ink, width: column - 12,
    }));
    ctx.textAlign = 'left';
  };
  [
    ['DISTANCE (km)', splits.map(split => km(split.distance))],
    [course.correctedGain ? 'D+ ESTIMÉ (m)' : 'D+ (m)', splits.map(gainValue)],
    [course.correctedGain ? 'D− ESTIMÉ (m)' : 'D− (m)', splits.map(lossValue)],
  ].forEach(([label, values], i) => row(label, values, 492 + i * 66, i));
  text(ctx, 'DISTANCE PAR PENTE (km)', 88, 722, axis);
  const grades = [...gradeRows, 'Inconnue'];
  grades.forEach((label, bin) => {
    if (bin === unknownSlopeBin && !splits.some(split => split.bins[bin] > 0)) return;
    row(label, splits.map(split => km(split.bins[bin])), 744 + bin * 62, bin, profileColors[bin]);
  });
  return splits.map(split => `KM ${km(split.from)} → ${km(split.to)} : ${km(split.distance)} km, ${gainValue(split)} m D+, ${lossValue(split)} m D− ; ${
    slopeLabels.map((label, bin) => `${label} : ${km(split.bins[bin])} km`).join(', ')
  }`).join(' ; ');
}

function renderHighlight(p, course) {
  const passage = highlights[model], descending = model === 'descent';
  const scale = course.distance / route.length;
  const section = scale === 1 ? passage.profile : visualSection(route, passage.from, passage.to, scale);
  const gain = visualPresentedGain(section, full, course.officialGain);
  const loss = visualPresentedLoss(section, full, course.officialGain);
  const gainLabel = !course.correctedGain ? 'D+' : passage.from === 0 && passage.to === route.length ? 'D+ OFFICIEL' : 'D+ ESTIMÉ';
  const lossLabel = course.correctedGain ? 'D− ESTIMÉ' : 'D−';
  const label = (value, x, y, width = 936) => text(ctx, value, x, y, {
    size: 23, family: 'DM Mono', weight: 500, color: p.soft, width,
  });
  const range = `KM ${km(passage.from * scale)} → ${km(passage.to * scale)}`;
  label(range, 72, 424);
  const lossValue = loss === null ? '—' : `−${meters(loss)} m`;
  const value = descending ? lossValue : gain === null ? '—' : `+${meters(gain)} m`;
  const effort = passage.effort;
  figures([
    ['DISTANCE', `${km(section.length)} km`],
    [descending ? lossLabel : gainLabel, value],
    [effort ? 'TEMPS' : 'PENTE MOYENNE', effort ? timeLabel(effort.seconds) : gradeLabel(passage.grade)],
  ], 504, p);
  figures(effort ? [
    ['ALLURE', paceLabel(effort.pace)], ['VAM NETTE', vamLabel(effort.vam)], ['PENTE MOYENNE', gradeLabel(passage.grade)],
  ] : [
    ['ALT. DÉPART', `${meters(section.edges[0].a.altitude)} m`],
    ['ALT. ARRIVÉE', `${meters(section.edges.at(-1).b.altitude)} m`],
    [descending ? gainLabel : lossLabel, descending ? gain === null ? '—' : `+${meters(gain)} m` : lossValue],
  ], 623, p);
  ctx.fillStyle = '#6a45f02a';
  ctx.fillRect(72 + 936 * passage.from / route.length, 688, 936 * passage.distance / route.length, 62);
  plot(ctx, full, [72, 688, 936, 62], p, Array(unknownSlopeBin).fill(p.soft), 3, false);
  label(descending ? 'PROFIL DE LA DESCENTE' : 'PROFIL DE LA MONTÉE', 72, 778, passage.steep ? 430 : 936);
  if (passage.steep) {
    const steep = passage.steep;
    ctx.textAlign = 'right';
    label(`PASSAGE : ${gradeLabel(steep.grade)} / ${meters(steep.to - steep.from)} m`, 1008, 778, 490);
    ctx.textAlign = 'left';
  }
  plotProfileBands(section, p, passage.steep);
  return `${range}, ${km(section.length)} km, ${value} ${descending ? 'D−' : 'D+'}`;
}

function renderPhysioSplits(p, course) {
  const splits = visualPhysioCourseSplits(route, physio, course.distance, course.officialGain, course.duration);
  const value = (amount, format) => amount === null ? '—' : format(amount);
  const columns = [
    { title: 'TRONÇON', unit: 'KM', width: 144, value: split => `${km(split.from)}–${km(split.to)}` },
    { title: 'DIST.', unit: 'KM', width: 80, value: split => km(split.distance) },
    { title: course.correctedGain ? 'D+ EST.' : 'D+', unit: 'M', width: 84, value: split => value(split.gain, amount => `+${meters(amount)}`) },
    { title: course.correctedGain ? 'D− EST.' : 'D−', unit: 'M', width: 84, value: split => value(split.loss, amount => `−${meters(amount)}`) },
    { title: 'TEMPS', unit: course.correctedTime ? 'ESTIMÉ' : 'ÉCOULÉ', width: 128, value: split => value(split.seconds, summaryTime) },
    { title: 'ALLURE', unit: '/KM', width: 112, value: split => value(split.pace, amount => minutes(amount)) },
    { title: 'CADENCE', unit: 'PAS/MIN', width: 112, value: split => value(split.cadence, meters) },
  ];
  if (splits.some(split => split.heartRate !== null)) columns.push({
    title: 'CARDIO', unit: 'BPM', width: 96, value: split => value(split.heartRate, meters),
  });
  if (splits.some(split => split.power !== null)) columns.push({
    title: 'PUISS.', unit: 'W', width: 96, value: split => value(split.power, meters),
  });
  const width = columns.reduce((total, column) => total + column.width, 0);
  drawTableHeader(ctx, 444, 88, p);
  ctx.textAlign = 'center';
  let left = 72;
  for (const column of columns) {
    column.width *= 936 / width;
    column.x = left + column.width / 2;
    text(ctx, column.title, column.x, 478, { size: 18, family: 'DM Mono', weight: 500, color: '#fff', width: column.width - 10 });
    text(ctx, column.unit, column.x, 510, { size: 17, family: 'DM Mono', weight: 500, color: '#fff', width: column.width - 10 });
    left += column.width;
  }
  splits.forEach((split, i) => {
    const y = 544 + i * 108;
    ctx.fillStyle = i % 2 ? p.bg : p.panel;
    ctx.fillRect(72, y, 936, 100);
    columns.forEach(column => text(ctx, column.value(split), column.x, y + 60, {
      size: 24, color: p.ink, width: column.width - 12,
    }));
  });
  ctx.textAlign = 'left';
  return splits.map(split => columns.map(column => `${column.title} (${column.unit}) : ${column.value(split)}`).join(', ')).join(' ; ');
}

function renderPhysio(p, summary) {
  const label = (value, x, y, width = 900) => text(ctx, value, x, y, {
    size: 23, family: 'DM Mono', weight: 500, color: p.soft, width,
  });
  if (model === 'physio-summary') {
    figures([['TEMPS ÉCOULÉ', summaryTime(summary.duration)], ['DISTANCE', `${km(summary.distance)} km`]], 485, p);
    figures([['D+', summary.gain === null ? '—' : `+${meters(summary.gain)} m`], ['ALLURE MOYENNE', paceLabel(summary.pace)]], 653, p);
    label('PROFIL DE LA COURSE', 72, 778);
    const profile = summary.distance === physio.distance ? physio.profile
      : visualSection(physio.profileRoute, 0, physio.distance, summary.distance / physio.distance);
    plotProfileBands(profile, p);
    return;
  }
  if (model === 'physio-splits') {
    return renderPhysioSplits(p, summary);
  }
  if (model === 'physio-cadence') {
    const left = 234, width = 154, top = 500, height = 98;
    const header = drawTableHeader(ctx, 418, 70, p);
    const heading = (value, x, y, width = 900) => text(ctx, value, x, y, {
      size: 23, family: 'DM Mono', weight: 500, color: header.soft, width,
    });
    heading('PENTE', 82, 464);
    ctx.textAlign = 'center';
    for (let col = 0; col < 5; col++) {
      heading(`${km(summary.distance * col / 5)}–${km(summary.distance * (col + 1) / 5)}`, left + col * width + width / 2, 448, width - 8);
      heading('km', left + col * width + width / 2, 477);
    }
    for (let row = 0; row < gradeRows.length; row++) {
      const y = top + row * height;
      ctx.textAlign = 'left';
      ctx.fillStyle = profileColors[row];
      ctx.fillRect(72, y + 30, 8, 24);
      label(gradeRows[row], 89, y + 50, 134);
      ctx.textAlign = 'center';
      physio.rows[row].cells.forEach((cell, col) => {
        const x = left + col * width + 3;
        ctx.fillStyle = gaitColors[cell.mode] ?? p.panel;
        ctx.fillRect(x, y, width - 6, height - 6);
        text(ctx, cell.cadence === null ? '—' : `${Math.round(cell.cadence)}`, x + (width - 6) / 2, y + 43, { size: 36, color: p.ink });
        label(paceLabel(cell.pace), x + (width - 6) / 2, y + 73, width - 16);
      });
    }
    ctx.textAlign = 'left';
    const { jog, run } = cadenceGaitThresholds;
    const legend = [
      [gaitColors.walk, 'Marche', `< ${jog} pas/min`],
      [gaitColors.jog, 'Trot', `${jog}–${run - 1} pas/min`],
      [gaitColors.run, 'Course', `≥ ${run} pas/min`],
      [p.panel, 'Sans cadence', '—'],
    ];
    legend.forEach(([color, title, threshold], i) => {
      const x = 72 + i * 234;
      ctx.fillStyle = color;
      ctx.fillRect(x, 1128, 25, 25);
      label(title, x + 36, 1149, 190);
      label(threshold, x + 36, 1178, 190);
    });
    return;
  }
  drawTableHeader(ctx, 420, 54, p);
  [['PENTE', 94], ['ALLURE MOY.', 323], ['ALLURE 5 MIN', 556], ['VAM MAX 5 MIN', 794]]
    .forEach(([value, x]) => text(ctx, value, x, 452, { size: 23, family: 'DM Mono', weight: 500, color: '#fff', width: 210 }));
  physio.rows.forEach((row, i) => {
    const y = 486 + i * 104;
    ctx.fillStyle = i % 2 ? p.bg : p.panel;
    ctx.fillRect(72, y, 936, 96);
    ctx.fillStyle = profileColors[i];
    ctx.fillRect(72, y, 7, 96);
    label(gradeRows[i], 94, y + 58, 210);
    [paceLabel(row.pace), paceLabel(row.bestPace), vamLabel(row.bestVam)].forEach((value, j) => {
      text(ctx, value, [323, 556, 794][j], y + 58, { size: 32, color: p.ink, width: 204 });
    });
  });
}

function renderPoster(section, scale, course, sectionGain, sectionLoss) {
  const canvas = $('poster');
  const story = model === 'story', height = story ? 1920 : 1350;
  const topo = activeTopo();
  if (canvas.height !== height) canvas.height = height;
  $('slide').dataset.story = String(story);
  const p = palette;
  const name = $('name').value.trim() || 'Mon parcours';
  const defaultTitle = models[model].title;
  const rawTitle = $('title').value.trim() || defaultTitle || name;
  const title = rawTitle.toLocaleUpperCase('fr-FR');
  const subtitle = $('subtitle').value.trim();
  const segment = model === 'profile' || model === 'terrain' || model === 'map';
  const range = `KM ${km(section.from * scale)} → ${km(section.to * scale)}`;
  const routeGain = course.gain === null ? '—' : `+${meters(course.gain)} m`;
  const wholeRoute = section.from === 0 && section.to === route.length;
  const gainLabel = course.correctedGain ? wholeRoute ? 'D+ OFFICIEL' : 'D+ TRONÇON ESTIMÉ' : 'D+ DU TRONÇON';
  const segmentFigures = [
    ['DISTANCE', `${km(section.length)} km`],
    [gainLabel, sectionGain === null ? '—' : `+${meters(sectionGain)} m`],
    [course.correctedGain ? wholeRoute ? 'D− ESTIMÉ' : 'D− TRONÇON ESTIMÉ' : 'D− DU TRONÇON',
      sectionLoss === null ? '—' : `−${meters(sectionLoss)} m`],
  ];
  const totalFigures = [['DISTANCE TOTALE', `${km(course.distance)} km`],
    [course.correctedGain ? 'D+ OFFICIEL' : 'D+', routeGain]];
  drawVisualHeader(ctx, { artwork, height, palette: p, courseName: name,
    title: $('title').value.trim() || defaultTitle, subtitle, caption: segment ? range : '' });

  let detailDescription;
  if (model === 'splits') {
    detailDescription = renderSplits(p, course);
  } else if (highlightMode()) {
    detailDescription = renderHighlight(p, course);
  } else if (physioMode()) {
    detailDescription = renderPhysio(p, course);
  } else if (model === 'profile') {
    text(ctx, 'LE PARCOURS COMPLET', 72, 434, { size: 23, family: 'DM Mono', weight: 500, color: p.soft });
    const x = 72 + 936 * section.from / route.length;
    ctx.fillStyle = '#6a45f02a';
    ctx.fillRect(x, 455, 936 * (section.to - section.from) / route.length, 100);
    plot(ctx, full, [72, 455, 936, 100], p, Array(unknownSlopeBin).fill(p.soft), 3, false);
    figures(segmentFigures, 686, p);
    text(ctx, 'LE TRONÇON', 72, 778, { size: 23, family: 'DM Mono', weight: 500, color: p.soft });
    plotProfileBands(section, p);
  } else if (model === 'terrain') {
    figures(segmentFigures, 490, p);
    const bins = visualTerrainBins(route, section.from, section.to, scale);
    let x = 72;
    bins.forEach((distance, i) => {
      const width = 936 * distance / section.length;
      ctx.fillStyle = colors[i];
      ctx.fillRect(x, 590, width, 54);
      x += width;
    });
    bins.forEach((distance, i) => {
      if (i === unknownSlopeBin && !distance) return;
      const y = 725 + i * 73;
      ctx.fillStyle = colors[i];
      ctx.fillRect(72, y - 25, 30, 30);
      text(ctx, slopeLabels[i], 124, y, { size: 32, color: p.ink });
      ctx.textAlign = 'right';
      text(ctx, `${km(distance)} km`, 1008, y, { size: 35, color: p.ink });
      ctx.textAlign = 'left';
      line(ctx, 72, y + 26, 1008, y + 26, p.grid, 2);
    });
  } else {
    const mapPalette = model === 'cover' && !topo
      ? { ...p, panel: '#4054db', grid: '#4054db', accent: '#fff', ink: '#fff' } : p;
    trace(section, mapRect(), mapPalette, model === 'map', topo);
    if (model === 'map') figures(segmentFigures, 1066, p);
    else figures(totalFigures, story ? 1220 : 1080, p);
    if (story) {
      text(ctx, 'PROFIL ALTITUDE', 72, 1363, { size: 23, family: 'DM Mono', weight: 500, color: p.soft });
      plot(ctx, full, [72, 1400, 936, 220], p, colors, 6);
    }
  }
  drawVisualMascot(ctx, artwork, height);
  drawVisualSignature(ctx, 'RUNNING DATA PLAN', height, p);
  const description = model === 'physio-summary'
    ? `${km(course.distance)} km, ${summaryTime(course.duration)}, ${course.gain === null ? 'D+ indisponible' : `+${meters(course.gain)} m D+`}, ${paceLabel(course.pace)}`
    : detailDescription ?? (physioMode() ? `${km(course.distance)} km, performances mesurées dans le GPX`
    : segment ? `${range}, ${km(section.length)} km, ${sectionGain === null ? 'D+ indisponible' : `+${meters(sectionGain)} m D+`}`
      : `${km(course.distance)} km, ${routeGain} D+`);
  canvas.setAttribute('aria-label', [title, subtitle, description].filter(Boolean).join(' — '));
  $('size').textContent = story ? '9:16 · 1080 × 1920' : '4:5 · 1080 × 1350';
}

function draw() {
  frame = undefined;
  const course = courseValues();
  const scale = course.distance / route.length;
  const section = visualSection(route, route.length * start / 1000, route.length * end / 1000, scale);
  $('start').value = start;
  $('end').value = end;
  $('start-value').textContent = `${km(section.from * scale)} km`;
  $('end-value').textContent = `${km(section.to * scale)} km`;
  $('start').setAttribute('aria-valuetext', $('start-value').textContent);
  $('end').setAttribute('aria-valuetext', $('end-value').textContent);
  $('selection').style.left = `${start / 10}%`;
  $('selection').style.width = `${(end - start) / 10}%`;
  const sectionGain = visualPresentedGain(section, full, course.officialGain);
  const sectionLoss = visualPresentedLoss(section, full, course.officialGain);
  const estimatedGain = course.correctedGain && (start !== 0 || end !== 1000);
  $('segment-stats').textContent = `${km(section.length)} km · ${sectionGain === null ? 'D+ indisponible' : `+${meters(sectionGain)} m${estimatedGain ? ' estimés' : ''}`} · ${sectionLoss === null ? 'D− indisponible' : `−${meters(sectionLoss)} m ${course.correctedGain ? 'estimés' : 'GPX'}`}`;
  $('corrections-status').hidden = !course.error;
  $('corrections-status').textContent = course.error;
  renderPoster(section, scale, course, sectionGain, sectionLoss);
  syncGoogle(section);
}

function queueDraw() {
  if (frame === undefined) frame = requestAnimationFrame(draw);
}

function load(next, label, demo = false) {
  route = next;
  full = visualSection(route);
  physio = analyzeVisualPhysio(route.samples);
  if (physio) {
    physio.profile = visualSection(physio.profileRoute);
  }
  const detected = visualRouteHighlights(route);
  highlights = {
    climb1: detected.climbs[0] ?? null, climb2: detected.climbs[1] ?? null,
    descent: detected.descent, hardest: detected.hardest,
  };
  for (const passage of Object.values(highlights)) {
    if (!passage) continue;
    passage.profile = visualSection(route, passage.from, passage.to);
    passage.effort = physio ? visualPassageEffort(physio, passage) : null;
  }
  topoMaps.clear();
  $('topo').checked = false;
  if (googleState === 'ready') {
    googleState = 'off';
    $('google-toggle').setAttribute('aria-pressed', 'false');
    $('google-status').textContent = googleHint;
  }
  fileLabel = label;
  start = demo ? 230 : 0;
  end = demo ? 540 : 1000;
  for (const id of correctionFields) $(id).value = '';
  $('time-field').hidden = !physio;
  $('time').disabled = !physio;
  $('name').value = demo ? 'Trail des Crêtes' : label.replace(/\.gpx$/i, '').slice(0, 70);
  $('title').value = $('subtitle').value = '';
  for (const key of Object.keys(headings)) delete headings[key];
  $('status').dataset.error = 'false';
  $('status').textContent = `${fileLabel} · ${km(route.length)} km · ${full.complete ? `+${meters(full.gain)} m calculés` : 'altitude incomplète'}${route.samples.length && !physio ? ' · Temps ou distance physio inexploitable.' : ''}`;
  const profile = $('profile'), g = profile.getContext('2d');
  g.clearRect(0, 0, profile.width, profile.height);
  plot(g, full, [0, 12, profile.width, profile.height - 24], palette, colors, 5);
  $('physio-controls').hidden = !physio;
  $('physio-status').textContent = physio ? [
    physio.recordedDistance ? '' : 'Distance issue des coordonnées GPS.',
    physio.hasCadence ? '' : 'Pas de cadence exploitable.',
  ].filter(Boolean).join(' ') : '';
  for (const button of $('highlight-controls').querySelectorAll('[data-visual-model]')) {
    button.hidden = !highlights[button.dataset.visualModel];
  }
  $('highlight-status').textContent = [
    detected.climbs.length === 0 ? 'Aucune montée de plus de 100 m D+.' : detected.climbs.length === 1 ? 'Une seule montée de plus de 100 m D+.' : '',
    detected.descent ? '' : 'Aucune descente admissible.',
    detected.hardest ? '' : 'Aucune montée avec 100 m D+ continus au-dessus de 20 %.',
  ].filter(Boolean).join(' ');
  setModel(physio ? 'physio-summary' : physioMode() || (highlightMode() && !highlights[model]) ? 'profile' : model);
}

function setModel(key) {
  headings[model] = { title: $('title').value, subtitle: $('subtitle').value };
  model = key;
  $('title').value = headings[model]?.title || '';
  $('subtitle').value = headings[model]?.subtitle || '';
  $('title').placeholder = models[model].title || 'Titre facultatif';
  $('earth').hidden = model !== 'map';
  for (const button of document.querySelectorAll('[data-visual-model]')) {
    button.setAttribute('aria-pressed', String(button.dataset.visualModel === model));
  }
  syncTopo();
}

$('google-toggle').addEventListener('click', async () => {
  const button = $('google-toggle');
  if (googleState === 'ready') {
    googleState = 'off';
    button.setAttribute('aria-pressed', 'false');
    $('google-status').textContent = googleHint;
    queueDraw();
    return;
  }
  googleState = 'loading';
  button.disabled = true;
  $('google-status').textContent = 'Chargement de la vue satellite Google Maps 3D…';
  const requestedRoute = route;
  try {
    await googlePreview.prepare();
    if (googleState !== 'loading') return;
    googleState = requestedRoute === route ? 'ready' : 'off';
    button.setAttribute('aria-pressed', String(googleState === 'ready'));
    $('google-status').textContent = googleState === 'ready'
      ? (googleFrame.dataset.ready ? googleReadyMessage : 'Chargement du fond satellite…') : googleHint;
    queueDraw();
  } catch (error) {
    googleError(error);
  } finally {
    button.disabled = false;
  }
});

$('topo').addEventListener('change', () => {
  if (!$('topo').checked) {
    for (const [height, entry] of topoMaps) if (entry.status === 'error') topoMaps.delete(height);
  }
  syncTopo();
});

$('file').addEventListener('change', async event => {
  const file = event.target.files[0];
  if (!file) return;
  const version = ++importVersion;
  try {
    if (file.size > maxGpxSizeMb * 1024 * 1024) {
      throw new Error(`Choisissez un GPX de ${maxGpxSizeMb} Mo maximum.`);
    }
    $('status').dataset.error = 'false';
    $('status').textContent = `Analyse de « ${file.name} » dans le navigateur…`;
    const source = await file.text();
    if (version === importVersion) load(parseVisualGpx(source), file.name);
  } catch (error) {
    if (version !== importVersion) return;
    $('status').dataset.error = 'true';
    $('status').textContent = `${error.message} Parcours affiché : ${fileLabel}.`;
  } finally {
    if (version === importVersion) event.target.value = '';
  }
});
for (const id of ['name', 'title', 'subtitle', ...correctionFields]) $(id).addEventListener('input', queueDraw);
for (const button of document.querySelectorAll('[data-visual-model]')) {
  button.addEventListener('click', () => setModel(button.dataset.visualModel));
}
$('start').addEventListener('input', () => { start = Math.min(+$('start').value, end - 1); queueDraw(); });
$('end').addEventListener('input', () => { end = Math.max(+$('end').value, start + 1); queueDraw(); });
const profileWindow = $('profile-window');
const position = event => {
  const rect = profileWindow.getBoundingClientRect();
  return Math.round(clamp((event.clientX - rect.left) / rect.width * 1000, 0, 1000));
};
profileWindow.addEventListener('pointerdown', event => {
  if (!event.isPrimary || event.button !== 0) return;
  const value = position(event), margin = 14 / profileWindow.clientWidth * 1000;
  const left = Math.abs(value - start), right = Math.abs(value - end);
  const mode = Math.min(left, right) <= margin || value < start || value > end
    ? (left <= right ? 'start' : 'end') : 'both';
  drag = { id: event.pointerId, value, mode, start, end };
  profileWindow.setPointerCapture(event.pointerId);
});
profileWindow.addEventListener('pointermove', event => {
  if (drag?.id !== event.pointerId) return;
  const value = position(event);
  if (drag.mode === 'start') start = Math.min(value, end - 1);
  else if (drag.mode === 'end') end = Math.max(value, start + 1);
  else {
    const width = drag.end - drag.start;
    start = clamp(drag.start + value - drag.value, 0, 1000 - width);
    end = start + width;
  }
  queueDraw();
});
profileWindow.addEventListener('lostpointercapture', () => { drag = undefined; });

const fonts = loadVisualFonts().then(() => { queueDraw(); return true; }, () => {
  $('export-status').textContent = 'Les polices de marque n’ont pas toutes chargé. Le visuel utilise les polices disponibles.';
  queueDraw();
  return false;
});
const artworkReady = artwork.ready.then(() => {
  queueDraw();
  return true;
}, () => {
  $('export-status').textContent = 'Les images de marque n’ont pas toutes chargé. Rechargez la page pour exporter le PNG.';
  return false;
});

const routeName = () => $('name').value.trim() || 'Mon parcours';
const fileStem = () => routeName().normalize('NFD').replace(/\p{Diacritic}/gu, '')
  .toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '') || 'parcours';

$('kml').addEventListener('click', () => {
  const blob = new Blob([visualRouteKml(route, routeName())], { type: 'application/vnd.google-earth.kml+xml' });
  download(blob, `${fileStem()}.kml`);
});

$('export').addEventListener('click', async () => {
  const [fontsReady, ready] = await Promise.all([fonts, artworkReady]);
  if ($('export').disabled) return;
  if (!fontsReady) {
    $('export-status').textContent = 'Les polices du Studio n’ont pas toutes chargé. Rechargez la page pour exporter le PNG.';
    return;
  }
  if (!ready) {
    $('export-status').textContent = 'Les images de marque n’ont pas toutes chargé. Rechargez la page pour exporter le PNG.';
    return;
  }
  if (frame !== undefined) cancelAnimationFrame(frame);
  draw();
  if (!$('corrections-status').hidden) {
    $('corrections-status').scrollIntoView({ block: 'nearest' });
    return;
  }
  $('export-status').textContent = '';
  const filename = `${fileStem()}-${model}.png`;
  try {
    download(await canvasPng($('poster')), filename);
  } catch (error) {
    $('export-status').textContent = error.message;
  }
});

load(demoVisualRoute(), 'Parcours fictif', true);
setModel('profile');
