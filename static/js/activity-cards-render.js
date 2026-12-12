import { analyzeActivity, gradeIndex, gradeLabels } from './activity-analysis-data.js?v=4';
import { drawFigures, drawLine, drawTableHeader, drawText, drawVisualMascot, drawVisualSignature, visualPalette as palette } from './gps-3d-visual-brand.js?v=7';
import { timeBands } from './activity-trends.js';

const finite = Number.isFinite;
const num = (value, digits = 0) => finite(value) ? value.toLocaleString('fr-FR', { minimumFractionDigits: digits, maximumFractionDigits: digits }) : '—';
const signed = (value, digits = 0) => finite(value) ? `${value > 0 ? '+' : ''}${num(value, digits)}` : '—';
const duration = value => {
  if (!finite(value) || value < 0) return '—';
  const seconds = Math.round(value);
  return `${Math.floor(seconds / 3600)}h${String(Math.floor(seconds % 3600 / 60)).padStart(2, '0')}:${String(seconds % 60).padStart(2, '0')}`;
};
const speedLabel = (speed, run) => {
  if (!finite(speed) || speed <= 0) return '—';
  if (!run) return `${num(speed, 1)} km/h`;
  const seconds = Math.round(3600 / speed);
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}/km`;
};
const text = (g, value, x, y, options = {}) => drawText(g, String(value), x, y, { size: 25, family: 'Exo 2', weight: 600, color: palette.ink, ...options });

function timeSeries(points, field, convert = value => value) {
  const result = [];
  let previous = null;
  for (const point of points) {
    if (!finite(point.time)) {
      if (previous !== null) result.push({ x: previous / 60, y: null });
      previous = null;
      continue;
    }
    if (previous !== null && (point.time <= previous || point.time - previous > 30)) result.push({ x: point.time / 60, y: null });
    result.push({ x: point.time / 60, y: finite(point[field]) ? convert(point[field]) : null });
    previous = point.time;
  }
  return result;
}

function terrainStats(points) {
  const rows = gradeLabels.map(() => ({ seconds: 0, distance: 0 }));
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1], b = points[i];
    if (![a.time, b.time, a.distance, b.distance, a.grade, b.grade].every(finite)) continue;
    const dt = b.time - a.time, distance = b.distance - a.distance;
    if (!(dt > 0 && dt <= 30 && distance > 0 && b.moving !== false && distance / dt >= .2)) continue;
    const index = gradeIndex((a.grade + b.grade) / 2);
    if (index !== null) {
      rows[index].seconds += dt;
      rows[index].distance += distance;
    }
  }
  return rows;
}

export function activityCardModels(data) {
  const analysis = analyzeActivity(data);
  const run = data.sport === 'run', bike = data.sport === 'ride';
  const points = data.points || [], glucose = data.glucose || [];
  const maxTime = Math.max(finite(data.duration) ? data.duration / 60 : 0,
    points.reduce((max, point) => finite(point.time) ? Math.max(max, point.time / 60) : max, 0),
    glucose.reduce((max, point) => finite(point.x) ? Math.max(max, point.x) : max, 0));
  const altitude = timeSeries(points, 'altitude');
  const velocity = timeSeries(points, 'speed', value => value > 0 ? (run ? 1000 / value / 60 : value * 3.6) : null);
  const heart = timeSeries(points, 'heart', value => value >= 40 && value <= 240 ? value : null);
  const terrain = terrainStats(points);
  return [
    { id: 'resume', title: 'La sortie en chiffres', type: 'summary', data, altitude, maxTime },
    { id: 'troncons', title: 'Les tronçons en chiffres', type: 'splits', analysis, run, bike },
    { id: 'relief', title: 'Relief et montées', type: 'climbs', altitude, climbs: data.climbs || [], maxTime },
    { id: 'allure', title: run ? 'L’allure de la sortie' : 'La vitesse de la sortie', type: 'line', series: velocity, maxTime, unit: run ? 'min/km' : 'km/h', pace: run },
    { id: 'cardio', title: 'Le cœur à l’effort', type: 'line', series: heart, maxTime, unit: 'bpm' },
    { id: 'nuage', title: run ? 'Allure et fréquence cardiaque' : 'Vitesse et fréquence cardiaque', type: 'scatter', points: analysis.scatterHeart, run },
    { id: 'derive', title: 'Cardio à vitesse comparable', type: 'drift', drift: analysis.drift },
    { id: 'cadence', title: run || bike ? 'Cadence et pente' : 'Le terrain en chiffres', type: run || bike ? 'cadence' : 'terrain', analysis, terrain, run, unit: run ? 'pas/min' : 'tr/min' },
    { id: 'glycemie', title: 'La glycémie pendant la sortie', type: 'glucose', series: glucose, summary: data.glucose_summary || {}, maxTime },
    { id: 'glycemie-cardio', title: 'Glycémie et effort', type: 'glucose-heart', glucose, heart, maxTime },
  ];
}

export function galleryModels(data, health) {
  return activityCardModels(data)
    .filter(m => health || !['cardio', 'nuage', 'derive', 'glycemie', 'glycemie-cardio'].includes(m.id))
    .map(m => ({ ...m, health }));
}

export function renderPoster(canvas, data, parts, { height, title, health, whole }) {
  canvas.width = 1080;
  canvas.height = height;
  const g = canvas.getContext('2d');
  const blue = '#2047b2', ink = '#142e54';
  const write = (s, x, y, size, color = ink, width = 936) =>
    text(g, s, x, y, { family: 'Exo 2', size, color, width });
  const heading = title || (whole ? 'Ma sortie' : parts.length === 2 ? 'Deux efforts, un parcours' : 'Mon passage');
  const caption = [heading];
  g.fillStyle = '#eff5ff';
  g.fillRect(0, 0, 1080, height);
  const top = height === 1920 ? 235 : 75;
  const footer = height - top;
  write('RUNNING DATA PLAN   /   ' + (whole ? 'SORTIE' : parts.length === 2 ? 'A + B' : 'FOCUS'), 72, top, 28, blue);
  write(heading, 72, top + 103, 78);
  const identity = [data.name, data.date].filter(Boolean).join('  ·  ');
  if (identity) { write(identity, 72, top + 158, 32); caption.push(identity); }
  const width = parts.length === 2 ? 456 : 936;
  const run = data.sport === 'run';
  const start = top + 206, end = footer - 78;
  parts.forEach((p, i) => {
    const x = 72 + i * 480, accent = i ? '#007567' : blue;
    g.fillStyle = '#fff';
    g.fillRect(x, start, width, end - start);
    g.fillStyle = accent;
    g.fillRect(x, start, width, 12);
    const label = whole ? 'DISTANCE' : `${parts.length === 2 ? (i ? 'B  /  ' : 'A  /  ') : ''}${num(p.from / 1000, 2)} → ${num(p.to / 1000, 2)} km`;
    const distance = finite(p.distance) ? `${num(p.distance / 1000, 2)} km` : '—';
    const lines = [
      ['Temps', duration(p.seconds)],
      [run ? 'Allure' : 'Vitesse', speedLabel(p.speed, run)],
      ['D+', finite(p.gain) && (whole || p.altitudeTime) ? `+${num(p.gain)} m` : '—'],
    ];
    if (health && finite(p.heart)) lines.push(['FC moy.', `${num(p.heart)} bpm`]);
    if (health && finite(p.glucose)) lines.push(['Gly. moy.', `${num(p.glucose)} mg/dL`]);
    const span = end - start;
    write(label, x + 28, start + 60, 28, accent, width - 56);
    write(distance, x + 28, start + span * .29, parts.length === 2 ? 86 : 136, accent, width - 56);
    lines.forEach(([name, value], j) => {
      const y = start + span * (.36 + .61 * (j + .65) / lines.length);
      write(name, x + 28, y, 31, ink, width * .32);
      g.textAlign = 'right';
      write(value, x + width - 28, y, 47, accent, width * .52);
      g.textAlign = 'left';
    });
    caption.push(`${whole ? '' : `${label} : `}${distance} · ${lines.map(pair => pair.join(' ')).join(' · ')}`);
  });
  write(whole ? 'SUR LA DURÉE TOTALE' : 'SUR LES INTERVALLES ENREGISTRÉS', 72, footer, 26, blue);
  canvas.setAttribute('role', 'img');
  canvas.setAttribute('aria-label', caption.join(' · '));
  return caption.join('\n');
}

function message(g, value, y = 735) {
  g.textAlign = 'center';
  text(g, value, 540, y, { size: 31, color: palette.soft, width: 850 });
  g.textAlign = 'left';
}

function chart(g, series, { top = 530, bottom = 1020, maxTime, unit, color = palette.accent, pace = false, title }) {
  const valid = series.filter(point => finite(point.x) && finite(point.y));
  if (title) text(g, title.toLocaleUpperCase('fr-FR'), 72, top - 40, { size: 22, family: 'DM Mono', weight: 500, color: palette.soft, width: 900 });
  if (valid.length < 2 || !(maxTime > 0)) { message(g, 'Données insuffisantes', (top + bottom) / 2); return; }
  const min = valid.reduce((value, point) => Math.min(value, point.y), Infinity);
  const max = valid.reduce((value, point) => Math.max(value, point.y), -Infinity);
  const padding = Math.max((max - min) * .1, max === min ? Math.max(Math.abs(max) * .05, 1) : .01);
  const low = min - padding, high = max + padding, left = 170, right = 1008;
  const px = x => left + Math.max(0, Math.min(1, x / maxTime)) * (right - left);
  const py = y => pace ? top + (y - low) / (high - low) * (bottom - top) : bottom - (y - low) / (high - low) * (bottom - top);
  g.textAlign = 'right';
  for (let i = 0; i <= 4; i++) {
    const y = top + (bottom - top) * i / 4;
    const value = pace ? low + (high - low) * i / 4 : high - (high - low) * i / 4;
    drawLine(g, left, y, right, y, palette.grid, 1);
    text(g, pace ? speedLabel(60 / value, true) : num(value, 0), left - 12, y + 7, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft, width: 140 });
  }
  g.textAlign = 'left';
  g.save();
  g.beginPath(); g.rect(left, top, right - left, bottom - top); g.clip();
  const minutes = Math.max(1, Math.ceil(maxTime / 48));
  const bands = timeBands(series, minutes);
  for (const { x, stats } of bands) {
    if (!stats) continue;
    const [min, q1, , q3, max] = stats;
    drawLine(g, px(x), py(min), px(x), py(max), '#7d9bc9', 2);
    drawLine(g, px(x), py(q1), px(x), py(q3), '#bdd5fa', 10);
  }
  g.beginPath();
  let connected = false;
  for (const { x, stats } of bands) {
    if (!stats) { connected = false; continue; }
    if (connected) g.lineTo(px(x), py(stats[2]));
    else g.moveTo(px(x), py(stats[2]));
    g.fillStyle = color;
    g.fillRect(px(x) - 3, py(stats[2]) - 3, 6, 6);
    connected = true;
  }
  g.strokeStyle = color; g.lineWidth = 4; g.stroke(); g.restore();
  text(g, '0 min', left, bottom + 32, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft });
  text(g, `Médiane · quartiles · min/max par ${minutes} min`, left + 104, bottom + 32, { size: 21, color: '#31519c', width: 540 });
  g.textAlign = 'right';
  text(g, `${num(maxTime, 0)} min`, right, bottom + 32, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft });
  g.textAlign = 'left';
  text(g, unit, 72, top - 7, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft, width: 100 });
}

function drawTable(g, headings, rows, { top = 440, rowHeight = 88, firstWidth = 190, colors = [] } = {}) {
  const width = (936 - firstWidth) / (headings.length - 1);
  drawTableHeader(g, top, 62, palette);
  let left = 72;
  headings.forEach((heading, index) => {
    const columnWidth = index ? width : firstWidth;
    g.textAlign = index ? 'center' : 'left';
    text(g, heading, index ? left + columnWidth / 2 : left + 10, top + 39, { size: 19, weight: 800, color: '#fff', width: columnWidth - 16 });
    left += columnWidth;
  });
  rows.forEach((row, i) => {
    const y = top + 70 + i * rowHeight;
    g.fillStyle = i % 2 ? '#fff' : palette.panel;
    g.fillRect(72, y, 936, rowHeight - 4);
    let x = 72;
    row.forEach((value, index) => {
      const columnWidth = index ? width : firstWidth;
      if (colors[i]?.[index]) { g.fillStyle = colors[i][index]; g.fillRect(x + 2, y + 2, columnWidth - 4, rowHeight - 8); }
      g.textAlign = index ? 'center' : 'left';
      text(g, value, index ? x + columnWidth / 2 : x + 10, y + rowHeight / 2 + 8, { size: index ? 23 : 21, weight: index ? 600 : 800, width: columnWidth - 14 });
      x += columnWidth;
    });
  });
  g.textAlign = 'left';
}

function scatter(g, model) {
  const values = model.points.filter(point => finite(point.x) && point.x > 0 && finite(point.y));
  if (values.length < 5) { message(g, 'Données insuffisantes'); return; }
  const points = values.filter((_, index) => index % Math.max(1, Math.ceil(values.length / 1600)) === 0)
    .map(point => ({ ...point, x: model.run ? 60 / point.x : point.x }));
  const left = 170, right = 1008, top = 520, bottom = 1010;
  let minX = Math.min(...points.map(point => point.x)), maxX = Math.max(...points.map(point => point.x));
  let minY = Math.min(...points.map(point => point.y)), maxY = Math.max(...points.map(point => point.y));
  if (maxX - minX < .2) { const center = (maxX + minX) / 2; minX = Math.max(.001, center - .1); maxX = center + .1; }
  if (maxY - minY < 2) { const center = (maxY + minY) / 2; minY = center - 1; maxY = center + 1; }
  const dx = (maxX - minX) * .05, dy = (maxY - minY) * .05;
  minX -= dx; maxX += dx; minY -= dy; maxY += dy;
  for (let i = 0; i <= 4; i++) {
    const y = top + (bottom - top) * i / 4;
    drawLine(g, left, y, right, y, palette.grid, 1);
    g.textAlign = 'right';
    text(g, num(maxY - (maxY - minY) * i / 4), left - 12, y + 7, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft });
  }
  for (const point of points) {
    const x = left + (point.x - minX) / (maxX - minX) * (right - left);
    const y = bottom - (point.y - minY) / (maxY - minY) * (bottom - top);
    g.fillStyle = point.progress < .5 ? '#648be2a0' : '#b970c7a0';
    g.beginPath(); g.arc(x, y, 4, 0, Math.PI * 2); g.fill();
  }
  g.textAlign = 'left';
  text(g, 'FC (bpm)', 72, top - 18, { size: 20, color: palette.soft });
  const formatX = value => model.run ? speedLabel(60 / value, true) : `${num(value, 1)} km/h`;
  text(g, formatX(minX), left, bottom + 32, { size: 20, color: palette.soft });
  g.textAlign = 'right';
  text(g, formatX(maxX), right, bottom + 32, { size: 20, color: palette.soft });
  g.textAlign = 'left';
  text(g, 'BLEU : DÉBUT   ·   VIOLET : FIN', 72, 1100, { size: 20, family: 'DM Mono', weight: 500, color: palette.soft });
}

function drawBody(g, model) {
  const { type } = model;
  if (type === 'summary') {
    const data = model.data, run = data.sport === 'run';
    const speed = finite(data.distance) && data.duration > 0 ? data.distance / data.duration * 3.6 : null;
    drawFigures(g, [['DISTANCE', finite(data.distance) ? `${num(data.distance / 1000, 2)} km` : '—'], ['TEMPS ÉCOULÉ', duration(data.duration)]], 470, palette);
    drawFigures(g, [['D+', finite(data.gain) ? `+${num(data.gain)} m` : '—'], [run ? 'ALLURE MOYENNE' : 'VITESSE MOYENNE', speedLabel(speed, run)]], 615, palette);
    chart(g, model.altitude, { top: 820, bottom: 1060, maxTime: model.maxTime, title: 'Profil de la sortie', unit: 'm' });
  } else if (type === 'splits') {
    if (!model.analysis.splits.length) { message(g, 'Distance ou temps insuffisants'); return; }
    const rows = model.analysis.splits.map(part => [
      `${num(part.from / 1000, 1)}–${num(part.to / 1000, 1)}`,
      part.seconds ? duration(part.seconds) : '—',
      part.altitudeTime ? `+${num(part.gain)}` : '—',
      part.altitudeTime ? `−${num(part.loss)}` : '—',
      speedLabel(part.speed, model.run),
      ...(model.health ? [num(part.heart)] : []),
      ...(model.run || model.bike ? [part.cadence !== null ? num(part.cadence) : '—'] : []),
      ...(model.health ? [num(part.glucose)] : []),
    ]);
    drawTable(g, ['KM', 'TEMPS', 'D+ m', 'D− m', model.run ? 'ALLURE' : 'km/h', ...(model.health ? ['FC bpm'] : []), ...(model.run || model.bike ? [model.run ? 'PAS/min' : 'TR/min'] : []), ...(model.health ? ['GLY'] : [])], rows, { firstWidth: 145, rowHeight: 100 });
    text(g, '5 PARTIES ÉGALES · TEMPS ENREGISTRÉ', 72, 1080, { size: 20, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
    text(g, 'SUR LES MESURES DISPONIBLES', 72, 1112, { size: 20, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
  } else if (type === 'climbs') {
    chart(g, model.altitude, { top: 500, bottom: 700, maxTime: model.maxTime, title: 'Altitude', unit: 'm' });
    text(g, 'MONTÉES REMARQUABLES', 72, 778, { size: 23, family: 'DM Mono', weight: 500, color: palette.soft });
    if (!model.climbs.length) { message(g, 'Aucune montée détectée', 930); return; }
    const rows = model.climbs.slice(0, 4).map(climb => [
      `${num(climb.km_debut, 1)}–${num(climb.km_fin, 1)}`, `${num(climb.longueur_m / 1000, 1)} km`,
      `+${num(climb.dplus_brut)} m`, `${num(climb.pente_moy_pct, 1)} %`,
    ]);
    drawTable(g, ['KM', 'DISTANCE', 'D+', 'PENTE'], rows, { top: 802, rowHeight: 58, firstWidth: 210 });
  } else if (type === 'line') {
    chart(g, model.series, { maxTime: model.maxTime, unit: model.unit, pace: model.pace, title: 'Évolution dans le temps' });
  } else if (type === 'scatter') {
    scatter(g, model);
  } else if (type === 'drift') {
    if (!model.drift) {
      message(g, 'Données comparables insuffisantes', 685);
      message(g, '45 min minimum · pente et vitesse proches', 738);
      return;
    }
    drawFigures(g, [['ÉCART DE FC', `${signed(model.drift.change, 1)} bpm`], ['TEMPS COMPARÉ', `${num(model.drift.minutes, 1)} min`]], 470, palette);
    const rows = [...model.drift.rows].sort((a, b) => b.weight - a.weight).slice(0, 6).map(row => [
      gradeLabels[row.row], `${row.band}–${row.band + 1}`, num(row.first), num(row.last), signed(row.change, 1),
    ]);
    drawTable(g, ['PENTE', 'km/h', 'DÉBUT', 'FIN', 'Δ bpm'], rows, { top: 585, rowHeight: 70, firstWidth: 270 });
    text(g, '6 CLASSES MAX. · INDICATIF, NON DIAGNOSTIQUE', 72, 1110, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
  } else if (type === 'cadence') {
    if (!model.analysis.splits.length) { message(g, 'Distance ou temps insuffisants'); return; }
    const rows = model.analysis.cadence.map((cells, row) => [gradeLabels[row], ...cells.map(cell => cell.value === null ? '—' : num(cell.value))]);
    const colors = model.analysis.cadence.map(cells => {
      const values = cells.map(cell => cell.value).filter(finite), min = Math.min(...values), max = Math.max(...values);
      return [null, ...cells.map(cell => cell.value === null ? null : max > min ? `hsl(${Math.round(210 - 60 * (cell.value - min) / (max - min))} 65% 91%)` : '#edf1f8')];
    });
    const labels = model.analysis.splits.map(part => `${num(part.from / 1000, 1)}–${num(part.to / 1000, 1)}`);
    drawTable(g, ['PENTE / KM', ...labels], rows, { top: 455, rowHeight: 88, firstWidth: 255, colors });
    text(g, `${model.unit.toLocaleUpperCase('fr-FR')} · 30 S MINIMUM PAR CASE`, 72, 1080, { size: 20, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
    text(g, 'COULEUR RELATIVE À CHAQUE PENTE', 72, 1112, { size: 20, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
  } else if (type === 'terrain') {
    const rows = model.terrain.map((row, index) => [gradeLabels[index], row.distance ? `${num(row.distance / 1000, 2)} km` : '—', row.seconds ? duration(row.seconds) : '—', speedLabel(row.seconds ? row.distance / row.seconds * 3.6 : null, false)]);
    drawTable(g, ['PENTE', 'DISTANCE', 'TEMPS', 'VITESSE'], rows, { top: 455, rowHeight: 94, firstWidth: 280 });
    text(g, 'INTERVALLES EN MOUVEMENT AVEC PENTE MESURÉE', 72, 1110, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
  } else if (type === 'glucose') {
    const summary = model.summary;
    drawFigures(g, [['MOYENNE', finite(summary.avg) ? `${num(summary.avg)} mg/dL` : '—'], ['TEMPS COUVERT', finite(summary.coverage_percent) ? `${num(summary.coverage_percent)} %` : '—']], 470, palette);
    chart(g, model.series, { top: 660, bottom: 1010, maxTime: model.maxTime, title: 'Mesures de glycémie', unit: 'mg/dL', color: '#388873' });
    text(g, 'LES INTERRUPTIONS NE SONT PAS RECONSTITUÉES', 72, 1100, { size: 20, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
  } else if (type === 'glucose-heart') {
    chart(g, model.glucose, { top: 495, bottom: 700, maxTime: model.maxTime, title: 'Glycémie', unit: 'mg/dL', color: '#388873' });
    chart(g, model.heart, { top: 850, bottom: 1055, maxTime: model.maxTime, title: 'Fréquence cardiaque', unit: 'bpm', color: '#d86173' });
    text(g, 'MÊME AXE DE TEMPS · SANS LIEN DE CAUSALITÉ', 72, 1140, { size: 19, family: 'DM Mono', weight: 500, color: palette.soft, width: 936 });
  }
}

export function renderActivityCard(canvas, model, data, artwork) {
  canvas.width = 1080;
  canvas.height = 1350;
  const g = canvas.getContext('2d');
  if (!g) throw new Error('Le dessin des cartes est indisponible.');
  g.fillStyle = '#f0f5ff';
  g.fillRect(0, 0, 1080, 1350);
  g.fillStyle = '#ffffff';
  g.fillRect(42, 350, 996, 834);
  g.fillStyle = '#244dbb';
  g.fillRect(72, 76, 84, 10);
  text(g, 'ANALYSE DE SORTIE', 72, 143, { size: 28, color: '#244dbb' });
  text(g, model.title, 72, 238, { size: 67, width: 936, color: '#142e54' });
  text(g, [data.name || 'Ma sortie', data.date].filter(Boolean).join('  ·  '), 72, 302, { size: 32, width: 936, color: '#405675' });
  drawBody(g, model);
  drawVisualMascot(g, artwork);
  drawVisualSignature(g, 'RUNNING DATA PLAN');
  canvas.setAttribute('role', 'img');
  canvas.setAttribute('aria-label', `${model.title} · ${data.name || 'Ma sortie'}`);
}
