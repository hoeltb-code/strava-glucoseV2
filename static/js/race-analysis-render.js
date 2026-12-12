import { drawFigures, drawLine as line, drawTableHeader, drawText as text, drawVisualHeader, drawVisualMascot, drawVisualSignature, visualPalette } from './gps-3d-visual-brand.js?v=7';
import { countryLabel, raceCardData, raceCount as count, raceDuration as duration, raceDurationMinutes as durationMinutes, raceNumber as number, racePercent as percent, raceSexLabels, raceSummaryRows as rowsForStats } from './race-analysis-data.js?v=12';

const label = (g, value, x, y, p, width = 936) => text(g, value, x, y, { size: 23, weight: 500, family: 'DM Mono', color: p.soft, width });
const tableText = (g, value, x, y, options) => text(g, value, x, y, { family: 'Open Sans', weight: 600, ...options });
const femaleColor = '#c21d75', femaleOnBlue = '#ffe0ef';
const maleColor = visualPalette.accent, maleOnBlue = '#dce8ff';
const populationPalette = (p, sex) => {
  const color = sex === 'FEMALE' ? femaleColor : sex === 'MALE' ? maleColor : null;
  return color ? { ...p, ink: color, soft: color, accent: color } : p;
};

function cover(g, data, config, p) {
  g.fillStyle = '#4054db';
  g.fillRect(72, 440, 936, 360);
  const points = (Array.isArray(data.race.course?.points) ? data.race.course.points : [])
    .filter(point => number(point?.distanceKm) !== null && number(point?.altitudeM) !== null)
    .slice().sort((a, b) => a.distanceKm - b.distanceKm);
  const lo = points.length ? Math.min(...points.map(point => point.altitudeM)) : 0;
  const hi = points.length ? Math.max(...points.map(point => point.altitudeM)) : 0;
  const distance = points.length ? points.at(-1).distanceKm - points[0].distanceKm : 0;
  if (points.length > 1 && distance > 0) {
    text(g, 'LES POINTS DE PASSAGE', 108, 492, { color: '#fff', size: 24, family: 'DM Mono', weight: 500 });
    const x = point => 115 + 850 * (point.distanceKm - points[0].distanceKm) / distance;
    const y = point => 720 - 165 * (point.altitudeM - lo) / Math.max(hi - lo, 1);
    for (let i = 1; i < points.length; i++) line(g, x(points[i - 1]), y(points[i - 1]), x(points[i]), y(points[i]), '#fff', 5);
    points.forEach(point => {
      g.beginPath();
      g.arc(x(point), y(point), 7, 0, Math.PI * 2);
      g.fillStyle = '#fff';
      g.fill();
    });
    text(g, `${count(points[0].distanceKm)} km`, 108, 771, { color: '#fff', size: 25 });
    g.textAlign = 'right';
    text(g, `${points.at(-1).distanceKm.toLocaleString('fr-FR', { maximumFractionDigits: 2 })} km`, 971, 771, { color: '#fff', size: 25 });
    g.textAlign = 'left';
  } else {
    text(g, 'RACE', 108, 590, { color: '#fff', size: 112, family: 'Russo One', weight: 400 });
    text(g, 'ANALYSIS', 108, 724, { color: '#fff', size: 112, family: 'Russo One', weight: 400, width: 850 });
  }
  const course = data.race.course ?? {}, distanceKm = number(course.officialDistanceKm) ?? number(course.measuredDistanceKm);
  drawFigures(g, [['DISTANCE', distanceKm === null ? '—' : `${distanceKm.toLocaleString('fr-FR', { maximumFractionDigits: 2 })} km`],
    ['D+', number(course.elevationGainM) === null ? '—' : `${count(course.elevationGainM)} m`]], 918, p);
  const statsPalette = populationPalette(p, config.sex);
  drawFigures(g, [['PARTANTS', count(data.stats.starters)], ['FINISHERS', count(data.stats.finishers)]], 1080, statsPalette);
  text(g, `${percent(data.stats.finishRate)} DE FINISH`, 72, 1180, { size: 32, color: statsPalette.accent });
}

function figures(g, data, config, p) {
  const male = rowsForStats(data.sexStats?.MALE), female = rowsForStats(data.sexStats?.FEMALE);
  const rows = rowsForStats(data.stats).map(([name, value], i) => ({
    name, value, male: male[i][1], female: female[i][1],
  })).filter(row => row.value !== '—');
  rows.forEach((row, i) => {
    const rowIndex = Math.floor(i / 2), column = i % 2;
    const x = 72 + column * 480, y = 440 + rowIndex * 184;
    const blue = (rowIndex + column) % 2 === 0, foreground = blue ? '#fff' : p.accent;
    g.fillStyle = blue ? p.accent : p.bg;
    g.fillRect(x, y, 456, 170);
    if (!blue) {
      g.strokeStyle = p.accent;
      g.lineWidth = 2;
      g.strokeRect(x + 1, y + 1, 454, 168);
    }
    const pink = blue ? femaleOnBlue : femaleColor, male = blue ? maleOnBlue : maleColor;
    const primary = config.sex === 'FEMALE' ? pink : config.sex === 'MALE' ? male : foreground;
    text(g, row.value, x + 24, y + 88, { size: 57, color: primary, width: 232 });
    label(g, row.name, x + 24, y + 126, { ...p, soft: primary }, 232);
    [['HOMMES', row.male, male], ['FEMMES', row.female, pink]]
      .forEach(([name, value, color], index) => {
        if (value === '—') return;
        const left = x + 280, top = y + index * 74;
        text(g, name, left, top + 35, { size: 26, weight: 500, family: 'DM Mono', color, width: 152 });
        text(g, value, left, top + 69, { size: 27, color, width: 152 });
      });
  });
}

function comparison(g, data, config, p) {
  const male = data.comparison?.MALE, female = data.comparison?.FEMALE;
  const metrics = stats => [
    count(stats?.starters), count(stats?.finishers), percent(stats?.finishRate),
    duration(stats?.finishTimeSec?.min), duration(stats?.finishTimeSec?.median),
    duration(stats?.finishTimeSec?.max), count(stats?.index?.median),
  ];
  const names = ['Partants', 'Finishers', 'Taux de finish', 'Chrono minimum', 'Chrono médian', 'Chrono maximum', 'Index médian'];
  const m = metrics(male), f = metrics(female);
  drawTableHeader(g, 440, 60, p);
  tableText(g, 'INDICATEUR', 92, 475, { weight: 800, color: '#fff', size: 25, width: 365 });
  tableText(g, 'HOMMES', 508, 475, { weight: 800, color: '#fff', size: 32, width: 220 });
  tableText(g, 'FEMMES', 776, 475, { weight: 800, color: '#fff', size: 32, width: 220 });
  names.forEach((name, i) => {
    const y = 510 + i * 87;
    g.fillStyle = i % 2 ? p.bg : p.panel;
    g.fillRect(72, y, 936, 80);
    tableText(g, name, 92, y + 50, { weight: 800, color: p.ink, size: 29, width: 365 });
    tableText(g, m[i], 508, y + 50, { color: maleColor, size: 34, width: 230 });
    tableText(g, f[i], 776, y + 50, { color: femaleColor, size: 34, width: 220 });
  });
  const unknown = data.comparison?.UNKNOWN;
  if (number(unknown?.starters) !== null && unknown.starters > 0) {
    label(g, `Sexe non renseigné : ${count(unknown.starters)} partant(s), ${count(unknown.finishers)} finisher(s)`, 72, 1174, p);
  }
}

function bars(g, data, config, p) {
  const histogram = data.model.id === 'R04', both = config.metric === 'sexes';
  if (histogram) drawFigures(g, [
    ['MINIMUM', duration(data.stats.finishTimeSec?.min)],
    ['MÉDIANE', duration(data.stats.finishTimeSec?.median)],
    ['MAXIMUM', duration(data.stats.finishTimeSec?.max)],
  ], 466, p);
  else drawFigures(g, [['INDEX MÉDIAN', count(data.stats.index?.median)], ['TAUX DE FINISH', percent(data.stats.finishRate)]], 466, p);
  const barValue = row => histogram ? row.count : config.metric === 'withdrawn' ? row.stats.statusCounts?.WITHDRAWN : row.stats[config.metric];
  const values = data.rows.flatMap(row => both ? [number(row.male), number(row.female)] : [number(barValue(row))]).filter(value => value !== null);
  const max = Math.max(1, ...values);
  text(g, histogram ? 'CHRONOS / FINISHERS' : both ? 'PARTANTS : HOMMES / FEMMES'
    : { starters: 'PARTANTS', finishers: 'FINISHERS', withdrawn: 'ABANDONS' }[config.metric], 72, 559, {
    size: both ? 26 : 23, weight: 500, family: 'DM Mono', color: p.soft, width: both ? 690 : 936,
  });
  if (both) {
    g.fillStyle = maleColor; g.fillRect(777, 539, 18, 18);
    label(g, 'H', 803, 557, { ...p, soft: maleColor }, 45);
    g.fillStyle = femaleColor; g.fillRect(882, 539, 18, 18);
    label(g, 'F', 909, 557, { ...p, soft: femaleColor }, 45);
  }
  data.rows.forEach((row, i) => {
    const y = 598 + i * 59;
    if (histogram) {
      text(g, duration(row.lowerSec), 72, y + 2, { color: p.ink, size: 24 });
      label(g, `→ ${duration(row.upperSec)}`, 72, y + 27, p, 252);
    } else text(g, row.label ?? row.key, 72, y + 21, { color: p.ink, size: 28, width: 250 });
    g.fillStyle = p.grid;
    g.fillRect(342, y, 454, 28);
    const drawBar = (value, offset, height, color) => {
      if (number(value) === null) return;
      g.fillStyle = color;
      g.fillRect(342, y + offset, 454 * value / max, height);
    };
    if (both) {
      drawBar(row.male, 0, 12, maleColor);
      drawBar(row.female, 16, 12, femaleColor);
    } else drawBar(barValue(row), 0, 28, p.accent);
    g.textAlign = 'right';
    if (both) {
      text(g, count(row.male), 896, y + 17, { size: 29, color: maleColor, width: 83 });
      text(g, '/', 922, y + 17, { size: 29, color: p.soft, width: 20 });
      text(g, count(row.female), 1008, y + 17, { size: 29, color: femaleColor, width: 80 });
    } else text(g, count(barValue(row)), 1008, y + 17, { size: 29, color: p.ink, width: 195 });
    if (histogram) label(g, percent(row.share), 1008, y + 42, p, 195);
    g.textAlign = 'left';
  });
}

function table(g, columns, rows, p) {
  const heading = drawTableHeader(g, 440, 80, p);
  const firstWidth = 250, width = (936 - firstWidth) / (columns.length - 1);
  const x = i => i === 0 ? 90 : 72 + firstWidth + (i - 1) * width + 10;
  columns.forEach((column, i) => {
    const parts = column.split('\n');
    parts.forEach((part, j) => tableText(g, part, x(i), 475 + j * 28, {
      weight: 800, size: 23, color: heading.soft, width: i === 0 ? firstWidth - 28 : width - 18,
    }));
  });
  rows.forEach((row, i) => {
    const y = 538 + i * 64;
    g.fillStyle = i % 2 ? p.bg : p.panel;
    g.fillRect(72, y, 936, 58);
    row.forEach((cell, j) => tableText(g, cell, x(j), y + 39, {
      weight: j === 0 ? 800 : 600, color: j === 0 ? p.ink : p.accent, size: j === 0 ? 27 : 29, width: j === 0 ? firstWidth - 28 : width - 18,
    }));
  });
}

function indexTimes(g, data, config, p) {
  if (config.view === 'table') {
    table(g, ['INDEX', 'CHRONO\nMINIMUM', 'CHRONO\nMÉDIAN', 'CHRONO\nMAXIMUM', 'FINISHERS\nCHRONOMÉTRÉS'], data.rows.map(row => [
      row.label ?? row.key, duration(row.stats.finishTimeSec?.min), duration(row.stats.finishTimeSec?.median),
      duration(row.stats.finishTimeSec?.max), count(row.stats.finishTimeSec?.count),
    ]), p);
    return;
  }
  const valid = data.rows.flatMap(row => ['min', 'median', 'max'].map(key => number(row.stats.finishTimeSec?.[key]))).filter(value => value !== null);
  const min = Math.min(...valid), max = Math.max(...valid), span = Math.max(max - min, 60);
  const x = i => 245 + i * 690 / Math.max(data.rows.length - 1, 1);
  const y = value => 1030 - 480 * (value - min) / span;
  for (let i = 0; i <= 4; i++) {
    const value = min + span * i / 4, py = y(value);
    line(g, 240, py, 973, py, p.grid, 2);
    label(g, duration(value), 72, py + 8, p, 153);
  }
  const complete = row => ['min', 'median', 'max'].every(key => number(row.stats.finishTimeSec?.[key]) !== null);
  for (let i = 1; i < data.rows.length; i++) {
    const a = data.rows[i - 1], b = data.rows[i];
    if (Math.abs(b.lowerBound - a.upperBound) > 1e-6) continue;
    if (complete(a) && complete(b)) {
      g.save();
      g.globalAlpha = .14;
      g.fillStyle = p.accent;
      g.beginPath();
      g.moveTo(x(i - 1), y(a.stats.finishTimeSec.min));
      g.lineTo(x(i), y(b.stats.finishTimeSec.min));
      g.lineTo(x(i), y(b.stats.finishTimeSec.max));
      g.lineTo(x(i - 1), y(a.stats.finishTimeSec.max));
      g.closePath();
      g.fill();
      g.restore();
    }
    if (number(a.stats.finishTimeSec?.median) !== null && number(b.stats.finishTimeSec?.median) !== null) {
      line(g, x(i - 1), y(a.stats.finishTimeSec.median), x(i), y(b.stats.finishTimeSec.median), p.accent, 5);
    }
  }
  data.rows.forEach((row, i) => {
    const stats = row.stats.finishTimeSec;
    if (number(stats?.median) !== null) {
      g.fillStyle = p.accent;
      g.beginPath(); g.arc(x(i), y(stats.median), 7, 0, Math.PI * 2); g.fill();
    }
    g.textAlign = 'center';
    label(g, count(row.lowerBound), x(i), 1075, p, 74);
    label(g, `n=${count(stats?.count)}`, x(i), 1110, p, 82);
    g.textAlign = 'left';
  });
  label(g, 'INDEX / FINISHERS CHRONOMÉTRÉS', 240, 1170, p, 750);
  text(g, 'Médiane', 260, 475, { size: 28, color: p.accent });
  text(g, 'Zone : minimum → maximum', 490, 475, { size: 27, color: p.soft, width: 510 });
}

function top(g, data, config, p) {
  const heading = drawTableHeader(g, 440, 65, p);
  [['#', 72], ['COUREUR', 139], ['PAYS', 451], ['CHRONO', 557], ['INDEX', 755], ['ÉCART', 863]]
    .forEach(([value, x]) => tableText(g, value, x, 485, { weight: 800, size: 23, color: heading.soft, width: 180 }));
  data.rows.forEach((row, i) => {
    const y = 526 + i * 64, gap = number(row.finishTimeSec) !== null && number(data.winner) !== null ? row.finishTimeSec - data.winner : null;
    g.fillStyle = i % 2 ? p.bg : p.panel; g.fillRect(72, y, 936, 59);
    tableText(g, count(row.rank), 83, y + 39, { weight: 800, size: 29, color: p.accent, width: 47 });
    const name = [row.firstName, row.lastName].filter(value => typeof value === 'string').join(' ') || 'Nom non communiqué';
    tableText(g, name, 139, y + 39, { size: 27, color: p.ink, width: 296 });
    const country = countryLabel(row.countryCode);
    tableText(g, country.flag, 451, y + 24, { size: 26, color: p.ink, width: 82 });
    tableText(g, /^[A-Z]{2}$/.test(row.countryCode ?? '') ? row.countryCode : '—', 451, y + 51, { size: 23, color: p.soft, width: 82 });
    tableText(g, duration(row.finishTimeSec), 557, y + 39, { size: 31, color: p.ink, width: 184 });
    tableText(g, count(row.index), 755, y + 39, { size: 30, color: p.ink, width: 94 });
    tableText(g, number(gap) === null ? '—' : `+${duration(gap)}`, 863, y + 39, { size: 27, color: p.ink, width: 143 });
  });
}

function groups(g, data, config, p) {
  const names = config.view === 'times' ? ['CHRONO\nMINIMUM', 'CHRONO\nMÉDIAN', 'CHRONO\nMAXIMUM', 'FINISHERS\nCHRONOMÉTRÉS']
    : config.view === 'index' ? ['INDEX\nMINIMUM', 'INDEX\nMÉDIAN', 'INDEX\nMAXIMUM', 'INDEX\nRENSEIGNÉS']
    : data.model.id === 'R17' ? ['PARTANTS', 'FINISHERS', 'PART DES\nPARTANTS', 'TAUX DE\nFINISH']
    : ['PARTANTS', 'FINISHERS', data.model.id === 'R16' ? 'TAUX DE\nFINISH' : 'CHRONO\nMÉDIAN', data.model.id === 'R15' ? 'MEILLEUR\nTEMPS' : 'INDEX\nMÉDIAN'];
  const rows = data.rows.map(row => {
    const stats = row.stats;
    let values;
    if (config.view === 'times') values = [duration(stats.finishTimeSec?.min), duration(stats.finishTimeSec?.median), duration(stats.finishTimeSec?.max), count(stats.finishTimeSec?.count)];
    else if (config.view === 'index') values = [count(stats.index?.min), count(stats.index?.median), count(stats.index?.max), count(stats.index?.count)];
    else if (data.model.id === 'R17') values = [count(stats.starters), count(stats.finishers),
      number(stats.starters) !== null && number(data.stats.starters) !== null && data.stats.starters > 0 ? percent(stats.starters / data.stats.starters) : '—', percent(stats.finishRate)];
    else values = [count(stats.starters), count(stats.finishers), data.model.id === 'R16' ? percent(stats.finishRate) : duration(stats.finishTimeSec?.median),
      data.model.id === 'R15' ? duration(stats.finishTimeSec?.min) : count(stats.index?.median)];
    const country = data.model.id === 'R17' ? countryLabel(row.key) : null;
    return [country ? `${country.flag} ${country.name}`.trim() : row.label ?? row.key, ...values];
  });
  table(g, [data.model.id === 'R15' ? 'PRÉNOM' : data.model.id === 'R16' ? 'CATÉGORIE' : 'PAYS', ...names], rows, p);
}

function poiNameLines(g, value, width) {
  let split = value.length;
  while (split > 1 && g.measureText(value.slice(0, split)).width > width) split--;
  if (split === value.length) return [value];
  const separator = Math.max(value.lastIndexOf(' ', split), value.lastIndexOf('-', split - 1) + 1);
  if (separator > 0 && g.measureText(value.slice(separator).trim()).width <= width) split = separator;
  const rest = value.slice(split).trim();
  let second = rest;
  if (g.measureText(second).width > width) {
    while (second.length && g.measureText(`${second}…`).width > width) second = second.slice(0, -1);
    second = `${second.trim()}…`;
  }
  return [value.slice(0, split).trim(), second];
}

function topCellColor(rows, column, value) {
  if (value === null) return '#e5e7eb';
  const values = [...new Set(rows.map(row => row.values[column]).filter(value => value !== null))].sort((a, b) => a - b);
  if (values.length < 2) return '#e5e7eb';
  const hue = 120 * (1 - values.indexOf(value) / (values.length - 1));
  return `hsl(${hue}, 65%, 85%)`;
}

function poiTimes(g, data, config, p, headerBottom) {
  const topEight = ['R10', 'R11', 'R12', 'R13'].includes(data.model.id);
  const segments = ['R12', 'R13'].includes(data.model.id);
  const indexWidth = topEight ? 270 : 156, column = (936 - indexWidth) / data.points.length;
  const tableY = Math.ceil(headerBottom + 28), headerHeight = segments ? 140 : 110, rowsY = tableY + headerHeight + 10;
  const heading = drawTableHeader(g, tableY, headerHeight, p);
  tableText(g, topEight ? 'COUREUR' : 'INDEX', 84, tableY + 65, { size: 26, weight: 800, color: heading.ink, width: indexWidth - 24 });
  data.points.forEach((point, i) => {
    const x = 72 + indexWidth + i * column + 10;
    const headerSize = 20;
    g.font = `800 ${headerSize}px "Open Sans", sans-serif`;
    poiNameLines(g, point.name, column - 20).forEach((value, j) => {
      tableText(g, value, x, tableY + 35 + j * 25, { size: headerSize, weight: 800, color: heading.ink, width: column - 20 });
    });
    const distance = segments ? point.distanceKm - point.from.distanceKm : point.distanceKm;
    tableText(g, `${distance.toLocaleString('fr-FR', { maximumFractionDigits: 1 })} km`, x, tableY + 92,
      { size: headerSize, weight: 800, color: heading.ink, width: column - 20 });
    if (segments) tableText(g, `D+ ${count(point.elevationGainM)}${point.elevationGainM === null ? '' : ' m'}`, x, tableY + 122,
      { size: headerSize, weight: 800, color: heading.ink, width: column - 20 });
  });
  const rowHeight = Math.min(topEight ? 88 : 64, ((topEight ? 1120 : 1170) - rowsY) / data.rows.length);
  let size = Math.min(28, Math.max(20, rowHeight * .72));
  g.font = `600 ${size}px "Open Sans", sans-serif`;
  const widest = Math.max(...data.rows.flatMap(row => row.values.map(value => g.measureText(durationMinutes(value)).width)));
  size *= Math.min(1, (column - 20) / widest);
  data.rows.forEach((row, i) => {
    const y = rowsY + i * rowHeight, baseline = y + rowHeight / 2 + size * .35;
    g.fillStyle = i % 2 ? p.bg : p.panel;
    g.fillRect(72, y, 936, rowHeight - 2);
    if (topEight) {
      tableText(g, `${row.position}.`, 84, baseline, { size: 24, weight: 800, color: p.ink, width: 35 });
      g.font = '800 23px "Open Sans", sans-serif';
      const lines = poiNameLines(g, row.label, indexWidth - 68);
      lines.forEach((value, j) => tableText(g, value, 125, baseline + (j - (lines.length - 1) / 2) * 28,
        { size: 23, weight: 800, color: p.ink, width: indexWidth - 68 }));
    } else tableText(g, row.label, 84, baseline, { size, weight: 800, color: p.ink, width: indexWidth - 24 });
    row.values.forEach((value, j) => {
      if (topEight) {
        g.fillStyle = topCellColor(data.rows, j, value);
        g.fillRect(72 + indexWidth + j * column + 2, y + 2, column - 4, rowHeight - 6);
      }
      tableText(g, durationMinutes(value), 72 + indexWidth + j * column + 10, baseline,
        { size, color: topEight ? visualPalette.ink : p.ink, width: column - 20 });
    });
  });
  if (topEight) {
    const legendY = rowsY + data.rows.length * rowHeight + 32;
    g.fillStyle = 'hsl(120, 65%, 85%)'; g.fillRect(84, legendY - 18, 18, 18);
    tableText(g, 'PLUS RAPIDE', 110, legendY - 2, { size: 19, color: visualPalette.ink });
    g.fillStyle = 'hsl(0, 65%, 85%)'; g.fillRect(350, legendY - 18, 18, 18);
    tableText(g, 'PLUS LENT', 376, legendY - 2, { size: 19, color: visualPalette.ink });
    g.fillStyle = '#e5e7eb'; g.fillRect(615, legendY - 18, 18, 18);
    tableText(g, 'NON COMPARABLE', 641, legendY - 2, { size: 19, color: visualPalette.ink, width: 350 });
  }
}

const renderers = { R01: cover, R02: figures, R03: comparison, R04: bars, R05: bars, R06: indexTimes, R07: poiTimes, R08: top, R09: top, R10: poiTimes, R11: poiTimes, R12: poiTimes, R13: poiTimes, R15: groups, R16: groups, R17: groups };

export function renderRaceCard(canvas, document, config, artwork, { number: cardNumber = 1 } = {}) {
  const data = raceCardData(document, config);
  canvas.width = 1080;
  canvas.height = 1350;
  const g = canvas.getContext('2d'), p = { ...visualPalette, accent: config.accent };
  const event = document.event;
  const context = event.name.localeCompare(data.race.name, 'fr', { sensitivity: 'base' }) === 0
    ? data.race.name : `${event.name} · ${data.race.name}`;
  const bothSexes = data.model.id === 'R03' || config.modelId === 'R05' && config.metric === 'sexes';
  const sex = bothSexes ? 'Hommes / Femmes' : raceSexLabels[config.sex];
  const statsPalette = populationPalette(p, bothSexes ? 'ALL' : config.sex);
  const pagination = data.pages > 1 ? ` · ${data.page + 1}/${data.pages}` : '';
  const title = config.title.trim() || data.race.name;
  const subtitle = config.subtitle.trim() || data.model.title.toLocaleUpperCase('fr-FR');
  const headerBottom = drawVisualHeader(g, {
    artwork, palette: p, title, subtitle, titleSize: config.titleSize, showLogo: config.showLogo,
  });
  const poiCard = ['R07', 'R10', 'R11', 'R12', 'R13'].includes(data.model.id);
  const population = `${sex}${poiCard ? ' · Finishers' : ''}${pagination}`;
  if (!poiCard) {
    text(g, population, 72, 418, { size: 30, weight: 500, family: 'DM Mono', color: statsPalette.soft, width: 700 });
  }
  if (data.available) renderers[data.model.id](g, data, config, ['R01', 'R02'].includes(data.model.id) ? p : statsPalette, headerBottom);
  else {
    text(g, 'Carte indisponible', 72, 630, { size: 48, color: p.ink, width: 936 });
    text(g, data.reason || data.status, 72, 700, { size: 29, color: p.soft, width: 936 });
  }
  if (config.showNumber) label(g, String(cardNumber).padStart(2, '0'), 750, 1285, p, 80);
  if (config.showMascot) drawVisualMascot(g, artwork);
  drawVisualSignature(g, 'RUNNING DATA TECH', 1350, p);
  if (poiCard) {
    text(g, population, 390, 1285, { size: 30, weight: 500, family: 'DM Mono', color: statsPalette.soft, width: 330 });
  }
  const tableDescription = poiCard && data.available
    ? ` — ${data.rows.map(row => `${data.model.id === 'R07' ? `Index ${row.label}` : `${row.position}. ${row.label}`} : ${data.points.map((point, i) =>
      `${point.from ? `${point.from.name} vers ` : ''}${point.name}, km ${point.distanceKm.toLocaleString('fr-FR')}${point.from ? `, D+ ${count(point.elevationGainM)} m` : ''}, ${durationMinutes(row.values[i])}`).join('; ')}`).join('. ')}${data.model.id === 'R07' ? '' : ' — Vert : plus rapide ; rouge : plus lent ; gris : donnée absente ou comparaison impossible.'}`
    : '';
  canvas.setAttribute('aria-label', `${title} — ${subtitle} — ${context} — ${population}${tableDescription}`);
  return data;
}
