import { analyzeActivity, gradeLabels } from './activity-analysis-data.js?v=5';
import { quartiles, renderComparisons } from './activity-comparisons.js?v=3';
import { densityGradient, densityLayer } from './activity-density.js?v=2';
import { timeBands, trendDatasets } from './activity-trends.js';
import { initExplorer } from './activity-explorer.js?v=2';

const source = document.getElementById('activity-analysis-data');
const host = document.getElementById('activity-analysis-content');
const finite = Number.isFinite;
const number = (value, digits = 0) => finite(value) ? value.toLocaleString('fr-FR', { maximumFractionDigits: digits, minimumFractionDigits: digits }) : '—';
const signed = (value, digits = 0) => finite(value) ? `${value > 0 ? '+' : ''}${number(value, digits)}` : '—';
const pace = speed => {
  if (!finite(speed) || !(speed > 0)) return '—';
  const seconds = Math.round(3600 / speed);
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}/km`;
};
const speedLabel = (speed, run) => run ? pace(speed) : finite(speed) ? `${number(speed, 1)} km/h` : '—';

function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text !== null && text !== undefined) item.textContent = text;
  if (className) item.className = className;
  return item;
}

function panel(parent, title, note) {
  const card = element('section', null, 'activity-analysis-card');
  card.append(element('h3', title), element('p', note, 'activity-analysis-note'));
  parent.append(card);
  return card;
}

function table(parent, headings, rows) {
  const wrapper = element('div', null, 'activity-analysis-table');
  const node = element('table'), head = element('thead'), header = element('tr'), body = element('tbody');
  for (const label of headings) {
    const th = element('th', label);
    th.scope = 'col';
    header.append(th);
  }
  head.append(header);
  for (const row of rows) {
    const tr = element('tr');
    row.forEach((value, index) => {
      const cell = element(index ? 'td' : 'th', typeof value === 'object' && value !== null ? value.text : value);
      if (!index) cell.scope = 'row';
      if (value && typeof value === 'object') {
        if (value.color) cell.style.backgroundColor = value.color;
        if (value.title) cell.title = value.title;
      }
      tr.append(cell);
    });
    body.append(tr);
  }
  node.append(head, body);
  wrapper.append(node);
  parent.append(wrapper);
}

function graph(parent, id, label) {
  const box = element('div', null, 'activity-analysis-plot');
  const canvas = element('canvas');
  canvas.id = id;
  canvas.setAttribute('role', 'img');
  canvas.setAttribute('aria-label', label);
  box.append(canvas);
  parent.append(box);
  return canvas;
}

function lines(points, field, convert) {
  const out = [];
  let previous = null;
  for (const point of points) {
    if (!finite(point.time)) {
      if (previous !== null) out.push({ x: previous / 60 + .00001, y: null });
      previous = null;
      continue;
    }
    if (previous !== null && (point.time <= previous || point.time - previous > 30)) {
      out.push({ x: (previous + point.time) / 120, y: null });
    }
    const value = point[field];
    out.push({ x: point.time / 60, y: finite(value) ? convert(value) : null });
    previous = point.time;
  }
  return out;
}

function initCursor() {
  const charts = new Set();
  Chart.register({
    id: 'activityAnalysisTimeCursor',
    afterInit(chart) { if (chart.canvas.dataset.activityTimeChart === 'true') charts.add(chart); },
    afterDestroy(chart) { charts.delete(chart); },
    afterEvent(chart, args) {
      if (!charts.has(chart)) return;
      const event = args.event;
      const x = event.type === 'mouseout' ? null : chart.scales.x.getValueForPixel(event.x);
      if (x !== null && (!finite(x) || x < chart.scales.x.min || x > chart.scales.x.max)) return;
      for (const other of charts) {
        if (other.$activityTime === x) continue;
        other.$activityTime = x;
        if (other !== chart) other.draw();
      }
      args.changed = true;
    },
    afterDatasetsDraw(chart) {
      if (!charts.has(chart) || !finite(chart.$activityTime)) return;
      const x = chart.scales.x.getPixelForValue(chart.$activityTime);
      if (x < chart.chartArea.left || x > chart.chartArea.right) return;
      const { ctx, chartArea } = chart;
      ctx.save();
      ctx.strokeStyle = '#4054db';
      ctx.setLineDash([4, 4]);
      ctx.beginPath();
      ctx.moveTo(x, chartArea.top);
      ctx.lineTo(x, chartArea.bottom);
      ctx.stroke();
      ctx.restore();
    },
  });
}

function lineChart(parent, title, unit, data, color, maxTime, windowSelect, options = {}) {
  const samples = data.map(p => p.y).filter(finite);
  if (samples.length < 2) return;
  const card = panel(parent, title, options.note || `Temps écoulé · ${unit}`);
  const canvas = graph(card, `analysis-time-${options.id}`, `${title} selon le temps écoulé`);
  canvas.dataset.activityTimeChart = 'true';
  const format = v => options.pace ? pace(60 / v) : `${number(v, 1)} ${unit}`;
  const summary = element('div', null, 'trend-summary');
  const boxes = element('div', null, 'trend-boxes');
  const [low, , mid, , high] = quartiles(samples);
  summary.append(element('span', `Min ${format(low)}`), element('strong', `Médiane ${format(mid)}`), element('span', `Max ${format(high)}`));
  card.append(summary, boxes);
  const chart = lazyChart(canvas, {
    type: 'line',
    data: { datasets: [] },
    options: {
      animation: false, responsive: true, maintainAspectRatio: false,
      interaction: { mode: 'nearest', axis: 'x', intersect: false },
      plugins: { legend: { display: false }, tooltip: { callbacks: {
        title: items => `${number(items[0].parsed.x, 1)} min`,
        label: item => `${item.dataset.label} : ${format(item.parsed.y)}`,
      } } },
      scales: {
        x: { type: 'linear', min: 0, max: maxTime || undefined, title: { display: true, text: 'Temps écoulé · min' }, grid: { display: false } },
        y: { reverse: Boolean(options.pace), title: { display: true, text: unit }, ticks: options.pace ? { callback: value => pace(60 / value) } : {} },
      },
    },
  });
  function update() {
    const minutes = Number(windowSelect.value);
    chart.data.datasets = trendDatasets(data, minutes, color);
    chart.update('none');
    boxes.replaceChildren();
    if (!minutes) return;
    const bands = timeBands(data, minutes).filter(b => b.stats);
    if (bands.length > 1) {
      const delta = bands.at(-1).stats[2] - bands[0].stats[2];
      boxes.append(element('p', `Dernière − première médiane : ${options.pace ? `${signed(delta * 60)} s/km` : `${signed(delta, 1)} ${unit}`}`));
    }
    const strip = element('div', null, 'trend-strip');
    const position = v => high === low ? 50 : 100 * (v - low) / (high - low);
    for (const { x, stats, count } of bands) {
      const box = element('div');
      box.style.left = `${100 * x / maxTime}%`;
      box.title = `${number(x, 1)} min · ${count} mesures · ${stats.map(format).join(' / ')}`;
      for (const [tag, a, b] of [['i', 0, 4], ['b', 1, 3], ['span', 2, 2]]) {
        const part = element(tag);
        part.style.bottom = `${position(stats[a])}%`;
        part.style.height = `${position(stats[b]) - position(stats[a])}%`;
        box.append(part);
      }
      strip.append(box);
    }
    boxes.append(strip);
  }
  windowSelect.addEventListener('change', update);
  update();
}

function scatter(parent, title, note, values, xLabel, yLabel, runPace = false, id = null) {
  const card = panel(parent, title, note);
  if (values.length < 5) {
    card.append(element('p', 'Données insuffisantes.', 'activity-analysis-empty'));
    return;
  }
  const data = runPace ? values.map(p => ({ ...p, x: 60 / p.x })) : values;
  const legend = element('div', null, 'activity-analysis-note');
  const ramp = element('span');
  ramp.style.cssText = `display:inline-block;width:28%;height:10px;border-radius:8px;background:${densityGradient}`;
  legend.append('Aucune observation  ', ramp, '  Très forte concentration');
  card.append(legend);
  const canvas = graph(card, `analysis-scatter-${id || (runPace ? 'pace' : title.startsWith('Vitesse') ? 'speed' : 'cadence')}`, title);
  lazyChart(canvas, {
    type: 'scatter',
    plugins: [densityLayer(data)],
    data: { datasets: [{
      data, pointRadius: 0, pointHoverRadius: 0, pointHitRadius: 8,
    }] },
    options: {
      animation: false, responsive: true, maintainAspectRatio: false,
      plugins: { legend: { display: false }, tooltip: { callbacks: {
        title: items => `${number(items[0].raw.time, 1)} min`,
        label: item => `${runPace ? pace(60 / item.raw.x) : number(item.raw.x, 1)} · ${number(item.raw.y, 0)} ${yLabel}`,
      } } },
      scales: {
        x: { type: 'linear', reverse: runPace, title: { display: true, text: xLabel }, ticks: runPace ? { callback: value => pace(60 / value) } : {} },
        y: { title: { display: true, text: yLabel } },
      },
    },
  });
}

function review(data, analysis, run, bike, cadenceUnit) {
  const root = document.getElementById('review-results');
  const range = p => `${number(p.from / 1000, 2)}–${number(p.to / 1000, 2)} km`;
  const highlights = element('div', null, 'review-highlights');
  document.getElementById('review-summary').append(highlights);
  const parts = panel(root, 'La sortie par tronçons', 'Distances égales, pauses comprises. Les barres partent de zéro. Sélectionne une barre pour lire les mesures du tronçon.');
  parts.id = 'review-parts';
  const terrain = panel(root, 'Montées, roulant et descentes', 'Répartition du temps en mouvement à pente connue. Les arrêts et les intervalles de plus de 30 secondes sont exclus.');
  terrain.id = 'review-terrain';
  const hasPower = data.points.some(p => finite(p.power) && p.power >= 0);
  const columns = [run ? 'Allure' : 'Vitesse', 'FC · bpm', ...(run || bike ? [`Cadence · ${cadenceUnit}`] : []),
    ...(hasPower ? ['Puissance · W'] : []), 'Glycémie · mg/dL', 'D+ / D− · m'];
  const measures = p => [
    speedLabel(p.speed, run), number(p.heart), ...(run || bike ? [number(p.cadence)] : []),
    ...(hasPower ? [number(p.power)] : []),
    finite(p.glucose) ? `${number(p.glucose)} (${number(100 * p.glucoseTime / p.seconds)} %)` : '—',
    p.altitudeTime ? `+${number(p.gain)} / −${number(p.loss)} (${number(100 * p.altitudeTime / p.seconds)} %)` : '—',
  ];
  const row = (label, p) => [label, number(p.seconds / 60, 1), ...measures(p)];
  const note = 'Moyennes pondérées par le temps. Les % indiquent la couverture du capteur et de l’altitude sur le temps enregistré. Une variation de glycémie ne prouve pas un effet du terrain.';
  if (!analysis.splits.some(p => p.seconds)) {
    parts.replaceChildren(element('p', 'Temps ou distances insuffisants pour comparer les tronçons.'));
  } else {
    const controls = element('div', null, 'review-controls');
    const select = (label, choices) => {
      const field = element('label', label), input = element('select');
      for (const [value, text] of choices) input.add(new Option(text, value));
      field.append(input);
      controls.append(field);
      return input;
    };
    const count = select('Découpage', [5, 10, 20].map(n => [n, `${n} tronçons`]));
    const metrics = [
      ['speed', 'Vitesse · km/h'], ['gain', 'D+ · m'], ['loss', 'D− · m'],
      ['heart', 'Cardio · bpm'], ['glucose', 'Glycémie · mg/dL'], ['power', 'Puissance · W'],
      ['cadence', `Cadence · ${cadenceUnit}`],
    ];
    const value = (p, key) => !p.altitudeTime && ['gain', 'loss'].includes(key) ? null : p[key];
    const metric = select('Graphique', metrics.filter(([key]) => analysis.splits.some(p => finite(value(p, key)))));
    const chart = element('div', null, 'review-chart'), detail = element('p', null, 'review-detail');
    detail.setAttribute('aria-live', 'polite');
    const grid = element('div', null, 'review-grid');
    parts.append(controls, chart, detail, grid, element('p', note, 'activity-analysis-note'));
    let splits = analysis.splits, selected = 0;
    function draw() {
      chart.replaceChildren();
      const key = metric.value;
      const max = Math.max(1, ...splits.map(p => value(p, key) ?? 0));
      function focusPart(index) {
        selected = index;
        const p = splits[index];
        Array.from(chart.children).forEach((button, i) => button.setAttribute('aria-pressed', String(i === index)));
        Array.from(grid.querySelectorAll('tbody tr')).forEach((tr, i) => tr.classList.toggle('review-active', i === index));
        detail.textContent = `#${index + 1} · ${range(p)} · ${number(p.seconds / 60, 1)} min · ${speedLabel(p.speed, run)}`
          + (finite(p.heart) ? ` · ${number(p.heart)} bpm` : '')
          + (finite(p.glucose) ? ` · ${number(p.glucose)} mg/dL` : '');
      }
      splits.forEach((p, index) => {
        const v = value(p, key), button = element('button'), bar = element('i');
        button.type = 'button';
        button.setAttribute('aria-label', `${range(p)}, ${metric.selectedOptions[0].text} : ${number(v, 1)}`);
        bar.style.height = `${120 * (v ?? 0) / max}px`;
        button.append(element('span', number(v, key === 'speed' ? 1 : 0)), bar, element('span', `#${index + 1}`));
        button.onclick = () => {
          focusPart(index);
          const wrapper = grid.querySelector('.activity-analysis-table');
          const active = grid.querySelector('.review-active');
          wrapper.scrollTop += active.getBoundingClientRect().top - wrapper.getBoundingClientRect().top
            - grid.querySelector('thead').offsetHeight;
        };
        chart.append(button);
      });
      focusPart(selected);
    }
    function update() {
      highlights.replaceChildren();
      const fact = (label, result, context) => {
        const card = element('div');
        card.append(element('span', label), element('strong', result), element('small', context));
        highlights.append(card);
      };
      const covered = splits.filter(p => p.distance >= .95 * (p.to - p.from) && p.seconds > 0);
      const fastest = [...covered].sort((a, b) => b.speed - a.speed)[0];
      if (covered.length >= 2) fact('Tronçon le plus rapide', speedLabel(fastest.speed, run), range(fastest));
      const climb = covered.filter(p => p.altitudeTime >= .9 * p.seconds).sort((a, b) => b.gain - a.gain)[0];
      if (climb?.gain >= 1) fact('Plus grand D+ par tronçon', `+${number(climb.gain)} m`, range(climb));
      if (analysis.drift) fact('Écart cardio fin − début', `${signed(analysis.drift.change, 1)} bpm`, 'À pente et vitesse proches');
      const first = splits[0], last = splits.at(-1);
      if ([first, last].every(p => covered.includes(p) && p.glucoseTime >= .8 * p.seconds)) {
        fact('Écart glycémique moyen', `${signed(last.glucose - first.glucose)} mg/dL`,
          `Dernier − premier tronçon · ${number(first.glucose)} → ${number(last.glucose)}`);
      }
      grid.replaceChildren();
      table(grid, ['Tronçon', 'Min', ...columns], splits.map((p, i) => row(`#${i + 1} · ${range(p)}`, p)));
      draw();
    }
    count.onchange = () => {
      splits = analyzeActivity(data, Number(count.value)).splits;
      selected = 0;
      update();
    };
    metric.onchange = draw;
    update();
  }
  if (!analysis.terrain.length) {
    terrain.append(element('p', 'Pas assez de mesures de pente en mouvement.'));
    return;
  }
  const total = analysis.terrain.reduce((sum, p) => sum + p.seconds, 0);
  const strip = element('div', null, 'review-strip');
  const colors = ['#99d7d6', '#c5ece9', '#e2eaf3', '#c9dcff', '#a8beff', '#96a5ed'];
  const rows = analysis.terrain.map(p => {
    const share = 100 * p.seconds / total;
    const segment = element('span');
    segment.style.width = `${share}%`;
    segment.style.backgroundColor = colors[p.index];
    segment.title = `${p.label} · ${number(share, 1)} %`;
    strip.append(segment);
    return [{ text: p.label, color: colors[p.index] }, `${number(share, 1)} %`, number(p.distance / 1000, 2),
      number(p.seconds / 60, 1), ...measures(p)];
  });
  terrain.append(strip);
  table(terrain, ['Pente', 'Temps (%)', 'Km', 'Min', ...columns], rows);
  terrain.append(element('p', note, 'activity-analysis-note'));
}

function render() {
  const data = JSON.parse(source.textContent);
  const analysis = analyzeActivity(data);
  initExplorer(data, analysis, { element, number, signed, speedLabel });
  const run = data.sport === 'run', bike = data.sport === 'ride';
  const cadenceUnit = run ? 'pas/min' : 'tr/min';
  host.replaceChildren();
  review(data, analysis, run, bike, cadenceUnit);
  renderComparisons(document.getElementById('effort-comparisons'), data,
    { element, panel, table, number, signed, scatter, speedLabel });

  const timeline = panel(host, 'Courbes synchronisées', 'Trait central : médiane des mesures. Bande : minimum et maximum. Sous chaque courbe, les boîtes délimitent les quartiles et les moustaches les extrêmes. Les coupures séparent les séries.');
  const controls = element('label', 'Résolution temporelle ', 'trend-controls');
  const windowSelect = element('select');
  for (const n of [1, 2, 5, 10, 0]) windowSelect.add(new Option(n ? `${n} min` : 'Mesures brutes', n));
  controls.append(windowSelect);
  timeline.append(controls);
  const graphs = element('div', null, 'activity-analysis-grid');
  timeline.append(graphs);
  if (typeof Chart === 'undefined' || typeof lazyChart === 'undefined') {
    graphs.append(element('p', 'Graphiques indisponibles : la bibliothèque de graphiques n’a pas pu être chargée.', 'activity-analysis-empty'));
  } else {
    initCursor();
    const maxTime = Math.max(
      data.points.reduce((max, point) => finite(point.time) ? Math.max(max, point.time / 60) : max, 0),
      data.glucose.reduce((max, point) => finite(point.x) ? Math.max(max, point.x) : max, 0),
    );
    const add = (title, unit, field, convert, id, color, extra = {}) => lineChart(graphs, title, unit, lines(data.points, field, convert), color, maxTime, windowSelect, { id, ...extra });
    add('Altitude', 'm', 'altitude', v => v, 'altitude', '#315fc3');
    add('Pente', '%', 'grade', v => v, 'grade', '#476c9d');
    add(run ? 'Allure' : 'Vitesse', run ? 'min/km' : 'km/h', 'speed', v => v > 0 ? (run ? 1000 / v / 60 : v * 3.6) : null, 'speed', '#007e90', { pace: run });
    add('Fréquence cardiaque', 'bpm', 'heart', v => v >= 40 && v <= 240 ? v : null, 'heart', '#bc4968');
    if (run || bike) add('Cadence', cadenceUnit, 'cadence', v => v >= 0 && v <= (run ? 150 : 250) && (!run || v > 0) ? v * (run ? 2 : 1) : null, 'cadence', '#355fa5');
    add('Puissance', 'W', 'power', v => v >= 0 ? v : null, 'power', '#396778');
    lineChart(graphs, 'Glycémie', 'mg/dL', data.glucose, '#7451b7', maxTime, windowSelect, { id: 'glucose', note: 'Mesures du capteur, sans relier les lacunes.' });
    if (!graphs.childElementCount) {
      controls.remove();
      graphs.append(element('p', 'Pas assez de mesures pour tracer les tendances.'));
    }
  }

  const drift = panel(document.querySelector('#activity-cardio .activity-story-content'), 'Cardio à vitesse comparable', 'Comparaison du début et de la fin à pente et vitesse proches : classes de 1 km/h, hors échauffement et retour au calme. Variation observée, pas un diagnostic.');
  if (!analysis.drift) {
    drift.append(element('p', 'Données insuffisantes : cardio, pente et vitesse comparables sont nécessaires sur une sortie d’au moins 45 min, dont 5 min comparables.', 'activity-analysis-empty'));
  } else {
    drift.append(element('strong', `${signed(analysis.drift.change, 1)} bpm`, 'activity-analysis-result'));
    drift.append(element('p', `${number(analysis.drift.minutes, 1)} min comparées de chaque côté · au moins 1 min 30 par période dans chaque classe`, 'activity-analysis-note'));
    const details = element('details'), summary = element('summary', 'Voir les classes comparées');
    details.append(summary);
    table(details, ['Pente', 'Vitesse', 'FC début', 'FC fin', 'Écart', 'Temps comparé'], analysis.drift.rows.map(row => [
      gradeLabels[row.row], `${row.band}–${row.band + 1} km/h`, `${number(row.first)} bpm`, `${number(row.last)} bpm`,
      { text: `${signed(row.change, 1)} bpm`, color: row.change > 2 ? '#fbe5e7' : row.change < -2 ? '#e5eefb' : '#f0f3f5' },
      `${number(row.weight / 60, 1)} min`,
    ]));
    drift.append(details);
  }

  if (run || bike) {
    const matrix = panel(host, 'Cadence selon la pente et le tronçon', `Moyenne en ${cadenceUnit} pendant le mouvement, avec au moins 30 s de mesures par case. La couleur compare les cases d’une même pente : elle ne juge pas la performance.`);
    const rows = analysis.cadence.map((cells, row) => {
      const valid = cells.map(cell => cell.value).filter(finite);
      const low = Math.min(...valid), high = Math.max(...valid);
      return [gradeLabels[row], ...cells.map(cell => cell.value === null ? '—' : {
        text: `${number(cell.value)} · ${speedLabel(cell.speed, run)}`,
        title: `${number(cell.seconds / 60, 1)} min avec cadence`,
        color: high > low ? `hsl(${Math.round(210 - 60 * (cell.value - low) / (high - low))} 65% 91%)` : '#edf1f8',
      })];
    });
    if (analysis.splits.length) table(matrix, ['Pente', ...analysis.splits.map(part => `${number(part.from / 1000, 1)}–${number(part.to / 1000, 1)} km`)], rows);
    else matrix.append(element('p', 'Données insuffisantes.', 'activity-analysis-empty'));
  }
  const scatterGrid = element('div', null, 'activity-analysis-grid');
  host.append(scatterGrid);
  if (typeof Chart !== 'undefined' && typeof lazyChart !== 'undefined') {
    const note = 'Densité des mesures en mouvement. Le rouge indique la concentration maximale de ce graphique.';
    scatter(scatterGrid, `${run ? 'Allure' : 'Vitesse'} × fréquence cardiaque`, note, analysis.scatterHeart, run ? 'Allure (min/km)' : 'Vitesse (km/h)', 'bpm', run);
    if (run || bike) scatter(scatterGrid, 'Pente × cadence', note, analysis.scatterCadence, 'Pente (%)', cadenceUnit);
  }
}

if (source && host) {
  try { render(); }
  catch (error) {
    console.error('Analyse détaillée indisponible', error);
    host.replaceChildren(element('p', 'Impossible de préparer l’analyse détaillée. Recharge la page pour réessayer.', 'activity-analysis-empty'));
  }
}
