import { analyzeActivity } from './activity-analysis-data.js?v=5';

const finite = Number.isFinite;
export function quartiles(values) {
  const sorted = values.filter(finite).sort((a, b) => a - b);
  if (!sorted.length) return [];
  return [0, .25, .5, .75, 1].map(q => {
    const i = q * (sorted.length - 1), j = Math.floor(i);
    return sorted[j] + (sorted[Math.ceil(i)] - sorted[j]) * (i - j);
  });
}

function segments(data, step) {
  return analyzeActivity(data, 1, null, step).splits.map(p => {
    const complete = p.distance >= .99 * (p.to - p.from) && p.distance <= 1.01 * (p.to - p.from)
      && p.end - p.start <= p.seconds + .01;
    const altitude = complete && p.altitudeTime >= .99 * p.seconds;
    const grade = altitude ? 100 * (p.gain - p.loss) / p.distance : null;
    const covered = key => complete && p[`${key}Time`] >= .8 * p.seconds ? p[key] : null;
    return { ...p, grade, heart: covered('heart'), glucose: covered('glucose'), cadence: covered('cadence'),
      speed: complete ? p.speed : null,
      vam: grade >= 3 && p.loss <= .15 * p.gain ? (p.gain - p.loss) * 3600 / p.seconds : null };
  });
}

export function compareSections(data) {
  const km = segments(data, 1000);
  const sections = segments(data, 200).filter(p => p.to - p.from === 200 && p.seconds >= 30 && p.movingTime >= .95 * p.seconds && p.speed > 0);
  const middle = (km.at(-1)?.to || 0) / 2;
  const early = sections.filter(p => p.to <= middle && finite(p.heart) && finite(p.grade));
  const pairs = [];
  for (const b of sections) {
    if (b.from < middle || !finite(b.heart) || !finite(b.grade)) continue;
    let best = -1, score = Infinity;
    early.forEach((a, i) => {
      const hr = Math.abs(a.heart - b.heart), slope = Math.abs(a.grade - b.grade);
      if (hr > 5 || slope > 1 || finite(a.vam) !== finite(b.vam)) return;
      if (hr / 5 + slope < score) { score = hr / 5 + slope; best = i; }
    });
    if (best < 0) continue;
    const [a] = early.splice(best, 1);
    pairs.push({ a, b, vam: finite(a.vam) ? 100 * (b.vam / a.vam - 1) : null,
      cadence: finite(a.cadence) && finite(b.cadence) ? b.cadence - a.cadence : null });
  }
  return { km, sections, pairs, middle };
}

export function glucoseBySlope({ points, glucose_intervals = [] }) {
  const windows = new Map();
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1], b = points[i], dt = b.time - a.time;
    if (![a.time, b.time, a.distance, b.distance, a.altitude, b.altitude].every(finite)
      || dt <= 0 || dt > 30 || b.moving === false || b.distance <= a.distance) continue;
    for (let t = a.time; t < b.time;) {
      const start = Math.floor(t / 300) * 300, end = Math.min(b.time, start + 300);
      if (!windows.has(start)) windows.set(start, { seconds: 0, distance: 0, dz: 0, rise: 0, fall: 0 });
      const w = windows.get(start), fraction = (end - t) / dt;
      const dz = (b.altitude - a.altitude) * fraction;
      w.seconds += end - t;
      w.distance += (b.distance - a.distance) * fraction;
      w.dz += dz;
      w.rise += Math.max(0, dz);
      w.fall += Math.max(0, -dz);
      t = end;
    }
  }
  const groups = new Map();
  let index = 0;
  for (const [start, w] of windows) {
    if (w.seconds < 285 || w.distance < 100 || Math.min(w.rise, w.fall) > .25 * Math.max(w.rise, w.fall)) continue;
    while (index < glucose_intervals.length && glucose_intervals[index].end * 60 <= start) index++;
    let first, last, until = start;
    for (let j = index; j < glucose_intervals.length; j++) {
      const g = glucose_intervals[j];
      if (![g.start, g.end, g.mgdl].every(finite) || g.start * 60 > until + .001) break;
      if (g.end * 60 <= until) continue;
      first ??= g.mgdl;
      last = g.mgdl;
      until = g.end * 60;
      if (until >= start + 300 - .001) break;
    }
    if (until < start + 300 - .001) continue;
    const grade = w.dz * 100 / w.distance;
    const band = Math.sign(grade) * Math.floor((Math.abs(grade) + 1) / 2) * 2;
    if (!groups.has(band)) groups.set(band, []);
    groups.get(band).push(last - first);
  }
  return [...groups].sort(([a], [b]) => a - b);
}

export function renderComparisons(root, data, { element, panel, table, number, signed, scatter, speedLabel }) {
  const { km, sections, pairs, middle } = compareSections(data);
  const run = data.sport === 'run', unit = run ? 'pas/min' : 'tr/min';
  const cadence = run || data.sport === 'ride';
  const median = values => quartiles(values)[2];
  const range = p => `${number(p.from / 1000, 1)}–${number(p.to / 1000, 1)}`;
  const note = (card, text) => card.append(element('p', text, 'activity-analysis-note'));
  const heat = panel(root, 'Évolution kilomètre par kilomètre', 'Écarts par rapport à la médiane des kilomètres complets de chaque ligne. Orange : baisse ; bleu : hausse. La couleur ne juge pas la performance.');
  const metrics = [['heart', 'FC · bpm'], ...(cadence ? [['cadence', `Cadence · ${unit}`]] : []),
    ['glucose', 'Glycémie · mg/dL'], ['grade', 'Pente · %'], ['speed', 'Vitesse · km/h'], ['vam', 'VAM · m/h']];
  const heatRows = metrics.map(([key, label]) => {
    const base = median(km.filter(p => p.to - p.from === 1000).map(p => p[key]));
    const digits = ['speed', 'grade'].includes(key) ? 1 : 0;
    return [label, number(base, digits), ...km.map(p => {
      if (!finite(p[key]) || !finite(base)) return number(p[key], digits);
      const delta = p[key] - base;
      const scale = Math.abs(delta) / Math.max(1, Math.abs(base));
      const color = scale < .01 ? '#eff3f9' : delta < 0 ? (scale > .05 ? '#ffd3b2' : '#fff0df') : (scale > .05 ? '#bad8ff' : '#e4efff');
      return { text: `${number(p[key], digits)} (${signed(delta, 1)})`, color };
    })];
  });
  if (km.length) table(heat, ['Mesure', 'Médiane', ...km.map((p, i) => `Km ${i + 1}${p.to - p.from < 1000 ? '*' : ''}`)], heatRows);
  note(heat, '* Dernier km partiel. — : mesure absente ou couverture insuffisante (80 % minimum par capteur). Le relief peut expliquer une variation.');

  const match = panel(root, 'À cardio et pente comparables', 'Tronçons de 200 m des deux moitiés de distance, appariés une seule fois : ±5 bpm et ±1 point de pente. VAM nette sur montée régulière ≥ 3 %.');
  const climbs = pairs.filter(p => finite(p.vam));
  const changes = pairs.map(p => p.cadence).filter(finite);
  const result = (values, label, suffix) => values.length
    ? `${label} : ${signed(median(values), 1)} ${suffix} · ${values.length} paire(s)`
    : `${label} : aucune paire comparable`;
  match.append(element('strong', result(climbs.map(p => p.vam), 'Écart médian de VAM', '%'), 'activity-analysis-result'));
  if (cadence) note(match, result(changes, 'Écart médian de cadence', unit));
  const both = (a, b, digits = 0) => `${number(a, digits)} → ${number(b, digits)}`;
  if (pairs.length) table(match, ['Début → fin · km', 'Pente %', 'FC bpm', 'VAM m/h', 'Δ VAM %', ...(cadence ? [unit, 'Δ cadence'] : [])],
    [...pairs].sort((x, y) => (x.vam ?? Infinity) - (y.vam ?? Infinity)).map(({ a, b, vam, cadence: change }) => [
      `${range(a)} → ${range(b)}`, both(a.grade, b.grade, 1), both(a.heart, b.heart), both(a.vam, b.vam), signed(vam, 1),
      ...(cadence ? [both(a.cadence, b.cadence), signed(change, 1)] : []),
    ]));
  note(match, 'Les baisses de VAM apparaissent en premier. Ce sont des observations, pas une preuve de fatigue. Un tronçon doit durer au moins 30 s, dont 95 % en mouvement.');
  const gly = panel(root, 'La glycémie monte-t-elle avec la pente ?', 'Variation sur 5 min, par classe de pente moyenne de 2 points, sans combler les trous du capteur. La pente affichée est le centre de la classe (±1 point).');
  const groups = glucoseBySlope(data);
  if (groups.length) table(gly, ['Pente', 'Passages', 'En hausse', 'Stables', 'En baisse', 'Δ médian · mg/dL'],
    groups.map(([slope, values]) => [`${signed(slope)} %`, values.length, values.filter(v => v > 0).length,
      values.filter(v => !v).length, values.filter(v => v < 0).length, signed(median(values), 1)]));
  if (!groups.length) note(gly, 'Aucune fenêtre exploitable : il faut 5 min de glycémie continue et au moins 285 s en mouvement sur 100 m ou plus, sans changement marqué de sens de pente.');
  for (const direction of groups.length ? [1, -1] : []) {
    const band = groups.filter(([s, v]) => s * direction > 0 && v.length >= 3 && median(v) > 0)
      .sort(([a], [b]) => Math.abs(a) - Math.abs(b))[0];
    note(gly, `${direction > 0 ? 'Montée' : 'Descente'} : ${band ? `première classe avec hausse médiane sur au moins 3 passages : ${signed(band[0])} %` : 'aucune hausse médiane établie sur au moins 3 passages par classe'}.`);
  }
  note(gly, 'Le décalage du capteur et les apports alimentaires peuvent modifier ces écarts. Aucun seuil physiologique ne peut en être déduit.');
  if (!cadence) return;
  const valid = sections.filter(p => finite(p.cadence));
  const box = panel(root, 'Distribution de la cadence par cardio', 'Tronçons de 200 m · 4 observations minimum par boîte. Moustaches : minimum et maximum ; boîte : quartiles ; trait central : médiane.');
  const bands = new Map();
  for (const p of valid.filter(p => finite(p.heart))) {
    const band = Math.floor(p.heart / 10) * 10;
    if (!bands.has(band)) bands.set(band, []);
    bands.get(band).push(p.cadence);
  }
  const boxes = [...bands].sort(([a], [b]) => a - b).filter(([, v]) => v.length >= 4);
  if (boxes.length) {
    const [min, , , , max] = quartiles(boxes.flatMap(([, v]) => v));
    const pos = v => `${max === min ? 50 : 100 * (v - min) / (max - min)}%`;
    for (const [band, v] of boxes) {
      const [lo, q1, mid, q3, hi] = quartiles(v);
      const row = element('div', null, 'effort-box');
      const track = element('div');
      for (const [tag, a, b] of [['i', lo, hi], ['b', q1, q3], ['span', mid, mid]]) {
        const mark = element(tag);
        mark.style.left = pos(a);
        mark.style.width = `calc(${pos(b)} - ${pos(a)})`;
        track.append(mark);
      }
      row.append(element('span', `${band}–<${band + 10} bpm · n=${v.length}`), track,
        element('span', `${number(mid, 1)} ${unit} · ${number(lo)} à ${number(hi)}`));
      box.append(row);
    }
  } else note(box, 'Pas assez de tronçons avec cardio et cadence dans une même classe.');
  if (typeof Chart === 'undefined' || typeof lazyChart === 'undefined') {
    note(box, 'Nuages de points indisponibles : bibliothèque graphique non chargée.');
    return;
  }
  const grid = element('div', null, 'activity-analysis-grid');
  root.append(grid);
  for (const [key, label] of [['heart', 'FC (bpm)'], ['speed', run ? 'Allure (min/km)' : 'Vitesse (km/h)']]) {
    const points = valid.filter(p => finite(p[key])).map(p => ({ x: p[key], y: p.cadence, time: p.start / 60, progress: p.from / (middle * 2) }));
    scatter(grid, `${label} × cadence`, 'Densité des tronçons de 200 m. Le rouge indique la concentration maximale de ce graphique.', points, label, unit, run && key === 'speed', `cadence-${key}`);
  }
}
