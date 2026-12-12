import { analyzeActivity } from './activity-analysis-data.js?v=4';

export function initExplorer(data, analysis, { element, number, speedLabel }) {
  const root = document.getElementById('explorer');
  const plot = root.querySelector('#exp-plot');
  const values = root.querySelector('#exp-values');
  const pin = root.querySelector('#exp-pin');
  const [left, right] = root.querySelectorAll('input');
  const length = analysis.splits.at(-1)?.to;
  if (!length || !analysis.splits.some(p => p.seconds)) {
    root.replaceChildren(element('h2', 'Explorateur de parcours'), element('p', 'Distance ou temps insuffisants pour explorer le parcours.'));
    root.firstChild.id = 'review-title';
    return;
  }
  const finite = Number.isFinite;
  const km = m => number(m / 1000, length < 1000 ? 3 : 2);
  const bins = analyzeActivity(data, 240).splits;
  const lanes = [];
  for (const [key, label, color, digits] of [
    ['altitude', 'Altitude · m', '#315fc3', 0],
    ['speed', 'Vitesse · km/h', '#007e90', 1],
    ['heart', 'Cardio · bpm', '#bc4968', 0],
    ['glucose', 'Glycémie · mg/dL', '#7451b7', 0],
  ]) {
    const series = bins.map(p => p.distance >= .95 * (p.to - p.from) ? p[key] : null);
    const valid = series.filter(finite);
    if (!valid.length) continue;
    const low = Math.min(...valid), high = Math.max(...valid);
    const lane = element('div', null, 'exp-lane');
    lane.style.color = color;
    const caption = element('div', label), readout = element('span');
    const scale = `${number(low, digits)} – ${number(high, digits)}`;
    caption.append(readout);
    lanes.push(index => { readout.textContent = index == null ? scale : number(series[index], digits); });
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('viewBox', `0 0 ${bins.length} 100`);
    svg.setAttribute('preserveAspectRatio', 'none');
    svg.setAttribute('aria-hidden', 'true');
    let line = '', area = '', start = null;
    series.forEach((v, i) => {
      if (!finite(v)) return;
      const y = high === low ? 50 : 94 - 88 * (v - low) / (high - low);
      if (start === null) start = i;
      line += `${i === start ? 'M' : 'L'}${i + .5} ${y} `;
      if (!finite(series[i + 1])) {
        line += `H${i + 1}`;
        area += `${line} V100 H${start} Z `;
        const path = document.createElementNS(svg.namespaceURI, 'path');
        path.setAttribute('d', line);
        path.setAttribute('vector-effect', 'non-scaling-stroke');
        svg.append(path);
        start = null;
        line = '';
      }
    });
    const fill = document.createElementNS(svg.namespaceURI, 'path');
    fill.setAttribute('d', area);
    fill.setAttribute('class', 'exp-fill');
    svg.prepend(fill);
    lane.append(caption, svg);
    plot.append(lane);
  }
  const axis = root.querySelector('#exp-axis');
  for (let i = 0; i <= 4; i++) axis.append(element('span', `${km(length * i / 4)} km`));
  const band = element('div', null, 'exp-band'), marker = element('div', null, 'exp-marker');
  const cursor = element('div', null, 'exp-cursor');
  plot.append(band, marker, cursor);
  marker.hidden = cursor.hidden = true;
  let reference, current, anchor = null;
  const bounds = p => `${km(p.from)} → ${km(p.to)} km`;
  const time = p => {
    const s = Math.round(p.seconds);
    return s ? `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}` : '—';
  };
  const run = data.sport === 'run';
  const metrics = [
    ['Distance couverte', p => `${km(p.distance)} km`],
    ['Temps · min:s', time],
    [run ? 'Allure' : 'Vitesse', p => speedLabel(p.speed, run)],
    ['D+ / D− · m', p => p.altitudeTime ? `+${number(p.gain)} / −${number(p.loss)}` : '—'],
    ['FC · bpm', p => number(p.heart)],
    [run ? 'Pas/min' : 'Tr/min', p => number(p.cadence), 'cadence'],
    ['Puissance · W', p => number(p.power), 'power'],
    ['Glycémie · mg/dL', p => number(p.glucose), 'glucose'],
    ['Couverture CGM', p => p.seconds ? `${number(100 * (p.glucoseTime || 0) / p.seconds)} %` : '—', 'glucose'],
  ].filter(([, , key]) => !key || analysis.splits.some(p => finite(p[key])));

  function display() {
    root.dispatchEvent(new CustomEvent('activity-selection', { detail: { current, reference } }));
    const table = element('table');
    const add = (label, format, tag = 'td') => {
      const tr = element('tr');
      tr.append(element('th', label));
      if (reference) tr.append(element(tag, format(reference)));
      tr.append(element(tag, format(current)));
      table.append(tr);
    };
    add('Mesures', p => p === reference ? 'A' : reference ? 'B' : 'Sélection', 'th');
    for (const [label, format] of metrics) add(label, format);
    values.replaceChildren(element('strong', `${reference ? 'B · ' : ''}${bounds(current)}`), table);
    pin.disabled = !current.seconds && !reference;
    if (current.distance < .95 * (current.to - current.from)) values.append(element('small', 'Trace incomplète : seules les portions enregistrées sont comptées.'));
    if (reference) values.prepend(element('strong', `A · ${bounds(reference)}`));
  }
  function select(from, to) {
    left.value = from;
    right.value = to;
    band.style.left = `${from / 10}%`;
    band.style.width = `${(to - from) / 10}%`;
    band.hidden = from === 0 && to === 1000;
    for (const input of [left, right]) {
      const text = `${km(length * input.valueAsNumber / 1000)} km`;
      input.previousElementSibling.textContent = text;
      input.setAttribute('aria-valuetext', text);
    }
    current = analyzeActivity(data, 1, { from: length * from / 1000, to: length * to / 1000 }).splits[0];
    display();
  }
  pin.onclick = () => {
    reference = reference ? null : { ...current };
    marker.hidden = !reference;
    marker.style.left = band.style.left;
    marker.style.width = band.style.width;
    pin.textContent = reference ? 'Effacer la référence A' : 'Garder comme référence A';
    root.querySelector('#exp-hint').textContent = reference
      ? 'Modifie B avec les curseurs ou sur le graphique. A reste fixe.'
      : 'Garde une référence, puis sélectionne une autre portion pour comparer.';
    display();
  };
  left.oninput = () => select(Math.min(left.valueAsNumber, right.valueAsNumber - 1), right.valueAsNumber);
  right.oninput = () => select(left.valueAsNumber, Math.max(left.valueAsNumber + 1, right.valueAsNumber));
  for (const button of root.querySelectorAll('[data-range]')) {
    button.onclick = () => select(button.dataset.range === 'last' ? 500 : 0, button.dataset.range === 'first' ? 500 : 1000);
  }
  const position = e => {
    const rect = plot.getBoundingClientRect();
    return Math.round(1000 * Math.min(1, Math.max(0, (e.clientX - rect.left) / rect.width)));
  };
  plot.onpointerdown = e => {
    if (!e.isPrimary || e.button !== 0) return;
    anchor = position(e);
    plot.setPointerCapture(e.pointerId);
  };
  plot.onpointermove = e => {
    if (!e.isPrimary) return;
    const pos = position(e);
    cursor.hidden = false;
    cursor.style.left = `${pos / 10}%`;
    lanes.forEach(update => update(Math.min(bins.length - 1, Math.floor(pos * bins.length / 1000))));
    if (anchor !== null && anchor !== pos) {
      band.hidden = false;
      band.style.left = `${Math.min(anchor, pos) / 10}%`;
      band.style.width = `${Math.abs(anchor - pos) / 10}%`;
    }
  };
  plot.onpointerup = e => {
    if (!e.isPrimary || anchor === null) return;
    const pos = position(e);
    if (pos !== anchor) select(Math.min(anchor, pos), Math.max(anchor, pos));
    else select(left.valueAsNumber, right.valueAsNumber);
    anchor = null;
  };
  plot.onpointercancel = () => { anchor = null; select(left.valueAsNumber, right.valueAsNumber); };
  plot.onpointerleave = () => { cursor.hidden = true; lanes.forEach(update => update(null)); };
  lanes.forEach(update => update(null));
  select(0, 1000);
}
