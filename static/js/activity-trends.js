import { quartiles } from './activity-comparisons.js?v=2';

// Les coupures explicites séparent deux séries, même dans la même fenêtre.
export function timeBands(series, minutes) {
  const result = [];
  let bucket, first, last;
  let values = [];
  function flush() {
    if (!values.length) return;
    result.push({ x: (first + last) / 2, stats: quartiles(values), count: values.length });
    values = [];
  }
  for (const { x, y } of series) {
    if (!Number.isFinite(x) || !Number.isFinite(y) || (values.length && x < last)) {
      flush();
      if (result.at(-1)?.stats) result.push({ x: last, stats: null });
      if (!Number.isFinite(x) || !Number.isFinite(y)) continue;
    }
    const index = Math.floor(x / minutes);
    if (index !== bucket) flush();
    if (!values.length) first = x;
    bucket = index;
    last = x;
    values.push(y);
  }
  flush();
  return result;
}

export function trendDatasets(series, minutes, color) {
  const base = { parsing: false, borderColor: color, pointHoverRadius: 3, spanGaps: false, tension: 0 };
  if (!minutes) return [{ ...base, label: 'Mesure', data: series, borderWidth: 1.7, pointRadius: 0 }];
  const bands = timeBands(series, minutes);
  return ['Min', 'Max', 'Médiane'].map((label, i) => ({
    ...base, label, borderWidth: i === 2 ? 2.5 : 1,
    borderColor: i === 2 ? color : `${color}88`,
    backgroundColor: `${color}25`, fill: i === 1 ? 0 : false,
    pointRadius: i === 2 ? 2 : 1,
    data: bands.map(({ x, stats }) => ({ x, y: stats ? stats[[0, 4, 2][i]] : null })),
  }));
}
