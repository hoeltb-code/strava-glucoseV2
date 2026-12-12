import { test } from 'node:test';
import assert from 'node:assert/strict';
import { activityCardModels, galleryModels, renderActivityCard, renderPoster } from '../static/js/activity-cards-render.js';

function fixture(sport = 'run') {
  const points = [];
  for (let time = 0; time <= 3600; time += 10) {
    points.push({ time, distance: time * 3, altitude: 100 + time / 100, grade: 4, heart: time > 1800 ? 145 : 130, cadence: 80, speed: 3, moving: true });
  }
  return {
    sport, name: 'Sortie test', date: '01/01/2026', distance: 10800, duration: 3600, gain: 36,
    points, glucose: [{ x: 0, y: 120 }, { x: 20, y: null }, { x: 40, y: 140 }, { x: 60, y: 150 }],
    glucose_intervals: [{ start: 0, end: 15, mgdl: 120 }, { start: 45, end: 60, mgdl: 150 }],
    glucose_summary: { avg: 135, coverage_percent: 50 }, climbs: [],
  };
}

function recorder() {
  const texts = [], attributes = {}, dots = [];
  const context = new Proxy({
    measureText(text) {
      const size = Number(this.font?.match(/ ([\d.]+)px /)?.[1] ?? 28);
      return { width: text.length * size * .6, actualBoundingBoxAscent: size * .75, actualBoundingBoxDescent: size * .15 };
    },
    fillText(value, x, y) { texts.push({ value, x, y }); },
    arc(x, y) { dots.push({ x, y }); },
  }, { get: (target, key) => key in target ? target[key] : () => {} });
  return { texts, attributes, dots, canvas: {
    getContext: () => context,
    setAttribute(key, value) { attributes[key] = value; },
  } };
}

const artwork = { mascot: { complete: false }, triangles: { complete: false } };

test('public gallery omits health details, including split columns', () => {
  const data = fixture();
  const models = galleryModels(data, false);
  assert.ok(models.some(m => m.id === 'troncons'));
  for (const m of models) {
    const out = recorder();
    renderActivityCard(out.canvas, m, data, artwork);
    assert.doesNotMatch(out.texts.map(t => t.value).join(' '), /gly|cardia|bpm|mg\/dL/i);
  }
});

test('A/B poster and caption only include health metrics on request', () => {
  const data = fixture();
  const parts = activityCardModels(data)[1].analysis.splits.slice(0, 2);
  for (const health of [false, true]) {
    const out = recorder();
    const caption = renderPoster(out.canvas, data, parts, { height: 1080, health });
    assert.match(caption, /A  \/.*\nB  \//);
    assert.equal(caption.includes('mg/dL'), health);
    assert.equal(out.texts.some(t => t.value.includes('bpm')), health);
    assert.ok(out.texts.every(t => t.y > 0 && t.y < 1080));
  }
});

test('builds ten activity cards with split, cardio and glucose data', () => {
  const data = fixture(), cards = activityCardModels(data);
  assert.equal(cards.length, 10);
  assert.equal(new Set(cards.map(card => card.id)).size, 10);
  assert.equal(cards.find(card => card.type === 'splits').analysis.splits.length, 5);
  assert.equal(cards.find(card => card.type === 'drift').drift.change, 15);
  assert.equal(cards.find(card => card.type === 'glucose').summary.coverage_percent, 50);
  assert.equal(cards.find(card => card.type === 'glucose').series[1].y, null);
  for (const card of cards) {
    const output = recorder();
    renderActivityCard(output.canvas, card, data, artwork);
    assert.equal(output.canvas.width, 1080);
    assert.equal(output.canvas.height, 1350);
    assert.match(output.attributes['aria-label'], /Sortie test/);
    assert.ok(output.texts.some(entry => entry.value === 'RUNNING DATA PLAN'));
  }
});

test('shows missing data explicitly and changes the cadence card for ski', () => {
  const data = { sport: 'ski_alpine', points: [], glucose: [], glucose_intervals: [], climbs: [] };
  const cards = activityCardModels(data);
  assert.equal(cards.length, 10);
  assert.equal(cards[7].type, 'terrain');
  for (const id of ['troncons', 'derive', 'glycemie']) {
    const output = recorder();
    renderActivityCard(output.canvas, cards.find(card => card.id === id), data, artwork);
    assert.ok(output.texts.some(entry => /insuffisant|—/i.test(entry.value)));
  }
  assert.equal(activityCardModels(fixture('ride'))[7].unit, 'tr/min');
});

test('time series breaks at missing timestamps and long gaps', () => {
  const data = fixture();
  data.points = [
    { time: 0, altitude: 100 }, { time: 10, altitude: 110 },
    { time: null, altitude: 115 }, { time: 20, altitude: 120 }, { time: 70, altitude: 140 },
  ];
  const altitude = activityCardModels(data)[0].altitude;
  assert.equal(altitude.filter(point => point.y === null).length, 2);
});

test('scatter does not exaggerate floating-point noise around a constant speed', () => {
  const data = fixture();
  for (const point of data.points) point.distance += point.time % 20 ? 1e-10 : 0;
  const model = activityCardModels(data).find(card => card.type === 'scatter');
  const output = recorder();
  renderActivityCard(output.canvas, model, data, artwork);
  const xs = output.dots.map(point => point.x);
  assert.ok(xs.length > 10);
  assert.ok(Math.max(...xs) - Math.min(...xs) < 1);
});
