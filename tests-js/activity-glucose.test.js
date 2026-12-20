import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

test('activity chart identifies generated estimates and preserves recorded markers', () => {
  const points = [{x: 0, y: 100, estimated: false}, {x: 1, y: 120, estimated: true},
    {x: 2, y: 150, estimated: false}];
  const canvas = {};
  let config;
  vm.runInNewContext(fs.readFileSync(new URL('../static/js/activity-glucose.js', import.meta.url), 'utf8'), {
    document: {getElementById: id => id === 'glucoseActivityChart' ? canvas : {textContent: JSON.stringify(points)}},
    Chart: {}, lazyChart: (target, value) => { assert.equal(target, canvas); config = value; },
  });
  const dataset = config.data.datasets[0];
  assert.equal(dataset.data.length, 3);
  assert.equal(dataset.pointRadius({raw: points[0]}), 2);
  assert.equal(dataset.pointRadius({raw: points[1]}), 0);
  const label = config.options.plugins.tooltip.callbacks.label;
  assert.match(label({parsed: {y: 120}, raw: points[1]}), /Estimation/);
  assert.match(label({parsed: {y: 100}, raw: points[0]}), /Mesure enregistrée/);
});
