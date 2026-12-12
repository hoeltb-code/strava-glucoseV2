import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
import { test } from 'node:test';
import assert from 'node:assert/strict';

const script = readFileSync(new URL('../static/js/activity-story.js', import.meta.url), 'utf8');

function setup(search = '', hash = '') {
  let plugin, ready, scrolled;
  const Chart = { instances: {}, register(value) { plugin = value; } };
  const window = {
    location: { search, hash },
    addEventListener(event, callback) { if (event === 'DOMContentLoaded') ready = callback; }
  };
  const chapter = { open: false };
  const document = { querySelectorAll: () => [], getElementById(id) { return { closest: () => chapter, scrollIntoView() { scrolled = id; } }; } };
  runInNewContext(script, { window, document, Chart, URLSearchParams });
  return { plugin, ready, chapter, getScrolled: () => scrolled };
}

test('legacy tab scrolls to the corresponding section unless a fragment is present', () => {
  const legacy = setup('?tab=glycemia');
  legacy.ready();
  assert.equal(legacy.getScrolled(), 'activity-glycemia');
  const fragment = setup('?tab=glycemia', '#activity-splits');
  fragment.ready();
  assert.equal(fragment.chapter.open, true);
  assert.equal(fragment.getScrolled(), 'activity-splits');
  assert.equal(setup('?tab=unknown').ready, undefined);
});

test('distance profiles share the active point and clear it on mouseout', () => {
  const { plugin } = setup();
  function chart(id) {
    return {
      canvas: { id }, active: [{ datasetIndex: 0, index: 1 }],
      getActiveElements() { return this.active; },
      getDatasetMeta() { return { data: [{ x: 1, y: 1 }, { x: 2, y: 2 }] }; },
      setActiveElements(active) { this.active = active; },
      tooltip: { setActiveElements() {} },
      update() {}
    };
  }
  const source = chart('overviewAltitudeChart');
  const target = chart('glucoseElevationProfile');
  target.active = [];
  plugin.afterInit(source);
  plugin.afterInit(target);
  plugin.afterEvent(source, { event: { type: 'mousemove' } });
  assert.equal(target.$activityCursorIndex, 1);
  assert.equal(target.active[0].index, 1);
  plugin.afterEvent(source, { event: { type: 'mouseout' } });
  assert.equal(target.$activityCursorIndex, null);
  assert.equal(target.active.length, 0);
});
