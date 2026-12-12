// CPU-only geometry benchmark. Does not measure Google tiles, Chrome raster,
// screenshot encoding, disk I/O or complete export speed.
import {performance} from 'node:perf_hooks';
import assert from 'node:assert/strict';
import {positionAtDistance} from '../static/js/gps-3d-core.js';
import {createRoutePathCache} from '../static/js/gps-3d-render-cache.js';

const vertices = 65642, frames = 120, rounds = 3;
const routes = Array.from({length: 4}, (_, runner) => Array.from({length: vertices}, (_, i) => ({lat: 45 + i / 1e6, lng: 6 + Math.sin(i / 200) / 100 + runner / 10000, distanceM: i * 2.5})));
const legacyPath = (route, distance, altitude) => [...route.filter(point => point.distanceM <= distance), positionAtDistance(route, distance)].map(point => ({lat: point.lat, lng: point.lng, altitude}));
for (const [index, route] of routes.entries()) {
  const cache = createRoutePathCache();
  for (const fraction of [0, .25, .75, 1, .2]) {
    const distance = route.at(-1).distanceM * fraction;
    assert.deepEqual(cache.get(route, distance, 2 + index * .4), legacyPath(route, distance, 2 + index * .4));
  }
}
let checksum = 0;
function measure(count, optimized) {
  const cache = createRoutePathCache(), start = performance.now();
  for (let frame = 0; frame < frames; frame++) {
    for (let runner = 0; runner < count; runner++) {
      const route = routes[runner], distance = route.at(-1).distanceM * frame / (frames - 1) * (1 - runner * .05);
      const path = optimized ? cache.get(route, distance, 2 + runner * .4) : legacyPath(route, distance, 2 + runner * .4);
      checksum += path.length + path.at(-1).lat;
    }
  }
  return performance.now() - start;
}
const median = values => values.sort((a, b) => a - b)[Math.floor(values.length / 2)];
const results = [];
for (const runners of [1, 4]) {
  const before = [], after = [];
  // Alternate order to reduce JIT/GC ordering bias. New caches include setup.
  for (let trial = 0; trial < rounds; trial++) {
    if (trial % 2) { after.push(measure(runners, true)); before.push(measure(runners, false)); }
    else { before.push(measure(runners, false)); after.push(measure(runners, true)); }
  }
  const beforeMs = median(before), afterMs = median(after);
  results.push({runners, verticesPerRunner: vertices, frames, beforeMs: Math.round(beforeMs), afterMs: Math.round(afterMs), cpuGeometrySpeedup: Number((beforeMs / afterMs).toFixed(2))});
}
console.log(JSON.stringify({scope: 'Geometry preparation only; not end-to-end capture FPS', results, checksum}, null, 2));
