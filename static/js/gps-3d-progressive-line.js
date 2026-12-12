import {positionAtDistance, routeUpperBound} from './gps-3d-core.js?v=23';
import {createRoutePathCache} from './gps-3d-render-cache.js?v=1';

const CHUNK_SEGMENTS = 1024, MIN_VERTICES = 4096;

// Freeze completed geometry in separate overlays. Only the active part is
// uploaded again. Every original edge is preserved; adjacent parts share their
// endpoint, at the same altitude and with the same material/depth settings.
export function createProgressiveLine(adapter, line) {
  const cache = createRoutePathCache();
  let source = null, sourceAltitude, mapped, history = [], activePath = null, activeDistance, activeChunk, lastStyle = {};
  function attach(node, visible) { adapter.setOverlayAttached(node, visible); }
  function clearHistory() {
    for (const entry of history) entry.node.remove();
    history = [];
  }
  function styleNode(node, old, style) {
    for (const [key, value] of Object.entries(style)) {
      if (old[key] !== value) { node[key] = value; old[key] = value; }
    }
  }
  function update(route, distanceM, {visible = true, full = false, optimize = true, altitude, style = {}} = {}) {
    if (source !== route || sourceAltitude !== altitude || mapped?.length !== route.length) {
      clearHistory(); source = route; sourceAltitude = altitude;
      mapped = cache.get(route, null, altitude);
      activePath = null; activeDistance = undefined; activeChunk = undefined;
    }
    styleNode(line, lastStyle, style);
    if (!visible || route.length < 2) {
      attach(line, false);
      for (const entry of history) attach(entry.node, false);
      return {verticesUploaded: 0, activeVertices: 0, historyParts: 0};
    }
    let verticesUploaded = 0;
    const segmented = optimize && !full && route.length > MIN_VERTICES;
    const head = segmented ? positionAtDistance(route, distanceM) : null;
    const total = route.at(-1).distanceM;
    const headIndex = !segmented || distanceM <= 0 ? 0 : distanceM >= total ? route.length - 2 : head.index;
    const complete = segmented ? Math.floor(Math.max(0, headIndex) / CHUNK_SEGMENTS) : 0;
    for (let index = 0; index < complete; index++) {
      let entry = history[index];
      if (!entry) {
        const node = new adapter.lib.Polyline3DElement({altitudeMode: 'RELATIVE_TO_GROUND', drawsOccludedSegments: false, geodesic: true, ...style});
        const start = index * CHUNK_SEGMENTS;
        const path = mapped.slice(start, start + CHUNK_SEGMENTS + 1);
        node.path = path;
        entry = {node, style: {...style}, path}; history[index] = entry;
        verticesUploaded += path.length;
      }
      styleNode(entry.node, entry.style, style);
      attach(entry.node, true);
    }
    for (let index = complete; index < history.length; index++) attach(history[index].node, false);
    if (!segmented) {
      const path = cache.get(route, full ? null : distanceM, altitude);
      if (activePath !== path) { line.path = path; activePath = path; verticesUploaded += path.length; }
      activeDistance = undefined; activeChunk = undefined;
    } else if (activeDistance !== distanceM || activeChunk !== complete) {
      const path = mapped.slice(complete * CHUNK_SEGMENTS, routeUpperBound(route, distanceM));
      path.push(altitude === undefined ? {lat: head.lat, lng: head.lng} : {lat: head.lat, lng: head.lng, altitude});
      line.path = path; activePath = path; activeDistance = distanceM; activeChunk = complete;
      verticesUploaded += path.length;
    }
    attach(line, activePath.length >= 2);
    return {verticesUploaded, activeVertices: activePath.length, historyParts: complete};
  }
  return {update, dispose() {clearHistory(); line.remove();}, hide() {attach(line, false); for (const entry of history) attach(entry.node, false);}};
}

export function beginProgressiveFrame(adapter) {
  for (const entry of adapter.progressiveLines?.values() || []) entry.used = false;
}

export function renderProgressiveLine(adapter, line, route, distanceM, {refresh = true, ...options} = {}) {
  if (!line) return;
  adapter.progressiveLines ||= new Map();
  let entry = adapter.progressiveLines.get(line);
  if (!entry) { entry = {controller: createProgressiveLine(adapter, line)}; adapter.progressiveLines.set(line, entry); }
  entry.used = true;
  if (refresh || !entry.initialized || entry.hidden || options.visible === false) {
    entry.stats = entry.controller.update(route, distanceM, options); entry.initialized = true;
    entry.hidden = options.visible === false;
  }
  return entry.stats;
}

export function endProgressiveFrame(adapter) {
  for (const entry of adapter.progressiveLines?.values() || []) if (!entry.used) {entry.controller.hide(); entry.hidden = true;}
}
