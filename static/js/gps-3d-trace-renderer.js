import {positionAtDistance, routeUpperBound, routeLowerBound, clamp} from './gps-3d-core.js?v=23';
import {createProgressiveLine} from './gps-3d-progressive-line.js?v=4';
import {traceAltitudeOptions, traceMapPosition} from './gps-3d-altitude.js?v=2';
import {traceTracks, traceColor, resolvedTraceStyle, traceLayers, rgba, traceHeadColor, cometLength, neonIntensity, traceHeadMetrics} from './gps-3d-trace-appearance.js?v=6';

export function traceSection(points, startM, endM) {
  if (points.length < 2 || endM <= startM) return [];
  const total = points.at(-1).distanceM;
  const start = clamp(startM, 0, total), end = clamp(endM, 0, total);
  if (end <= start) return [];
  return [{...positionAtDistance(points, start), distanceM: start}, ...points.slice(routeUpperBound(points, start), routeLowerBound(points, end)), {...positionAtDistance(points, end), distanceM: end}];
}
export function traceRenderStates(project, state) {
  return traceTracks(project).map(track => {
    const common = {track, style: resolvedTraceStyle(project, track.id), color: traceColor(track), width: project.route.style.strokeWidth, opacity: 1, ...traceAltitudeOptions(project, track.coordinates)};
    if (state.raceState) {
      const entry = state.raceState.runners.find(entry => entry.runner.id === track.id);
      return {...common, distance: Number(entry?.sample?.routeDistanceM) || 0, visible: !!entry?.sample && (state.raceState.started || project.route.fullTraceVisible === true), full: project.route.fullTraceVisible === true};
    }
    if (project.route.mode === 'triathlon' || project.route.mode === 'trail-train') {
      const segment = state.visibleSegments?.[track.index];
      // Preserve the current reduction in width on completed disciplines.
      const completed = segment && state.distance > segment.endDistanceM + .1;
      return {...common, width: (common.width + track.index) / (completed ? 2 : 1), distance: segment?.localDistanceM || 0, visible: (segment?.points?.length || 0) >= 2,
        full: project.route.mode === 'trail-train' && state.routeDisplayDistance === null};
    }
    if (track.comparison) return {...common, width: track.model.strokeWidth, opacity: track.model.opacityPercent / 100, distance: state.comparisonDistance, visible: state.comparisonVisible?.length >= 2, full: state.comparisonDisplayDistance === null};
    return {...common, distance: state.distance, visible: state.visible?.length >= 2, full: state.routeDisplayDistance === null};
  });
}
function hideLine(adapter, line, raceEntry) {
  if (!line) return;
  if (raceEntry) {raceEntry.progressive.hide(); raceEntry.lastUpdate = 0;}
  const progressive = adapter.progressiveLines?.get(line);
  if (progressive) {progressive.controller.hide(); progressive.hidden = true;}
  adapter.setOverlayAttached(line, false);
}
function legacyParts(adapter, track, mode) {
  if (mode === 'runners') {const entry = adapter.raceNodes?.get(track.id); return {lines: [entry?.line], head: entry?.head, raceEntry: entry};}
  if (mode === 'triathlon' || mode === 'trail-train') {const entry = adapter.triathlonRoutes?.[track.index]; return {lines: [entry?.route, entry?.gloss], head: null};}
  if (track.comparison) return {lines: [adapter.comparisonRoute], head: null};
  return {lines: [adapter.route, adapter.routeGloss], head: adapter.head};
}
export function renderTraceStyles(adapter, project, state, {playing = false, activeIndex = 0} = {}) {
  if (!adapter.lib?.Polyline3DElement) return;
  adapter.traceStyleNodes ||= new Map();
  const frames = traceRenderStates(project, state);
  const live = new Set(frames.filter(frame => frame.style !== 'classic').map(frame => frame.track.id));
  for (const [id, entry] of adapter.traceStyleNodes) if (!live.has(id)) {
    entry.layers.forEach(layer => layer.controller.dispose()); entry.trail.forEach(node => node.remove()); adapter.traceStyleNodes.delete(id);
  }
  for (const frame of frames) {
    const {track, style, color, opacity, visible, full, distance, altitudeMode, altitude, altitudeOffsetM} = frame;
    const renderPoints = adapter.traceRenderPoints?.(project, track.coordinates) || track.coordinates;
    let {width} = frame;
    const legacy = legacyParts(adapter, track, project.route.mode);
    if (['triathlon', 'trail-train'].includes(project.route.mode)) width = legacy.lines[0]?.strokeWidth ?? width;
    // Runner heads use cached properties in their original renderer.
    if (legacy.raceEntry && legacy.head) {
      if (style === 'classic' && legacy.raceEntry.traceStyled) {legacy.head.strokeColor = traceHeadColor(project, color); legacy.head.strokeWidth = traceHeadMetrics(project, state.camera?.range, width).strokeWidth;}
      legacy.raceEntry.traceStyled = style !== 'classic';
    }
    if (style === 'classic') continue;
    for (const line of legacy.lines) hideLine(adapter, line, legacy.raceEntry);
    if ((!track.comparison && !['triathlon', 'trail-train', 'runners'].includes(project.route.mode)) || (['triathlon', 'trail-train'].includes(project.route.mode) && track.index === activeIndex)) {
      if (adapter.routeGlint) adapter.routeGlint.style.display = 'none';
      legacy.head ||= adapter.head;
    }
    if (legacy.head) {
      legacy.head.strokeColor = traceHeadColor(project, color);
      legacy.head.strokeWidth = traceHeadMetrics(project, state.camera?.range, width, style).strokeWidth;
    }
    let entry = adapter.traceStyleNodes.get(track.id);
    if (entry && entry.style !== style) {
      entry.layers.forEach(layer => layer.controller.dispose()); entry.trail.forEach(node => node.remove()); entry = null;
    }
    const layers = traceLayers(style, color, width, opacity, neonIntensity(project));
    if (!entry) {
      const create = zIndex => new adapter.lib.Polyline3DElement({altitudeMode, drawsOccludedSegments: false, geodesic: true, zIndex});
      entry = {style, layers: layers.map((_, index) => {const line = create(4 + index); return {line, controller: createProgressiveLine(adapter, line)};}), trail: style === 'comet' ? Array.from({length: 8}, (_, index) => create(5 + index)) : []};
      adapter.traceStyleNodes.set(track.id, entry);
    }
    const now = performance.now(), refresh = !playing || !entry.updatedAt || now - entry.updatedAt >= 50 || entry.altitudeMode !== altitudeMode || entry.altitudeOffsetM !== altitudeOffsetM || entry.renderPoints !== renderPoints;
    if (!refresh && entry.visible === visible) continue;
    entry.updatedAt = now; entry.visible = visible; entry.altitudeMode = altitudeMode; entry.altitudeOffsetM = altitudeOffsetM; entry.renderPoints = renderPoints;
    entry.layers.forEach((layer, index) => layer.controller.update(renderPoints, distance, {
      visible, full, altitudeMode, altitude, altitudeOffsetM, optimize: project.route.longTraceOptimization !== false, style: {...layers[index], zIndex: 4 + index},
    }));
    if (style === 'comet') {
      const length = Math.min(cometLength(project), track.coordinates.at(-1)?.distanceM || 0);
      const key = [distance, visible, color, width, opacity, length, altitudeMode, altitudeOffsetM].join('|');
      const changed = entry.trailKey !== key || entry.source !== renderPoints;
      entry.trailKey = key; entry.source = renderPoints;
      for (const [index, node] of entry.trail.entries()) {
        node.altitudeMode = altitudeMode;
        const start = Math.max(0, distance - length + length * index / 8), end = Math.max(0, distance - length + length * (index + 1) / 8);
        const show = visible && end > start;
        if (changed && show) {
          node.path = traceSection(renderPoints, start, end).map(point => traceMapPosition(point, altitudeMode, altitude, altitudeOffsetM));
          node.strokeColor = rgba(color, (.25 + .75 * (index + 1) / 8) * opacity);
          node.strokeWidth = width * (.8 + 1.2 * (index + 1) / 8);
        }
        adapter.setOverlayAttached(node, show);
      }
    }
  }
}

// The 2D fallback shares the palettes, distance slices and layer dimensions.
// It remains a flat map; geographic projection and terrain belong to Google 3D.
export function drawCanvasTrace(context, frame, project, projectPoint) {
  const {track, style, color, width, opacity, visible, full, distance} = frame;
  if (!visible) return;
  const path = full ? track.coordinates : traceSection(track.coordinates, 0, distance);
  function stroke(points, layer) {
    if (points.length < 2) return;
    context.beginPath();
    points.forEach((point, index) => {const [x, y] = projectPoint(point); if (index) context.lineTo(x, y); else context.moveTo(x, y);});
    context.lineCap = 'round'; context.lineJoin = 'round';
    if (layer.outerWidth) {context.strokeStyle = layer.outerColor; context.lineWidth = layer.strokeWidth * (1 + layer.outerWidth * 2); context.stroke();}
    context.strokeStyle = layer.strokeColor; context.lineWidth = layer.strokeWidth; context.stroke();
  }
  for (const layer of traceLayers(style, color, width, opacity, neonIntensity(project))) stroke(path, layer);
  if (style === 'comet') {
    const length = Math.min(cometLength(project), track.coordinates.at(-1)?.distanceM || 0);
    for (let index = 0; index < 8; index++) stroke(traceSection(track.coordinates, Math.max(0, distance - length + length * index / 8), Math.max(0, distance - length + length * (index + 1) / 8)), {
      strokeColor: rgba(color, (.25 + .75 * (index + 1) / 8) * opacity), strokeWidth: width * (.8 + 1.2 * (index + 1) / 8),
    });
  }
}
