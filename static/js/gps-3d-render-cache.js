import {positionAtDistance, routeUpperBound} from './gps-3d-core.js?v=23';
import {traceMapPosition} from './gps-3d-altitude.js?v=2';

// Normalized route arrays are replaced on import/reversal/edit. Weak keys keep
// this render-only cache out of saved projects and let old routes be collected.
// Keep every original vertex and the exact interpolated endpoint. Do not split
// the polyline: caps, joins, depth and transparency keep the existing rendering.
export function createRoutePathCache() {
  const routes = new WeakMap(), empty = [];
  return {
    get(route, distanceM = null, altitude, altitudeMode = 'RELATIVE_TO_GROUND', altitudeOffsetM = 0) {
      if (!route?.length) return empty;
      let variants = routes.get(route);
      if (!variants) { variants = new Map(); routes.set(route, variants); }
      const key = `${altitudeMode}|${altitude ?? 'surface'}|${altitudeOffsetM}`;
      let entry = variants.get(key);
      const mapPoint = point => traceMapPosition(point, altitudeMode, altitude, altitudeOffsetM);
      if (!entry || entry.length !== route.length) {
        entry = {length: route.length, mapped: route.map(mapPoint), distanceM: undefined, path: null};
        variants.set(key, entry);
      }
      // null means the original complete route, without an extra head vertex.
      if (distanceM === null) return entry.mapped;
      if (entry.distanceM === distanceM && entry.path) return entry.path;
      const head = positionAtDistance(route, distanceM);
      entry.path = entry.mapped.slice(0, routeUpperBound(route, distanceM));
      entry.path.push(mapPoint(head));
      entry.distanceM = distanceM;
      return entry.path;
    },
  };
}
