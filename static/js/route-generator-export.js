const namespace = 'http://www.topografix.com/GPX/1/1';

function elevatedCoordinates(route) {
  let index = 1;
  const profile = route.profile;
  return route.geometry.coordinates.map((point, i) => {
    const distance = route.distances_m[i];
    while (index < profile.length - 1 && profile[index].distance_m < distance) index++;
    const before = profile[index - 1], after = profile[index];
    const fraction = Math.max(0, Math.min(1, (distance - before.distance_m) / (after.distance_m - before.distance_m || 1)));
    return [point[0], point[1], before.altitude + fraction * (after.altitude - before.altitude)];
  });
}

export function routeGeoJson(route) {
  return {
    type: 'FeatureCollection', features: [
      {type: 'Feature', geometry: {type: 'LineString', coordinates: elevatedCoordinates(route)},
        properties: {name: route.name, source: route.source, warnings: route.warnings, metrics: route.metrics,
          elevation: 'RGE ALTI, échantillonnage 50 m et interpolation sur la géométrie originale', score: route.score}},
      ...[{...route.start, category: 'Départ'}, {...route.end, category: 'Arrivée'}, ...route.pois].map(point => ({
        type: 'Feature', geometry: {type: 'Point', coordinates: [point.lon, point.lat]},
        properties: {name: point.name, category: point.category, source: route.source},
      })),
    ],
  };
}

export function routeGpx(route) {
  const doc = document.implementation.createDocument(namespace, 'gpx');
  const root = doc.documentElement;
  root.setAttribute('version', '1.1');
  root.setAttribute('creator', 'RunningDataTech Route Generator');
  function append(parent, name, value) {
    const node = doc.createElementNS(namespace, name);
    if (value !== undefined) node.textContent = String(value);
    parent.append(node);
    return node;
  }
  const metadata = append(root, 'metadata');
  append(metadata, 'name', route.name);
  append(metadata, 'desc', `${route.source}. ${route.warnings.join(' ')} Altitudes RGE ALTI rééchantillonnées et interpolées.`);
  for (const point of [{...route.start, category: 'Départ'}, {...route.end, category: 'Arrivée'}, ...route.pois]) {
    const waypoint = append(root, 'wpt');
    waypoint.setAttribute('lat', point.lat.toFixed(7));
    waypoint.setAttribute('lon', point.lon.toFixed(7));
    append(waypoint, 'name', point.name);
    append(waypoint, 'type', point.category || 'POI');
  }
  const track = append(root, 'trk');
  append(track, 'name', route.name);
  const segment = append(track, 'trkseg');
  for (const [lon, lat, altitude] of elevatedCoordinates(route)) {
    const point = append(segment, 'trkpt');
    point.setAttribute('lat', lat.toFixed(7));
    point.setAttribute('lon', lon.toFixed(7));
    append(point, 'ele', altitude.toFixed(2));
  }
  return '<?xml version="1.0" encoding="UTF-8"?>\n' + new XMLSerializer().serializeToString(doc);
}

export function routeFilename(route, extension) {
  const stem = route.start.name + '_' + route.end.name;
  const clean = stem.normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-zA-Z0-9_-]+/g, '_').slice(0, 90);
  return `RDT_${clean}_${route.metrics.distance_km.toFixed(1)}km_${Math.round(route.metrics.gain_m)}Dplus.${extension}`;
}
