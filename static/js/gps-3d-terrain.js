// Only rendering uses these copies. Original elevations, cumulative distances,
// metrics and camera plans continue to use the imported GPX arrays.
export function terrainSamples(points, spacingM = 30) {
  const samples = [];
  for (let index = 0; index < points.length; index++) {
    const point = points[index], previous = points[index - 1];
    if (previous) {
      const count = Math.ceil((point.distanceM - previous.distanceM) / spacingM);
      for (let step = 1; step < count; step++) {
        const ratio = step / count;
        samples.push({lat: previous.lat + (point.lat - previous.lat) * ratio, lng: previous.lng + (point.lng - previous.lng) * ratio,
          altitude: previous.altitude + (point.altitude - previous.altitude) * ratio,
          distanceM: previous.distanceM + (point.distanceM - previous.distanceM) * ratio});
      }
    }
    samples.push(point);
  }
  return samples;
}

export function createTraceTerrainCache(loadElevations, changed = () => {}) {
  const routes = new WeakMap();
  function request(points) {
    let entry = routes.get(points);
    if (entry) return entry;
    entry = {status: 'loading', points: null, error: null};
    routes.set(points, entry);
    entry.promise = (async () => {
      try {
        const samples = terrainSamples(points), corrected = [];
        for (let start = 0; start < samples.length; start += 512) {
          const batch = samples.slice(start, start + 512);
          const elevations = await loadElevations(batch.map(({lat, lng}) => ({lat, lng})));
          if (elevations.length !== batch.length || elevations.some(height => !Number.isFinite(height))) throw Error('Altitudes du terrain absentes ou incomplètes.');
          corrected.push(...batch.map((point, index) => ({...point, altitude: Math.max(point.altitude, elevations[index])})));
        }
        entry.points = corrected; entry.status = 'ready'; changed();
        return corrected;
      } catch (error) {
        entry.error = error; entry.status = 'error'; changed(); throw error;
      }
    })();
    // Preview reports errors through its status panel. Exports await the same
    // promise and refuse to capture an uncorrected route when Elevation fails.
    entry.promise.catch(() => {});
    return entry;
  }
  return {request, status: points => routes.get(points)?.status || 'idle', retry: points => routes.delete(points), wait: points => request(points).promise};
}
