import test from 'node:test';
import assert from 'node:assert/strict';
import {routeGeoJson, routeFilename} from '../static/js/route-generator-export.js';
import {outingTimes} from '../static/js/route-generator-schedule.js';

const route = {
  name: 'Annecy & crêtes → Rumilly', source: 'IGN + OpenStreetMap', warnings: ['Praticabilité à vérifier'],
  geometry: {type: 'LineString', coordinates: [[6, 45], [6.001, 45], [6.002, 45]]},
  distances_m: [0, 50, 100],
  profile: [{distance_m: 0, altitude: 400}, {distance_m: 100, altitude: 500}],
  start: {name: 'Annecy', lat: 45, lon: 6}, end: {name: 'Rumilly', lat: 45, lon: 6.002},
  pois: [{name: 'Crêtes', category: 'peak', lon: 6.001, lat: 45}],
  metrics: {distance_km: 24.3, gain_m: 870.25}, score: 50,
};

test('GeoJSON preserves original geometry and interpolates elevation without fictitious times', () => {
  const output = routeGeoJson(route);
  assert.deepEqual(output.features[0].geometry.coordinates, [[6, 45, 400], [6.001, 45, 450], [6.002, 45, 500]]);
  assert.equal(output.features.length, 4);
  assert.deepEqual(output.features[1].geometry.coordinates, [6, 45]);
  assert.deepEqual(output.features[3].geometry.coordinates, [6.001, 45]);
  assert.equal(output.features[0].properties.source, route.source);
  assert.deepEqual(output.features[0].properties.warnings, route.warnings);
  assert.equal(output.features[0].properties.time, undefined);
});

test('export filename removes unsafe characters without dropping distance and gain', () => {
  assert.equal(routeFilename({...route, start: {...route.start, name: 'Été / ../Annecy'}}, 'gpx'),
    'RDT_Ete_Annecy_Rumilly_24.3km_870Dplus.gpx');
});

test('each train shifts the hike start and end using the selected route duration including pauses', () => {
  assert.deepEqual(outingTimes({departure: '2026-12-13T08:52:00Z', arrival: '2026-12-13T09:12:00Z'}, 263), {
    hikeStart: '2026-12-13T09:12:00.000Z', hikeEnd: '2026-12-13T13:35:00.000Z',
  });
  assert.equal(outingTimes({departure: '2026-12-13T14:52:00Z', arrival: '2026-12-13T15:12:00Z'}, 263).hikeEnd,
    '2026-12-13T19:35:00.000Z');
});

test('hike estimates preserve elapsed time across midnight and DST and reject invalid data', () => {
  assert.equal(outingTimes({departure: '2026-12-13T21:50:00Z', arrival: '2026-12-13T22:10:00Z'}, 180).hikeEnd,
    '2026-12-14T01:10:00.000Z');
  assert.equal(outingTimes({departure: '2026-10-24T22:50:00Z', arrival: '2026-10-24T23:10:00Z'}, 120).hikeEnd,
    '2026-10-25T01:10:00.000Z');
  assert.throws(() => outingTimes({departure: 'bad', arrival: '2026-12-13T09:12:00Z'}, 263), /invalides/);
  assert.throws(() => outingTimes({departure: '2026-12-13T10:00:00Z', arrival: '2026-12-13T09:12:00Z'}, 263), /invalides/);
  assert.throws(() => outingTimes({departure: '2026-12-13T09:00:00Z', arrival: '2026-12-13T09:12:00Z'}, NaN), /invalides/);
});
