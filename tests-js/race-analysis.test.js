import test from 'node:test';
import assert from 'node:assert/strict';
import { compactRaceDocument, createRaceConfig, createRaceProject, parseRaceDocument, parseRaceProject, raceCardData, raceCount, raceDiagnostics, raceDuration, racePercent } from '../static/js/race-analysis-data.js';
import { renderRaceCard } from '../static/js/race-analysis-render.js';
import { crc32, raceZip } from '../static/js/race-analysis-zip.js';
import { drawVisualHeader, drawVisualSignature, visualPalette } from '../static/js/gps-3d-visual-brand.js';
import { renderFollowCard, validateFollowCounts } from '../static/js/gps-3d-visual-follow.js';

const module = (data, status = 'AVAILABLE') => ({ data, status, coverage: { eligible: 101, available: 100, rate: 100 / 101 } });
const stats = overrides => ({
  registered: null, starters: 101, finishers: 90, finishRate: 90 / 101,
  statusCounts: { WITHDRAWN: 0, OUT_OF_TIME: null },
  finishTimeSec: { min: 3600, median: 5000, max: 7200, count: 90 },
  index: { min: 300, median: 501, max: 750, count: 80 }, ...overrides,
});
const group = (key, starters, extra = {}) => ({ key, label: key, lowerBound: Number(key), upperBound: Number(key) + 50, stats: stats({ starters, ...extra }) });
function fixture() {
  return {
    metadata: {
      documentType: 'RDT_ANALYTICS', schemaVersion: '1.0.0', isTemplate: false, sourceProvider: 'TEST',
      units: { distance: 'km', elevation: 'm', duration: 's', speed: 'km/h', pace: 's/km', vam: 'm/h', rates: 'fraction_0_1' },
    },
    event: { id: 'event-test', name: 'Course test', year: 2026 },
    quality: { publicationAllowed: false, postflight: { decision: 'PARTIAL' }, issues: ['Âges exacts absents'] },
    races: [{
      id: 'race-test', name: 'Course test', course: { officialDistanceKm: 42, elevationGainM: 0 },
      participants: [{ id: 'not-an-aggregate' }],
      analytics: {
        summary: module({ ALL: stats(), MALE: stats({ starters: 70 }), FEMALE: stats({ starters: 30 }), UNKNOWN: stats({ starters: 1 }) }, 'PARTIAL'),
        indexDistribution: module({ groups: { ALL: [group('0', 2), group('500', 40), { ...group('UNKNOWN', 59), lowerBound: null, upperBound: null }], MALE: [group('500', 30)], FEMALE: [group('500', 10)] }, binWidth: 50 }, 'PARTIAL'),
        ageCategories: module({ groups: { ALL: [group('M0', 40)] } }),
        ageBands: module({ groups: { ALL: [] } }, 'UNAVAILABLE'),
      },
    }],
  };
}
const config = id => createRaceConfig(id, 'race-test');

function poiFixture(rowCount = 16) {
  const document = fixture(), race = document.races[0];
  race.course.points = [0, 1, 10, 22, 38, 40, 59, 81, 92, 100].map((distanceKm, i, values) => ({
    id: `p${i}`, name: i === values.length - 1 ? 'Arrivée' : `Saint-Christo-en-Jarez ${i}`,
    distanceKm, role: i === 0 ? 'START' : i === values.length - 1 ? 'FINISH' : 'INTERMEDIATE',
  }));
  const bins = Array.from({ length: rowCount }, (_, i) => ({
    ...group(String(i * 50), 10), label: `${i * 50}–${i * 50 + 49}`,
  }));
  const sexes = ['ALL', 'MALE', 'FEMALE'];
  race.analytics.indexDistribution = module({ binWidth: 50, groups: Object.fromEntries(sexes.map(sex => [sex, bins])) });
  race.analytics.poiAnalytics = module({ byIndex: sexes.flatMap((sex, s) => bins.flatMap((bin, i) =>
    race.course.points.flatMap(point => ['FINISHERS', 'ALL_PASSERS'].map(cohort => ({
      groupKey: bin.key, sex, cohort, pointId: point.id, count: 10,
      elapsedSec: { median: cohort === 'FINISHERS' ? 3600 + s * 600 + i * 1800 + point.distanceKm * 60 : 999999 },
    }))))).reverse() });
  return document;
}

function topPoiFixture() {
  const document = poiFixture(2), race = document.races[0];
  race.course.segments = race.course.points.slice(1).map((point, i) => ({
    fromPointId: race.course.points[i].id, toPointId: point.id, elevationGainM: (i + 1) * 10,
  }));
  race.analytics.top10 = module(Object.fromEntries(['MALE', 'FEMALE'].map((sex, s) => [
    sex, [9, 8, 6, 3, 1, 7, 5, 2, 4].map(rank => ({
      rankSex: rank, firstName: `${sex} ${rank}`, lastName: 'Coureur',
      passings: race.course.points.map(point => ({
        pointId: point.id, elapsedSec: s * 10000 + rank * 1000 + point.distanceKm * 60,
      })),
    })),
  ])));
  return document;
}

test('top eight POI cards use the sex-specific finish ranks and individual passing times', () => {
  const document = topPoiFixture(), before = structuredClone(document);
  for (const [id, sex, offset] of [['R10', 'MALE', 0], ['R11', 'FEMALE', 10000]]) {
    const data = raceCardData(document, { ...config(id), page: 10 });
    assert.equal(data.status, 'AVAILABLE');
    assert.equal(data.page, 0);
    assert.equal(data.pages, 1);
    assert.deepEqual(data.rows.map(row => row.position), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert.deepEqual(data.points.map(point => point.distanceKm), [22, 40, 59, 81, 100]);
    assert.equal(data.pointCount, 9);
    assert.equal(data.rows[0].label, `${sex} 1 Coureur`);
    assert.deepEqual(data.rows[0].values, data.points.map(point => offset + 1000 + point.distanceKm * 60));
    const settings = config(id);
    assert.deepEqual(parseRaceProject(JSON.stringify(createRaceProject({ name: 'test.json' }, settings, [settings]))).cards[0], settings);
  }
  assert.deepEqual(document, before);
  assert.deepEqual(compactRaceDocument(document).races[0].analytics.top10, document.races[0].analytics.top10);
});

test('top eight POI cards preserve missing and zero passings and reject ambiguous or absent data', () => {
  const document = topPoiFixture(), race = document.races[0], source = race.analytics.top10;
  const winner = source.data.MALE.find(row => row.rankSex === 1);
  winner.passings.find(passing => passing.pointId === 'p3').elapsedSec = 0;
  winner.passings = winner.passings.filter(passing => passing.pointId !== 'p9');
  let data = raceCardData(document, config('R10'));
  assert.equal(data.status, 'PARTIAL');
  assert.equal(data.rows[0].values[0], 0);
  assert.equal(data.rows[0].values.at(-1), null);
  winner.passings.push({ ...winner.passings.find(passing => passing.pointId === 'p3') });
  assert.match(raceCardData(document, config('R10')).reason, /Plusieurs passages/);
  winner.passings.pop();
  source.data.MALE.forEach(row => { row.passings = []; });
  assert.equal(raceCardData(document, config('R10')).available, false);
  assert.match(raceCardData(document, config('R10')).reason, /Aucun temps/);
  source.data.MALE = [{ rank: 1, firstName: 'Test', passings: [{ pointId: 'p9', elapsedSec: 3600 }] }];
  data = raceCardData(document, config('R10'));
  assert.equal(data.status, 'PARTIAL');
  assert.equal(data.rows[0].position, 1);
  source.status = 'UNAVAILABLE';
  assert.equal(raceCardData(document, config('R10')).status, 'UNAVAILABLE');
});

test('top eight segment cards calculate elapsed differences between up to six selected points', () => {
  for (const [id, sex, offset] of [['R12', 'MALE', 0], ['R13', 'FEMALE', 10000]]) {
    const document = topPoiFixture(), race = document.races[0];
    const data = raceCardData(document, config(id));
    assert.equal(data.status, 'AVAILABLE');
    assert.equal(data.rows.length, 8);
    assert.equal(data.pages, 1);
    assert.equal(data.pointCount, 9);
    assert.deepEqual(data.points.map(point => point.distanceKm), [22, 38, 59, 81, 92, 100]);
    assert.deepEqual(data.rows[0].values, [offset + 2320, 960, 1260, 1320, 660, 480]);
    assert.equal(data.points[0].from.name, 'Départ');
    assert.equal(data.points[1].from.id, data.points[0].id);
    const winner = race.analytics.top10.data[sex].find(row => row.rankSex === 1);
    winner.passings = winner.passings.filter(passing => passing.pointId !== data.points[1].id);
    const missing = raceCardData(document, config(id));
    assert.equal(missing.status, 'PARTIAL');
    assert.equal(missing.rows[0].values[1], null);
    assert.equal(missing.rows[0].values[2], null);
    assert.notEqual(missing.rows[0].values[3], null);
    winner.passings.find(passing => passing.pointId === data.points[2].id).elapsedSec = 999999;
    assert.equal(raceCardData(document, config(id)).rows[0].values[3], null);
  }
});

test('segment elevation sums complete adjacent source segments and reports missing or ambiguous gains', () => {
  const document = topPoiFixture(), course = document.races[0].course;
  const gains = () => raceCardData(document, config('R12')).points.map(point => point.elevationGainM);
  assert.deepEqual(gains(), [60, 40, 110, 70, 80, 90]);
  course.segments[0].elevationGainM = 0;
  assert.equal(gains()[0], 50);
  course.segments[1].elevationGainM = null;
  assert.equal(gains()[0], null);
  assert.equal(raceCardData(document, config('R12')).status, 'PARTIAL');
  course.segments[1].elevationGainM = 20;
  course.segments.push({ ...course.segments[1] });
  assert.equal(gains()[0], null);
  assert.equal(gains()[1], 40);
  course.points[0].distanceKm = null;
  assert.ok(gains().every(value => value === null));
});

test('top eight gradient is ranked independently per column and treats ties and missing values consistently', () => {
  const document = topPoiFixture(), runners = document.races[0].analytics.top10.data.MALE;
  for (const runner of runners) {
    const first = runner.passings.find(passing => passing.pointId === 'p3');
    const second = runner.passings.find(passing => passing.pointId === 'p5');
    first.elapsedSec = runner.rankSex === 2 ? null : runner.rankSex === 3 ? 100 : runner.rankSex * 100;
    second.elapsedSec = (9 - runner.rankSex) * 100;
  }
  const recorder = canvasRecorder();
  renderRaceCard(recorder.canvas, document, config('R10'), { triangles: {}, mascot: {} });
  const cells = recorder.fills.filter(fill => fill.width < 140 && fill.height > 50);
  assert.equal(cells[0].color, 'hsl(120, 65%, 85%)');
  assert.equal(cells[10].color, cells[0].color);
  assert.equal(cells[5].color, '#e5e7eb');
  assert.equal(cells[1].color, 'hsl(0, 65%, 85%)');
  assert.equal(cells[36].color, 'hsl(120, 65%, 85%)');
});

test('POI tables retain every Index row on one page and select regularly spaced checkpoints through the finish', () => {
  const document = poiFixture(), before = structuredClone(document);
  for (const [s, sex] of ['ALL', 'MALE', 'FEMALE'].entries()) {
    const data = raceCardData(document, { ...config('R07'), sex, page: 99 });
    assert.equal(data.status, 'AVAILABLE');
    assert.equal(data.pages, 1);
    assert.equal(data.page, 0);
    assert.equal(data.rows.length, 16);
    assert.equal(data.pointCount, 9);
    assert.deepEqual(data.points.map(point => point.distanceKm), [22, 40, 59, 81, 100]);
    assert.equal(data.points.at(-1).role, 'FINISH');
    assert.deepEqual(data.rows.map(row => row.key), Array.from({ length: 16 }, (_, i) => String(i * 50)));
    assert.deepEqual(data.rows[0].values, data.points.map(point => 3600 + s * 600 + point.distanceKm * 60));
    assert.equal(data.rows.at(-1).values.at(-1), 3600 + s * 600 + 15 * 1800 + 6000);
  }
  assert.deepEqual(document, before);
  const compact = compactRaceDocument(document);
  assert.deepEqual(compact.races[0].analytics.poiAnalytics, document.races[0].analytics.poiAnalytics);
  assert.equal(compact.races[0].participants, undefined);
  const settings = config('R07');
  assert.deepEqual(parseRaceProject(JSON.stringify(createRaceProject({ name: 'test.json' }, settings, [settings]))).cards[0], settings);
});

test('POI tables preserve missing medians and zero, omit empty POIs but never replace finishers with all passers', () => {
  const document = poiFixture(), source = document.races[0].analytics.poiAnalytics;
  source.data.byIndex.forEach(row => {
    if (row.cohort !== 'FINISHERS' || row.sex !== 'FEMALE') return;
    if (['p4', 'p9'].includes(row.pointId)) row.elapsedSec.median = null;
    if (row.groupKey === '0' && row.pointId === 'p3') row.elapsedSec.median = 0;
  });
  let data = raceCardData(document, { ...config('R07'), sex: 'FEMALE' });
  assert.equal(data.status, 'PARTIAL');
  assert.equal(data.pointCount, 8);
  assert.equal(data.points.at(-1).id, 'p9');
  assert.ok(data.rows.every(row => row.values.at(-1) === null));
  assert.equal(data.rows[0].values[0], 0);
  source.data.byIndex = source.data.byIndex.filter(row => row.cohort !== 'FINISHERS');
  data = raceCardData(document, config('R07'));
  assert.equal(data.available, false);
  assert.match(data.reason, /finishers/);
});

test('female POI tables keep the full shared Index range including rows without female medians', () => {
  const document = poiFixture(), analytics = document.races[0].analytics;
  analytics.indexDistribution.data.groups.FEMALE = analytics.indexDistribution.data.groups.ALL.filter(bin => bin.lowerBound >= 250);
  analytics.poiAnalytics.data.byIndex = analytics.poiAnalytics.data.byIndex.filter(row => row.sex !== 'FEMALE' || Number(row.groupKey) >= 250);
  const data = raceCardData(document, { ...config('R07'), sex: 'FEMALE' });
  assert.equal(data.status, 'PARTIAL');
  assert.equal(data.rows.length, 16);
  assert.equal(data.pages, 1);
  assert.ok(data.rows.slice(0, 5).every(row => row.values.every(value => value === null)));
  assert.ok(data.rows.slice(5).every(row => row.values.every(value => value !== null)));
  assert.deepEqual(data.rows.map(row => row.key), raceCardData(document, config('R07')).rows.map(row => row.key));
});

test('missing-Index POI groups never block or contaminate numeric finisher medians', () => {
  for (const sex of ['ALL', 'MALE', 'FEMALE']) {
    const document = poiFixture(1), settings = { ...config('R07'), sex };
    const before = raceCardData(document, settings), source = document.races[0].analytics.poiAnalytics;
    const unknownRows = ['UNKNOWN', 'NOT_PROVIDED'].flatMap(groupKey => ['p0', 'p9'].map(pointId => ({
      groupKey, sex, cohort: 'FINISHERS', pointId, elapsedSec: { median: 999999 },
    })));
    source.data.byIndex.unshift(...unknownRows);
    const data = raceCardData(document, settings);
    assert.equal(data.status, before.status);
    assert.deepEqual(data.rows, before.rows);
    assert.deepEqual(data.points, before.points);
    source.data.byIndex = unknownRows;
    assert.equal(raceCardData(document, settings).available, false);
    source.data.byIndex = [{ ...unknownRows[0], groupKey: '950', pointId: 'p9' }];
    assert.match(raceCardData(document, settings).reason, /ne correspond pas/);
  }
});

test('POI tables explicitly reject ambiguous cells, incompatible Index bins and excessive row counts and respect module status', () => {
  const document = poiFixture(), source = document.races[0].analytics.poiAnalytics;
  for (const status of ['AVAILABLE', 'PARTIAL', 'UNAVAILABLE', 'NOT_APPLICABLE', 'NOT_EVALUATED']) {
    source.status = status;
    assert.equal(raceCardData(document, config('R07')).status, status);
  }
  source.status = 'AVAILABLE';
  const duplicate = source.data.byIndex.find(row => row.sex === 'ALL' && row.cohort === 'FINISHERS' && row.pointId === 'p3');
  source.data.byIndex.push(duplicate);
  assert.match(raceCardData(document, config('R07')).reason, /Plusieurs médianes/);
  source.data.byIndex.pop();
  document.races[0].analytics.indexDistribution.data.binWidth = 100;
  assert.equal(raceCardData(document, config('R07')).available, false);
  assert.match(raceCardData(poiFixture(25), config('R07')).reason, /24 tranches/);
});

test('validates document type, supported version, units and unique race identity', () => {
  const document = fixture();
  assert.equal(parseRaceDocument(JSON.stringify(document)).races[0].id, 'race-test');
  document.metadata.schemaVersion = '1.1.0';
  assert.throws(() => parseRaceDocument(document), /Version RDT/);
  document.metadata.schemaVersion = '1.0.5';
  document.metadata.units.duration = 'ms';
  assert.throws(() => parseRaceDocument(document), /Unité incompatible/);
  document.metadata.units.duration = 's';
  document.races.push(document.races[0]);
  assert.throws(() => parseRaceDocument(document), /dupliqué/);
  assert.throws(() => parseRaceDocument('{broken'), /JSON illisible/);
  assert.throws(() => parseRaceDocument({}), /RDT_ANALYTICS/);
});

test('uses precomputed numbers, not participant lengths, and never gates on publication diagnostics', () => {
  const document = fixture(), settings = config('R02');
  document.quality.postflight.decision = 'NO_GO';
  const result = raceCardData(document, settings);
  assert.equal(result.available, true);
  assert.equal(result.status, 'PARTIAL');
  assert.equal(result.stats.starters, 101);
  assert.equal(result.stats.statusCounts.WITHDRAWN, 0);
  assert.equal(result.stats.registered, null);
  assert.equal(raceDiagnostics(document, document.races[0]).status, 'NO GO');
  assert.equal(raceCount(null), '—');
  assert.equal(raceDuration(null), '—');
  assert.equal(racePercent(null), '—');
  assert.equal(raceCount(0), '0');
  assert.equal(raceDuration(0), '0:00:00');
  assert.equal(racePercent(0), '0 %');
  assert.equal(racePercent(1.2), '—');
  assert.equal(raceCount('42'), '—');
});

test('respects every module status and keeps a missing population unavailable', () => {
  const document = fixture(), source = document.races[0].analytics.summary;
  for (const status of ['AVAILABLE', 'PARTIAL', 'UNAVAILABLE', 'NOT_APPLICABLE', 'NOT_EVALUATED']) {
    source.status = status;
    const data = raceCardData(document, config('R02'));
    assert.equal(data.status, status);
    assert.equal(data.available, ['AVAILABLE', 'PARTIAL'].includes(status));
  }
  source.status = 'AVAILABLE';
  delete source.data.FEMALE;
  assert.equal(raceCardData(document, { ...config('R02'), sex: 'FEMALE' }).available, false);
  const comparison = raceCardData(document, config('R03'));
  assert.equal(comparison.status, 'PARTIAL');
  assert.equal(comparison.comparison.MALE.starters, 70);
  assert.equal(comparison.comparison.UNKNOWN.starters, 1);
});

test('keeps unknown Index bins, never fills absent sex counts and rejects unavailable age bands', () => {
  const document = fixture();
  const data = raceCardData(document, { ...config('R05'), metric: 'sexes' });
  assert.equal(data.rows[0].lowerBound, 0);
  assert.equal(data.rows[0].male, undefined);
  assert.equal(data.rows[1].male, 30);
  assert.equal(data.rows[1].female, 10);
  assert.equal(data.rows.at(-1).key, 'UNKNOWN');
  assert.equal(raceCardData(document, config('R16')).available, true);
  assert.equal(raceCardData(document, { ...config('R16'), ageMode: 'bands' }).available, false);
  document.races[0].analytics.indexDistribution.data.groups.ALL.forEach(row => row.stats.statusCounts.WITHDRAWN = null);
  assert.equal(raceCardData(document, { ...config('R05'), metric: 'withdrawn' }).available, false);
});

test('chrono/Index plots exclude unknown Index and missing medians without inventing sample sizes', () => {
  const document = fixture(), bins = document.races[0].analytics.indexDistribution.data.groups.ALL;
  bins[0].stats.finishTimeSec = { min: 20, median: null, max: null, count: null };
  bins[1].stats.finishTimeSec.count = 6;
  bins[1].stats.finishers = 999;
  const chart = raceCardData(document, config('R06'));
  assert.deepEqual(chart.rows.map(row => row.key), ['500']);
  assert.equal(chart.rows[0].stats.finishTimeSec.count, 6);
  const table = raceCardData(document, { ...config('R06'), view: 'table' });
  assert.deepEqual(table.rows.map(row => row.key), ['0', '500']);
  assert.equal(table.rows[0].stats.finishTimeSec.median, null);
  assert.equal(table.status, 'PARTIAL');
});

test('requires ten equal contiguous time bins and 50-point Index bins without rebinning source data', () => {
  const document = fixture(), analytics = document.races[0].analytics;
  const bins = Array.from({ length: 10 }, (_, i) => ({ lowerSec: i * 100, upperSec: (i + 1) * 100, count: i + 1, share: .1 }));
  analytics.finishTimeDistribution = module({ binCount: 10, groups: { ALL: bins } });
  assert.equal(raceCardData(document, config('R04')).available, true);
  bins[9].upperSec = 1100;
  assert.equal(raceCardData(document, config('R04')).available, false);
  bins[9].upperSec = 1000;
  bins[5].lowerSec += 1;
  assert.equal(raceCardData(document, config('R04')).available, false);
  analytics.indexDistribution.data.binWidth = 100;
  assert.equal(raceCardData(document, config('R05')).available, false);
  assert.equal(raceCardData(document, config('R06')).available, false);
  assert.equal(raceCardData(document, config('R02')).available, true);
});

test('sorts performance groups with minimum country sample size and no source mutation', () => {
  const document = fixture();
  const groups = [
    { key: 'FR', stats: stats({ starters: 30, finishTimeSec: { median: 100 } }) },
    { key: 'BE', stats: stats({ starters: 1, finishTimeSec: { median: 10 } }) },
    { key: 'CH', stats: stats({ starters: null, finishTimeSec: { median: 1 } }) },
    { key: 'IT', stats: stats({ starters: 20, finishTimeSec: { median: null } }) },
  ];
  document.races[0].analytics.countries = module({ groups: { ALL: Object.freeze(groups) } });
  const result = raceCardData(document, { ...config('R17'), sort: 'time', minCount: 10 });
  assert.deepEqual(result.rows.map(row => row.key), ['FR']);
  assert.deepEqual(groups.map(row => row.key), ['FR', 'BE', 'CH', 'IT']);
  const byCount = raceCardData(document, config('R17'));
  assert.deepEqual(byCount.rows.map(row => row.key), ['FR', 'IT', 'BE', 'CH']);
});

test('paginates group tables without dropping rows and compacts away unused participant data', () => {
  const document = fixture();
  const groups = Array.from({ length: 12 }, (_, i) => ({ key: `Name ${i}`, stats: stats({ starters: 12 - i }) }));
  document.races[0].analytics.firstNames = module({ groups: { MALE: groups } });
  const first = raceCardData(document, config('R15'));
  const second = raceCardData(document, { ...config('R15'), page: 1 });
  assert.equal(first.rows.length, 10);
  assert.equal(first.pages, 2);
  assert.deepEqual(second.rows.map(row => row.key), ['Name 10', 'Name 11']);
  const compact = compactRaceDocument(document);
  assert.equal(compact.races[0].participants, undefined);
  assert.equal(compact.races[0].analytics.firstNames.data.groups.MALE.length, 12);
});

test('project roundtrip preserves per-card presentation and rejects invalid settings', () => {
  const draft = { ...config('R06'), title: 'Un titre', subtitle: 'Un sous-titre', showNumber: true, page: 2 };
  const source = { name: 'results.json', schemaVersion: '1.0.0' };
  const project = createRaceProject(source, draft, [draft, config('R09')]);
  const parsed = parseRaceProject(JSON.stringify(project));
  assert.deepEqual(parsed.cards[0], draft);
  assert.equal(parsed.includeFollowCard, true);
  assert.equal(parseRaceProject(JSON.stringify(createRaceProject(source, draft, [], false))).includeFollowCard, false);
  const legacy = { ...project }; delete legacy.includeFollowCard;
  assert.equal(parseRaceProject(JSON.stringify(legacy)).includeFollowCard, undefined);
  assert.throws(() => parseRaceProject(JSON.stringify({ ...project, includeFollowCard: 'yes' })), /carte finale/);
  assert.equal(parsed.source.name, 'results.json');
  draft.title = 'Changed';
  assert.equal(project.draft.title, 'Un titre');
  assert.throws(() => parseRaceProject(JSON.stringify({ ...project, version: 2 })), /non pris en charge/);
  assert.throws(() => createRaceProject(source, { ...draft, titleSize: 10 }, []), /taille/);
  assert.throws(() => createRaceProject(source, { ...draft, accent: 'not-a-color' }, []), /Couleur/);
  assert.throws(() => createRaceProject(source, { ...draft, raceId: '' }, []), /Course/);
  assert.throws(() => raceCardData(fixture(), { ...draft, raceId: 'missing' }), /Course introuvable/);
});

function canvasRecorder() {
  let strokes = 0;
  const attributes = {};
  const calls = [], fonts = [], fills = [], texts = [], lineColors = [], pathFills = [], g = new Proxy({
    measureText(text) {
      const size = Number(this.font?.match(/ ([\d.]+)px /)?.[1] ?? 28);
      return { width: text.length * size * .6, actualBoundingBoxAscent: size * .75, actualBoundingBoxDescent: size * .15 };
    },
    fillText(...args) {
      calls.push(args);
      fonts.push({ value: args[0], font: this.font });
      texts.push({ value: args[0], x: args[1], y: args[2], color: this.fillStyle });
    },
    fillRect(x, y, width, height) { fills.push({ x, y, width, height, color: this.fillStyle }); },
    stroke() { strokes++; lineColors.push(this.strokeStyle); },
    fill() { pathFills.push(this.fillStyle); },
  }, { get: (target, key) => key in target ? target[key] : () => {} });
  return { calls, fonts, fills, texts, lineColors, pathFills, attributes, get strokes() { return strokes; }, canvas: {
    getContext: () => g, setAttribute(key, value) { attributes[key] = value; },
  } };
}

test('follow card displays configurable counts including zero and missing values in both brands', () => {
  const counts = { instagram: 12000, facebook: 0, tiktok: null };
  for (const brand of ['RUNNING DATA PLAN', 'RUNNING DATA TECH']) {
    const recorder = canvasRecorder();
    renderFollowCard(recorder.canvas, counts, { triangles: {}, mascot: {} }, brand);
    assert.equal(recorder.canvas.width, 1080);
    assert.equal(recorder.canvas.height, 1350);
    for (const value of ['TU AIMES CE GENRE D’ANALYSE ?', 'UN PETIT LIKE ET ABONNE-TOI !',
      'Instagram', 'Facebook', 'TikTok', '12\u202f000', '0', '—', brand]) {
      assert.ok(recorder.texts.some(text => text.value === value), value);
    }
    assert.match(recorder.attributes['aria-label'], /Facebook : 0 abonnés/);
    assert.match(recorder.attributes['aria-label'], /TikTok : nombre non renseigné/);
  }
  for (const invalid of [-1, 1.5, 1e12, NaN, '12', undefined]) {
    assert.throws(() => validateFollowCounts({ ...counts, instagram: invalid }), /abonnés/);
  }
});

test('top eight cards color per-column ranks, preserve missing cells and expose segment details', () => {
  for (const [id, color, footer] of [['R10', '#3157e8', 'Hommes · Finishers'], ['R11', '#c21d75', 'Femmes · Finishers'], ['R12', '#3157e8', 'Hommes · Finishers'], ['R13', '#c21d75', 'Femmes · Finishers']]) {
    const recorder = canvasRecorder(), document = topPoiFixture();
    const segment = ['R12', 'R13'].includes(id);
    if (segment) {
      const sex = id === 'R12' ? 'MALE' : 'FEMALE';
      document.races[0].analytics.top10.data[sex].forEach(row => row.passings.forEach(passing => {
        passing.elapsedSec = row.rankSex * passing.elapsedSec;
      }));
    }
    const data = renderRaceCard(recorder.canvas, document, config(id), { triangles: {}, mascot: {} });
    assert.equal(data.rows.length, 8);
    const header = recorder.fills.find(fill => fill.height === (segment ? 140 : 110) && fill.color === '#3157e8');
    assert.ok(header);
    assert.ok(recorder.texts.some(text => text.value === 'COUREUR' && text.color === '#fff'));
    assert.ok(recorder.texts.some(text => text.value === '1.' && text.color === color));
    assert.ok(recorder.texts.some(text => text.value === footer && text.y === 1285 && text.color === color));
    const cells = recorder.fills.filter(fill => fill.width < 140 && fill.height > 50);
    assert.equal(cells.length, 8 * data.points.length);
    assert.equal(cells[0].color, 'hsl(120, 65%, 85%)');
    assert.equal(cells.at(-1).color, 'hsl(0, 65%, 85%)');
    assert.ok(recorder.fills.filter(fill => fill.width === 936 && fill.y >= header.y + header.height && fill.y < 1170)
      .every(fill => fill.y + fill.height <= 1170));
    assert.ok(recorder.attributes['aria-label'].includes(data.rows[0].label));
    assert.ok(recorder.attributes['aria-label'].includes('km 22'));
    if (segment) assert.match(recorder.attributes['aria-label'], /Départ vers/);
  }
});

test('segment headers show each destination and segment distance without repeating the previous point', () => {
  for (const id of ['R12', 'R13']) {
    const document = topPoiFixture(), recorder = canvasRecorder();
    document.races[0].course.points.forEach((point, i) => { point.name = `POI ${i}`; });
    const data = renderRaceCard(recorder.canvas, document, config(id), { triangles: {}, mascot: {} });
    const header = recorder.fills.find(fill => fill.height === 140 && fill.color === '#3157e8');
    const labels = recorder.texts.filter(text => text.y >= header.y && text.y <= header.y + header.height).map(text => text.value);
    for (const point of data.points) {
      assert.equal(labels.filter(label => label === point.name).length, 1);
      assert.ok(labels.includes(`${(point.distanceKm - point.from.distanceKm).toLocaleString('fr-FR', { maximumFractionDigits: 1 })} km`));
      assert.ok(labels.includes(`D+ ${point.elevationGainM} m`));
    }
    assert.ok(!labels.includes('Départ'));
    assert.match(recorder.attributes['aria-label'], /Départ vers POI 3/);
    assert.match(recorder.attributes['aria-label'], /D\+ 60 m/);
  }
});

test('POI tables fit up to 24 Index rows above the mascot with blue headers, pink female data and accessible full names', () => {
  for (const [rowCount, name] of [[16, 'SAINTEXPRESS'], [24, 'SAINTEXPRESS'], [24, 'UTMB'], [24, 'UNE COURSE AVEC UN NOM PARTICULIÈREMENT LONG POUR ADAPTER LE TITRE']]) {
    const recorder = canvasRecorder();
    const document = poiFixture(rowCount);
    document.races[0].name = name;
    const data = renderRaceCard(recorder.canvas, document, { ...config('R07'), sex: 'FEMALE' }, { triangles: {}, mascot: {} });
    assert.equal(data.rows.length, rowCount);
    const heading = recorder.fills.find(fill => fill.height === 110 && fill.color === '#3157e8');
    const subtitle = recorder.texts.find(text => text.value === 'LES PASSAGES SELON L’INDEX');
    const subtitleSize = Number(recorder.fonts.find(call => call.value === subtitle.value).font.match(/ ([\d.]+)px /)[1]);
    const gap = heading.y - subtitle.y - subtitleSize * .15;
    assert.ok(gap >= 28 && gap < 29);
    const rowsY = heading.y + 120;
    const body = recorder.texts.filter(text => text.y >= rowsY && text.y < 1190);
    assert.equal(body.length, rowCount * 6);
    assert.ok(body.every(text => text.color === '#c21d75'));
    const bodyFonts = recorder.fonts.filter(call => body.some(text => text.value === call.value));
    assert.ok(bodyFonts.every(call => Number(call.font.match(/ ([\d.]+)px /)[1]) >= 20));
    const rows = recorder.fills.filter(fill => fill.y >= rowsY && fill.y < 1190);
    assert.ok(rows.every(fill => fill.y + fill.height <= 1170));
    if (name === 'SAINTEXPRESS') {
      assert.ok(heading.y < 400);
      assert.ok(rows.every(fill => fill.height > 650 / rowCount - 2));
    }
    assert.ok(recorder.texts.filter(text => text.y >= heading.y && text.y <= heading.y + 110).every(text => text.color === '#fff'));
    const population = recorder.texts.find(text => text.value === 'Femmes · Finishers');
    const brand = recorder.texts.find(text => text.value === 'RUNNING DATA TECH');
    assert.equal(population.y, brand.y);
    assert.ok(population.x > brand.x && population.x < 750);
    assert.equal(population.color, '#c21d75');
    assert.match(recorder.attributes['aria-label'], /Femmes · Finishers/);
    assert.match(recorder.attributes['aria-label'], /Saint-Christo-en-Jarez 3, km 22/);
    assert.match(recorder.attributes['aria-label'], /Index 0–49/);
  }
});
test('does not draw median or dispersion connections across missing Index bins', () => {
  const document = fixture(), artwork = { triangles: {}, mascot: {} };
  document.races[0].analytics.indexDistribution.data.groups.ALL = [group('500', 10), group('600', 10)];
  const gap = canvasRecorder();
  renderRaceCard(gap.canvas, document, config('R06'), artwork);
  assert.equal(gap.strokes, 5);
  document.races[0].analytics.indexDistribution.data.groups.ALL[1] = group('550', 10);
  const contiguous = canvasRecorder();
  renderRaceCard(contiguous.canvas, document, config('R06'), artwork);
  assert.equal(contiguous.strokes, 6);
});
test('renders RDT identity and uppercase titles, hiding missing summary blocks but keeping zero values', () => {
  const { calls, canvas } = canvasRecorder(), document = fixture();
  const artwork = { triangles: {}, mascot: {} };
  const data = renderRaceCard(canvas, document, { ...config('R02'), title: 'Bilan de course', subtitle: 'Un résultat' }, artwork);
  assert.equal(data.available, true);
  assert.equal(canvas.width, 1080);
  assert.equal(canvas.height, 1350);
  assert.ok(calls.some(([value]) => value === 'RUNNING DATA TECH'));
  assert.ok(calls.some(([value]) => value === 'BILAN DE COURSE'));
  assert.ok(calls.some(([value]) => value === 'Un résultat'));
  assert.ok(calls.every(([value]) => value !== 'COURSE TEST' && value !== 'LA COURSE EN CHIFFRES'));
  assert.ok(calls.every(([value]) => value !== 'INSCRITS' && value !== 'HORS DÉLAI'));
  assert.ok(calls.some(([value, x, y]) => value === '101' && x === 96 && y === 528));
  assert.ok(calls.some(([value, x, y]) => value === '0' && x === 96 && y === 712));
});

test('POI cells show hours and minutes without seconds or rounding, retaining missing times and other card formats', () => {
  const document = poiFixture(1), source = document.races[0].analytics.poiAnalytics;
  document.races[0].course.points.find(point => point.id === 'p3').name = 'Saint-Christo-en-Jarez';
  const times = new Map([['p3', 9899.9], ['p5', 3599.9], ['p6', 0], ['p7', 100 * 3600 + 5 * 60 + 59], ['p9', null]]);
  source.data.byIndex.forEach(row => {
    if (row.sex === 'ALL' && row.cohort === 'FINISHERS' && times.has(row.pointId)) row.elapsedSec.median = times.get(row.pointId);
  });
  const recorder = canvasRecorder();
  const data = renderRaceCard(recorder.canvas, document, config('R07'), { triangles: {}, mascot: {} });
  const heading = recorder.fills.find(fill => fill.height === 110 && fill.color === '#3157e8');
  const cells = recorder.texts.filter(text => text.y >= heading.y + 120 && text.y < 1190 && text.x > 200);
  assert.deepEqual(cells.map(text => text.value), ['02h44', '00h59', '00h00', '100h05', '—']);
  assert.deepEqual(data.rows[0].values, [...times.values()]);
  assert.match(recorder.attributes['aria-label'], /02h44/);
  assert.ok(!recorder.attributes['aria-label'].includes('2:44'));
  const firstName = recorder.texts.filter(text => text.x === 238 && text.y >= heading.y && text.y <= heading.y + 70).map(text => text.value).join('');
  assert.equal(firstName, 'Saint-Christo-en-Jarez');
  const other = canvasRecorder();
  renderRaceCard(other.canvas, document, config('R02'), { triangles: {}, mascot: {} });
  assert.ok(other.calls.some(([value]) => value === '1:23:20'));
});

test('defaults to the course name and model subtitle without drawing event, race and year metadata', () => {
  const document = fixture(), settings = { ...config('R15'), sex: 'FEMALE' }, recorder = canvasRecorder();
  document.event.name = 'Événement test';
  document.races[0].name = 'SAINTEXPRESS';
  document.races[0].analytics.firstNames = module({ groups: {
    FEMALE: Array.from({ length: 11 }, (_, i) => ({ key: `Prénom ${i}`, stats: stats() })),
  } });
  const result = renderRaceCard(recorder.canvas, document, settings, { triangles: {}, mascot: {} });
  assert.equal(result.available, true);
  assert.ok(recorder.fonts.find(call => call.value === 'SAINTEXPRESS').font.includes('"Open Sans"'));
  assert.ok(recorder.fonts.find(call => call.value === 'LES PRÉNOMS DE LA COURSE').font.includes('"Russo One"'));
  assert.ok(recorder.calls.every(([value]) => !value.includes('Événement test') && !value.includes('2026')));
  const population = recorder.fonts.find(call => call.value === 'Femmes · 1/2');
  assert.ok(Number(population.font.match(/ ([\d.]+)px /)[1]) >= 30);
  assert.equal(recorder.texts.find(text => text.value === population.value).color, '#c21d75');
  assert.equal(settings.title, '');
  assert.equal(settings.subtitle, '');
});

test('makes male and female labels larger in summary blocks, comparisons and mixed Index charts', () => {
  for (const settings of [config('R02'), config('R03'), { ...config('R05'), metric: 'sexes' }]) {
    const recorder = canvasRecorder();
    renderRaceCard(recorder.canvas, fixture(), settings, { triangles: {}, mascot: {} });
    const min = settings.modelId === 'R03' ? 32 : 26;
    const labels = recorder.fonts.filter(call => /^(HOMMES|FEMMES|PARTANTS : HOMMES \/ FEMMES)$/.test(call.value));
    assert.ok(labels.length > 0);
    assert.ok(labels.every(call => Number(call.font.match(/ ([\d.]+)px /)[1]) >= min));
    if (settings.modelId !== 'R02') {
      const population = recorder.fonts.find(call => call.value === 'Hommes / Femmes');
      assert.ok(Number(population.font.match(/ ([\d.]+)px /)[1]) >= 30);
    }
  }
});

test('lays out visible summary blocks as a checkerboard with sex values stacked to the right of totals', () => {
  const recorder = canvasRecorder(), document = fixture();
  document.races[0].analytics.summary.data.MALE.finishTimeSec.median = 4200;
  document.races[0].analytics.summary.data.FEMALE.finishTimeSec.median = 6000;
  renderRaceCard(recorder.canvas, document, config('R02'), { triangles: {}, mascot: {} });
  const blocks = recorder.fills.filter(fill => fill.width === 456 && fill.height === 170);
  assert.equal(blocks.length, 6);
  assert.deepEqual(blocks.map(block => block.color), ['#3157e8', '#fff', '#fff', '#3157e8', '#3157e8', '#fff']);
  const at = (x, y) => recorder.texts.find(text => text.x === x && text.y === y);
  blocks.forEach((block, i) => {
    const blue = block.color === '#3157e8', foreground = blue ? '#fff' : '#3157e8', pink = blue ? '#ffe0ef' : '#c21d75';
    assert.equal(at(block.x + 24, block.y + 88).color, foreground);
    assert.deepEqual(at(block.x + 280, block.y + 35), { value: 'HOMMES', x: block.x + 280, y: block.y + 35, color: blue ? '#dce8ff' : '#3157e8' });
    assert.deepEqual(at(block.x + 280, block.y + 109), { value: 'FEMMES', x: block.x + 280, y: block.y + 109, color: pink });
    assert.equal(at(block.x + 280, block.y + 143).color, pink);
    for (const baseline of [88, 126]) {
      const call = recorder.calls.find(([, x, y]) => x === block.x + 24 && y === block.y + baseline);
      assert.ok(call[1] + call[3] <= block.x + 264);
    }
  });
  assert.equal(at(352, 509).value, '70');
  assert.equal(at(352, 583).value, '30');
  assert.equal(at(352, 877).value, '1:10:00');
  assert.equal(at(352, 951).value, '1:40:00');
});

test('keeps any available summary metric and omits unavailable sex details without inferring totals', () => {
  const document = fixture();
  document.races[0].analytics.summary.data = { ALL: { registered: 0 }, MALE: { registered: 0 } };
  const recorder = canvasRecorder();
  const result = renderRaceCard(recorder.canvas, document, config('R02'), { triangles: {}, mascot: {} });
  assert.equal(result.available, true);
  assert.equal(recorder.fills.filter(fill => fill.width === 456 && fill.height === 170).length, 1);
  assert.ok(recorder.calls.some(([value]) => value === 'INSCRITS'));
  assert.ok(recorder.calls.every(([value]) => value !== 'FEMMES' && value !== '—'));
  assert.ok(recorder.calls.some(([value, x, y]) => value === '0' && x === 352 && y === 509));
  document.races[0].analytics.summary.data.ALL = {};
  assert.equal(raceCardData(document, config('R02')).available, false);
});

test('colors comparison values and paired Index bars blue for men and pink for women regardless of accent', () => {
  const document = fixture(), artwork = { triangles: {}, mascot: {} }, accent = '#14876d', pink = '#c21d75';
  const comparison = canvasRecorder();
  renderRaceCard(comparison.canvas, document, { ...config('R03'), accent }, artwork);
  const female = comparison.texts.filter(text => text.x === 776 && text.y > 475);
  assert.equal(female.length, 7);
  assert.ok(female.every(text => text.color === pink));
  assert.equal(comparison.texts.find(text => text.value === 'HOMMES').color, '#fff');
  assert.equal(comparison.texts.find(text => text.value === 'FEMMES').color, '#fff');
  assert.ok(comparison.fills.some(fill => fill.y === 440 && fill.color === '#3157e8'));
  assert.ok(comparison.texts.filter(text => text.x === 508 && text.y > 475).every(text => text.color === '#3157e8'));

  const bars = canvasRecorder();
  renderRaceCard(bars.canvas, document, { ...config('R05'), metric: 'sexes', accent }, artwork);
  assert.equal(bars.texts.find(text => text.value === 'F').color, pink);
  assert.equal(bars.texts.find(text => text.value === 'H').color, '#3157e8');
  assert.equal(bars.fills.find(fill => fill.x === 777 && fill.y === 539).color, '#3157e8');
  assert.equal(bars.fills.find(fill => fill.x === 882 && fill.y === 539).color, pink);
  assert.equal(bars.fills.find(fill => fill.x === 342 && fill.y === 673).color, pink);
  assert.equal(bars.fills.find(fill => fill.x === 342 && fill.y === 657 && fill.height === 12).color, '#3157e8');
  assert.deepEqual(bars.texts.find(text => text.x === 1008 && text.y === 674), { value: '10', x: 1008, y: 674, color: pink });
  assert.deepEqual(bars.texts.find(text => text.x === 896 && text.y === 674), { value: '30', x: 896, y: 674, color: '#3157e8' });
  assert.equal(bars.texts.find(text => text.x === 1008 && text.y === 615).value, '—');
});

test('female cover and summary values are pink while course metrics and checkerboard stay unchanged', () => {
  const document = fixture(), artwork = { triangles: {}, mascot: {} }, pink = '#c21d75';
  const cover = canvasRecorder();
  renderRaceCard(cover.canvas, document, { ...config('R01'), sex: 'FEMALE' }, artwork);
  assert.ok(cover.texts.filter(text => text.y >= 1080 && text.y <= 1180).every(text => text.color === pink));
  assert.equal(cover.texts.find(text => text.x === 72 && text.y === 918).color, '#3157e8');
  const summary = canvasRecorder();
  renderRaceCard(summary.canvas, document, { ...config('R02'), sex: 'FEMALE' }, artwork);
  const blocks = summary.fills.filter(fill => fill.width === 456 && fill.height === 170);
  assert.deepEqual(blocks.map(block => block.color), ['#3157e8', '#fff', '#fff', '#3157e8', '#3157e8', '#fff']);
  blocks.forEach(block => {
    const color = block.color === '#3157e8' ? '#ffe0ef' : pink;
    for (const baseline of [88, 126]) {
      assert.equal(summary.texts.find(text => text.x === block.x + 24 && text.y === block.y + baseline).color, color);
    }
  });
});

test('male cover, checkerboard and POI data use blue while course metrics, headers and branding stay unchanged', () => {
  const document = poiFixture(1), artwork = { triangles: {}, mascot: {} }, accent = '#14876d';
  const cover = canvasRecorder();
  renderRaceCard(cover.canvas, document, { ...config('R01'), sex: 'MALE', accent }, artwork);
  assert.ok(cover.texts.filter(text => text.y >= 1080 && text.y <= 1180).every(text => text.color === '#3157e8'));
  assert.equal(cover.texts.find(text => text.x === 72 && text.y === 918).color, accent);
  assert.equal(cover.texts.find(text => text.x === 540 && text.y === 918).color, '#0f172a');

  const summary = canvasRecorder();
  renderRaceCard(summary.canvas, document, { ...config('R02'), sex: 'MALE', accent }, artwork);
  const blocks = summary.fills.filter(fill => fill.width === 456 && fill.height === 170);
  assert.deepEqual(blocks.map(block => block.color), [accent, '#fff', '#fff', accent, accent, '#fff']);
  blocks.forEach(block => {
    const color = block.color === accent ? '#dce8ff' : '#3157e8';
    for (const [dx, dy] of [[24, 88], [24, 126], [280, 35], [280, 69]]) {
      assert.equal(summary.texts.find(text => text.x === block.x + dx && text.y === block.y + dy).color, color);
    }
  });

  const poi = canvasRecorder();
  renderRaceCard(poi.canvas, document, { ...config('R07'), sex: 'MALE', accent }, artwork);
  const heading = poi.fills.find(fill => fill.height === 110 && fill.color === '#3157e8');
  assert.ok(poi.texts.filter(text => text.y >= heading.y && text.y <= heading.y + 110).every(text => text.color === '#fff'));
  assert.ok(poi.texts.filter(text => text.y >= heading.y + 120 && text.y < 1190).every(text => text.color === '#3157e8'));
  assert.equal(poi.texts.find(text => text.value === 'Hommes · Finishers').color, '#3157e8');
  assert.equal(poi.texts.find(text => text.value === 'COURSE TEST').color, '#0f172a');
  assert.equal(poi.texts.find(text => text.value === 'RUNNING DATA TECH').color, '#4a5568');
});

test('uses sex colors across histograms, charts, rankings and every group-table view', () => {
  const document = fixture(), analytics = document.races[0].analytics, artwork = { triangles: {}, mascot: {} };
  const sexes = ['MALE', 'FEMALE'];
  analytics.finishTimeDistribution = module({ binCount: 10, groups: Object.fromEntries(sexes.map(sex => [
    sex, Array.from({ length: 10 }, (_, i) => ({ lowerSec: i * 100, upperSec: (i + 1) * 100, count: i + 1, share: .1 })),
  ])) });
  sexes.forEach(sex => analytics.indexDistribution.data.groups[sex].push(group('550', 5)));
  analytics.top10 = module(Object.fromEntries(sexes.map(sex => [sex, [{ rank: 1, firstName: 'Alpha', lastName: 'Test', countryCode: 'FR', finishTimeSec: 3600, index: 600 }]])));
  analytics.firstNames = module({ groups: Object.fromEntries(sexes.map(sex => [sex, [{ key: 'Alpha', stats: stats() }]])) });
  sexes.forEach(sex => { analytics.ageCategories.data.groups[sex] = [{ key: 'M0', stats: stats() }]; });
  analytics.countries = module({ groups: Object.fromEntries(sexes.map(sex => [sex, [{ key: 'FR', stats: stats() }]])) });
  const settings = [
    ...['R04', 'R05', 'R09'].map(id => config(id)),
    ...['chart', 'table'].map(view => ({ ...config('R06'), view })),
    ...['R15', 'R16', 'R17'].flatMap(id => ['summary', 'times', 'index'].map(view => ({ ...config(id), view }))),
  ];
  settings.flatMap(setting => sexes.map(sex => ({
    ...setting, sex, modelId: setting.modelId === 'R09' && sex === 'MALE' ? 'R08' : setting.modelId,
  }))).forEach(setting => {
    const recorder = canvasRecorder(), context = `${setting.modelId}/${setting.view}/${setting.sex}`;
    const color = setting.sex === 'MALE' ? '#3157e8' : '#c21d75';
    const data = renderRaceCard(recorder.canvas, document, { ...setting, accent: '#14876d' }, artwork);
    assert.equal(data.available, true, context);
    const body = recorder.texts.filter(text => text.y >= 418 && text.y <= 1180 && !(text.y >= 440 && text.y <= 520));
    assert.ok(body.length > 1, context);
    assert.ok(body.every(text => text.color === color), context);
    if (['R04', 'R05'].includes(setting.modelId)) {
      assert.ok(recorder.fills.some(fill => fill.x === 342 && fill.width > 0 && fill.color === color), context);
    }
    if (setting.modelId === 'R06' && setting.view === 'chart') {
      assert.ok(recorder.lineColors.includes(color), context);
      assert.ok(recorder.pathFills.length > 0 && recorder.pathFills.every(fillColor => fillColor === color), context);
    }
    if (['R08', 'R09', 'R15', 'R16', 'R17'].includes(setting.modelId) || setting.modelId === 'R06' && setting.view === 'table') {
      assert.ok(recorder.fills.some(fill => fill.y === 440 && fill.color === '#3157e8'), context);
      assert.ok(recorder.texts.filter(text => text.y >= 475 && text.y <= 503).every(text => text.color === '#fff'), context);
    }
  });
});

test('first-name summaries display the best time for each sex, retaining medians and missing times', () => {
  const document = fixture(), artwork = { triangles: {}, mascot: {} };
  document.races[0].analytics.firstNames = module({ groups: {
    MALE: [
      { key: 'Alpha', stats: stats({ starters: 10, finishTimeSec: { min: 3661, median: 4000 } }) },
      { key: 'Beta', stats: stats({ starters: 2, finishTimeSec: { min: null, median: 10000 } }) },
    ],
    FEMALE: [
      { key: 'Gamma', stats: stats({ starters: 10, finishTimeSec: { min: 7262, median: 8000 } }) },
      { key: 'Delta', stats: stats({ starters: 2, finishTimeSec: { min: null, median: 10000 } }) },
    ],
  } });
  for (const [sex, best, median] of [['MALE', '1:01:01', '1:06:40'], ['FEMALE', '2:01:02', '2:13:20']]) {
    const recorder = canvasRecorder();
    renderRaceCard(recorder.canvas, document, { ...config('R15'), sex }, artwork);
    const first = recorder.calls.filter(([, , y]) => y === 577).map(([value]) => value);
    const second = recorder.calls.filter(([, , y]) => y === 641).map(([value]) => value);
    assert.equal(first.at(-1), best);
    assert.equal(first.at(-2), median);
    assert.equal(second.at(-1), '—');
    assert.ok(recorder.calls.some(([value]) => value === 'MEILLEUR'));
    assert.ok(recorder.calls.some(([value]) => value === 'TEMPS'));
    assert.ok(recorder.calls.every(([value]) => value !== 'INDEX'));
  }
});

test('keeps the generation summary Index column and explicit first-name Index view unchanged', () => {
  const document = fixture(), artwork = { triangles: {}, mascot: {} };
  document.races[0].analytics.firstNames = module({ groups: { MALE: [{ key: 'Alpha', stats: stats() }] } });
  for (const settings of [config('R16'), { ...config('R15'), view: 'index' }]) {
    const recorder = canvasRecorder();
    renderRaceCard(recorder.canvas, document, settings, artwork);
    assert.ok(recorder.calls.some(([value]) => value === 'INDEX'));
    assert.ok(recorder.calls.some(([value]) => value === '501'));
    assert.ok(recorder.calls.every(([value]) => value !== 'MEILLEUR'));
  }
});

test('omits source footers while preserving optional card numbering', () => {
  for (const showNumber of [false, true]) {
    const recorder = canvasRecorder(), document = fixture();
    document.metadata.sourceProvider = 'PROVIDER_TEST';
    renderRaceCard(recorder.canvas, document, { ...config('R02'), showNumber }, { triangles: {}, mascot: {} }, { number: 7 });
    assert.ok(recorder.calls.every(([value]) => !value.includes('Source') && !value.includes('PROVIDER')));
    assert.deepEqual(recorder.calls.filter(([, x, y]) => x === 750 && y === 1285).map(([value]) => value), showNumber ? ['07'] : []);
    assert.ok(recorder.calls.some(([value, x, y]) => value === 'RUNNING DATA TECH' && x === 72 && y === 1285));
  }
});

test('all Race tables use Open Sans 600 cells and 800 first columns and headers without changing title fonts', () => {
  const document = poiFixture(2), analytics = document.races[0].analytics;
  const podium = [{ rank: 1, firstName: 'Alpha', lastName: 'Test', countryCode: 'FR', finishTimeSec: 3600, index: 600 }];
  analytics.top10 = module({ MALE: podium, FEMALE: podium });
  analytics.firstNames = module({ groups: { MALE: [{ key: 'Alpha', stats: stats() }] } });
  analytics.countries = module({ groups: { ALL: [{ key: 'FR', stats: stats() }] } });
  for (const id of ['R03', 'R06', 'R07', 'R08', 'R09', 'R15', 'R16', 'R17']) {
    const recorder = canvasRecorder(), settings = config(id);
    if (id === 'R06') settings.view = 'table';
    const data = renderRaceCard(recorder.canvas, document, settings, { triangles: {}, mascot: {} });
    assert.equal(data.available, true, id);
    const heading = recorder.fills.find(fill => fill.width === 936 && fill.color === '#3157e8');
    const rows = recorder.fills.filter(fill => fill.width === 936 && fill.y >= heading.y + heading.height && fill.y < 1170);
    const firstColumnX = { R03: 92, R06: 90, R07: 84, R08: 83, R09: 83, R15: 90, R16: 90, R17: 90 }[id];
    let bodyCount = 0, headingCount = 0, firstColumnCount = 0;
    recorder.texts.forEach((text, i) => {
      if (text.y >= heading.y && text.y <= heading.y + heading.height) {
        assert.match(recorder.fonts[i].font, /^800 [\d.]+px "Open Sans",/, `${id} header`);
        headingCount++;
      } else if (rows.some(row => text.y >= row.y && text.y <= row.y + row.height)) {
        if (text.x === firstColumnX) {
          assert.match(recorder.fonts[i].font, /^800 [\d.]+px "Open Sans",/, `${id} first column`);
          firstColumnCount++;
        } else {
          assert.match(recorder.fonts[i].font, /^600 [\d.]+px "Open Sans",/, `${id} body`);
          bodyCount++;
        }
      }
    });
    assert.ok(bodyCount > 0 && headingCount > 0 && firstColumnCount > 0, id);
    assert.match(recorder.fonts.find(call => call.value === 'COURSE TEST').font, /^700 [\d.]+px "Open Sans",/);
    assert.ok(recorder.fonts.some(call => call.font.includes('"Russo One"')));
    assert.match(recorder.fonts.find(call => call.value === 'RUNNING DATA TECH').font, /^500 [\d.]+px "DM Mono",/);
  }
});

test('partial cards omit quality footers without hiding their status or coverage from the Studio', () => {
  for (const id of ['R02', 'R03', 'R07']) {
    for (const rate of [.3, null]) {
      const document = poiFixture(2), recorder = canvasRecorder();
      const source = document.races[0].analytics[id === 'R07' ? 'poiAnalytics' : 'summary'];
      source.status = 'PARTIAL';
      source.coverage = { rate };
      const data = renderRaceCard(recorder.canvas, document, config(id), { triangles: {}, mascot: {} });
      assert.equal(data.status, 'PARTIAL');
      assert.equal(data.available, true);
      assert.equal(data.coverage.rate, rate);
      assert.ok(recorder.calls.every(([value]) => !/Données partielles|couverture/.test(value)));
      assert.ok(recorder.calls.some(([value]) => value === 'RUNNING DATA TECH'));
    }
  }
});

test('grows short Open Sans headings to full width and shrinks long ones above smaller Russo One titles', () => {
  const artwork = { triangles: {}, mascot: {} };
  for (const courseName of ['40 BOSSES - 2026', 'Un très long nom de course à travers les montagnes et les vallées']) {
    for (const height of [1350, 1920]) {
      const recorder = canvasRecorder(), g = recorder.canvas.getContext('2d');
      drawVisualHeader(g, { artwork, palette: visualPalette, height, courseName, title: 'Le profil', subtitle: 'Un passage' });
      drawVisualSignature(g, 'RUNNING DATA PLAN', height);
      const primary = recorder.fonts.filter(call => call.value === courseName.toLocaleUpperCase('fr-FR'));
      assert.equal(primary.length, 1);
      assert.ok(primary[0].font.includes('"Open Sans"'));
      const size = Number(primary[0].font.match(/ ([\d.]+)px /)[1]);
      assert.ok(Math.abs(courseName.length * size * .6 - 936) < 1e-6);
      if (courseName === '40 BOSSES - 2026') assert.ok(size > 78);
      assert.ok(recorder.fonts.find(call => call.value === 'LE PROFIL').font.includes('"Russo One"'));
      assert.ok(recorder.fonts.find(call => call.value === 'Un passage').font.includes('"Russo One"'));
      for (const value of ['LE PROFIL', 'Un passage']) {
        const secondarySize = Number(recorder.fonts.find(call => call.value === value).font.match(/ ([\d.]+)px /)[1]);
        assert.ok(secondarySize < size && secondarySize <= 56);
      }
      assert.ok(recorder.calls.some(([value, x, y]) => value === 'RUNNING DATA PLAN' && x === 72 && y === height - 65));
    }
    const race = canvasRecorder();
    renderRaceCard(race.canvas, fixture(), { ...config('R02'), title: courseName, subtitle: 'Le bilan' }, artwork);
    const primary = race.fonts.filter(call => call.value === courseName.toLocaleUpperCase('fr-FR'));
    assert.equal(primary.length, 1);
    assert.ok(primary[0].font.includes('"Open Sans"'));
    const size = Number(primary[0].font.match(/ ([\d.]+)px /)[1]);
    assert.ok(Math.abs(courseName.length * size * .6 - 936) < 1e-6);
    assert.ok(race.fonts.find(call => call.value === 'Le bilan').font.includes('"Russo One"'));
  }
});

test('scales automatic title width with the saved setting while keeping its subtitle smaller', () => {
  const recorder = canvasRecorder();
  renderRaceCard(recorder.canvas, fixture(), { ...config('R02'), title: 'Une course', subtitle: 'Un résultat', titleSize: 52 }, { triangles: {}, mascot: {} });
  const title = recorder.fonts.find(call => call.value === 'UNE COURSE');
  const subtitle = recorder.fonts.find(call => call.value === 'Un résultat');
  const size = call => Number(call.font.match(/ (\d+(?:\.\d+)?)px /)[1]);
  assert.ok(size(subtitle) < size(title));
  assert.ok(Math.abs('UNE COURSE'.length * size(title) * .6 - 936 * 52 / 78) < 1e-6);
});

test('keeps very short headings and long secondary text inside the reserved header without overlaps', () => {
  for (const height of [1350, 1920]) {
    const recorder = canvasRecorder(), roof = height === 1920 ? 226 : 112;
    drawVisualHeader(recorder.canvas.getContext('2d'), {
      artwork: { triangles: {} }, palette: visualPalette, height, courseName: 'A',
      title: 'Un titre secondaire long pour expliquer les difficultés du parcours',
      subtitle: 'Une précision supplémentaire qui accompagne les données',
      caption: 'KM 0 → 120,82',
    });
    let bottom = roof - 60;
    recorder.texts.forEach(text => {
      const font = recorder.fonts.find(call => call.value === text.value);
      const size = Number(font.font.match(/ ([\d.]+)px /)[1]);
      assert.ok(text.y - size * .75 >= bottom - 1e-6);
      bottom = text.y + size * .15;
      assert.ok(bottom <= roof + 280);
    });
  }
});

test('ZIP uses valid CRC32, UTF-8 filenames and matching central directory offsets', async () => {
  assert.equal(crc32(new TextEncoder().encode('123456789')), 0xcbf43926);
  const payloads = [new Blob(['first']), new Blob(['second'])];
  const zip = await raceZip([{ name: '01-test.png', blob: payloads[0] }, { name: '02-épreuve.png', blob: payloads[1] }]);
  const bytes = new Uint8Array(await zip.arrayBuffer()), view = new DataView(bytes.buffer);
  const end = bytes.length - 22, directory = view.getUint32(end + 16, true);
  assert.equal(view.getUint32(end, true), 0x06054b50);
  assert.equal(view.getUint16(end + 10, true), 2);
  let cursor = directory;
  for (let i = 0; i < 2; i++) {
    assert.equal(view.getUint32(cursor, true), 0x02014b50);
    const local = view.getUint32(cursor + 42, true), length = view.getUint16(cursor + 28, true);
    assert.equal(view.getUint32(local, true), 0x04034b50);
    assert.equal(view.getUint16(local + 6, true), 0x0800);
    const body = local + 30 + view.getUint16(local + 26, true), size = view.getUint32(local + 18, true);
    assert.equal(new TextDecoder().decode(bytes.slice(body, body + size)), await payloads[i].text());
    assert.equal(view.getUint32(local + 14, true), crc32(bytes.slice(body, body + size)));
    cursor += 46 + length;
  }
  assert.equal(cursor, end);
  await assert.rejects(() => raceZip([]), /contenir/);
  await assert.rejects(() => raceZip([{ name: '../bad.png', blob: payloads[0] }]), /invalide/);
});
