export const raceStatuses = ['AVAILABLE', 'PARTIAL', 'UNAVAILABLE', 'NOT_APPLICABLE', 'NOT_EVALUATED'];
export const raceSexLabels = { ALL: 'Tous', MALE: 'Hommes', FEMALE: 'Femmes' };
const sexes = ['ALL', 'MALE', 'FEMALE'];
const definitions = [
  ['R01', 'Couverture', 'Race Analysis', 'summary', sexes],
  ['R02', 'La course en chiffres', 'La course en chiffres', 'summary', sexes],
  ['R03', 'Hommes vs Femmes', 'Hommes vs Femmes', 'summary', ['ALL']],
  ['R04', 'Distribution des chronos', 'Les chronos de la course', 'finishTimeDistribution', sexes],
  ['R05', 'Distribution des Index', 'Les UTMB Index', 'indexDistribution', sexes],
  ['R06', 'Chrono selon l’Index', 'Quel chrono selon ton Index ?', 'indexDistribution', sexes],
  ['R07', 'Passages aux POI selon l’Index', 'Les passages selon l’Index', 'poiAnalytics', sexes],
  ['R08', 'Top 10 Hommes', 'Le top 10 hommes', 'top10', ['MALE']],
  ['R09', 'Top 10 Femmes', 'Le top 10 femmes', 'top10', ['FEMALE']],
  ['R10', 'Passages du Top 8 Hommes', 'Les passages du Top 8 hommes', 'top10', ['MALE']],
  ['R11', 'Passages du Top 8 Femmes', 'Les passages du Top 8 femmes', 'top10', ['FEMALE']],
  ['R12', 'Tronçons du Top 8 Hommes', 'Les tronçons du Top 8 hommes', 'top10', ['MALE']],
  ['R13', 'Tronçons du Top 8 Femmes', 'Les tronçons du Top 8 femmes', 'top10', ['FEMALE']],
  ['R15', 'Les prénoms', 'Les prénoms de la course', 'firstNames', ['MALE', 'FEMALE']],
  ['R16', 'Les générations', 'Les générations', 'ageCategories', sexes],
  ['R17', 'Les nationalités', 'Les nationalités', 'countries', sexes],
];
export const raceModels = definitions.map(([id, name, title, module, sexes], order) => ({
  id, name, title, module, sexes, order,
}));
export const raceNumber = value => typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : null;
export const raceRate = value => raceNumber(value) !== null && value <= 1 ? value : null;
export const raceCount = value => raceNumber(value) === null ? '—' : value.toLocaleString('fr-FR', { maximumFractionDigits: 0 });
export const racePercent = value => raceRate(value) === null ? '—' : `${(100 * value).toLocaleString('fr-FR', { maximumFractionDigits: 1 })} %`;
export function raceDuration(value) {
  if (raceNumber(value) === null) return '—';
  const seconds = Math.round(value);
  return `${Math.floor(seconds / 3600)}:${String(Math.floor(seconds / 60) % 60).padStart(2, '0')}:${String(seconds % 60).padStart(2, '0')}`;
}

export function raceDurationMinutes(value) {
  if (raceNumber(value) === null) return '—';
  const minutes = Math.floor(value / 60);
  return `${String(Math.floor(minutes / 60)).padStart(2, '0')}h${String(minutes % 60).padStart(2, '0')}`;
}

export function raceSummaryRows(stats) {
  return [
    ['INSCRITS', raceCount(stats?.registered)], ['PARTANTS', raceCount(stats?.starters)],
    ['FINISHERS', raceCount(stats?.finishers)], ['ABANDONS', raceCount(stats?.statusCounts?.WITHDRAWN)],
    ['HORS DÉLAI', raceCount(stats?.statusCounts?.OUT_OF_TIME)], ['TAUX DE FINISH', racePercent(stats?.finishRate)],
    ['CHRONO MÉDIAN', raceDuration(stats?.finishTimeSec?.median)], ['INDEX MÉDIAN', raceCount(stats?.index?.median)],
  ];
}

const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const named = value => typeof value === 'string' && value.trim().length > 0;
const expectedUnits = { distance: 'km', elevation: 'm', duration: 's', speed: 'km/h', pace: 's/km', vam: 'm/h', rates: 'fraction_0_1' };

export function parseRaceDocument(input) {
  let document;
  try {
    document = typeof input === 'string' ? JSON.parse(input) : input;
  } catch (error) {
    throw new Error(`JSON illisible : ${error.message}`);
  }
  if (!object(document) || document.metadata?.documentType !== 'RDT_ANALYTICS') {
    throw new Error('Ce fichier n’est pas un document RDT_ANALYTICS.');
  }
  if (!/^1\.0\.\d+$/.test(document.metadata.schemaVersion ?? '')) {
    throw new Error(`Version RDT non prise en charge : ${document.metadata.schemaVersion ?? 'absente'} (attendu : 1.0.x).`);
  }
  for (const [key, unit] of Object.entries(expectedUnits)) {
    if (document.metadata.units?.[key] !== unit) throw new Error(`Unité incompatible pour ${key} : attendu ${unit}.`);
  }
  if (document.metadata.isTemplate === true) throw new Error('Importez un export de course, pas le modèle JSON vide.');
  if (!object(document.event) || !named(document.event.name)) throw new Error('Le nom de l’événement manque.');
  if (!Array.isArray(document.races) || !document.races.length) throw new Error('Le document ne contient aucune course.');
  const ids = new Set();
  for (const race of document.races) {
    if (!object(race) || !named(race.id) || !named(race.name)) throw new Error('Une course doit avoir un identifiant et un nom.');
    if (ids.has(race.id)) throw new Error(`Identifiant de course dupliqué : ${race.id}.`);
    ids.add(race.id);
  }
  return document;
}

// Keep only the modules used by this series before crossing the worker boundary.
export function compactRaceDocument(document) {
  const modules = new Set([...raceModels.map(model => model.module), 'ageBands']);
  return {
    metadata: document.metadata, event: document.event, quality: document.quality,
    races: document.races.map(race => ({
      id: race.id, name: race.name, course: race.course, quality: race.quality,
      analytics: Object.fromEntries([...modules].filter(key => race.analytics?.[key]).map(key => [key, race.analytics[key]])),
    })),
  };
}

export function raceModel(id) {
  const model = raceModels.find(model => model.id === id);
  if (!model) throw new Error(`Modèle inconnu : ${id}.`);
  return model;
}

export function createRaceConfig(modelId, raceId) {
  const model = raceModel(modelId);
  return {
    modelId, raceId, sex: model.sexes[0], title: '', subtitle: '', titleSize: 78,
    accent: '#3157e8', showLogo: true, showMascot: true, showNumber: false,
    metric: 'starters', view: modelId === 'R06' ? 'chart' : 'summary',
    sort: 'count', minCount: 10, ageMode: 'categories', page: 0,
  };
}

export function validateRaceConfig(config) {
  if (!object(config)) throw new Error('Configuration de carte absente.');
  const model = raceModel(config.modelId);
  if (!named(config.raceId) || !model.sexes.includes(config.sex)) throw new Error('Course ou filtre de sexe invalide.');
  for (const key of ['title', 'subtitle']) {
    if (typeof config[key] !== 'string' || config[key].length > 70) throw new Error('Titre ou sous-titre invalide (70 caractères maximum).');
  }
  if (!/^#[0-9a-f]{6}$/i.test(config.accent) || raceNumber(config.titleSize) === null || config.titleSize < 52 || config.titleSize > 78) {
    throw new Error('Couleur ou taille de titre invalide.');
  }
  for (const key of ['showLogo', 'showMascot', 'showNumber']) {
    if (typeof config[key] !== 'boolean') throw new Error(`Option ${key} invalide.`);
  }
  if (!['starters', 'finishers', 'withdrawn', 'sexes'].includes(config.metric)
    || !['summary', 'times', 'index', 'chart', 'table'].includes(config.view)
    || !['count', 'time', 'index'].includes(config.sort)
    || !['categories', 'bands'].includes(config.ageMode)
    || !Number.isInteger(config.page) || config.page < 0
    || !Number.isInteger(config.minCount) || config.minCount < 1) throw new Error('Paramètres de carte invalides.');
  if (config.modelId === 'R06' && !['chart', 'table'].includes(config.view)) throw new Error('Vue Index/chrono invalide.');
  if (['R15', 'R16', 'R17'].includes(config.modelId) && !['summary', 'times', 'index'].includes(config.view)) throw new Error('Vue de statistiques invalide.');
  if (config.modelId === 'R05' && config.metric === 'sexes' && config.sex !== 'ALL') throw new Error('La comparaison H/F utilise le filtre Tous.');
  return config;
}

const issueText = value => typeof value === 'string' ? value : value?.message ?? value?.code ?? 'Signalement sans description.';
export function raceDiagnostics(document, race) {
  const issues = [...new Set([document.quality?.issues, race?.quality?.issues].flatMap(value =>
    value == null ? [] : Array.isArray(value) ? value.map(issueText) : ['Format de signalements non reconnu.']))];
  const decisions = [document.quality?.postflight?.decision, document.quality?.preflight?.decision];
  const status = decisions.some(decision => ['NO_GO', 'NO GO', 'NO-GO', 'BLOCKED'].includes(decision)) ? 'NO GO'
    : decisions.includes('PARTIAL') || issues.length ? 'PARTIAL' : 'GO';
  return { status, issues, publicationAllowed: document.quality?.publicationAllowed };
}

const numericStats = stats => object(stats) && [stats.starters, stats.finishers, stats.finishTimeSec?.median, stats.index?.median].some(value => raceNumber(value) !== null);
const usable = source => ['AVAILABLE', 'PARTIAL'].includes(source?.status);
const array = value => Array.isArray(value) ? value : [];
const grouped = (source, sex) => array(source?.data?.groups?.[sex]).filter(object);
const numericSort = (a, b, descending = false) => {
  const x = raceNumber(a), y = raceNumber(b);
  if (x === null) return y === null ? 0 : 1;
  if (y === null) return -1;
  return (descending ? -1 : 1) * (x - y);
};

function coursePoints(race) {
  const points = array(race.course?.points).filter(point => object(point) && named(point.id)
    && raceNumber(point.distanceKm) !== null && point.distanceKm > 0 && point.role !== 'START')
    .slice().sort((a, b) => a.distanceKm - b.distanceKm);
  if (new Set(points.map(point => point.id)).size !== points.length
    || points.some((point, i) => point.role === 'FINISH' && i !== points.length - 1)) return null;
  return points.map(point => ({ ...point, name: named(point.name) ? point.name : `POI ${point.id}` }));
}

function selectPoiPoints(points, limit = 5) {
  if (points.length <= limit) return points;
  const selected = [], end = points.at(-1).distanceKm;
  let start = 0;
  for (let i = 0; i < limit - 1; i++) {
    const target = end * (i + 1) / limit;
    let best = start;
    for (let j = start + 1; j <= points.length - (limit - i); j++) {
      if (Math.abs(points[j].distanceKm - target) < Math.abs(points[best].distanceKm - target)) best = j;
    }
    selected.push(points[best]);
    start = best + 1;
  }
  selected.push(points.at(-1));
  return selected;
}

function segmentGains(race, allPoints, selected) {
  const starts = array(race.course?.points).filter(point => object(point) && named(point.id)
    && point.distanceKm === 0);
  if (starts.length !== 1 || allPoints.some(point => point.id === starts[0].id)) return selected.map(() => null);
  const points = [starts[0], ...allPoints], segments = array(race.course?.segments);
  let fromIndex = 0;
  return selected.map(point => {
    const toIndex = points.findIndex(candidate => candidate.id === point.id);
    if (toIndex <= fromIndex) return null;
    let gain = 0;
    for (let i = fromIndex; i < toIndex; i++) {
      const matches = segments.filter(segment => segment?.fromPointId === points[i].id && segment?.toPointId === points[i + 1].id);
      if (matches.length !== 1 || raceNumber(matches[0].elevationGainM) === null) {
        gain = null;
        break;
      }
      gain += matches[0].elevationGainM;
    }
    fromIndex = toIndex;
    return gain;
  });
}

function poiTable(race, sex) {
  const index = race.analytics?.indexDistribution;
  const bins = grouped(index, 'ALL').filter(row => raceNumber(row.lowerBound) !== null);
  const invalid = reason => ({ rows: [], points: [], pointCount: 0, missing: false, reason });
  if (!usable(index) || index.data?.binWidth !== 50 || !bins.length
    || bins.some(row => !named(row.key) || raceNumber(row.upperBound) === null || Math.abs(row.upperBound - row.lowerBound - 50) > 1e-6)
    || new Set(bins.map(row => row.key)).size !== bins.length) {
    return invalid('Les tranches d’Index de 50 points de la population Tous manquent ou sont incompatibles.');
  }
  let points = coursePoints(race);
  if (!points) return invalid('Les POI doivent être uniques et l’arrivée doit fermer le parcours.');
  const byKey = new Map(bins.map(bin => [bin.key, new Map()]));
  const pointIds = new Set(points.map(point => point.id));
  const sourceRows = array(race.analytics?.poiAnalytics?.data?.byIndex)
    .filter(row => object(row) && row.sex === sex && row.cohort === 'FINISHERS');
  let missing = false;
  for (const row of sourceRows) {
    if (row.groupKey === 'UNKNOWN' || row.groupKey === 'NOT_PROVIDED') continue;
    const cells = byKey.get(row.groupKey);
    if (!cells) return invalid('Une tranche d’Index des POI ne correspond pas aux tranches du JSON.');
    if (!pointIds.has(row.pointId)) {
      if (!array(race.course?.points).some(point => point?.id === row.pointId && (point.role === 'START' || point.distanceKm === 0))) missing = true;
      continue;
    }
    if (cells.has(row.pointId)) return invalid('Plusieurs médianes sont fournies pour un même Index et POI.');
    cells.set(row.pointId, raceNumber(row.elapsedSec?.median));
  }
  points = points.filter(point => point.role === 'FINISH'
    || [...byKey.values()].some(cells => cells.get(point.id) != null));
  const rows = bins.slice().sort((a, b) => a.lowerBound - b.lowerBound);
  if (rows.length > 24) return invalid('Plus de 24 tranches d’Index : le tableau ne tiendrait pas lisiblement sur une carte.');
  const pointCount = points.length;
  points = selectPoiPoints(points);
  const tableRows = rows.map(bin => {
    const values = points.map(point => byKey.get(bin.key).get(point.id) ?? null);
    missing ||= values.some(value => value === null);
    return { key: bin.key, label: named(bin.label) ? bin.label : `${bin.lowerBound}–${bin.upperBound - 1}`, values };
  });
  return {
    points, pointCount, rows: tableRows, missing,
    reason: 'Aucun temps médian de passage exploitable pour les finishers de cette population.',
  };
}

function topPoiTable(race, sex, source, segments) {
  const invalid = reason => ({ rows: [], points: [], pointCount: 0, missing: false, reason });
  let points = coursePoints(race);
  if (!points) return invalid('Les POI doivent être uniques et l’arrivée doit fermer le parcours.');
  const ranked = array(source?.data?.[sex]).filter(object).map(row => ({
    ...row, position: row.rankSex ?? row.rank,
  })).filter(row => Number.isInteger(row.position) && row.position >= 1 && row.position <= 8)
    .sort((a, b) => a.position - b.position).slice(0, 8);
  if (!ranked.length) return invalid('Aucun classement du Top 8 exploitable pour cette population.');
  const passings = [];
  for (const runner of ranked) {
    const cells = new Map();
    for (const passing of array(runner.passings).filter(object)) {
      if (!named(passing.pointId)) continue;
      if (cells.has(passing.pointId)) return invalid('Plusieurs passages sont fournis pour un même coureur et POI.');
      cells.set(passing.pointId, raceNumber(passing.elapsedSec));
    }
    passings.push(cells);
  }
  if (!segments) points = points.filter(point => point.role === 'FINISH' || passings.some(cells => cells.get(point.id) != null));
  const pointCount = points.length;
  const allPoints = points;
  points = selectPoiPoints(allPoints, segments ? 6 : 5);
  if (segments) {
    const start = { name: 'Départ', distanceKm: 0 };
    const gains = segmentGains(race, allPoints, points);
    points = points.map((point, i, selected) => ({ ...point, from: i ? selected[i - 1] : start, elevationGainM: gains[i] }));
  }
  const rows = ranked.map((runner, i) => ({
    key: String(runner.position), position: runner.position,
    label: [runner.firstName, runner.lastName].filter(named).join(' ') || 'Nom non communiqué',
    values: points.map(point => {
      const end = passings[i].get(point.id) ?? null;
      if (!segments) return end;
      const start = point.from.id ? passings[i].get(point.from.id) ?? null : 0;
      return start !== null && end !== null && end >= start ? end - start : null;
    }),
  }));
  return {
    points, pointCount, rows,
    missing: rows.length < 8 || rows.some(row => row.values.some(value => value === null))
      || segments && points.some(point => point.elevationGainM === null),
    reason: `Aucun temps ${segments ? 'de tronçon' : 'de passage'} exploitable pour le Top 8 de cette population.`,
  };
}

export function raceCardData(document, config) {
  validateRaceConfig(config);
  const model = raceModel(config.modelId), race = document.races.find(race => race.id === config.raceId);
  if (!race) throw new Error(`Course introuvable : ${config.raceId}. Appliquez la configuration à une course du fichier.`);
  const moduleName = model.id === 'R16' && config.ageMode === 'bands' ? 'ageBands' : model.module;
  const source = race.analytics?.[moduleName];
  const summary = race.analytics?.summary, sexStats = usable(summary) ? summary.data : null, stats = sexStats?.[config.sex];
  let rows = [], comparison, poi, hasData = false, missing = false, shapeReason = '';
  if (model.id === 'R01') hasData = true;
  else if (model.id === 'R02') hasData = raceSummaryRows(stats).some(([, value]) => value !== '—');
  else if (model.id === 'R03') {
    comparison = usable(source) ? { MALE: source.data?.MALE, FEMALE: source.data?.FEMALE, UNKNOWN: source.data?.UNKNOWN } : {};
    hasData = numericStats(comparison.MALE) || numericStats(comparison.FEMALE);
    missing = !numericStats(comparison.MALE) || !numericStats(comparison.FEMALE);
  } else if (model.id === 'R04') {
    rows = grouped(source, config.sex).filter(row => raceNumber(row.lowerSec) !== null && raceNumber(row.upperSec) !== null && row.upperSec > row.lowerSec && raceNumber(row.count) !== null)
      .sort((a, b) => a.lowerSec - b.lowerSec);
    const width = rows.length ? rows[0].upperSec - rows[0].lowerSec : 0;
    const tolerance = Math.max(1, width) * 1e-6;
    hasData = source?.data?.binCount === 10 && array(source?.data?.groups?.[config.sex]).length === 10 && rows.length === 10
      && rows.every((row, i) => Math.abs(row.upperSec - row.lowerSec - width) <= tolerance
        && (i === 0 || Math.abs(row.lowerSec - rows[i - 1].upperSec) <= tolerance));
    if (!hasData && usable(source)) shapeReason = 'Le JSON doit fournir dix tranches de chronos contiguës de même durée.';
    missing = rows.some(row => raceRate(row.share) === null);
  } else if (model.id === 'R07') {
    poi = poiTable(race, config.sex);
    rows = poi.rows;
    hasData = rows.some(row => row.values.some(value => value !== null));
    missing = poi.missing;
    if (!hasData) shapeReason = poi.reason;
  } else if (['R10', 'R11', 'R12', 'R13'].includes(model.id)) {
    poi = topPoiTable(race, config.sex, source, ['R12', 'R13'].includes(model.id));
    rows = poi.rows;
    hasData = rows.some(row => row.values.some(value => value !== null));
    missing = poi.missing;
    if (!hasData) shapeReason = poi.reason;
  } else if (['R08', 'R09'].includes(model.id)) {
    rows = array(source?.data?.[config.sex]).filter(object).slice().sort((a, b) => numericSort(a.rank, b.rank)).slice(0, 10);
    hasData = rows.some(row => raceNumber(row.finishTimeSec) !== null);
  } else {
    rows = grouped(source, config.sex).filter(row => object(row) && object(row.stats));
    if (model.id === 'R05' && config.metric === 'sexes') {
      const bySex = Object.fromEntries(['MALE', 'FEMALE'].map(sex => [sex, new Map(grouped(source, sex).map(row => [row.key, row]))]));
      rows = rows.map(row => ({ ...row, male: bySex.MALE.get(row.key)?.stats?.starters, female: bySex.FEMALE.get(row.key)?.stats?.starters }));
    }
    if (model.id === 'R06') {
      rows = rows.filter(row => raceNumber(row.lowerBound) !== null && (config.view === 'chart' ? raceNumber(row.stats.finishTimeSec?.median) !== null
        : ['min', 'median', 'max'].some(key => raceNumber(row.stats.finishTimeSec?.[key]) !== null)));
      missing = rows.some(row => ['min', 'median', 'max'].some(key => raceNumber(row.stats.finishTimeSec?.[key]) === null));
    }
    if (['R05', 'R06'].includes(model.id)) rows = rows.slice().sort((a, b) => numericSort(a.lowerBound, b.lowerBound));
    else {
      if (config.sort !== 'count') rows = rows.filter(row => {
        const value = config.sort === 'time' ? row.stats.finishTimeSec?.median : row.stats.index?.median;
        return raceNumber(value) !== null && (model.id !== 'R17' || raceNumber(row.stats.starters) !== null && row.stats.starters >= config.minCount);
      });
      rows = rows.slice().sort((a, b) => {
        const delta = config.sort === 'time' ? numericSort(a.stats.finishTimeSec?.median, b.stats.finishTimeSec?.median)
          : config.sort === 'index' ? numericSort(a.stats.index?.median, b.stats.index?.median, true)
          : numericSort(a.stats.starters, b.stats.starters, true);
        return delta || String(a.key).localeCompare(String(b.key), 'fr');
      });
    }
    hasData = rows.some(row => {
      if (model.id === 'R05') return config.metric === 'sexes' ? raceNumber(row.male) !== null || raceNumber(row.female) !== null
        : raceNumber(config.metric === 'withdrawn' ? row.stats.statusCounts?.WITHDRAWN : row.stats[config.metric]) !== null;
      if (config.view === 'times' || config.view === 'index') {
        const stats = config.view === 'times' ? row.stats.finishTimeSec : row.stats.index;
        return ['min', 'median', 'max'].some(key => raceNumber(stats?.[key]) !== null);
      }
      return numericStats(row.stats);
    });
    if (['R05', 'R06'].includes(model.id) && usable(source)
      && (source.data?.binWidth !== 50 || grouped(source, config.sex).some(row =>
        raceNumber(row.lowerBound) !== null && (raceNumber(row.upperBound) === null || Math.abs(row.upperBound - row.lowerBound - 50) > 1e-6)))) {
      hasData = false;
      shapeReason = 'Le JSON doit fournir des tranches d’Index de 50 points.';
    }
  }
  const blockedStatus = source && !usable(source) ? raceStatuses.includes(source.status) ? source.status : 'NOT_EVALUATED' : null;
  const status = model.id === 'R01' ? 'AVAILABLE' : blockedStatus
    ?? (!hasData ? 'UNAVAILABLE' : missing || source?.status === 'PARTIAL' ? 'PARTIAL' : 'AVAILABLE');
  const pages = ['R07', 'R10', 'R11', 'R12', 'R13'].includes(model.id) ? 1 : Math.max(1, Math.ceil(rows.length / 10)), page = Math.min(config.page, pages - 1);
  return {
    model, race, stats: stats ?? {}, sexStats, comparison, status,
    available: ['AVAILABLE', 'PARTIAL'].includes(status),
    reason: shapeReason || source?.reason || (!hasData ? 'Aucune donnée exploitable pour ces paramètres.' : ''),
    coverage: model.id === 'R01' ? null : source?.coverage,
    rows: ['R07', 'R10', 'R11', 'R12', 'R13'].includes(model.id) ? rows : rows.slice(page * 10, (page + 1) * 10), totalRows: rows.length, page, pages,
    points: poi?.points, pointCount: poi?.pointCount,
    winner: ['R08', 'R09'].includes(model.id) ? rows.find(row => row.rank === 1)?.finishTimeSec : null,
  };
}

export function countryLabel(code) {
  if (typeof code !== 'string' || !/^[A-Z]{2}$/.test(code)) return { flag: '', name: code === 'UNKNOWN' ? 'Inconnu' : typeof code === 'string' ? code : '—' };
  const flag = String.fromCodePoint(...[...code].map(char => char.charCodeAt(0) + 127397));
  return { flag, name: new Intl.DisplayNames(['fr'], { type: 'region' }).of(code) };
}

export function createRaceProject(source, draft, cards, includeFollowCard = true) {
  if (typeof includeFollowCard !== 'boolean') throw new Error('Option de carte finale invalide.');
  return {
    type: 'RDT_STUDIO_PROJECT', version: 1, source,
    includeFollowCard,
    draft: { ...validateRaceConfig(draft) },
    cards: cards.map(card => ({ ...validateRaceConfig(card) })),
  };
}

export function parseRaceProject(input) {
  let project;
  try { project = JSON.parse(input); }
  catch (error) { throw new Error(`Configuration illisible : ${error.message}`); }
  if (project?.type !== 'RDT_STUDIO_PROJECT' || project.version !== 1 || !Array.isArray(project.cards)) throw new Error('Format de configuration non pris en charge.');
  if (project.includeFollowCard !== undefined && typeof project.includeFollowCard !== 'boolean') throw new Error('Option de carte finale invalide.');
  validateRaceConfig(project.draft);
  project.cards.forEach(validateRaceConfig);
  return project;
}
