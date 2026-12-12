import { haversine } from './gps-3d-core.js?v=23';

export const slopeLabels = ['Descente raide (< −12 %)', 'Descente (−12 à < −3 %)', 'Roulant (−3 à 3 %)', 'Montée (> 3 à 10 %)', 'Raide (> 10 à 20 %)', 'Très raide (> 20 %)', 'Pente inconnue'];
export const unknownSlopeBin = slopeLabels.length - 1;
export const minProfileBandM = 400;
export const localSlopeWindowM = 50;
export const slopeBin = slope => !Number.isFinite(slope) ? unknownSlopeBin : slope < -12 ? 0 : slope < -3 ? 1 : slope <= 3 ? 2 : slope <= 10 ? 3 : slope <= 20 ? 4 : 5;

export function localSlopeEvaluator(points) {
  const altitudeAlong = () => {
    let right = 1;
    return distance => {
      if (distance <= points[0].d) return points[0].altitude;
      while (points[right].d < distance) right++;
      const a = points[right - 1], b = points[right];
      return a.altitude + (b.altitude - a.altitude) * (distance - a.d) / (b.d - a.d);
    };
  };
  const leftAltitude = altitudeAlong(), rightAltitude = altitudeAlong();
  const first = points[0].d, last = points.at(-1).d;
  return (start, end) => {
    const mid = start + (end - start) / 2;
    const from = Math.max(first, mid - localSlopeWindowM / 2);
    const to = Math.min(last, mid + localSlopeWindowM / 2);
    return 100 * (rightAltitude(to) - leftAltitude(from)) / (to - from);
  };
}

export function localSlopeClassifier(points) {
  const evaluate = localSlopeEvaluator(points);
  return (start, end) => slopeBin(evaluate(start, end));
}

function* altitudeGroups(route) {
  const edges = route.edges;
  const known = edge => Number.isFinite(edge.a.altitude) && Number.isFinite(edge.b.altitude);
  for (let i = 0; i < edges.length;) {
    const first = edges[i];
    if (!known(first)) { i++; continue; }
    const start = i;
    const points = [{ d: first.start, altitude: first.a.altitude }];
    do {
      const edge = edges[i++];
      points.push({ d: edge.end, altitude: edge.b.altitude });
    } while (i < edges.length && (edges[i].continuous ?? edges[i - 1].b === edges[i].a) && known(edges[i]));
    yield { start, end: i, points };
  }
}

const terrainClasses = new WeakMap();

export function visualTerrainBins(route, from, to, scale) {
  let classes = terrainClasses.get(route);
  if (!classes) {
    const edges = route.edges;
    classes = new Uint8Array(edges.length).fill(unknownSlopeBin);
    for (const { start, end, points } of altitudeGroups(route)) {
      const classify = localSlopeClassifier(points);
      for (let j = start; j < end; j++) classes[j] = classify(edges[j].start, edges[j].end);
    }
    terrainClasses.set(route, classes);
  }
  const bins = Array(slopeLabels.length).fill(0);
  for (let i = 0; i < route.edges.length; i++) {
    const edge = route.edges[i];
    if (edge.end <= from) continue;
    if (edge.start >= to) break;
    bins[classes[i]] += (Math.min(to, edge.end) - Math.max(from, edge.start)) * scale;
  }
  return bins;
}

export function visualRouteHighlights(route) {
  const climbs = [], descents = [], difficult = [];
  const epsilon = 1e-8;
  for (const { points } of altitudeGroups(route)) {
    const evaluate = localSlopeEvaluator(points);
    const slopes = [], gain = [0], loss = [0], area = [0];
    for (let i = 0; i + 1 < points.length; i++) {
      const a = points[i], b = points[i + 1], dz = b.altitude - a.altitude;
      const slope = evaluate(a.d, b.d);
      slopes.push(slope);
      gain.push(gain[i] + Math.max(0, dz));
      loss.push(loss[i] + Math.max(0, -dz));
      area.push(area[i] + slope * (b.d - a.d));
    }
    const passage = (from, to) => ({
      from: points[from].d, to: points[to].d,
      distance: points[to].d - points[from].d,
      gain: gain[to] - gain[from], loss: loss[to] - loss[from],
      grade: 100 * (points[to].altitude - points[from].altitude) / (points[to].d - points[from].d),
    });
    const excursions = direction => {
      const found = [];
      let base = 0, extreme = 0;
      for (let i = 1; i < points.length; i++) {
        const height = direction * points[i].altitude;
        const peak = direction * points[extreme].altitude;
        const bottom = direction * points[base].altitude;
        if (height > peak) extreme = i;
        else if (peak > bottom && peak - height > (peak - bottom) * .05) {
          found.push([base, extreme]);
          base = extreme = i;
        } else if (extreme === base && height <= bottom) base = extreme = i;
      }
      if (extreme > base) found.push([base, extreme]);
      return found;
    };
    const steepest100 = (from, to) => {
      const first = points[from].d, last = points[to].d - 100;
      if (last < first - epsilon) return null;
      const starts = [first, Math.max(first, last)];
      for (let i = from; i <= to; i++) {
        for (const d of [points[i].d, points[i].d - 100]) {
          if (d > first && d < last) starts.push(d);
        }
      }
      starts.sort((a, b) => a - b);
      const integral = () => {
        let right = from + 1;
        return d => {
          while (right < to && points[right].d < d) right++;
          return area[right - 1] + slopes[right - 1] * (d - points[right - 1].d);
        };
      };
      const left = integral(), right = integral();
      let best;
      for (const d of starts) {
        const grade = (right(d + 100) - left(d)) / 100;
        if (!best || grade < best.grade - epsilon) best = { from: d, to: d + 100, grade };
      }
      return best;
    };
    for (const [from, to] of excursions(1)) {
      const climb = passage(from, to);
      if (climb.gain > 100 + epsilon) climbs.push(climb);
      let start;
      const finish = end => {
        if (start === undefined) return;
        if (gain[end] - gain[start] >= 100 - epsilon) {
          const steep = {
            ...passage(start, end),
            grade: (area[end] - area[start]) / (points[end].d - points[start].d),
          };
          difficult.push({ ...climb, steep });
        }
        start = undefined;
      };
      for (let i = from; i < to; i++) {
        if (slopes[i] > 20 + epsilon) start ??= i;
        else finish(i);
      }
      finish(to);
    }
    for (const [from, to] of excursions(-1)) {
      const descent = passage(from, to);
      if (descent.loss < 70 - epsilon) continue;
      const steep = steepest100(from, to);
      if (steep && steep.grade < -20 - epsilon) descents.push({ ...descent, steep });
    }
  }
  climbs.sort((a, b) => b.gain - a.gain || a.from - b.from);
  descents.sort((a, b) => a.steep.grade - b.steep.grade || a.from - b.from);
  difficult.sort((a, b) => b.steep.grade - a.steep.grade || b.steep.gain - a.steep.gain || a.from - b.from);
  return { climbs: climbs.slice(0, 2), descent: descents[0] ?? null, hardest: difficult[0] ?? null };
}

export function buildVisualRoute(segments, withTiming = false) {
  const edges = [];
  const samples = [];
  let length = 0;
  for (const points of segments) {
    let previous, group, continuous = false;
    for (const point of points) {
      if (!Number.isFinite(point.lat) || Math.abs(point.lat) > 90 ||
          !Number.isFinite(point.lng) || Math.abs(point.lng) > 180) {
        previous = undefined;
        group = undefined;
        continuous = false;
        continue;
      }
      if (previous) {
        const distance = haversine(previous, point);
        if (distance > 0) {
          edges.push({ a: previous, b: point, start: length, end: length + distance, continuous });
          length += distance;
          continuous = Number.isFinite(previous.altitude) && Number.isFinite(point.altitude);
        } else if (!Number.isFinite(point.altitude) || point.altitude !== previous.altitude) continuous = false;
      }
      if (withTiming) {
        if (!group) samples.push(group = []);
        group.push({ ...point, geo: length });
      }
      previous = point;
    }
  }
  if (!edges.length) throw new Error('Ce GPX ne contient pas de parcours exploitable.');
  return { edges, length, samples };
}

export function parseVisualGpx(text) {
  const doc = new DOMParser().parseFromString(text, 'application/xml');
  if (doc.documentElement.localName !== 'gpx' || doc.getElementsByTagNameNS('*', 'parsererror').length) {
    throw new Error('Le fichier n’est pas un GPX valide.');
  }
  const tracks = [...doc.getElementsByTagNameNS('*', 'trkseg')];
  const containers = tracks.length ? tracks : [...doc.getElementsByTagNameNS('*', 'rte')];
  const number = value => value?.trim() ? Number(value) : NaN;
  let withTiming = false;
  const segments = containers.map(segment => [...segment.children]
    .filter(node => node.localName === (tracks.length ? 'trkpt' : 'rtept'))
    .map(node => {
      const field = name => node.getElementsByTagNameNS('*', name)[0]?.textContent?.trim();
      const elapsed = number(field('elapsedSeconds')), distance = number(field('distanceMeters'));
      const steps = number(field('cadenceSpm')), cad = number(field('cad'));
      const sensor = names => names.map(name => number(field(name))).find(Number.isFinite) ?? NaN;
      const clock = Date.parse(field('time')) / 1000;
      const heartRate = sensor(['heartRateBpm', 'heartrate', 'hr']);
      const power = sensor(['powerWatts', 'power', 'watts', 'PowerInWatts']);
      if ([elapsed, distance, steps, cad, clock, heartRate, power].some(Number.isFinite)) withTiming = true;
      const moving = field('moving')?.toLowerCase();
      const speed = number(field('speedMetersPerSecond'));
      return {
        lat: number(node.getAttribute('lat')),
        lng: number(node.getAttribute('lon')),
        altitude: number([...node.children].find(child => child.localName === 'ele')?.textContent),
        elapsed, clock, distance, heartRate, power,
        cadence: Number.isFinite(steps) ? steps : cad * 2,
        moving: moving ? moving === 'true' || moving === '1' : !Number.isFinite(speed) || speed > .2,
      };
    }));
  return buildVisualRoute(segments, withTiming);
}

export function visualSection(route, from = 0, to = route.length, distanceScale = 1) {
  const edges = [];
  const bins = Array(slopeLabels.length).fill(0);
  let gain = 0;
  let loss = 0;
  for (const edge of route.edges) {
    if (edge.end <= from) continue;
    if (edge.start >= to) break;
    const start = Math.max(from, edge.start), end = Math.min(to, edge.end);
    if (end <= start) continue;
    const span = edge.end - edge.start;
    const known = Number.isFinite(edge.a.altitude) && Number.isFinite(edge.b.altitude);
    const delta = edge.b.altitude - edge.a.altitude;
    const rawLngDelta = edge.b.lng - edge.a.lng;
    const lngDelta = Math.abs(rawLngDelta) > 180 ? rawLngDelta - Math.sign(rawLngDelta) * 360 : rawLngDelta;
    // Clip at the exact slider positions, including within a GPX sample interval.
    const at = distance => {
      const t = (distance - edge.start) / span;
      const lng = edge.a.lng + lngDelta * t;
      return {
        lat: edge.a.lat + (edge.b.lat - edge.a.lat) * t,
        lng: Math.abs(lng) > 180 ? lng - Math.sign(lng) * 360 : lng,
        altitude: known ? edge.a.altitude + delta * t : NaN,
      };
    };
    const slope = 100 * delta / span;
    const bin = slopeBin(slope);
    bins[bin] += (end - start) * distanceScale;
    const clippedDelta = delta * (end - start) / span;
    if (known) {
      gain += Math.max(0, clippedDelta);
      loss += Math.max(0, -clippedDelta);
    }
    edges.push({ start, end, a: at(start), b: at(end), bin });
  }
  const length = Math.max(0, to - from) * distanceScale;
  const hasAltitude = bins.slice(0, unknownSlopeBin).some(value => value > 0);
  return { edges, bins, gain, loss, length, from, to, hasAltitude, complete: hasAltitude && bins[unknownSlopeBin] === 0 };
}

export function visualPresentedGain(section, full, officialGain = null) {
  if (officialGain === null) return section.complete ? section.gain : null;
  if (section.from === full.from && section.to === full.to) return officialGain;
  if (!full.complete || !section.complete || full.gain <= 0) return null;
  return officialGain * section.gain / full.gain;
}

export function visualPresentedLoss(section, full, officialGain = null) {
  if (!section.complete) return null;
  if (officialGain === null) return section.loss;
  if (!full.complete || full.gain <= 0) return null;
  return officialGain * section.loss / full.gain;
}

export function visualCourseSplits(route, distance = route.length, officialGain = null) {
  if (!Number.isFinite(distance) || distance <= 0) throw new Error('La distance du parcours doit être positive.');
  const scale = distance / route.length, full = visualSection(route);
  const unit = Math.min(1000, 10 ** Math.floor(Math.log10(distance / 20)));
  const step = Math.floor(distance / (4 * unit) + 1e-10) * unit;
  const bounds = [0, step, 2 * step, 3 * step, Math.min(4 * step, distance)];
  if (distance - bounds[4] > Math.max(1e-6, distance * 1e-12)) bounds.push(distance);
  else bounds[4] = distance;
  return bounds.slice(1).map((to, i) => {
    const from = bounds[i];
    const section = visualSection(route, from / scale, to === distance ? route.length : to / scale, scale);
    return {
      from, to, distance: to - from,
      gain: visualPresentedGain(section, full, officialGain),
      loss: visualPresentedLoss(section, full, officialGain),
      bins: visualTerrainBins(route, section.from, section.to, scale),
    };
  });
}

export function visualProfileBands(section) {
  const continuous = (last, first) => last && last[0] === first[0] && Math.abs(last[1] - first[1]) <= 1e-6;
  const raw = [];
  for (const edge of section.edges) {
    let band = raw.at(-1);
    if (!band || band.bin !== edge.bin) {
      band = { from: edge.start, to: edge.end, bin: edge.bin, delta: 0, runs: [] };
      raw.push(band);
    }
    band.to = edge.end;
    if (edge.bin === unknownSlopeBin) continue;
    let run = band.runs.at(-1);
    if (!continuous(run?.at(-1), [edge.start, edge.a.altitude])) {
      run = [[edge.start, edge.a.altitude]];
      band.runs.push(run);
    }
    run.push([edge.end, edge.b.altitude]);
    band.delta += edge.b.altitude - edge.a.altitude;
  }
  const scale = section.length / (section.to - section.from);
  const tooShort = band => (band.to - band.from) * scale < minProfileBandM - 1e-8;
  const slopeOf = band => 100 * band.delta / (band.to - band.from);
  const merge = (left, right) => {
    left.to = right.to;
    left.delta += right.delta;
    for (const run of right.runs) {
      const previous = left.runs.at(-1);
      if (continuous(previous?.at(-1), run[0])) {
        for (let i = 1; i < run.length; i++) previous.push(run[i]);
      } else left.runs.push(run);
    }
    left.bin = slopeBin(slopeOf(left));
  };
  const bands = [];
  let pending;
  const flush = () => {
    if (!pending) return;
    const previous = bands.at(-1);
    if (tooShort(pending) && previous && previous.bin !== unknownSlopeBin) merge(previous, pending);
    else bands.push(pending);
    pending = undefined;
  };
  for (const current of raw) {
    if (current.bin === unknownSlopeBin) {
      flush();
      bands.push(current);
      continue;
    }
    if (!pending) pending = current;
    else if (!tooShort(pending)) {
      flush();
      pending = current;
    } else if (!tooShort(current) && bands.at(-1)?.bin < unknownSlopeBin) {
      flush();
      pending = current;
    } else merge(pending, current);
  }
  flush();
  const joined = [];
  for (const band of bands) {
    const previous = joined.at(-1);
    if (previous?.bin === band.bin && band.bin !== unknownSlopeBin) merge(previous, band);
    else joined.push(band);
  }
  return joined.map(({ delta, ...band }) => ({
    ...band,
    colored: band.bin !== unknownSlopeBin && !tooShort(band),
    slope: band.bin === unknownSlopeBin ? null : 100 * delta / (band.to - band.from),
  }));
}

export function demoVisualRoute() {
  const points = Array.from({ length: 241 }, (_, i) => {
    const t = i / 240, angle = t * Math.PI * 2;
    const radius = 1 + .21 * Math.sin(3 * angle) + .12 * Math.cos(5 * angle);
    return {
      lat: 45.9 + .034 * radius * Math.cos(angle),
      lng: 6.85 + .053 * radius * Math.sin(angle),
      altitude: 990 + 560 * Math.exp(-((t - .39) ** 2) / .012)
        + 245 * Math.exp(-((t - .76) ** 2) / .007) + 35 * Math.sin(20 * angle),
    };
  });
  return buildVisualRoute([points]);
}

export function visualRouteKml(route, name) {
  const escapeXml = value => value.replace(/[\x00-\x08\x0B\x0C\x0E-\x1F]/g, '')
    .replace(/[&<>]/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' })[char]);
  const coordinate = point => `${point.lng},${point.lat}`;
  const lines = [];
  let coordinates = [], previous;
  for (const { a, b } of route.edges) {
    if (!previous || previous.lng !== a.lng || previous.lat !== a.lat) {
      coordinates = [coordinate(a)];
      lines.push(coordinates);
    }
    coordinates.push(coordinate(b));
    previous = b;
  }
  const geometry = lines.map(points =>
    `<LineString><tessellate>1</tessellate><coordinates>${points.join(' ')}</coordinates></LineString>`).join('');
  return `<?xml version="1.0" encoding="UTF-8"?>
<kml xmlns="http://www.opengis.net/kml/2.2"><Document>
<Placemark><name>${escapeXml(name)}</name>
<Style><LineStyle><color>ffe85731</color><width>5</width></LineStyle></Style>
<MultiGeometry>${geometry}</MultiGeometry>
</Placemark></Document></kml>`;
}
