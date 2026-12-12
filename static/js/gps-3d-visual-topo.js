const tileSize = 256;
const limit = 85.05112878;
const wrap = (value, period) => ((value % period) + period) % period;

export function topoLayout(edges, width, height) {
  const origin = edges[0].a.lng;
  const project = ({ lng, lat }) => {
    const x = (origin + wrap(lng - origin + 180, 360)) / 360;
    const angle = Math.max(-limit, Math.min(limit, lat)) * Math.PI / 180;
    return [x, Math.max(0, Math.min(1, (1 - Math.asinh(Math.tan(angle)) / Math.PI) / 2))];
  };
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  for (const { a, b } of edges) {
    for (const point of [a, b]) {
      if (Math.abs(point.lat) > limit) throw new Error('Ce parcours est hors de la couverture du fond topo.');
      const [x, y] = project(point);
      minX = Math.min(minX, x); maxX = Math.max(maxX, x);
      minY = Math.min(minY, y); maxY = Math.max(maxY, y);
    }
  }
  const scale = Math.min(
    (width - 100) / Math.max(1e-8, maxX - minX),
    (height - 164) / Math.max(1e-8, maxY - minY),
    tileSize * 2 ** 16,
  );
  const zoom = Math.max(0, Math.min(15, Math.floor(Math.log2(scale / tileSize))));
  const count = 2 ** zoom, size = scale / count;
  const left = (minX + maxX) / 2 * scale - width / 2;
  const top = (minY + maxY) / 2 * scale - (height - 58) / 2;
  const tiles = [];
  for (let y = Math.floor(top / size); y < Math.ceil((top + height) / size); y++) {
    if (y < 0 || y >= count) continue;
    for (let x = Math.floor(left / size); x < Math.ceil((left + width) / size); x++) {
      tiles.push({ url: `https://tile.opentopomap.org/${zoom}/${wrap(x, count)}/${y}.png`,
        x: x * size - left, y: y * size - top, size });
    }
  }
  return {
    tiles,
    point: coordinates => {
      const [x, y] = project(coordinates);
      return [x * scale - left, y * scale - top];
    },
  };
}

export async function loadTopoTiles(layout) {
  const requests = new Map();
  for (const { url } of layout.tiles) {
    if (requests.has(url)) continue;
    requests.set(url, new Promise((resolve, reject) => {
      const image = new Image();
      const finish = error => {
        clearTimeout(timeout);
        image.onload = image.onerror = null;
        if (error) reject(error);
        else resolve(image);
      };
      const timeout = setTimeout(() => finish(new Error('Le chargement du fond topo a expiré.')), 12000);
      image.crossOrigin = 'anonymous';
      image.referrerPolicy = 'no-referrer';
      image.onload = () => finish();
      image.onerror = () => finish(new Error('Le fond OpenTopoMap est indisponible.'));
      image.src = url;
    }));
  }
  return Promise.all(layout.tiles.map(async tile => ({ ...tile, image: await requests.get(tile.url) })));
}
