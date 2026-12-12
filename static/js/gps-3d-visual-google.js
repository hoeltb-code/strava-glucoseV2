export function googlePaths(edges) {
  const paths = [];
  let path, previous;
  for (const { a, b } of edges) {
    if (!previous || Math.abs(previous.lng - a.lng) > 1e-8 || Math.abs(previous.lat - a.lat) > 1e-8) {
      path = [{ lat: a.lat, lng: a.lng, altitude: 4 }];
      paths.push(path);
    }
    path.push({ lat: b.lat, lng: b.lng, altitude: 4 });
    previous = b;
  }
  return paths;
}

export function googleOverview(paths) {
  const origin = paths[0][0].lng;
  let south = Infinity, north = -Infinity, west = Infinity, east = -Infinity;
  for (const path of paths) {
    for (const { lat, lng } of path) {
      const offset = (lng - origin + 540) % 360 - 180;
      south = Math.min(south, lat); north = Math.max(north, lat);
      west = Math.min(west, offset); east = Math.max(east, offset);
    }
  }
  const lat = (south + north) / 2;
  const lng = (origin + (west + east) / 2 + 540) % 360 - 180;
  const span = 111320 * Math.hypot(north - south, (east - west) * Math.cos(lat * Math.PI / 180));
  return { center: { lat, lng, altitude: 0 }, range: Math.min(20_000_000, Math.max(900, span * 2.45)), tilt: 65, heading: 35 };
}

export function createGooglePreview(host, onReady, onError) {
  let library, map, base, highlight, load;
  const loadLibrary = () => {
    if (!host.dataset.src) return Promise.reject(new Error('La clé Google Maps 3D n’est pas configurée.'));
    if (!load) load = new Promise((resolve, reject) => {
      const fail = message => {
        const error = new Error(message);
        reject(error);
        onError(error);
      };
      const timeout = setTimeout(() => fail('Google Maps 3D ne répond pas.'), 15000);
      window.gm_authFailure = () => {
        clearTimeout(timeout);
        fail('Google Maps a refusé la clé pour cette adresse.');
      };
      window.visualGoogleMapsReady = async () => {
        try {
          resolve(await google.maps.importLibrary('maps3d'));
        } catch {
          fail('Le module Google Maps 3D n’est pas disponible.');
        } finally {
          clearTimeout(timeout);
        }
      };
      const script = document.createElement('script');
      script.async = true;
      script.src = host.dataset.src;
      script.onerror = () => {
        clearTimeout(timeout);
        fail('Impossible de charger Google Maps 3D.');
      };
      document.head.append(script);
    });
    return load;
  };
  const drawPaths = (layer, paths, options) => {
    while (layer.length > paths.length) layer.pop().remove();
    paths.forEach((path, index) => {
      if (!layer[index]) {
        layer[index] = new library.Polyline3DElement({
          altitudeMode: 'RELATIVE_TO_GROUND', drawsOccludedSegments: false, geodesic: true, ...options,
        });
        map.append(layer[index]);
      }
      layer[index].path = path;
    });
  };
  return {
    async prepare() { library = await loadLibrary(); },
    render(edges, selection, refit) {
      if (!map) {
        map = document.createElement('gmp-map-3d');
        map.mode = 'SATELLITE';
        const scene = map;
        const fail = () => {
          clearTimeout(timeout);
          if (map !== scene) return;
          map.remove();
          map = null;
          onError(new Error('Le satellite Google n’a pas pu s’afficher. Vérifiez que cette adresse est autorisée par la clé du Studio 3D.'));
        };
        const timeout = setTimeout(fail, 15000);
        scene.addEventListener('gmp-error', fail);
        scene.addEventListener('gmp-steadychange', event => {
          if (map !== scene || !event.isSteady) return;
          clearTimeout(timeout);
          onReady();
        });
        host.append(map);
        base = [];
        highlight = [];
      }
      if (refit || !base.length) {
        const paths = googlePaths(edges);
        Object.assign(map, googleOverview(paths));
        drawPaths(base, paths, { strokeColor: '#ffffff', strokeWidth: 5, zIndex: 1 });
      }
      drawPaths(highlight, googlePaths(selection ?? edges), {
        strokeColor: '#f9d423', outerColor: '#111111', outerWidth: .35, strokeWidth: 7, zIndex: 2,
      });
    },
  };
}
