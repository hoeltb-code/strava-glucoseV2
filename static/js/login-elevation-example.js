(() => {
  const figure = document.getElementById('athlete-elevation-example');
  if (!figure) return;

  const svg = figure.querySelector('svg');
  const status = figure.querySelector('.athlete-chart-status');
  const controls = figure.querySelector('.athlete-chart-control');
  const slider = controls.querySelector('input');
  const output = controls.querySelector('output');
  const ns = 'http://www.w3.org/2000/svg';
  const bounds = {left: 65, right: 735, top: 16, bottom: 200};
  const number = new Intl.NumberFormat('fr-FR', {maximumFractionDigits: 1});
  const distance = new Intl.NumberFormat('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2});

  function element(name, attributes = {}, text = '') {
    const node = document.createElementNS(ns, name);
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
    if (text) node.textContent = text;
    return node;
  }

  function draw(points) {
    if (!Array.isArray(points) || points.length < 2 ||
        points.some((point, index) => !Array.isArray(point) || point.length !== 2 ||
          !Number.isFinite(point[0]) || !Number.isFinite(point[1]) ||
          (index > 0 && point[0] < points[index - 1][0]))) {
      throw new Error('Données du profil invalides');
    }
    const start = points[0][0];
    const end = points[points.length - 1][0];
    if (end <= start) throw new Error('Distance du profil invalide');
    let min = Infinity;
    let max = -Infinity;
    for (const [, altitude] of points) {
      min = Math.min(min, altitude);
      max = Math.max(max, altitude);
    }
    const padding = Math.max(5, (max - min) * .1);
    min -= padding;
    max += padding;
    const x = metres => bounds.left + (metres - start) / (end - start) * (bounds.right - bounds.left);
    const y = altitude => bounds.top + (max - altitude) / (max - min) * (bounds.bottom - bounds.top);
    const line = points.map(([metres, altitude], index) =>
      `${index ? 'L' : 'M'}${x(metres).toFixed(2)},${y(altitude).toFixed(2)}`).join(' ');

    const defs = element('defs');
    const gradient = element('linearGradient', {id: 'athlete-altitude-fill', x1: '0', y1: '0', x2: '0', y2: '1'});
    gradient.append(element('stop', {offset: '0%', 'stop-color': '#4054db', 'stop-opacity': '.45'}),
      element('stop', {offset: '100%', 'stop-color': '#4054db', 'stop-opacity': '.05'}));
    defs.append(gradient);
    svg.append(defs);
    for (let i = 0; i <= 4; i++) {
      const py = bounds.top + (bounds.bottom - bounds.top) * i / 4;
      const px = bounds.left + (bounds.right - bounds.left) * i / 4;
      svg.append(
        element('line', {x1: bounds.left, x2: bounds.right, y1: py, y2: py, class: 'athlete-chart-grid'}),
        element('text', {x: bounds.left - 10, y: py + 4, 'text-anchor': 'end', class: 'athlete-chart-axis'}, number.format(max - (max - min) * i / 4)),
        element('text', {x: px, y: 220, 'text-anchor': 'middle', class: 'athlete-chart-axis'}, distance.format((start + (end - start) * i / 4) / 1000))
      );
    }
    svg.append(
      element('text', {x: 400, y: 245, 'text-anchor': 'middle', class: 'athlete-chart-axis'}, 'Distance (km)'),
      element('path', {d: `${line} L${bounds.right},${bounds.bottom} L${bounds.left},${bounds.bottom} Z`, fill: 'url(#athlete-altitude-fill)'}),
      element('path', {d: line, fill: 'none', stroke: '#152138', 'stroke-width': '1.7', 'vector-effect': 'non-scaling-stroke', 'stroke-linejoin': 'round'})
    );
    const cursor = element('line', {y1: bounds.top, y2: bounds.bottom, class: 'athlete-chart-cursor'});
    const dot = element('circle', {r: 4, class: 'athlete-chart-dot'});
    svg.append(cursor, dot);

    function select(index) {
      const [metres, altitude] = points[index];
      const cx = x(metres);
      cursor.setAttribute('x1', cx);
      cursor.setAttribute('x2', cx);
      dot.setAttribute('cx', cx);
      dot.setAttribute('cy', y(altitude));
      slider.value = index;
      const value = `${distance.format(metres / 1000)} km · ${number.format(altitude)} m`;
      slider.setAttribute('aria-valuetext', value);
      output.textContent = value;
    }

    slider.max = points.length - 1;
    slider.addEventListener('input', () => select(Number(slider.value)));
    svg.addEventListener('pointermove', event => {
      const rect = svg.getBoundingClientRect();
      const target = start + Math.max(0, Math.min(1, ((event.clientX - rect.left) / rect.width * 760 - bounds.left) / (bounds.right - bounds.left))) * (end - start);
      let low = 0;
      let high = points.length - 1;
      while (low < high) {
        const mid = Math.floor((low + high) / 2);
        if (points[mid][0] < target) low = mid + 1;
        else high = mid;
      }
      const index = low > 0 && target - points[low - 1][0] < points[low][0] - target ? low - 1 : low;
      select(index);
    });
    select(0);
    svg.removeAttribute('hidden');
    controls.hidden = false;
    status.hidden = true;
  }

  fetch('/static/login-elevation-example.json?v=1')
    .then(response => {
      if (!response.ok) throw new Error(`Chargement du profil : HTTP ${response.status}`);
      return response.json();
    })
    .then(data => draw(data.points))
    .catch(error => {
      console.error('Profil de démonstration indisponible', error);
      status.textContent = 'Le profil est momentanément indisponible.';
    });
})();
