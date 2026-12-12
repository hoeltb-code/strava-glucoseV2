const colors = ['#a8cffa', '#159657', '#a2d644', '#ffe251', '#ff912e', '#dc2424'];
export const densityGradient = `linear-gradient(to right, ${colors.join(', ')})`;
const palette = colors.map(hex => hex.slice(1).match(/../g).map(v => parseInt(v, 16)));
const width = 300, height = 120;

// Fixed relative bandwidth keeps the same density scale when the chart resizes.
export function densityPixels(points, xScale, yScale) {
  const field = new Float64Array(width * height);
  const radius = 12;
  let peak = 0;
  for (const p of points) {
    const x = xScale(p.x) * (width - 1), y = yScale(p.y) * (height - 1);
    for (let j = Math.max(0, Math.ceil(y - radius)); j <= Math.min(height - 1, y + radius); j++) {
      for (let i = Math.max(0, Math.ceil(x - radius)); i <= Math.min(width - 1, x + radius); i++) {
        const weight = 1 - ((i - x) ** 2 + (j - y) ** 2) / radius ** 2;
        if (weight > 0) peak = Math.max(peak, field[j * width + i] += weight ** 3);
      }
    }
  }
  const pixels = new Uint8ClampedArray(field.length * 4);
  field.forEach((value, i) => {
    const level = peak ? Math.sqrt(value / peak) : 0;
    const position = level * (palette.length - 1);
    const index = Math.min(Math.floor(position), palette.length - 2);
    palette[index].forEach((channel, c) => {
      pixels[4 * i + c] = channel + (palette[index + 1][c] - channel) * (position - index);
    });
    pixels[4 * i + 3] = 210;
  });
  return pixels;
}

export function densityLayer(points) {
  const layer = document.createElement('canvas');
  layer.width = width;
  layer.height = height;
  const ctx = layer.getContext('2d');
  if (!ctx) throw new Error('Impossible de dessiner la carte de densité.');
  return {
    id: 'activityDensity',
    afterUpdate({ scales, chartArea: area }) {
      if (!area.width || !area.height) return;
      const pixels = densityPixels(points,
        v => (scales.x.getPixelForValue(v) - area.left) / area.width,
        v => (scales.y.getPixelForValue(v) - area.top) / area.height);
      ctx.putImageData(new ImageData(pixels, width, height), 0, 0);
    },
    beforeDatasetsDraw({ ctx, chartArea: area }) {
      ctx.drawImage(layer, area.left, area.top, area.width, area.height);
    },
  };
}
