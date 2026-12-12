export const visualPalette = { bg: '#fff', ink: '#0f172a', soft: '#4a5568', accent: '#3157e8', grid: '#dce4f2', panel: '#f4f6fb' };

export function loadVisualArtwork() {
  const mascot = new Image(), triangles = new Image();
  mascot.src = '/static/images/studio-visual-mascot.webp';
  triangles.src = '/static/images/rdp-triangles.png';
  return { mascot, triangles, ready: Promise.all([mascot.decode(), triangles.decode()]) };
}

export function loadVisualFonts() {
  return Promise.all([
    document.fonts.load('300 28px "Open Sans"'),
    document.fonts.load('600 24px "Open Sans"'),
    document.fonts.load('700 78px "Open Sans"'),
    document.fonts.load('800 26px "Open Sans"'),
    document.fonts.load('400 78px "Russo One"'),
    document.fonts.load('800 32px Manrope'),
    document.fonts.load('500 24px "DM Mono"'),
  ]).then(fonts => {
    if (fonts.some(loaded => !loaded.length)) throw new Error('Une police du Studio est indisponible.');
  });
}

export function drawText(g, value, x, y, { size = 28, weight = 800, family = 'Manrope', color, width } = {}) {
  g.font = `${weight} ${size}px "${family}", sans-serif`;
  g.fillStyle = color;
  if (width) g.fillText(value, x, y, width);
  else g.fillText(value, x, y);
}

export function drawLine(g, x1, y1, x2, y2, color, width) {
  g.strokeStyle = color;
  g.lineWidth = width;
  g.lineCap = 'round';
  g.beginPath();
  g.moveTo(x1, y1);
  g.lineTo(x2, y2);
  g.stroke();
}

export function drawHeadline(g, value, x, y, color, lineHeight, size = 78) {
  g.font = `400 ${size}px "Russo One", Manrope, sans-serif`;
  const lines = [];
  for (const word of value.split(/\s+/)) {
    const current = lines.at(-1);
    if (current && g.measureText(`${current} ${word}`).width <= 936) lines[lines.length - 1] += ` ${word}`;
    else lines.push(word);
  }
  if (lines.length > 2) lines[1] = lines.splice(1).join(' ');
  lines.forEach((value, i) => drawText(g, value, x, y + i * lineHeight, {
    size, weight: 400, family: 'Russo One', color, width: 936,
  }));
  return y + (lines.length - 1) * lineHeight;
}

export function drawVisualHeader(g, {
  artwork, height = 1350, palette: p = visualPalette, courseName = '',
  title, subtitle = '', caption = '', titleSize = 78, showLogo = true,
}) {
  const roof = height === 1920 ? 226 : 112;
  g.fillStyle = p.bg;
  g.fillRect(0, 0, 1080, height);
  const triangles = artwork.triangles;
  if (showLogo && triangles.complete && triangles.naturalWidth) {
    g.save();
    g.translate(224, roof + 70);
    g.rotate(-Math.PI / 12);
    g.globalAlpha = .07;
    const width = 330, h = width * triangles.naturalHeight / triangles.naturalWidth;
    g.drawImage(triangles, -width / 2, -h / 2, width, h);
    g.restore();
  }
  const primary = (courseName || title).replace(/\s+/g, ' ').trim().toLocaleUpperCase('fr-FR');
  const secondary = courseName && title ? title.toLocaleUpperCase('fr-FR') : '';
  const measure = (value, size, family = 'Russo One', weight = 400) => {
    g.font = `${weight} ${size}px "${family}", sans-serif`;
    return g.measureText(value);
  };
  const metrics = measure(primary, 78, 'Open Sans', 700);
  const primaryHeight = metrics.actualBoundingBoxAscent + metrics.actualBoundingBoxDescent;
  const headerHeight = 340;
  const gaps = 18 * (Boolean(secondary) + Boolean(subtitle) + Boolean(caption));
  const reserved = gaps + (secondary ? 32 : 0) + (subtitle ? 16 : 0) + (caption ? 26 : 0);
  const scale = Math.min(936 * titleSize / 78 / Math.max(metrics.width, 1), (headerHeight - reserved) / Math.max(primaryHeight, 1));
  const primarySize = 78 * scale, primaryY = roof - 60 + metrics.actualBoundingBoxAscent * scale;
  drawText(g, primary, 72, primaryY, { size: primarySize, weight: 700, family: 'Open Sans', color: p.ink, width: 936 });
  let secondarySize = Math.min(56, primarySize * .75);
  let subtitleSize = Math.min(secondary ? 44 : 56, primarySize * .6);
  const lines = secondary && measure(secondary, secondarySize).width > 936 ? 2 : 1;
  const russoHeight = ((secondary ? lines * secondarySize : 0) + (subtitle ? subtitleSize : 0)) * 1.12;
  const available = headerHeight - primaryHeight * scale - gaps - (caption ? 26 : 0);
  const reduction = Math.min(1, available / Math.max(russoHeight, 1));
  secondarySize *= reduction;
  subtitleSize *= reduction;
  let bottom = primaryY + metrics.actualBoundingBoxDescent * scale;
  if (secondary) {
    const bounds = measure(secondary, secondarySize);
    bottom = drawHeadline(g, secondary, 72, bottom + 18 + bounds.actualBoundingBoxAscent, p.ink,
      secondarySize * 1.12, secondarySize) + bounds.actualBoundingBoxDescent;
  }
  if (subtitle) {
    const bounds = measure(subtitle, subtitleSize);
    const y = bottom + 18 + bounds.actualBoundingBoxAscent;
    drawText(g, subtitle, 72, y, { size: subtitleSize, weight: 400, family: 'Russo One', color: p.ink, width: 936 });
    bottom = y + bounds.actualBoundingBoxDescent;
  }
  if (caption) {
    const bounds = measure(caption, 26, 'DM Mono', 500);
    const y = Math.max(roof + 241, bottom + 18 + bounds.actualBoundingBoxAscent);
    drawText(g, caption, 72, y, {
      size: 26, weight: 500, family: 'DM Mono', color: p.soft, width: 936,
    });
    bottom = y + bounds.actualBoundingBoxDescent;
  }
  return bottom;
}

export function drawVisualSignature(g, brand = 'RUNNING DATA PLAN', height = 1350, p = visualPalette) {
  drawText(g, brand, 72, height - 65, { size: 20, family: 'DM Mono', weight: 500, color: p.soft, width: 650 });
}

export function drawTableHeader(g, y, height, p = visualPalette) {
  g.fillStyle = visualPalette.accent;
  g.fillRect(72, y, 936, height);
  return { ...p, ink: '#fff', soft: '#fff', accent: '#fff' };
}

export function drawVisualMascot(g, artwork, height = 1350) {
  const mascot = artwork.mascot, footer = height === 1920 ? 1720 : 1240;
  if (mascot.complete && mascot.naturalWidth) g.drawImage(mascot, 876, footer - 50, 132, 132);
}

export function drawFigures(g, values, y, p) {
  values.forEach(([label, value], i) => {
    const column = 936 / values.length, x = 72 + i * column;
    drawText(g, value, x, y, { size: 63, color: i === 0 ? p.accent : p.ink, width: column - 25 });
    drawText(g, label, x, y + 42, { size: 22, family: 'DM Mono', weight: 500, color: p.soft, width: column - 25 });
  });
}

export function canvasPng(canvas) {
  return new Promise((resolve, reject) => canvas.toBlob(blob => {
    if (blob) resolve(blob);
    else reject(new Error('Impossible de créer le PNG.'));
  }, 'image/png'));
}

export function downloadBlob(blob, filename) {
  const url = URL.createObjectURL(blob), anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = filename;
  anchor.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
