import { drawText, drawVisualHeader, drawVisualMascot, drawVisualSignature, visualPalette } from './gps-3d-visual-brand.js?v=7';

export const followNetworks = [
  ['instagram', 'Instagram'], ['facebook', 'Facebook'], ['tiktok', 'TikTok'],
];

export function validateFollowCounts(counts) {
  if (!counts || typeof counts !== 'object' || Array.isArray(counts)) throw new Error('Les compteurs d’abonnés sont invalides.');
  for (const [key] of followNetworks) {
    const value = counts[key];
    if (value !== null && (!Number.isSafeInteger(value) || value < 0 || value > 999999999999)) {
      throw new Error('Indiquez un nombre entier d’abonnés entre 0 et 999 999 999 999, ou laissez le champ vide.');
    }
  }
  return counts;
}

export function renderFollowCard(canvas, counts, artwork, brand = 'RUNNING DATA PLAN') {
  validateFollowCounts(counts);
  canvas.width = 1080;
  canvas.height = 1350;
  const g = canvas.getContext('2d'), p = visualPalette;
  const bottom = drawVisualHeader(g, {
    artwork, title: 'Tu aimes ce genre d’analyse ?', subtitle: 'UN PETIT LIKE ET ABONNE-TOI !',
  });
  const top = Math.max(405, Math.ceil(bottom + 52));
  drawText(g, 'REJOINS LA COMMUNAUTÉ', 72, top, {
    size: 33, family: 'Russo One', weight: 400, color: p.ink, width: 936,
  });
  followNetworks.forEach(([key, name], i) => {
    const y = top + 44 + i * 172, blue = i === 1;
    g.fillStyle = blue ? p.accent : p.panel;
    g.fillRect(72, y, 936, 150);
    const color = blue ? '#fff' : p.ink;
    drawText(g, name, 104, y + 67, { size: 40, family: 'Open Sans', weight: 700, color, width: 410 });
    drawText(g, 'ABONNÉS', 106, y + 114, { size: 21, family: 'DM Mono', weight: 500, color, width: 350 });
    g.textAlign = 'right';
    const value = counts[key] === null ? '—' : counts[key].toLocaleString('fr-FR');
    drawText(g, value, 974, y + 95, { size: 52, family: 'Open Sans', weight: 700, color, width: 430 });
    g.textAlign = 'left';
  });
  drawVisualMascot(g, artwork);
  drawVisualSignature(g, brand, 1350, p);
  const description = followNetworks.map(([key, name]) =>
    `${name} : ${counts[key] === null ? 'nombre non renseigné' : `${counts[key].toLocaleString('fr-FR')} abonnés`}`).join(' ; ');
  canvas.setAttribute('aria-label', `Tu aimes ce genre d’analyse ? Un petit like et abonne-toi ! Rejoins la communauté. ${description}`);
}
