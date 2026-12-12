import { canvasPng, downloadBlob, loadVisualArtwork, loadVisualFonts } from './gps-3d-visual-brand.js?v=7';
import { followNetworks, renderFollowCard, validateFollowCounts } from './gps-3d-visual-follow.js?v=1';

const storageKey = 'rdt-visual-follow-counts-v1';
const $ = id => document.getElementById(`follow-${id}`);
const artwork = loadVisualArtwork();
const resources = Promise.all([loadVisualFonts(), artwork.ready]);
let ready = false;

function message(value, error = false) {
  $('status').textContent = value;
  $('status').dataset.error = String(error);
}

export function followCounts() {
  const counts = Object.fromEntries(followNetworks.map(([key]) => {
    const input = $(key);
    if (!input.validity.valid) throw new Error('Vérifiez les nombres d’abonnés : entiers positifs ou nuls uniquement.');
    return [key, input.value === '' ? null : Number(input.value)];
  }));
  return validateFollowCounts(counts);
}

function setCounts(counts) {
  validateFollowCounts(counts);
  for (const [key] of followNetworks) $(key).value = counts[key] === null ? '' : String(counts[key]);
}

function draw() {
  try {
    const brand = document.getElementById('studio-race-tab').getAttribute('aria-selected') === 'true'
      ? 'RUNNING DATA TECH' : 'RUNNING DATA PLAN';
    renderFollowCard($('poster'), followCounts(), artwork, brand);
    $('export').disabled = !ready;
  } catch (error) {
    $('export').disabled = true;
    message(error.message, true);
  }
}

try {
  const saved = localStorage.getItem(storageKey);
  if (saved !== null) setCounts(JSON.parse(saved));
} catch (error) {
  message(`Impossible de charger les nombres enregistrés : ${error.message}`, true);
}

for (const [key] of followNetworks) {
  $(key).addEventListener('input', () => {
    try {
      const counts = followCounts();
      localStorage.setItem(storageKey, JSON.stringify(counts));
      message('Nombres enregistrés dans ce navigateur.');
    } catch (error) {
      message(`Nombres non enregistrés : ${error.message}`, true);
    }
    draw();
  });
}
for (const id of ['studio-preview-tab', 'studio-race-tab']) {
  document.getElementById(id).addEventListener('click', () => requestAnimationFrame(draw));
  document.getElementById(id).addEventListener('keydown', () => requestAnimationFrame(draw));
}
resources.then(() => {
  ready = true;
  draw();
}, error => message(`Impossible de charger les ressources de la carte finale : ${error.message}`, true));

$('export').addEventListener('click', async () => {
  try {
    await resources;
    draw();
    const counts = followCounts();
    const canvas = document.createElement('canvas');
    const brand = document.getElementById('studio-race-tab').getAttribute('aria-selected') === 'true'
      ? 'RUNNING DATA TECH' : 'RUNNING DATA PLAN';
    renderFollowCard(canvas, counts, artwork, brand);
    downloadBlob(await canvasPng(canvas), 'carte-finale-abonnements.png');
    message('Carte finale PNG prête · 1080 × 1350.');
  } catch (error) {
    message(`Export impossible : ${error.message}`, true);
  }
});

draw();
