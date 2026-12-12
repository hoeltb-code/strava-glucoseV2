import { canvasPng, downloadBlob, loadVisualArtwork, loadVisualFonts } from './gps-3d-visual-brand.js?v=7';
import { galleryModels, renderActivityCard, renderPoster } from './activity-cards-render.js?v=5';
import { analyzeActivity } from './activity-analysis-data.js?v=4';

const source = document.getElementById('activity-analysis-data');
const gallery = document.getElementById('activity-cards-gallery');
const status = document.getElementById('activity-cards-status');

async function initialize() {
  const data = JSON.parse(source.textContent);
  const get = id => document.getElementById(`social-${id}`);
  const mode = get('mode'), preview = get('preview'), feedback = get('status');
  const explorer = document.getElementById('explorer');
  const summary = analyzeActivity(data, 1).splits[0];
  const whole = { ...summary, distance: data.distance, seconds: data.duration, gain: data.gain,
    speed: Number.isFinite(data.distance) && data.duration > 0 ? data.distance / data.duration * 3.6 : null };
  let current = summary, reference = null, caption;
  const publicData = () => get('identity').checked ? data : { ...data, name: '', date: '' };
  function refresh() {
    mode.options[1].disabled = !current?.seconds;
    mode.options[2].disabled = !reference || !current?.seconds;
    if (mode.selectedOptions[0]?.disabled) mode.value = 'all';
    const parts = mode.value === 'duel' ? [reference, current] : [mode.value === 'focus' ? current : whole];
    caption = renderPoster(preview, publicData(), parts, {
      height: Number(get('format').value), title: get('title').value.trim(),
      whole: mode.value === 'all', health: get('health').checked,
    });
    feedback.textContent = `PNG · 1080 × ${preview.height}`;
  }
  explorer.addEventListener('activity-selection', event => {
    ({ current, reference } = event.detail);
    refresh();
  });
  explorer.querySelector('a[href="#activity-cards"]')?.addEventListener('click', () => {
    mode.value = reference ? 'duel' : 'focus';
    refresh();
  });
  get('download').onclick = async () => {
    try {
      downloadBlob(await canvasPng(preview), 'ma-sortie.png');
      feedback.textContent = 'Téléchargement lancé.';
    } catch (error) {
      feedback.textContent = `Export impossible : ${error.message}`;
    }
  };
  get('copy').onclick = async () => {
    try {
      await navigator.clipboard.writeText(caption);
      feedback.textContent = 'Légende copiée.';
    } catch {
      feedback.textContent = `Copie manuelle : ${caption}`;
    }
  };
  mode.onchange = get('format').onchange = get('title').oninput = refresh;
  const artwork = loadVisualArtwork();
  await Promise.all([loadVisualFonts(), artwork.ready]);
  function updateCards() {
    refresh();
    renderGallery(publicData(), artwork, get('health').checked);
  }
  get('health').onchange = get('identity').onchange = updateCards;
  updateCards();
  get('download').disabled = get('copy').disabled = false;
}

function renderGallery(data, artwork, health) {
  const models = galleryModels(data, health);
  const choice = document.getElementById('activity-card-choice');
  const previous = choice.value;
  choice.replaceChildren(...models.map(model => new Option(model.title, model.id)));
  if (models.some(model => model.id === previous)) choice.value = previous;
  function showCard() {
    const index = choice.selectedIndex;
    const model = models[index];
    const item = document.createElement('article');
    item.className = 'activity-card-preview';
    const canvas = document.createElement('canvas');
    renderActivityCard(canvas, model, data, artwork);
    const title = document.createElement('h3');
    title.textContent = `${String(index + 1).padStart(2, '0')} · ${model.title}`;
    const button = document.createElement('button');
    button.type = 'button';
    button.textContent = 'Télécharger le PNG ↓';
    button.setAttribute('aria-label', `Télécharger la carte ${model.title} en PNG`);
    button.addEventListener('click', async () => {
      button.disabled = true;
      try {
        downloadBlob(await canvasPng(canvas), `${String(index + 1).padStart(2, '0')}-${model.id}.png`);
        status.textContent = `Carte « ${model.title} » téléchargée en PNG · 1080 × 1350.`;
      } catch (error) {
        console.error('Export de la carte impossible', error);
        status.textContent = `Export impossible : ${error.message}`;
      } finally {
        button.disabled = false;
      }
    });
    item.append(canvas, title, button);
    gallery.replaceChildren(item);
    status.textContent = `${index + 1} sur ${models.length} · PNG 1080 × 1350`;
  }
  choice.onchange = showCard;
  showCard();
}

if (source && gallery && status) {
  initialize().catch(error => {
    console.error('Préparation des cartes impossible', error);
    status.textContent = `Impossible de préparer les cartes : ${error.message}`;
  });
}
