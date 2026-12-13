import {applyOrganizerProject, setOrganizerAspect} from './gps-3d-organizer.js?v=51';

const $ = id => document.getElementById(id);
const DIMENSIONS = {
  hd: {'9:16': [1080, 1920], '16:9': [1920, 1080]},
  '2k': {'9:16': [1440, 2560], '16:9': [2560, 1440]},
  '4k': {'9:16': [2160, 3840], '16:9': [3840, 2160]},
};
const admin = {project: null, jobId: null, pollTimer: 0};

const selected = name => document.querySelector(`input[name="${name}"]:checked`)?.value;
const formatKm = value => Number(value).toLocaleString('fr-FR', {maximumFractionDigits: 2});

function setLoadStatus(message, isError = false) {
  const status = $('render-load-status');
  status.textContent = message;
  status.classList.toggle('is-error', isError);
}

function setRenderStatus(message, isError = false) {
  const status = $('render-status');
  status.textContent = message;
  status.classList.toggle('is-error', isError);
  status.hidden = !message;
}

function renderDimensions() {
  const [width, height] = DIMENSIONS[selected('render-resolution')][selected('render-aspect')];
  const seconds = admin.project?.settings.video?.durationSec;
  $('render-dimensions').textContent = `${width} × ${height} px · 30 i/s${seconds ? ` · ${Math.round(seconds * 30)} images` : ''}`;
}

function useProject(settings, route, origin) {
  const summary = applyOrganizerProject(settings, route);
  admin.project = {settings, route};
  const items = summary.segments.map(segment => {
    const item = document.createElement('li');
    item.style.setProperty('--segment-color', segment.color);
    const km = segment.kmEnabled ? `bornes tous les ${formatKm(segment.kmInterval)} km` : 'sans bornes';
    item.textContent = `${segment.label} · ${formatKm(segment.distanceKm)} km · ${Math.round(segment.gainM)} m D+ · ${km}`;
    return item;
  });
  const extra = document.createElement('li');
  const contact = settings.contact || {};
  const person = [contact.firstName, contact.lastName].filter(Boolean).join(' ') || contact.name || '';
  const race = settings.event?.raceName;
  extra.textContent = `Film de ${summary.durationSec} s${race ? ` · ${race}` : summary.title ? ` · « ${summary.title} »` : ''}${contact.email ? ` · ${person ? `${person} ` : ''}<${contact.email}>${contact.phone ? ` · ${contact.phone}` : ''}` : ''}`;
  $('render-summary').replaceChildren(...items, extra);
  $('render-summary').hidden = false;
  setLoadStatus(`${origin} chargé${settings.submissionId ? ` (réf. ${settings.submissionId})` : ''}. Lancez la lecture pour vérifier l’aperçu.`);
  $('render-start').disabled = false;
  renderDimensions();
}

async function readJsonFile(file) {
  const stream = file.name.toLowerCase().endsWith('.gz')
    ? file.stream().pipeThrough(new DecompressionStream('gzip'))
    : file.stream();
  try {
    return JSON.parse(await new Response(stream).text());
  } catch {
    throw Error(`${file.name} n’est pas un fichier JSON lisible.`);
  }
}

async function loadFiles() {
  const settingsFile = $('render-settings-file').files?.[0];
  const routeFile = $('render-route-file').files?.[0];
  if (!settingsFile || !routeFile) {
    setLoadStatus(settingsFile || routeFile ? 'Ajoutez le second fichier.' : '');
    return;
  }
  try {
    useProject(await readJsonFile(settingsFile), await readJsonFile(routeFile), 'Parcours');
  } catch (error) {
    setLoadStatus(error instanceof Error ? error.message : 'Fichiers illisibles.', true);
  }
}

async function loadSubmissionList() {
  const select = $('render-submission');
  try {
    const response = await fetch('/ui/gps-3d-studio-organizer/submissions');
    const payload = await response.json();
    if (!response.ok) throw Error(payload.detail || 'Liste indisponible.');
    const options = payload.submissions.map(item => new Option(
      [item.raceName || item.title || 'Sans titre', item.raceDate, item.sport, item.contact, item.submissionId].filter(Boolean).join(' · '),
      item.submissionId,
    ));
    select.replaceChildren(...(options.length ? options : [new Option('Aucun envoi reçu sur ce serveur', '')]));
  } catch (error) {
    select.replaceChildren(new Option('Liste des envois indisponible', ''));
  }
}

async function loadSubmission() {
  const id = $('render-submission').value;
  if (!id) return;
  try {
    const response = await fetch(`/ui/gps-3d-studio-organizer/submissions/${encodeURIComponent(id)}`);
    const payload = await response.json();
    if (!response.ok) throw Error(payload.detail || 'Envoi introuvable.');
    useProject(payload.settings, payload.route, 'Envoi');
  } catch (error) {
    setLoadStatus(error instanceof Error ? error.message : 'Chargement impossible.', true);
  }
}

async function loadDefaultDirectory() {
  try {
    const response = await fetch('/ui/gps-3d-studio/browser-render-defaults');
    const payload = await response.json();
    if (response.ok && !$('render-directory').value) $('render-directory').value = payload.parent_directory || '';
  } catch {}
}

async function chooseDirectory() {
  try {
    const response = await fetch('/ui/gps-3d-studio/choose-browser-render-directory', {method: 'POST'});
    const payload = await response.json();
    if (!response.ok) throw Error(payload.detail || 'Sélecteur de dossier indisponible.');
    if (!payload.cancelled) $('render-directory').value = payload.parent_directory;
  } catch (error) {
    setRenderStatus(error instanceof Error ? error.message : 'Sélecteur de dossier indisponible.', true);
  }
}

const formatDuration = ms => {
  const total = Math.max(0, Math.round(ms / 1000));
  const minutes = Math.floor(total / 60);
  return minutes ? `${minutes} min ${String(total % 60).padStart(2, '0')} s` : `${total} s`;
};

function setRendering(active) {
  $('render-start').disabled = active || !admin.project;
  $('render-cancel').hidden = !active;
  $('render-progress').hidden = !active && !$('render-progress').value;
}

async function pollJob() {
  if (!admin.jobId) return;
  try {
    const response = await fetch(`/ui/gps-3d-studio/browser-render-jobs/${admin.jobId}`);
    const job = await response.json();
    if (!response.ok) throw Error(job.detail || 'Suivi du rendu impossible.');
    const progress = job.total_frames ? job.current_frame / job.total_frames : 0;
    $('render-progress').value = progress;
    if (job.status === 'complete') {
      setRenderStatus(`Rendu terminé : ${job.total_frames} images dans ${job.output_directory}`);
    } else if (job.status === 'failed') {
      setRenderStatus(`Rendu en échec : ${job.error || 'erreur inconnue'}`, true);
    } else if (job.status === 'cancelled') {
      setRenderStatus('Rendu annulé.', true);
    } else {
      const remaining = job.status === 'rendering' && job.remaining_ms ? ` · encore ~${formatDuration(job.remaining_ms)}` : '';
      setRenderStatus(job.status === 'rendering'
        ? `Rendu en cours : image ${job.current_frame} / ${job.total_frames}${remaining}`
        : 'Démarrage de Chrome et chargement de la carte 3D…');
      admin.pollTimer = setTimeout(pollJob, 1000);
      return;
    }
  } catch (error) {
    setRenderStatus(error instanceof Error ? error.message : 'Suivi du rendu impossible.', true);
  }
  admin.jobId = null;
  setRendering(false);
}

async function startRender() {
  if (!admin.project) return;
  setRenderStatus('Préparation du rendu…');
  setRendering(true);
  try {
    const response = await fetch('/ui/gps-3d-studio-organizer/render-jobs', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        ...admin.project,
        aspect_ratio: selected('render-aspect'),
        resolution: selected('render-resolution'),
        quality_mode: $('render-quality').value,
        output_directory: $('render-directory').value.trim(),
      }),
    });
    const job = await response.json().catch(() => ({}));
    if (!response.ok) throw Error(job.detail || 'Le rendu n’a pas pu démarrer.');
    admin.jobId = job.job_id;
    $('render-progress').value = 0;
    setRenderStatus(`Rendu lancé dans ${job.output_directory}`);
    pollJob();
  } catch (error) {
    setRenderStatus(error instanceof Error ? error.message : 'Le rendu n’a pas pu démarrer.', true);
    setRendering(false);
  }
}

async function cancelRender() {
  if (!admin.jobId) return;
  await fetch(`/ui/gps-3d-studio/browser-render-jobs/${admin.jobId}`, {method: 'DELETE'}).catch(() => {});
}

$('render-load-submission').addEventListener('click', loadSubmission);
$('render-settings-file').addEventListener('change', loadFiles);
$('render-route-file').addEventListener('change', loadFiles);
$('render-choose-directory').addEventListener('click', chooseDirectory);
$('render-start').addEventListener('click', startRender);
$('render-cancel').addEventListener('click', cancelRender);
document.querySelectorAll('input[name="render-aspect"]').forEach(input => input.addEventListener('change', () => {
  setOrganizerAspect(selected('render-aspect'));
  renderDimensions();
}));
document.querySelectorAll('input[name="render-resolution"]').forEach(input => input.addEventListener('change', renderDimensions));

renderDimensions();
loadSubmissionList();
loadDefaultDirectory();
