import {clamp} from '/static/js/gps-3d-core.js?v=23';
import {
  applyOrganizerProject, fitOrganizerTitle, organizerMapReady, PREVIEW_SHORT_SIDE_PX,
  renderProgress, setOrganizerAspect, state, validDuration,
} from './gps-3d-organizer.js?v=51';

function waitForSteadyScene(apply, settleMs, timeoutMs = 90000) {
  const map = state.map;
  if (!map) return Promise.reject(Error('La carte Google 3D n’est pas disponible.'));
  return new Promise((resolve, reject) => {
    let finished = false;
    let sawUnsteady = false;
    let applied = false;
    let settleTimer = null;
    let quietTimer = null;
    const cleanup = () => {
      clearTimeout(timeoutId);
      clearTimeout(settleTimer);
      clearTimeout(quietTimer);
      map.removeEventListener('gmp-steadychange', onSteady);
    };
    const finish = error => {
      if (finished) return;
      finished = true;
      cleanup();
      if (error) reject(error);
      else resolve();
    };
    const settle = () => {
      clearTimeout(settleTimer);
      settleTimer = setTimeout(() => finish(), settleMs);
    };
    const onSteady = event => {
      if (event.isSteady === false) {
        sawUnsteady = true;
        clearTimeout(quietTimer);
        clearTimeout(settleTimer);
        return;
      }
      if (event.isSteady === true && applied) settle();
    };
    const timeoutId = setTimeout(() => finish(Error('Google Maps 3D n’a pas stabilisé l’image à temps.')), timeoutMs);
    map.addEventListener('gmp-steadychange', onSteady);
    requestAnimationFrame(() => {
      applied = true;
      apply();
      quietTimer = setTimeout(() => { if (!sawUnsteady) settle(); }, 250);
    });
  });
}

const nextFrames = () => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));

// Bridge used by the Chrome recorder, never loaded by the organizer wizard.
async function installRenderProject(jobId) {
  await organizerMapReady;
  const response = await fetch(`/ui/gps-3d-studio/organizer-render/${jobId}/project`);
  const payload = await response.json().catch(() => ({}));
  if (!response.ok) throw Error(payload.detail || 'Projet de rendu organisateur indisponible.');
  setOrganizerAspect(payload.aspect_ratio);
  state.overlayScale = clamp(Math.min(Number(payload.width), Number(payload.height)) / PREVIEW_SHORT_SIDE_PX, 1, 12);
  applyOrganizerProject(payload.settings, payload.route);
  await Promise.race([document.fonts?.ready, new Promise(resolve => setTimeout(resolve, 3000))]);
  fitOrganizerTitle();
  const qualityMode = ['quality', 'medium', 'fast'].includes(payload.quality_mode) ? payload.quality_mode : 'quality';
  const strictInterval = qualityMode === 'quality' ? 10 : qualityMode === 'medium' ? 30 : 60;
  const fourK = Math.max(Number(payload.width), Number(payload.height)) >= 3000;
  window.__gps3dRenderFrame = async (index, frameRate = 30) => {
    const duration = validDuration() || 45;
    const timeSec = Math.min(duration, index / frameRate);
    if (index === 0) state.cameraPose = null;
    state.renderStepSec = index === 0 ? null : 1 / frameRate;
    const initialization = index < 5;
    const strict = initialization || index % strictInterval === 0;
    const apply = () => renderProgress(timeSec / duration);
    if (strict) {
      const settleMs = initialization
        ? (fourK ? [6000, 5000, 4500, 4000, 3500] : [4500, 3800, 3200, 2600, 2200])[index]
        : qualityMode === 'quality' ? 40 : qualityMode === 'medium' ? 20 : 10;
      await waitForSteadyScene(apply, settleMs);
      await nextFrames();
    } else {
      apply();
      await new Promise(resolve => requestAnimationFrame(() => setTimeout(resolve, qualityMode === 'quality' ? 24 : 0)));
    }
    return {index, timeSec, strict, heapBytes: performance.memory?.usedJSHeapSize || 0};
  };
  window.__gps3dRenderReady = true;
}

const jobId = document.querySelector('.gps-organizer').dataset.renderJob;
installRenderProject(jobId).catch(error => {
  window.__gps3dRenderError = error instanceof Error ? error.message : String(error);
  const status = document.getElementById('organizer-map-message');
  status.textContent = window.__gps3dRenderError;
  status.hidden = false;
});
