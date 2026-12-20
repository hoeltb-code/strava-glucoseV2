import {TRACE_STYLES, traceAppearance, traceTracks, traceColor, setTraceColor, resolvedTraceStyle, setSharedTraceStyle, setTraceStyle, pruneTraceAppearance, traceStyleName, traceHeadColor, transitionStemLength} from './gps-3d-trace-appearance.js?v=5';

export function createTracePanel(api) {
  const $ = id => document.getElementById(id);
  const list = $('trace-appearance-tracks');
  let key = '';
  function options(select) {
    for (const style of TRACE_STYLES) {const option = document.createElement('option'); option.value = style.id; option.textContent = style.name; select.append(option);}
  }
  options($('trace-style'));
  function headBaseColor() {
    return api.getHeadBaseColor?.() || traceTracks(api.getProject()).map(traceColor)[0] || '#F9D423';
  }
  function changed() {
    api.changed(); api.syncReference(); api.syncSwatches(); api.renderAt(); api.refreshSummary();
  }
  function render() {
    const project = api.getProject(), config = traceAppearance(project), tracks = traceTracks(project);
    $('trace-width').value = project.route.style.strokeWidth;
    $('trace-width').nextElementSibling.value = `${project.route.style.strokeWidth} px`;
    pruneTraceAppearance(project);
    if (!config.sharedStyle) setSharedTraceStyle(project, false);
    $('trace-appearance-controls').hidden = !tracks.length;
    $('trace-shared-style-wrap').hidden = tracks.length < 2;
    $('trace-shared-style').checked = config.sharedStyle;
    $('trace-style-wrap').hidden = tracks.length > 1 && !config.sharedStyle;
    $('trace-style').value = tracks.length === 1 ? resolvedTraceStyle(project, tracks[0].id) : config.globalStyle;
    const comet = tracks.some(track => resolvedTraceStyle(project, track.id) === 'comet');
    $('trace-comet-settings').hidden = !comet;
    $('trace-neon-settings').hidden = !tracks.some(track => resolvedTraceStyle(project, track.id) === 'neon');
    $('trace-neon-intensity').value = config.neonIntensityPercent;
    $('trace-neon-intensity').nextElementSibling.value = `${config.neonIntensityPercent} %`;
    $('trace-head-size-wrap').hidden = project.route.mode === 'city';
    $('trace-head-color-settings').hidden = project.route.mode === 'city';
    $('trace-head-color-enabled').checked = config.headColorEnabled === true;
    $('trace-head-color-wrap').hidden = config.headColorEnabled !== true;
    $('trace-head-color').value = traceHeadColor(project, headBaseColor());
    $('trace-head-color').nextElementSibling.value = $('trace-head-color').value.toUpperCase();
    const headSize = config.headSizePx ?? Math.max(10, project.route.style.strokeWidth * 1.6);
    $('trace-head-size').value = Math.round(headSize);
    $('trace-head-size').nextElementSibling.value = `${Math.round(headSize)} px`;
    $('trace-comet-length').value = config.cometLengthM;
    $('trace-comet-length').nextElementSibling.value = `${config.cometLengthM} m`;
    $('trace-comparison-appearance').hidden = project.route.mode !== 'comparison';
    $('trace-transition-settings').hidden = project.route.mode !== 'triathlon';
    for (const [id, index] of [['trace-transition-t1-height', 0], ['trace-transition-t2-height', 1]]) {
      const height = transitionStemLength(project, index);
      $(id).value = String(height); $(id).nextElementSibling.value = `${height.toLocaleString('fr-FR')} m`;
    }
    const nextKey = JSON.stringify([config.sharedStyle, tracks.map(track => [track.id, track.name, traceColor(track), resolvedTraceStyle(project, track.id), track.coordinates.at(-1)?.distanceM || 0])]);
    if (key !== nextKey) {
      key = nextKey; list.replaceChildren();
      for (const track of tracks) {
        const row = document.createElement('div'); row.className = 'trace-appearance-track'; row.dataset.traceId = track.id;
        const label = document.createElement('label'), title = document.createElement('span'), swatch = document.createElement('i');
        swatch.className = 'trace-route-swatch'; swatch.style.backgroundColor = traceColor(track);
        title.append(swatch, document.createTextNode(track.name));
        const field = document.createElement('span'); field.className = 'color-field';
        const input = document.createElement('input'); input.type = 'color'; input.value = traceColor(track); input.dataset.traceColor = ''; input.setAttribute('aria-label', `Couleur · ${track.name}`);
        const output = document.createElement('output'); output.value = String(traceColor(track)).toUpperCase();
        field.append(input, output); label.append(title, field); row.append(label);
        if (tracks.length > 1 && !config.sharedStyle) {
          const styleLabel = document.createElement('label'); styleLabel.textContent = 'Style';
          const select = document.createElement('select'); options(select); select.dataset.traceStyle = ''; select.value = resolvedTraceStyle(project, track.id); select.setAttribute('aria-label', `Style · ${track.name}`);
          styleLabel.append(select); row.append(styleLabel);
        }
        if (track.coordinates.length > 1) {const distance = document.createElement('small'); distance.textContent = `${((track.coordinates.at(-1)?.distanceM || 0) / 1000).toLocaleString('fr-FR', {maximumFractionDigits:2})} km`; row.append(distance);}
        list.append(row);
      }
    }
    const styles = new Set(tracks.map(track => resolvedTraceStyle(project, track.id)));
    $('trace-appearance-controls').dataset.traceSummary = tracks.length ? `${styles.size > 1 ? 'Styles multiples' : traceStyleName([...styles][0])}${tracks.length > 1 ? ` · ${tracks.length} traces` : ''}` : '';
    api.syncSwatches();
  }
  $('trace-shared-style').onchange = event => {setSharedTraceStyle(api.getProject(), event.target.checked); render(); changed();};
  $('trace-style').onchange = event => {
    const project = api.getProject(), config = traceAppearance(project), tracks = traceTracks(project);
    if (config.sharedStyle) config.globalStyle = event.target.value;
    else if (tracks.length === 1) setTraceStyle(project, tracks[0].id, event.target.value);
    render(); changed();
  };
  list.addEventListener('input', event => {
    if (!event.target.matches('[data-trace-color]')) return;
    const row = event.target.closest('[data-trace-id]'), track = traceTracks(api.getProject()).find(track => track.id === row.dataset.traceId);
    if (!track) return;
    setTraceColor(track, event.target.value);
    event.target.nextElementSibling.value = event.target.value.toUpperCase();
    row.querySelector('.trace-route-swatch').style.backgroundColor = event.target.value;
    // Keep the native color picker open while dragging.
    key = ''; changed();
  });
  list.addEventListener('change', event => {
    if (!event.target.matches('[data-trace-style]')) return;
    setTraceStyle(api.getProject(), event.target.closest('[data-trace-id]').dataset.traceId, event.target.value); render(); changed();
  });
  $('trace-comet-length').oninput = event => {
    traceAppearance(api.getProject()).cometLengthM = Number(event.target.value);
    event.target.nextElementSibling.value = `${event.target.value} m`; changed();
  };
  for (const [id, key, index] of [['trace-transition-t1-height', 't1', 0], ['trace-transition-t2-height', 't2', 1]]) {
    $(id).oninput = event => {
      const config = traceAppearance(api.getProject()), value = Number(event.target.value);
      if (!Number.isFinite(value)) return;
      config.transitionStemLengthsM = {...config.transitionStemLengthsM, [key]: Math.max(0, Math.min(500, value))};
      event.target.nextElementSibling.value = `${transitionStemLength(api.getProject(), index).toLocaleString('fr-FR')} m`; changed();
    };
  }
  $('trace-head-color-enabled').onchange = event => {
    const project = api.getProject(), config = traceAppearance(project);
    config.headColorEnabled = event.target.checked;
    if (config.headColorEnabled) config.headColor = traceHeadColor(project, headBaseColor());
    render(); changed();
  };
  $('trace-head-color').oninput = event => {
    if (api.getProject().traceAppearance?.headColorEnabled !== true || !/^#[0-9a-f]{6}$/i.test(event.target.value)) return;
    api.getProject().traceAppearance.headColor = event.target.value;
    event.target.nextElementSibling.value = event.target.value.toUpperCase(); changed();
  };
  $('trace-head-size').oninput = event => {
    traceAppearance(api.getProject()).headSizePx = Number(event.target.value);
    event.target.nextElementSibling.value = `${event.target.value} px`; changed();
  };
  $('trace-neon-intensity').oninput = event => {
    traceAppearance(api.getProject()).neonIntensityPercent = Number(event.target.value);
    event.target.nextElementSibling.value = `${event.target.value} %`; changed();
  };
  $('trace-reset-colors').onclick = () => {
    for (const track of traceTracks(api.getProject())) setTraceColor(track, track.defaultColor);
    render(); changed();
  };
  return {render};
}
