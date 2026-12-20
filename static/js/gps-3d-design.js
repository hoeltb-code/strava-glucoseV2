import {PANEL_THEME_TOKENS, STUDIO_THEMES} from './gps-3d-themes.js?v=5';
import {poiServiceLabel,poiServiceFontRatio} from './gps-3d-poi.js?v=2';
export {STUDIO_THEMES} from './gps-3d-themes.js?v=5';

// Shared by preview, project files and the browser capture page.
export const STUDIO_DESIGN_DEFAULTS = Object.freeze({theme: 'classic', outlinePercent: 65, frameEnabled: true});
const TOKEN_NAMES = [...new Set(Object.values(STUDIO_THEMES).flatMap(theme => Object.keys(theme.tokens)))];

export function normalizeStudioDesign(source) {
  const value = source && typeof source === 'object' ? source : {};
  const outline = value.outlinePercent;
  return {
    theme: typeof value.theme === 'string' && Object.hasOwn(STUDIO_THEMES, value.theme) ? value.theme : STUDIO_DESIGN_DEFAULTS.theme,
    outlinePercent: typeof outline === 'number' && Number.isFinite(outline)
      ? Math.min(100, Math.max(0, outline)) : STUDIO_DESIGN_DEFAULTS.outlinePercent,
    frameEnabled: typeof value.frameEnabled === 'boolean' ? value.frameEnabled : STUDIO_DESIGN_DEFAULTS.frameEnabled,
  };
}

export function getStudioTheme(source) {
  return STUDIO_THEMES[normalizeStudioDesign(source).theme];
}

export function applyStudioDesign(root, source) {
  const settings = normalizeStudioDesign(source), theme = STUDIO_THEMES[settings.theme];
  root.dataset.studioTheme = settings.theme;
  root.dataset.studioSkin = theme.skin;
  root.style.setProperty('--design-outline', String(settings.outlinePercent / 100));
  // Reset every token when switching or loading a project; no previous skin leaks.
  for (const name of TOKEN_NAMES) root.style.setProperty(name, theme.tokens[name] ?? PANEL_THEME_TOKENS[name] ?? 'initial');
  root.style.setProperty('--design-poi-caption', JSON.stringify(theme.marker?.poiCaption ?? ''));
  root.querySelector('#studio-scene-frame').hidden = !theme.supportsFrame || !settings.frameEnabled;
  return settings;
}

export function createStudioDesignController(root, {getSettings, onChange}) {
  const find = id => root.querySelector(`#${id}`), select = find('studio-design-theme');
  select.replaceChildren(...Object.entries(STUDIO_THEMES).map(([id, theme]) => {
    const option = select.ownerDocument.createElement('option');
    option.value = id; option.textContent = theme.label;
    return option;
  }));
  function render(source = getSettings()) {
    const settings = applyStudioDesign(root, source), theme = STUDIO_THEMES[settings.theme];
    select.value = settings.theme;
    find('studio-design-options').hidden = theme.skin === 'classic';
    find('studio-design-description').textContent = theme.description;
    const outline = find('studio-design-outline');
    outline.value = String(settings.outlinePercent);
    outline.nextElementSibling.value = `${settings.outlinePercent} %`;
    find('studio-design-frame').checked = settings.frameEnabled;
    find('studio-design-frame').disabled = !theme.supportsFrame;
    return settings;
  }
  for (const [id, key] of [['studio-design-theme', 'theme'], ['studio-design-outline', 'outlinePercent'], ['studio-design-frame', 'frameEnabled']]) {
    const input = find(id);
    input.addEventListener(input.type === 'range' ? 'input' : 'change', () => {
      const value = input.type === 'checkbox' ? input.checked : input.type === 'range' ? Number(input.value) : input.value;
      onChange(render({...normalizeStudioDesign(getSettings()), [key]: value}));
    });
  }
  return {render};
}

// The same renderer handles every registered marker style; classic returns false
// so the caller can retain its original drawing without a theme-specific branch.
export function drawStudioMapBadge(context, {design, x, y, anchorY, lines, color, kind, fontSize = 14, serviceLabel = '', serviceScale = 1}) {
  const settings = normalizeStudioDesign(design), theme = STUDIO_THEMES[settings.theme], marker = theme.marker;
  if (!marker) return false;
  const kilometer = kind === 'km' ? theme.kilometer : null;
  if (kilometer) fontSize = kilometer.fontSize;
  context.save();
  const outline = settings.outlinePercent / 100;
  const font = `${marker.fontStyle} ${marker.fontWeight} ${fontSize}px ${marker.fontFamily}`;
  context.font = font;
  const width = Math.max(kilometer ? 0 : fontSize * 4.5, ...lines.map(line => context.measureText(line).width + (kilometer ? kilometer.paddingX * 2 : fontSize * 1.5)));
  const height = kilometer ? fontSize * lines.length + kilometer.paddingY * 2 : fontSize * (1.4 + lines.length * 1.15);
  const left = x - width / 2, top = y - height;
  if (Number.isFinite(anchorY)) {
    context.strokeStyle = color; context.lineWidth = 2;
    context.beginPath(); context.moveTo(x, anchorY); context.lineTo(x, y + fontSize * .4); context.stroke();
  }
  context.fillStyle = kilometer ? color : marker.background;
  context.strokeStyle = kilometer ? color : marker.edge;
  context.lineWidth = kilometer ? kilometer.borderWidth : marker.borderBase + outline * marker.borderScale;
  context.beginPath(); context.roundRect(left, top, width, height, kilometer?.radius ?? marker.radius);
  const alpha = context.globalAlpha;
  if (kilometer) context.globalAlpha = alpha * kilometer.backgroundOpacity;
  context.fill();
  if (kilometer) context.globalAlpha = alpha;
  context.stroke();
  context.textAlign = 'center'; context.textBaseline = 'middle';
  if (!kilometer) {
    context.fillStyle = color;
    context.fillRect(left, y - fontSize * .16, width, fontSize * .16);
    context.beginPath();
    context.moveTo(x - fontSize * .3, y); context.lineTo(x, y + fontSize * .4); context.lineTo(x + fontSize * .3, y);
    context.closePath(); context.fill();
    context.font = `${marker.fontWeight} ${Math.max(7, fontSize * .4)}px ${marker.labelFontFamily}`;
    context.fillText(marker.poiCaption, x, top + fontSize * .45);
  }
  context.font = font;
  context.lineWidth = fontSize * marker.textStroke * outline;
  if (kilometer) {context.shadowColor = '#000'; context.shadowBlur = 2; context.shadowOffsetY = 1;}
  for (const [index, line] of lines.entries()) {
    const baseline = kilometer ? top + kilometer.paddingY + fontSize * (index + .5) : top + fontSize * (1.3 + index * 1.15);
    if (!kilometer && marker.textStroke > 0 && outline > 0) context.strokeText(line, x, baseline);
    context.fillStyle = marker.ink; context.fillText(line, x, baseline);
  }
  if (!kilometer && serviceLabel) {
    context.font = `${marker.fontStyle} ${marker.fontWeight} ${fontSize * poiServiceFontRatio(serviceScale)}px ${marker.fontFamily}`;
    context.fillStyle = '#fff'; context.textAlign = 'left'; context.textBaseline = 'bottom';
    context.shadowColor = '#000'; context.shadowBlur = fontSize * .15;
    context.fillText(serviceLabel, left, top - fontSize * .18);
  }
  context.restore();
  return true;
}

// Older Google renderers accept SVG templates instead of DOM marker panels.
export function createPoiPanelSvg(poi, color, textSize, design, serviceScale = 1) {
  const ns = 'http://www.w3.org/2000/svg', fontSize = textSize * 4;
  const bodyHeight = Math.ceil(fontSize * 1.8), serviceLabel = poiServiceLabel(poi);
  const serviceFontSize = fontSize * poiServiceFontRatio(serviceScale);
  const headerHeight = serviceLabel ? Math.ceil(serviceFontSize * 1.2 + fontSize * .2) : 0, height = bodyHeight + headerHeight;
  const width = Math.min(4096, Math.max(Math.ceil(bodyHeight * 2.5), Math.ceil(poi.name.length * fontSize * .65 + fontSize * 1.5), serviceLabel ? Math.ceil(serviceLabel.length * serviceFontSize * .7 + Math.ceil(fontSize * .16) + 1) : 0));
  const padding = Math.ceil(fontSize * .16), settings = normalizeStudioDesign(design), marker = STUDIO_THEMES[settings.theme].marker;
  const node = (tag, attributes) => {
    const element = document.createElementNS(ns, tag);
    for (const [name, value] of Object.entries(attributes)) element.setAttribute(name, String(value));
    return element;
  };
  const svg = node('svg', {viewBox: `0 0 ${width} ${height}`, width, height});
  const rect = node('rect', {x: padding / 2, y: headerHeight + padding / 2, width: width - padding, height: bodyHeight - padding,
    rx: marker ? marker.radius : Math.max(4, padding / 3), fill: marker?.background ?? 'rgba(0,0,0,.5)',
    stroke: marker?.edge ?? color, 'stroke-width': marker ? padding * (.15 + marker.borderScale / 3 * .25 * settings.outlinePercent / 100) : Math.max(4, padding / 4)});
  const text = node('text', {x: width / 2, y: headerHeight + bodyHeight * (marker ? .59 : .5), fill: marker?.ink ?? '#fff',
    'font-family': marker?.fontFamily ?? 'Manrope, Arial, sans-serif', 'font-size': fontSize,
    'font-weight': marker?.fontWeight ?? 400, 'font-style': marker?.fontStyle ?? 'normal', 'text-anchor': 'middle', 'dominant-baseline': 'central'});
  text.textContent = poi.name;
  svg.append(rect);
  if (marker) {
    text.setAttribute('stroke', marker.edge);
    text.setAttribute('stroke-width', String(fontSize * marker.textStroke * settings.outlinePercent / 100));
    text.setAttribute('paint-order', 'stroke fill');
    const caption = node('text', {x: width / 2, y: headerHeight + bodyHeight * .2, fill: color,
      'font-family': marker.labelFontFamily, 'font-weight': marker.fontWeight, 'font-size': fontSize * .22, 'text-anchor': 'middle'});
    caption.textContent = marker.poiCaption;
    svg.append(node('rect', {x: padding / 2, y: headerHeight + bodyHeight - padding, width: width - padding, height: padding * .55, fill: color}), caption);
  }
  if (serviceLabel) {
    const category = node('text', {x: padding / 2, y: headerHeight - fontSize * .18, fill: '#fff',
      'font-family': marker?.fontFamily ?? 'Manrope, Arial, sans-serif',
      'font-weight': marker?.fontWeight ?? 400, 'font-style': marker?.fontStyle ?? 'normal',
      'font-size': Math.min(serviceFontSize, (width - padding) / (serviceLabel.length * .7)), 'text-anchor': 'start'});
    category.textContent = serviceLabel; svg.append(category);
  }
  svg.append(text);
  const template = document.createElement('template'); template.content.append(svg);
  return {template, svg};
}
