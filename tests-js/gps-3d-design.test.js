import test from 'node:test';
import assert from 'node:assert/strict';
import {normalizeStudioDesign, applyStudioDesign, getStudioTheme, STUDIO_THEMES, createStudioDesignController, drawStudioMapBadge, createPoiPanelSvg} from '../static/js/gps-3d-design.js';

test('older projects retain the current appearance', () => {
  for (const source of [undefined, null, {}, 'gta', {theme: 'unknown'}]) {
    assert.deepEqual(normalizeStudioDesign(source), {theme: 'classic', outlinePercent: 65, frameEnabled: true});
  }
});

test('GTA settings survive JSON save/load, including disabled frame and zero outline', () => {
  const project = {design: {theme: 'gta', outlinePercent: 0, frameEnabled: false}};
  assert.deepEqual(normalizeStudioDesign(JSON.parse(JSON.stringify(project)).design), project.design);
  assert.equal(normalizeStudioDesign({outlinePercent: -10}).outlinePercent, 0);
  assert.equal(normalizeStudioDesign({outlinePercent: 180}).outlinePercent, 100);
  for (const outlinePercent of [NaN, Infinity, null, '80']) {
    assert.equal(normalizeStudioDesign({outlinePercent}).outlinePercent, 65);
  }
});

test('scene skin and frame can be toggled without changing aspect ratio classes', () => {
  const frame = {hidden: true};
  const root = {dataset: {}, style: {setProperty(key, value) {this[key] = value;}}, querySelector: () => frame};
  applyStudioDesign(root, {theme: 'gta', outlinePercent: 80, frameEnabled: true});
  assert.equal(root.dataset.studioTheme, 'gta');
  assert.equal(root.style['--design-outline'], '0.8');
  assert.equal(frame.hidden, false);
  applyStudioDesign(root, {theme: 'gta', frameEnabled: false});
  assert.equal(frame.hidden, true);
  applyStudioDesign(root, {});
  assert.equal(root.dataset.studioTheme, 'classic');
  assert.equal(frame.hidden, true);
});

test('all registered themes survive save/load; invalid and prototype names fall back safely', () => {
  for (const theme of Object.keys(STUDIO_THEMES)) {
    const project = {design: {theme, outlinePercent: 0, frameEnabled: false}};
    assert.deepEqual(normalizeStudioDesign(JSON.parse(JSON.stringify(project)).design), project.design);
    assert.equal(getStudioTheme(project.design), STUDIO_THEMES[theme]);
  }
  for (const theme of ['toString', '__proto__', 'constructor', ['data'], {}, null]) {
    assert.equal(normalizeStudioDesign({theme}).theme, 'classic');
  }
});

function rootFixture() {
  const nodes = new Map();
  const ownerDocument = {createElement: tag => ({tag, ownerDocument})};
  for (const id of ['studio-design-theme', 'studio-design-options', 'studio-design-description', 'studio-design-outline', 'studio-design-frame', 'studio-scene-frame']) {
    nodes.set(id, {ownerDocument, type: id.endsWith('outline') ? 'range' : id.endsWith('frame') ? 'checkbox' : 'select-one',
      nextElementSibling: {}, handlers: {}, addEventListener(event, callback) {this.handlers[event] = callback;},
      replaceChildren(...children) {this.children = children;}});
  }
  return {dataset: {}, nodes, querySelector: selector => nodes.get(selector.slice(1)),
    style: {setProperty(key, value) {this[key] = value;}}};
}

test('switching Data, GTA and classic resets every visual token without touching user metric colors', () => {
  const root = rootFixture(); root.style['--hud-primary'] = '#ff1234';
  const model = {theme: 'data', outlinePercent: 25, frameEnabled: true};
  const before = structuredClone(model);
  applyStudioDesign(root, model);
  assert.deepEqual(model, before);
  assert.equal(root.dataset.studioSkin, 'panel');
  assert.match(root.style['--design-font'], /Mono/);
  assert.equal(root.style['--design-caption-display'], 'block');
  assert.equal(root.nodes.get('studio-scene-frame').hidden, false);
  applyStudioDesign(root, {theme: 'gta'});
  assert.match(root.style['--design-font'], /Russo/);
  assert.equal(root.style['--design-gauge-mask'], 'none');
  assert.equal(root.style['--design-caption-display'], 'none');
  applyStudioDesign(root, {});
  assert.equal(root.dataset.studioSkin, 'classic');
  assert.equal(root.nodes.get('studio-scene-frame').hidden, true);
  assert.equal(root.style['--hud-primary'], '#ff1234');
});

test('picker is generated from the registry and edits the active project after a project load', () => {
  const root = rootFixture();
  let settings = {theme: 'gta'}, changes = 0;
  const controller = createStudioDesignController(root, {getSettings: () => settings, onChange: value => {settings = value; changes++;}});
  const select = root.nodes.get('studio-design-theme');
  assert.deepEqual(select.children.map(option => option.value), Object.keys(STUDIO_THEMES));
  controller.render();
  select.value = 'data'; select.handlers.change();
  assert.equal(settings.theme, 'data');
  assert.equal(changes, 1);
  assert.equal(root.nodes.get('studio-design-description').textContent, STUDIO_THEMES.data.description);
  settings = undefined; // An older project has just been loaded.
  controller.render();
  assert.equal(select.value, 'classic');
  assert.equal(root.nodes.get('studio-design-options').hidden, true);
  select.value = 'gta'; select.handlers.change();
  const outline = root.nodes.get('studio-design-outline');
  outline.value = '0'; outline.handlers.input();
  const frame = root.nodes.get('studio-design-frame');
  frame.checked = false; frame.handlers.change();
  assert.deepEqual(settings, {theme: 'gta', outlinePercent: 0, frameEnabled: false});
});

test('canvas markers use each registered palette and classic leaves legacy drawing untouched', () => {
  const calls = [], texts = [];
  const context = new Proxy({measureText: text => ({width: text.length * 8}),
    fillText(text) {texts.push([text, this.font]);}}, {
    get(target, key) {return key in target ? target[key] : (...args) => calls.push([key, ...args]);},
  });
  for (const [theme, spec] of Object.entries(STUDIO_THEMES)) {
    calls.length = 0; texts.length = 0;
    const drawn = drawStudioMapBadge(context, {design: {theme}, x: 40, y: 60, lines: ['COL DES TESTS'], color: '#abcdef', kind: 'poi'});
    assert.equal(drawn, !!spec.marker);
    if (!spec.marker) {assert.equal(calls.length, 0); continue;}
    assert.equal(texts[0][0], spec.marker.poiCaption);
    assert.equal(texts.at(-1)[1], `${spec.marker.fontStyle} ${spec.marker.fontWeight} 14px ${spec.marker.fontFamily}`);
    assert.equal(calls[0][0], 'save');
    assert.equal(calls.at(-1)[0], 'restore');
  }
});

test('SVG markers apply registered themes and preserve names as text', () => {
  const oldDocument = globalThis.document;
  const element = tag => ({tag, attributes: {}, children: [], content: {append() {}},
    setAttribute(name, value) {this.attributes[name] = value;}, append(...nodes) {this.children.push(...nodes);}});
  globalThis.document = {createElementNS: (_, tag) => element(tag), createElement: element};
  try {
    for (const [theme, spec] of Object.entries(STUDIO_THEMES)) {
      const name = '<col & refuge>';
      const {svg} = createPoiPanelSvg({name}, '#abc123', 15, {theme});
      assert.equal(svg.children.at(-1).textContent, name);
      assert.equal(svg.children[0].attributes.fill, spec.marker?.background ?? 'rgba(0,0,0,.5)');
      if (spec.marker) assert.equal(svg.children.find(node => node.textContent === spec.marker.poiCaption)?.tag, 'text');
    }
  } finally {globalThis.document = oldDocument;}
});

test('KM tags stay smaller than POIs and use their route color for both fill and outline in every panel theme', () => {
  function render(theme, kind, color) {
    const fills = [], strokes = [], texts = [], boxes = [];
    const context = new Proxy({globalAlpha: 1, measureText: text => ({width: text.length * 8}),
      roundRect(...box) {boxes.push(box);},
      fill() {fills.push({color: this.fillStyle, alpha: this.globalAlpha});},
      stroke() {strokes.push({color: this.strokeStyle, alpha: this.globalAlpha});},
      fillText(text) {texts.push(text);}}, {get: (target, key) => key in target ? target[key] : () => {}});
    drawStudioMapBadge(context, {design: {theme}, x: 50, y: 80, lines: ['5 KM'], color, kind});
    return {fills, strokes, texts, box: boxes[0]};
  }
  for (const [theme, spec] of Object.entries(STUDIO_THEMES)) {
    if (!spec.marker) continue; // Classic retains its original compact tags.
    for (const color of ['#f9d423', '#20bceb']) {
      const km = render(theme, 'km', color), poi = render(theme, 'poi', color);
      assert.ok(km.box[2] < poi.box[2], `${theme}: KM should be narrower`);
      assert.ok(km.box[3] < poi.box[3], `${theme}: KM should be shorter`);
      assert.deepEqual(km.texts, ['5 KM']);
      assert.equal(km.fills.length, 1); // No POI pointer or caption strip.
      assert.deepEqual(km.fills[0], {color, alpha: spec.kilometer.backgroundOpacity});
      assert.deepEqual(km.strokes[0], {color, alpha: 1});
      assert.equal(poi.fills[0].color, spec.marker.background);
    }
  }
});

test('canvas service labels sit above the POI at its left edge in the name font, without affecting KM tags', () => {
  function render(theme, serviceLabel, kind = 'poi') {
    const texts = [], boxes = [];
    const context = new Proxy({globalAlpha: 1, measureText: text => ({width: text.length * 8}),
      roundRect(...box) {boxes.push(box);},
      fillText(text, x, y) {texts.push({text, x, y, font: this.font, color: this.fillStyle, align: this.textAlign, baseline: this.textBaseline});}},
    {get: (target, key) => key in target ? target[key] : () => {}});
    const drawn = drawStudioMapBadge(context, {design: {theme}, x: 150, y: 120, lines: ['COL DES TESTS'], color: '#abc123', kind, fontSize: 24, serviceLabel});
    return {drawn, texts, box: boxes[0]};
  }
  for (const [theme, spec] of Object.entries(STUDIO_THEMES)) {
    if (!spec.marker) {assert.equal(render(theme, 'Base vie').drawn, false); continue;}
    const standard = render(theme, ''), service = render(theme, 'Ravitaillement');
    assert.deepEqual(service.box, standard.box, `${theme}: an external label must not resize the rectangle`);
    const label = service.texts.find(text => text.text === 'Ravitaillement');
    assert.equal(label.x, service.box[0]); assert.ok(label.y < service.box[1]);
    assert.equal(label.align, 'left'); assert.equal(label.baseline, 'bottom'); assert.equal(label.color, '#fff');
    assert.equal(label.font, `${spec.marker.fontStyle} ${spec.marker.fontWeight} ${24 * .55}px ${spec.marker.fontFamily}`);
    assert.deepEqual(render(theme, 'Base vie', 'km').texts.map(text => text.text), ['COL DES TESTS']);
  }
});

test('SVG service labels reserve space above the rectangle without clipping and respect the global font scale', () => {
  const oldDocument = globalThis.document;
  const element = tag => ({tag, attributes: {}, children: [], content: {append() {}},
    setAttribute(name, value) {this.attributes[name] = value;}, append(...nodes) {this.children.push(...nodes);}});
  globalThis.document = {createElementNS: (_, tag) => element(tag), createElement: element};
  try {
    for (const theme of Object.keys(STUDIO_THEMES)) for (const [serviceType, label] of [['base-vie', 'Base vie'], ['ravitaillement', 'Ravitaillement']]) for (const poiName of ['<refuge & col>', 'O']) for (const scale of [.5, 1, 2.5]) {
      const poi = {name: poiName, serviceType};
      const standard = createPoiPanelSvg({name: poi.name}, '#abc123', 15, {theme}).svg;
      const svg = createPoiPanelSvg(poi, '#abc123', 15, {theme}, scale).svg;
      const rect = svg.children[0], category = svg.children.find(node => node.textContent === label), name = svg.children.at(-1);
      assert.equal(category.tag, 'text'); assert.equal(category.attributes.fill, '#fff');
      assert.equal(category.attributes.x, rect.attributes.x); assert.equal(category.attributes['text-anchor'], 'start');
      for (const key of ['font-family', 'font-weight', 'font-style']) assert.equal(category.attributes[key], name.attributes[key]);
      assert.equal(Number(category.attributes['font-size']), Number(name.attributes['font-size']) * .55 * scale);
      assert.ok(Number(category.attributes.y) < Number(rect.attributes.y));
      assert.ok(Number(category.attributes.y) - Number(category.attributes['font-size']) >= 0, `${theme}: category ascenders fit inside the SVG`);
      assert.ok(Number(rect.attributes.width) >= Number(standard.children[0].attributes.width));
      assert.equal(rect.attributes.height, standard.children[0].attributes.height);
      assert.ok(Number(svg.attributes.width) >= Number(standard.attributes.width));
      assert.ok(Number(svg.attributes.height) > Number(standard.attributes.height));
      assert.equal(Number(rect.attributes.y) + Number(rect.attributes.height), Number(svg.attributes.height) - Number(rect.attributes.x));
      assert.equal(name.textContent, poi.name);
    }
    const plain = createPoiPanelSvg({name: 'Col'}, '#abc123', 15, {}).svg;
    for (const serviceType of ['standard', 'unknown', '<script>']) {
      assert.equal(JSON.stringify(createPoiPanelSvg({name: 'Col', serviceType}, '#abc123', 15, {}).svg), JSON.stringify(plain));
    }
  } finally {globalThis.document = oldDocument;}
});
