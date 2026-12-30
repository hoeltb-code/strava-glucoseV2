import {musicGainLabel} from './gps-3d-audio-tracks.js?v=4'

const TICK_STEPS = [0.1, 0.2, 0.5, 1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600]
const LANES = [
  { key: 'trace', label: 'TRACE' },
  { key: 'intro', label: 'INTRO' },
  { key: 'poi', label: 'POI' },
  { key: 'km', label: 'BORNES' },
  { key: 'camera', label: 'CAMÉRA' },
  { key: 'subtitle', label: 'SOUS-TITRES' },
  { key: 'audio', label: 'AUDIO' },
  { key: 'music', label: 'MUSIQUE' },
]
const STORAGE_KEY = 'gps-studio-timeline-v1'
const MIN_ZOOM = 1
const MAX_ZOOM = 60
const SNAP_PX = 8
const DRAG_THRESHOLD_PX = 3

const clamp = (value, min, max) => Math.min(max, Math.max(min, value))

export function timelineTickStep(durationSec, widthPx, minSpacingPx = 80) {
  const duration = Math.max(0.1, Number(durationSec) || 0), width = Math.max(1, Number(widthPx) || 0)
  const minStep = duration * minSpacingPx / width
  return TICK_STEPS.find(step => step >= minStep) ?? TICK_STEPS.at(-1)
}

export function formatRulerTime(seconds, step = 1) {
  const value = Math.max(0, Number(seconds) || 0), minutes = Math.floor(value / 60), rest = value - minutes * 60
  const secondsText = step < 1 ? rest.toFixed(1).padStart(4, '0') : String(Math.round(rest)).padStart(2, '0')
  return `${String(minutes).padStart(2, '0')}:${secondsText}`
}

export function snapTime(timeSec, { durationSec, pxPerSec, targets = [], thresholdPx = SNAP_PX, step = 0.1 }) {
  const duration = Math.max(0, Number(durationSec) || 0)
  let best = null
  for (const target of [0, duration, ...targets]) {
    if (!Number.isFinite(target)) continue
    const distancePx = Math.abs(target - timeSec) * pxPerSec
    if (distancePx <= thresholdPx && (!best || distancePx < best.distancePx)) best = { time: target, distancePx }
  }
  if (best) return { time: clamp(best.time, 0, duration), snapped: true }
  return { time: clamp(Math.round(timeSec / step) * step, 0, duration), snapped: false }
}

export function stackIntervals(items) {
  const rowsEnd = [], rows = new Map()
  for (const item of [...items].sort((a, b) => a.start - b.start)) {
    let row = rowsEnd.findIndex(end => end <= item.start)
    if (row < 0) { row = rowsEnd.length; rowsEnd.push(item.end) } else rowsEnd[row] = item.end
    rows.set(item.id, row)
  }
  return { rows, count: Math.max(1, rowsEnd.length) }
}

function readStorage() {
  try { return JSON.parse(localStorage.getItem(STORAGE_KEY)) || {} } catch { return {} }
}

function writeStorage(value) {
  try { localStorage.setItem(STORAGE_KEY, JSON.stringify(value)) } catch {}
}

function isEditableTarget(target) {
  return !!target?.closest?.('input, select, textarea, button, summary, a, [contenteditable="true"], gmp-map-3d, gmp-place-autocomplete')
}

function element(tag, className, attributes = {}) {
  const node = document.createElement(tag)
  if (className) node.className = className
  for (const [key, value] of Object.entries(attributes)) if (value != null) node.setAttribute(key, value)
  return node
}

export function createStudioTimeline(options) {
  const $ = id => document.getElementById(id)
  const root = $('studio-timeline'), studio = root.closest('.gps-studio'), heads = $('timeline-heads'), viewport = $('timeline-viewport'), content = $('timeline-content'), ruler = $('timeline-ruler'), lanes = $('timeline-lanes'), playhead = $('timeline-playhead'), tooltip = $('timeline-tooltip'), zoomValue = $('timeline-zoom-value')
  const stored = readStorage()
  const state = { zoom: 1, collapsed: { ...(stored.collapsed || {}) }, height: Number(stored.height) || 0, model: null, drag: null, audioPeaks: null, audioDuration: 0, lastPlayhead: 0 }
  const laneElements = new Map()

  const duration = () => Math.max(0.1, Number(state.model?.duration) || 0.1)
  const contentWidth = () => Math.max(1, content.clientWidth)
  const pxPerSec = () => contentWidth() / duration()
  const percent = time => `${clamp(time / duration(), 0, 1) * 100}%`
  const timeAtClientX = clientX => clamp((clientX - content.getBoundingClientRect().left) / pxPerSec(), 0, duration())
  const persist = () => writeStorage({ collapsed: state.collapsed, height: state.height || undefined })

  function applyHeight() {
    if (state.height) studio.style.setProperty('--studio-timeline-height', `${state.height}px`)
  }

  function buildLanes() {
    heads.replaceChildren(element('div', 'timeline-head-spacer'))
    lanes.replaceChildren()
    for (const lane of LANES) {
      const head = element('div', 'timeline-head', { 'data-lane': lane.key })
      const toggle = element('button', 'timeline-head-toggle', { type: 'button', 'aria-expanded': 'true', title: `Replier la piste ${lane.label.toLowerCase()}` })
      toggle.innerHTML = '<i aria-hidden="true"></i>'
      toggle.append(document.createTextNode(lane.label))
      toggle.onclick = () => { state.collapsed[lane.key] = !state.collapsed[lane.key]; persist(); applyCollapsed() }
      head.append(toggle)
      heads.append(head)
      const body = element('div', `timeline-lane lane-${lane.key}`, { 'data-lane': lane.key })
      lanes.append(body)
      laneElements.set(lane.key, { head, body, toggle })
    }
    applyCollapsed()
  }

  function applyCollapsed() {
    for (const [key, { head, body, toggle }] of laneElements) {
      const collapsed = state.collapsed[key] === true
      head.classList.toggle('is-collapsed', collapsed)
      body.classList.toggle('is-collapsed', collapsed)
      toggle.setAttribute('aria-expanded', String(!collapsed))
      toggle.title = `${collapsed ? 'Déplier' : 'Replier'} la piste ${LANES.find(lane => lane.key === key).label.toLowerCase()}`
    }
  }

  function isSelected(kind, id) {
    const selection = state.model?.selection
    return selection?.kind === kind && String(selection.id ?? '') === String(id ?? '')
  }

  function intervalItem(kind, item, className, label, { handles = [], tip }) {
    const node = element('div', `tl-item ${className}`, { 'data-kind': kind, 'data-id': item.id ?? '', 'data-tip': tip, 'data-drag': handles.length ? 'move' : null, role: 'button', tabindex: '-1' })
    node.style.left = percent(item.start)
    node.style.width = `${Math.max(0, item.end - item.start) / duration() * 100}%`
    if (item.color) node.style.setProperty('--item-color', item.color)
    node.classList.toggle('is-selected', isSelected(kind, item.id))
    const text = element('span', 'tl-item-label')
    text.textContent = label
    node.append(text)
    for (const edge of handles) node.append(element('i', `tl-handle tl-handle-${edge}`, { 'data-drag': edge, 'aria-hidden': 'true' }))
    return node
  }

  function markerItem(kind, item, className, { tip, draggable = false, label = '' }) {
    const node = element('div', `tl-marker ${className}`, { 'data-kind': kind, 'data-id': item.id, 'data-tip': tip, 'data-drag': draggable ? 'move' : null, role: 'button', tabindex: '-1' })
    node.style.left = percent(item.time)
    if (item.color) node.style.setProperty('--item-color', item.color)
    node.classList.toggle('is-selected', isSelected(kind, item.id))
    node.append(element('i', 'tl-marker-glyph', { 'aria-hidden': 'true' }))
    if (label) { const text = element('span', 'tl-marker-label'); text.textContent = label; node.append(text) }
    return node
  }

  function placeholder(text, forAudio = false, fileInput = 'audio-file') {
    if (forAudio) {
      const label = element('label', 'tl-placeholder tl-placeholder-action', { for: fileInput })
      label.textContent = text
      return label
    }
    const node = element('span', 'tl-placeholder')
    node.textContent = text
    return node
  }

  function renderLanes() {
    const model = state.model, format = options.formatTime
    const fill = (key, nodes, emptyText, forAudio) => {
      const { body } = laneElements.get(key)
      body.replaceChildren(...(nodes.length ? nodes : [placeholder(emptyText, forAudio)]))
    }

    fill('trace', model.trace ? [intervalItem('trace', { id: 'trace', start: model.trace.start, end: model.trace.finish }, 'tl-trace', `Trace · ${format(model.trace.start)} → ${format(model.trace.finish)}`, { handles: ['start', 'end'], tip: 'Trace · glisser pour déplacer, poignées pour le début et la fin' })] : [], 'Pas de trace progressive')
    fill('intro', model.intro ? [intervalItem('intro', { id: 'intro', ...model.intro }, 'tl-intro', 'Trace entière', { tip: `Intro · ${format(model.intro.start)} → ${format(model.intro.end)}` })] : [], 'Intro désactivée')

    const poiStack = stackIntervals(model.pois)
    for (const node of [laneElements.get('poi').body, laneElements.get('poi').head]) node.style.setProperty('--rows', String(Math.max(1, Math.min(poiStack.count, 3))))
    fill('poi', model.pois.map(poi => {
      const node = intervalItem('poi', poi, 'tl-poi', poi.name, { handles: poi.mode === 'city' ? ['end'] : ['start', 'end'], tip: `${poi.name} · ${format(poi.start)} → ${format(poi.end)}` })
      node.style.setProperty('--row', String(Math.min(poiStack.rows.get(poi.id) || 0, 2)))
      return node
    }), 'Aucun POI · Maj + clic sur la carte')

    fill('km', model.km.map(marker => markerItem('km', marker, 'tl-km', { tip: `${marker.label} · ${format(marker.time)}`, label: marker.label.replace(/\s*(km|mi)$/i, '') })), 'Bornes de distance désactivées')
    fill('camera', model.cameras.map(frame => markerItem('camera', frame, 'tl-camera', { tip: `Point caméra · ${format(frame.time)} · ${frame.label}`, draggable: true })), 'Aucun point caméra · « + Point caméra » dans la carte Caméra')
    fill('subtitle', model.subtitles.map(cue => intervalItem('subtitle', cue, 'tl-subtitle', cue.text, { tip: `${format(cue.start)} → ${format(cue.end)} · ${cue.text}` })), 'Aucune transcription')

    const audioBody = laneElements.get('audio').body
    if (model.audioName) {
      const wave = element('div', 'tl-item tl-audio', { 'data-kind': 'audio', 'data-id': 'audio', 'data-tip': `Voix off · ${model.audioName}`, role: 'button', tabindex: '-1' })
      const audioDuration = state.audioDuration || duration()
      wave.style.left = '0%'
      wave.style.width = `${clamp(audioDuration / duration(), 0, 1) * 100}%`
      wave.classList.toggle('is-selected', isSelected('audio', 'audio'))
      const canvas = element('canvas', 'tl-audio-wave', { 'aria-hidden': 'true' })
      const name = element('span', 'tl-item-label')
      name.textContent = model.audioName
      wave.append(canvas, name)
      audioBody.replaceChildren(wave)
      drawWaveform()
    } else audioBody.replaceChildren(placeholder('+ Ajouter une voix off', true))
    const musicBody = laneElements.get('music').body
    if (model.music?.filename) {
      const start = clamp(model.music.startAtSec || 0, 0, duration())
      const end = duration()
      musicBody.replaceChildren(intervalItem('music', {id: 'music', start, end}, 'tl-audio', `♫ ${model.music.filename}`, {tip: `Musique · ${model.music.filename} · ${musicGainLabel(model.music)}`}))
    } else musicBody.replaceChildren(placeholder('+ Ajouter une musique', true, 'music-file'))
  }

  function drawWaveform() {
    const canvas = lanes.querySelector('.tl-audio-wave')
    if (!canvas) return
    const width = Math.max(1, Math.round(canvas.clientWidth)), height = Math.max(1, Math.round(canvas.clientHeight)), ratio = Math.min(2, window.devicePixelRatio || 1)
    canvas.width = Math.min(16000, Math.round(width * ratio))
    canvas.height = Math.round(height * ratio)
    const context = canvas.getContext('2d')
    context.clearRect(0, 0, canvas.width, canvas.height)
    const peaks = state.audioPeaks
    if (!peaks?.length) return
    context.fillStyle = 'rgba(130, 220, 170, .85)'
    const middle = canvas.height / 2, bars = canvas.width
    for (let x = 0; x < bars; x++) {
      const from = Math.floor(x / bars * peaks.length), to = Math.max(from + 1, Math.floor((x + 1) / bars * peaks.length))
      let peak = 0
      for (let index = from; index < to; index++) peak = Math.max(peak, peaks[index])
      const half = Math.max(.5, peak * middle * .92)
      context.fillRect(x, middle - half, 1, half * 2)
    }
  }

  async function decodeAudio(file) {
    state.audioPeaks = null
    state.audioDuration = 0
    try {
      const AudioContextClass = window.AudioContext || window.webkitAudioContext
      if (!AudioContextClass) return
      const context = new AudioContextClass(), buffer = await context.decodeAudioData(await file.arrayBuffer())
      context.close?.()
      const data = buffer.getChannelData(0), buckets = 4000, size = Math.max(1, Math.floor(data.length / buckets)), peaks = new Float32Array(Math.ceil(data.length / size))
      for (let bucket = 0; bucket < peaks.length; bucket++) {
        let peak = 0
        for (let index = bucket * size, end = Math.min(data.length, index + size); index < end; index++) peak = Math.max(peak, Math.abs(data[index]))
        peaks[bucket] = peak
      }
      state.audioPeaks = peaks
      state.audioDuration = buffer.duration
      render()
    } catch {
      render()
    }
  }

  function renderRuler() {
    const width = contentWidth(), total = duration(), step = timelineTickStep(total, width, 84), minor = timelineTickStep(total, width, 14)
    const nodes = []
    for (let time = 0; time <= total + 1e-6; time += minor) {
      const major = Math.abs(time / step - Math.round(time / step)) < 1e-6
      const tick = element('span', `timeline-tick${major ? ' is-major' : ''}`)
      tick.style.left = percent(time)
      if (major) tick.textContent = formatRulerTime(time, step)
      nodes.push(tick)
      if (nodes.length > 2000) break
    }
    ruler.replaceChildren(...nodes)
  }

  function applyZoom(nextZoom, anchorClientX) {
    const previousPxPerSec = pxPerSec(), viewportRect = viewport.getBoundingClientRect()
    const anchorX = anchorClientX == null ? viewport.clientWidth / 2 : anchorClientX - viewportRect.left
    const anchorTime = (viewport.scrollLeft + anchorX) / previousPxPerSec
    state.zoom = clamp(nextZoom, MIN_ZOOM, MAX_ZOOM)
    content.style.width = `${state.zoom * 100}%`
    zoomValue.value = `${Math.round(state.zoom * 100)} %`
    zoomValue.textContent = zoomValue.value
    viewport.scrollLeft = Math.max(0, anchorTime * pxPerSec() - anchorX)
    renderRuler()
    drawWaveform()
  }

  function render() {
    state.model = options.getModel()
    renderLanes()
    renderRuler()
    setPlayhead(state.model.playhead ?? state.lastPlayhead)
  }

  function setPlayhead(time) {
    state.lastPlayhead = Number(time) || 0
    playhead.style.left = percent(state.lastPlayhead)
    if (state.zoom > 1 && options.isPlaying?.() && !state.drag) {
      const x = state.lastPlayhead * pxPerSec()
      if (x < viewport.scrollLeft || x > viewport.scrollLeft + viewport.clientWidth - 24) viewport.scrollLeft = Math.max(0, x - viewport.clientWidth * .2)
    }
  }

  function showTooltip(text, clientX, clientY) {
    if (!text) { tooltip.hidden = true; return }
    tooltip.textContent = text
    tooltip.hidden = false
    const rect = tooltip.getBoundingClientRect()
    tooltip.style.left = `${clamp(clientX + 12, 8, window.innerWidth - rect.width - 8)}px`
    tooltip.style.top = `${Math.max(8, clientY - rect.height - 12)}px`
  }

  function modelItem(kind, id) {
    const model = state.model
    if (kind === 'trace') return model.trace && { id: 'trace', start: model.trace.start, end: model.trace.finish }
    if (kind === 'poi') return model.pois.find(item => item.id === id)
    if (kind === 'camera') return model.cameras.find(item => item.id === id)
    return null
  }

  function itemTime(kind, id) {
    const model = state.model
    if (kind === 'poi') return model.pois.find(item => item.id === id)?.start
    if (kind === 'km') return model.km.find(item => item.id === id)?.time
    if (kind === 'subtitle') return model.subtitles.find(item => item.id === id)?.start
    if (kind === 'intro') return model.intro?.start
    if (kind === 'music') return model.music?.startAtSec || 0
    return null
  }

  function startDrag(event) {
    const itemNode = event.target.closest('[data-kind]')
    if (!itemNode || event.button !== 0) return false
    const kind = itemNode.dataset.kind, id = itemNode.dataset.id, mode = event.target.closest('[data-drag]')?.dataset.drag || null
    const item = modelItem(kind, id)
    state.drag = { kind, id, mode: item ? mode : null, item, node: itemNode, startX: event.clientX, moved: false, values: null, pointerId: event.pointerId }
    itemNode.setPointerCapture?.(event.pointerId)
    event.preventDefault()
    return true
  }

  function dragValues(drag, clientX) {
    const deltaSec = (clientX - drag.startX) / pxPerSec(), total = duration(), item = drag.item, playheadTime = state.lastPlayhead
    const snap = time => snapTime(time, { durationSec: total, pxPerSec: pxPerSec(), targets: [playheadTime] })
    if (drag.kind === 'camera') {
      const result = snap(item.time + deltaSec)
      return { time: result.time, snapped: result.snapped, label: options.formatTime(result.time) }
    }
    const minLength = drag.kind === 'trace' ? 1 : 0.5, length = item.end - item.start
    let start = item.start, end = item.end, snapped = false
    if (drag.mode === 'move') {
      const startSnap = snap(item.start + deltaSec), endSnap = snap(item.end + deltaSec)
      if (endSnap.snapped && (!startSnap.snapped || Math.abs(endSnap.time - (item.end + deltaSec)) < Math.abs(startSnap.time - (item.start + deltaSec)))) { end = endSnap.time; start = end - length; snapped = true }
      else { start = startSnap.time; end = start + length; snapped = startSnap.snapped }
      if (start < 0) { start = 0; end = length }
      if (end > total) { end = total; start = total - length }
    } else if (drag.mode === 'start') {
      const result = snap(item.start + deltaSec)
      start = clamp(result.time, 0, end - minLength); snapped = result.snapped
    } else if (drag.mode === 'end') {
      const result = snap(item.end + deltaSec), poi = drag.kind === 'poi' ? state.model.pois.find(entry => entry.id === drag.id) : null
      const maxEnd = poi?.mode === 'city' ? start + 30 : total, minEnd = poi?.mode === 'city' ? start + 1 : start + minLength
      end = clamp(result.time, minEnd, Math.min(total, maxEnd)); snapped = result.snapped
    }
    return { start, end, snapped, label: `${options.formatTime(start)} → ${options.formatTime(end)}` }
  }

  function moveDrag(event) {
    const drag = state.drag
    if (!drag) return
    if (!drag.moved && Math.abs(event.clientX - drag.startX) < DRAG_THRESHOLD_PX) return
    if (!drag.mode) return
    drag.moved = true
    root.classList.add('is-dragging')
    const values = dragValues(drag, event.clientX)
    drag.values = values
    if (drag.kind === 'camera') drag.node.style.left = percent(values.time)
    else { drag.node.style.left = percent(values.start); drag.node.style.width = `${(values.end - values.start) / duration() * 100}%` }
    drag.node.classList.toggle('is-snapped', values.snapped)
    showTooltip(`${values.label}${values.snapped ? ' · aimanté' : ''}`, event.clientX, event.clientY)
    options.onDrag(drag.kind, drag.id, values)
  }

  function endDrag(event) {
    const drag = state.drag
    if (!drag) return
    state.drag = null
    root.classList.remove('is-dragging')
    drag.node.releasePointerCapture?.(drag.pointerId)
    tooltip.hidden = true
    if (drag.moved && drag.values) { options.onCommit(drag.kind, drag.id, drag.values); return }
    if (event.type === 'pointercancel') return
    options.onSelect(drag.kind, drag.id, itemTime(drag.kind, drag.id))
  }

  function bindScrubbing() {
    let scrubbing = false
    const scrub = event => options.onSeek(timeAtClientX(event.clientX))
    content.addEventListener('pointerdown', event => {
      if (event.button !== 0 || event.target.closest('.tl-placeholder-action')) return
      if (document.activeElement && document.activeElement !== document.body && !content.contains(document.activeElement)) document.activeElement.blur()
      if (startDrag(event)) return
      scrubbing = true
      content.setPointerCapture?.(event.pointerId)
      scrub(event)
    })
    content.addEventListener('pointermove', event => {
      if (state.drag) { moveDrag(event); return }
      if (scrubbing) { scrub(event); showTooltip(options.formatTime(timeAtClientX(event.clientX)), event.clientX, event.clientY); return }
      const tip = event.target.closest('[data-tip]')?.dataset.tip
      showTooltip(tip || options.formatTime(timeAtClientX(event.clientX)), event.clientX, event.clientY)
    })
    const finish = event => {
      if (state.drag) endDrag(event)
      if (scrubbing) { scrubbing = false; content.releasePointerCapture?.(event.pointerId) }
    }
    content.addEventListener('pointerup', finish)
    content.addEventListener('pointercancel', finish)
    content.addEventListener('pointerleave', () => { if (!state.drag && !scrubbing) tooltip.hidden = true })
  }

  function bindZoom() {
    $('timeline-zoom-in').onclick = () => applyZoom(state.zoom * 1.5)
    $('timeline-zoom-out').onclick = () => applyZoom(state.zoom / 1.5)
    $('timeline-zoom-fit').onclick = () => applyZoom(1)
    viewport.addEventListener('wheel', event => {
      if (!event.ctrlKey && !event.metaKey) return
      event.preventDefault()
      applyZoom(state.zoom * Math.exp(-event.deltaY * .0025), event.clientX)
    }, { passive: false })
    new ResizeObserver(() => { renderRuler(); drawWaveform() }).observe(viewport)
  }

  function bindResize() {
    const handle = $('timeline-resize')
    handle.addEventListener('pointerdown', event => {
      if (event.button !== 0) return
      event.preventDefault()
      const startY = event.clientY, startHeight = root.getBoundingClientRect().height
      handle.setPointerCapture?.(event.pointerId)
      root.classList.add('is-resizing')
      const move = moveEvent => {
        state.height = Math.round(clamp(startHeight - (moveEvent.clientY - startY), 170, Math.max(220, window.innerHeight * .6)))
        applyHeight()
      }
      const up = () => {
        handle.removeEventListener('pointermove', move)
        handle.removeEventListener('pointerup', up)
        handle.removeEventListener('pointercancel', up)
        root.classList.remove('is-resizing')
        persist()
      }
      handle.addEventListener('pointermove', move)
      handle.addEventListener('pointerup', up)
      handle.addEventListener('pointercancel', up)
    })
    handle.addEventListener('dblclick', () => { state.height = 0; studio.style.removeProperty('--studio-timeline-height'); persist() })
  }

  function bindKeyboard() {
    window.addEventListener('keydown', event => {
      if (event.defaultPrevented || event.altKey || event.ctrlKey || event.metaKey || studio.classList.contains('is-recording')) return
      const typing = !!event.target?.closest?.('input, select, textarea, [contenteditable="true"], gmp-map-3d, gmp-place-autocomplete')
      if (event.key === 'Escape') { if (!typing && state.model?.selection?.kind) options.onSelect(null, null, null); return }
      if (isEditableTarget(event.target) && !(event.target.closest?.('button') && root.contains(event.target))) return
      const step = event.shiftKey ? 1 : 0.1
      if (event.code === 'Space') { event.preventDefault(); options.onTogglePlay() }
      else if (event.key === 'ArrowLeft') { event.preventDefault(); options.onSeek(clamp(state.lastPlayhead - step, 0, duration())) }
      else if (event.key === 'ArrowRight') { event.preventDefault(); options.onSeek(clamp(state.lastPlayhead + step, 0, duration())) }
      else if (event.key === 'Home') { event.preventDefault(); options.onSeek(0) }
      else if (event.key === 'End') { event.preventDefault(); options.onSeek(duration()) }
      else if (event.key === 'Delete' || event.key === 'Backspace') { if (state.model?.selection?.kind) { event.preventDefault(); options.onDelete(state.model.selection) } }
    })
  }

  $('audio-file').addEventListener('change', event => { const file = event.target.files?.[0]; if (file) decodeAudio(file) })
  $('audio').addEventListener('loadedmetadata', event => { if (Number.isFinite(event.target.duration)) { state.audioDuration = event.target.duration; if (state.model) render() } })

  buildLanes()
  applyHeight()
  bindScrubbing()
  bindZoom()
  bindResize()
  bindKeyboard()
  return { render, setPlayhead }
}
