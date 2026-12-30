const STORAGE_KEY = 'gps-studio-cards-v1'
const DEFAULT_OPEN = new Set(['route'])

export function normalizeSearchText(value) {
  return String(value ?? '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/\s+/g, ' ').trim()
}

export function matchesSearch(text, query) {
  const normalizedQuery = normalizeSearchText(query)
  if (!normalizedQuery) return true
  const haystack = normalizeSearchText(text)
  return normalizedQuery.split(' ').every(term => haystack.includes(term))
}

function readStorage() {
  try { return JSON.parse(localStorage.getItem(STORAGE_KEY)) || null } catch { return null }
}

function writeStorage(value) {
  try { localStorage.setItem(STORAGE_KEY, JSON.stringify(value)) } catch {}
}

export function createStudioLayout() {
  const $ = id => document.getElementById(id)
  const panels = [...document.querySelectorAll('.gps-studio .left-panel, .gps-studio .right-panel')]
  if (!panels.length) return { refresh() {}, openCard() {} }
  const panel = { querySelectorAll: selector => panels.flatMap(node => [...node.querySelectorAll(selector)]), querySelector: selector => panels.map(node => node.querySelector(selector)).find(Boolean) || null }
  const cards = panel.querySelectorAll('details[data-card]')
  const search = $('studio-settings-search'), searchEmpty = $('studio-settings-search-empty')
  let saved = readStorage() || Object.fromEntries(cards.map(card => [card.dataset.card, DEFAULT_OPEN.has(card.dataset.card)]))
  let searching = false, scheduled = false

  const groupOf = card => card.parentElement.closest('details[data-card]')
  const siblingsOf = card => cards.filter(other => other !== card && groupOf(other) === groupOf(card))
  const seenGroups = new Set()
  for (const card of cards) {
    const group = groupOf(card)
    if (saved[card.dataset.card] === true && seenGroups.has(group)) saved[card.dataset.card] = false
    if (saved[card.dataset.card] === true) seenGroups.add(group)
  }
  writeStorage(saved)

  for (const card of cards) {
    card.open = saved[card.dataset.card] === true
    card.addEventListener('toggle', () => {
      if (searching) return
      saved[card.dataset.card] = card.open
      if (card.open) for (const other of siblingsOf(card)) { other.open = false; saved[other.dataset.card] = false }
      else for (const child of cards.filter(other => groupOf(other) === card)) { child.open = false; saved[child.dataset.card] = false }
      writeStorage(saved)
    })
  }

  const text = id => $(id)?.textContent?.trim() || ''
  const value = id => $(id)?.value ?? ''
  const checked = id => $(id)?.checked === true
  const selectedText = id => { const select = $(id); return select?.selectedOptions?.[0]?.textContent?.trim() || '' }
  const visible = id => { const node = $(id); return !!node && !node.closest('[hidden]') }
  const shortTime = time => String(time || '').replace(/\.\d$/, '')

  const summaries = {
    route() {
      const distance = text('stat-distance'), gain = text('stat-gain'), mode = selectedText('route-mode').split('·')[0].trim()
      if (!distance || distance === '—') return `${mode} · aucune trace`
      const officialDistance = value('trace-reference-distance').trim(), officialGain = value('trace-reference-gain').trim()
      return `${mode} · ${officialDistance ? `${officialDistance} km` : distance} · D+ ${officialGain ? `${officialGain} m` : gain}`
    },
    mode() { return selectedText('route-mode') },
    trace() {
      if (!visible('trace-window-fields')) return 'Trace masquée'
      return `${$('trace-appearance-controls')?.dataset.traceSummary || 'Classique'} · ${value('trace-width')} px · ${shortTime(value('trace-start'))} → ${shortTime(value('trace-finish'))}`
    },
    hud() {
      const active = [['elevation-profile-enabled', 'Profil', 'elevation-profile-settings'], ['trace-kilometers-enabled', value('trace-distance-unit') === 'mi' ? 'Miles' : 'Km', 'global-km-toggle'], ['city-title-enabled', 'Titre'], ['weather-enabled', 'Météo']]
        .filter(([id, , scope]) => checked(id) && (!scope || visible(scope))).map(([, label]) => label)
      return `${selectedText('studio-design-theme') || 'Style'}${active.length ? ` · ${active.join(' · ')}` : ''}`
    },
    'hud-style'() { return selectedText('studio-design-theme') },
    camera() {
      const count = $('camera-keyframe-list')?.children.length || 0
      return `${count ? `${count} point${count > 1 ? 's' : ''} caméra` : 'Automatique'} · ${$('camera-default-range')?.parentElement?.querySelector('output')?.textContent || ''}`
    },
    render() { return `${shortTime(value('time-total'))} · ${selectedText('video-look-preset')}` },
    poi() { const count = $('poi-list')?.children.length || 0; return count ? `${count} POI` : 'Aucun POI' },
    media() {
      const parts = []
      if (visible('subtitle-settings')) parts.push('Sous-titres')
      if (text('audio-name')) parts.push('Voix off')
      if (value('music-volume') && !$('music-remove')?.disabled) parts.push('Musique')
      return parts.length ? parts.join(' · ') : 'Aucun média'
    },
  }

  function updateSummaries() {
    for (const node of panel.querySelectorAll('[data-summary]')) {
      const summary = summaries[node.dataset.summary]?.() ?? ''
      if (node.textContent !== summary) node.textContent = summary
    }
    const modeTitle = panel.querySelector('details[data-card="mode"] h2')
    if (modeTitle) {
      const title = `Réglages · ${selectedText('route-mode').split('·')[0].trim()}`
      if (modeTitle.textContent !== title) modeTitle.textContent = title
    }
    for (const button of panel.querySelectorAll('[data-switch-for]')) {
      const input = $(button.dataset.switchFor), on = input?.checked === true
      button.setAttribute('aria-checked', String(on))
      button.classList.toggle('is-on', on)
      button.disabled = !input || input.disabled
    }
  }

  function updateAutoHide() {
    for (const card of panel.querySelectorAll('details[data-auto-hide], details.studio-subcard')) {
      const body = card.querySelector(':scope > .studio-card-body, :scope > .studio-subcard-body')
      const empty = !!body && [...body.children].every(child => child.hidden)
      card.classList.toggle('is-empty', empty)
    }
  }

  function applySearch() {
    const query = search?.value || ''
    searching = !!normalizeSearchText(query)
    let anyMatch = false
    for (const node of panel.querySelectorAll('.is-search-hit')) node.classList.remove('is-search-hit')
    for (const card of cards) {
      if (!searching) {
        card.classList.remove('is-search-hidden')
        card.open = saved[card.dataset.card] === true
        continue
      }
      const title = card.querySelector(':scope > summary')?.textContent || ''
      const parentCard = card.parentElement.closest('details[data-card]')
      const titleMatch = matchesSearch(title, query) || (!!parentCard && matchesSearch(parentCard.querySelector(':scope > summary')?.textContent || '', query))
      const hits = [...card.querySelectorAll(':scope > div label, :scope > div .camera-subheading, :scope > div button')].filter(node => node.closest('details[data-card]') === card && !node.closest('[hidden]') && matchesSearch(node.textContent, query))
      const match = !card.classList.contains('is-empty') && (titleMatch || hits.length > 0)
      for (const hit of hits) hit.classList.add('is-search-hit')
      card.classList.toggle('is-search-hidden', !match)
      if (match) { card.open = true; if (!card.classList.contains('studio-subcard')) anyMatch = true }
    }
    for (const card of [...cards].reverse()) {
      if (!searching || !card.classList.contains('studio-subcard')) continue
      const parent = card.parentElement.closest('details[data-card]')
      if (parent && !card.classList.contains('is-search-hidden')) { parent.classList.remove('is-search-hidden'); parent.open = true; anyMatch = true }
    }
    if (searchEmpty) searchEmpty.hidden = !searching || anyMatch
  }

  function refresh() {
    if (scheduled) return
    scheduled = true
    requestAnimationFrame(() => {
      scheduled = false
      updateAutoHide()
      updateSummaries()
    })
  }

  function openCard(key) {
    const card = panel.querySelector(`details[data-card="${CSS.escape(key)}"]`)
    if (!card) return
    if (search?.value) { search.value = ''; applySearch() }
    for (let node = card; node; node = node.parentElement?.closest('details[data-card]')) {
      node.open = true
      saved[node.dataset.card] = true
    }
    writeStorage(saved)
    card.classList.add('is-flash')
    setTimeout(() => card.classList.remove('is-flash'), 1200)
    requestAnimationFrame(() => card.scrollIntoView({ behavior: 'smooth', block: 'start' }))
  }

  const onPanelClick = event => {
    const button = event.target.closest('[data-switch-for]')
    if (!button) return
    event.preventDefault()
    event.stopPropagation()
    const input = $(button.dataset.switchFor)
    if (!input || input.disabled) return
    input.checked = !input.checked
    input.dispatchEvent(new Event('input', { bubbles: true }))
    input.dispatchEvent(new Event('change', { bubbles: true }))
    const card = button.closest('details[data-card]')
    if (input.checked && card && !card.open) card.open = true
    refresh()
  }
  for (const node of panels) node.addEventListener('click', onPanelClick)
  document.addEventListener('click', event => {
    const opener = event.target.closest('[data-open-card]')
    if (opener?.dataset.openCard) openCard(opener.dataset.openCard)
  })
  $('studio-cards-collapse')?.addEventListener('click', () => {
    if (search?.value) { search.value = ''; applySearch() }
    for (const card of cards) { card.open = false; saved[card.dataset.card] = false }
    writeStorage(saved)
  })
  search?.addEventListener('input', applySearch)
  search?.addEventListener('keydown', event => { if (event.key === 'Escape') { search.value = ''; applySearch() } })
  for (const node of panels) { node.addEventListener('input', refresh); node.addEventListener('change', refresh) }
  const observer = new MutationObserver(refresh), observed = { subtree: true, childList: true, characterData: true, attributes: true, attributeFilter: ['hidden', 'disabled'] }
  for (const node of panels) observer.observe(node, observed)
  if ($('audio-name')) observer.observe($('audio-name'), observed)
  setInterval(refresh, 1500)
  refresh()
  return { refresh, openCard }
}
