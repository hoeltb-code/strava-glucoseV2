const DEFAULT_MUSIC_GAIN_DB = -16;

export function trackVolume(value, fallback = 100) {
  return typeof value === 'number' && Number.isFinite(value) ? Math.max(0, Math.min(100, value)) : fallback;
}

export function decibelsToGain(value) {
  const db = typeof value === 'number' && Number.isFinite(value) ? Math.max(-60, Math.min(0, value)) : DEFAULT_MUSIC_GAIN_DB;
  return Math.pow(10, db / 20);
}

export function musicGainLabel(settings) {
  return settings.muted ? 'Muet' : `${settings.gainDb.toLocaleString('fr-FR', {maximumFractionDigits: 1})} dB`;
}

export function musicTrackSettings(source = {}) {
  const saved = source || {};
  const hasDb = typeof saved.gainDb === 'number' && Number.isFinite(saved.gainDb);
  const hasPercent = typeof saved.volumePercent === 'number' && Number.isFinite(saved.volumePercent);
  const previousVolume = trackVolume(saved.volumePercent, decibelsToGain(DEFAULT_MUSIC_GAIN_DB) * 100);
  const gainDb = hasDb ? Math.max(-60, Math.min(0, saved.gainDb))
    : hasPercent ? previousVolume > 0 ? Math.max(-60, 20 * Math.log10(previousVolume / 100)) : -60 : DEFAULT_MUSIC_GAIN_DB;
  const muted = saved.muted === true || (!hasDb && hasPercent && previousVolume === 0);
  return {filename: String(saved.filename || ''), gainDb, muted,
    volumePercent: muted ? 0 : decibelsToGain(gainDb) * 100,
    startAtSec: Number.isFinite(saved.startAtSec) ? Math.max(0, saved.startAtSec) : 0,
    loop: true, durationSec: Number.isFinite(saved.durationSec) ? Math.max(0, saved.durationSec) : 0};
}

export function musicPlaybackPosition(settings, timeSec, durationSec) {
  const elapsed = timeSec - settings.startAtSec, duration = Number(durationSec);
  if (elapsed < 0 || !settings.filename) return null;
  if (Number.isFinite(duration) && duration > 0) {
    return elapsed % duration;
  }
  return elapsed;
}

export function syncMusicPlayback(element, settings, timeSec, {playing = false, playbackRate = 1, enabled = true, filmDurationSec = Infinity} = {}) {
  if (!element?.src) return;
  element.volume = settings.muted ? 0 : decibelsToGain(settings.gainDb);
  element.loop = true;
  element.playbackRate = playbackRate;
  const position = enabled && timeSec < filmDurationSec ? musicPlaybackPosition(settings, timeSec, element.duration) : null;
  if (position === null) {element.pause(); return;}
  if (!element.seeking && Math.abs(element.currentTime - position) > .25) {
    try {element.currentTime = position;} catch {}
  }
  if (playing && element.paused) element.play().catch(() => {});
  else if (!playing && !element.paused) element.pause();
}
