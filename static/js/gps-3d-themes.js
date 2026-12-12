// Add a theme here: the picker, HTML overlays, canvas and SVG markers read
// this registry. Route data, timing and camera behavior never depend on it.
const GAME_FONT = '"Russo One", Impact, "Arial Black", sans-serif';
const DATA_FONT = '"DM Mono", ui-monospace, "SFMono-Regular", Consolas, monospace';
const BROADCAST_FONT = 'Impact, "Arial Narrow", sans-serif';
const OUTDOOR_FONT = '"Open Sans", Arial, sans-serif';

export const PANEL_THEME_TOKENS = Object.freeze({
  '--design-font': GAME_FONT,
  '--design-weight': '400',
  '--design-font-style': 'normal',
  '--design-tracking': '-.025em',
  '--design-text-stroke': '.065em',
  '--design-text-shadow': '0 .075em 0 rgb(0 0 0 / var(--design-outline))',
  '--design-surface-rgb': '12 15 12',
  '--design-edge': '#050605',
  '--design-border': 'calc(.04cqw + .2cqw * var(--design-outline))',
  '--design-radius': '0px',
  '--design-shadow': '0 .22cqw 0 rgb(0 0 0 / var(--design-outline))',
  '--design-panel-image': 'none',
  '--design-gauge-mask': 'none',
  '--design-gauge-height': '.32em',
  '--design-accent-width': '.28cqw',
  '--design-profile-accent-width': '.22cqw',
  '--design-label-tracking': '.015em',
  '--design-unit-font': '"DM Mono", monospace',
  '--design-label-ink': '#91b2c2',
  '--design-muted': '#c8d0c6',
  '--design-caption-display': 'none',
  '--design-runner-caption': '""',
  '--design-profile-caption': '"PROFIL"',
  '--design-profile-grid': '#ffffff12',
  '--design-profile-grid-dash': '3 5',
  '--design-profile-area-opacity': '.32',
  '--design-profile-line': '#dce3d3',
  '--design-profile-empty-area': '#ffffff13',
  '--design-cursor-dash': 'none',
  '--design-frame-color': '#ffffff',
  '--design-marker-shadow': 'drop-shadow(0 3px 0 rgb(0 0 0 / var(--design-outline)))',
});

// Marker settings are in drawing units, so canvas/SVG do not need to parse CSS.
const PANEL_MARKER = Object.freeze({
  ink: '#ffffff', borderBase: 1, borderScale: 2, textStroke: .09, radius: 0,
  poiCaption: 'POINT D’INTÉRÊT',
});

// Kilometer tags are deliberately smaller than POI panels in every new theme.
const KILOMETER_TAG = Object.freeze({fontSize: 13, paddingX: 7, paddingY: 4, radius: 2, borderWidth: 1.5, backgroundOpacity: .5});

function panelTheme({label, description, tokens = {}, marker = {}, kilometer = {}}) {
  const palette = {...PANEL_THEME_TOKENS, ...tokens};
  const markerStyle = {
    ...PANEL_MARKER,
    fontFamily: palette['--design-font'], fontWeight: Number(palette['--design-weight']),
    fontStyle: palette['--design-font-style'], labelFontFamily: palette['--design-label-font'] ?? palette['--design-font'],
    background: `rgb(${palette['--design-surface-rgb']})`, edge: palette['--design-edge'],
    ...marker,
  };
  const kilometerStyle = Object.freeze({...KILOMETER_TAG, ...kilometer});
  Object.assign(palette, {
    '--design-label-font': markerStyle.labelFontFamily,
    '--design-marker-radius': `${markerStyle.radius}px`,
    '--design-marker-border': `calc(${markerStyle.borderBase}px + ${markerStyle.borderScale}px * var(--design-outline))`,
    '--design-marker-stroke': `${markerStyle.textStroke}em`,
    '--design-km-font-size': `${kilometerStyle.fontSize}px`,
    '--design-km-padding': `${kilometerStyle.paddingY}px ${kilometerStyle.paddingX}px`,
    '--design-km-radius': `${kilometerStyle.radius}px`,
    '--design-km-border': `${kilometerStyle.borderWidth}px`,
    '--design-km-fill': `${kilometerStyle.backgroundOpacity * 100}%`,
  });
  return Object.freeze({
    label, description, skin: 'panel', supportsFrame: true,
    tokens: Object.freeze(palette), marker: Object.freeze(markerStyle), kilometer: kilometerStyle,
  });
}

export const STUDIO_THEMES = Object.freeze({
  classic: Object.freeze({
    label: 'Actuel', skin: 'classic', supportsFrame: false, tokens: Object.freeze({}), marker: null,
    description: 'Habillage original du Studio.',
  }),
  gta: panelTheme({
    label: 'GTA · Course',
    description: 'Chiffres détourés, panneaux sombres et repères inspirés des jeux vidéo.',
  }),
  data: panelTheme({
    label: 'Data · Télémétrie',
    description: 'Chiffres à chasse fixe, jauges segmentées et repères techniques pour lire la course en détail.',
    tokens: {
      '--design-font': DATA_FONT,
      '--design-weight': '600',
      '--design-tracking': '-.055em',
      '--design-text-stroke': '0em',
      '--design-text-shadow': 'none',
      '--design-surface-rgb': '9 20 29',
      '--design-edge': '#9ee9f23d',
      '--design-border': 'max(1px, calc(.045cqw + .06cqw * var(--design-outline)))',
      '--design-radius': '.38cqw',
      '--design-shadow': '0 .4cqw 1.2cqw #0005',
      '--design-panel-image': 'repeating-linear-gradient(0deg, transparent 0 1.2cqw, #78d7ee08 1.2cqw calc(1.2cqw + 1px))',
      '--design-gauge-mask': 'repeating-linear-gradient(90deg, #000 0 .65em, transparent .65em .82em)',
      '--design-caption-display': 'block',
      '--design-runner-caption': '"DONNÉES COUREUR"',
      '--design-profile-caption': '"ALTIMÉTRIE"',
      '--design-profile-grid': '#78d7ee28',
      '--design-profile-grid-dash': 'none',
      '--design-profile-area-opacity': '.2',
      '--design-cursor-dash': '3 4',
      '--design-frame-color': '#78d7ee',
      '--design-marker-shadow': 'drop-shadow(0 4px 8px #0006)',
    },
    marker: {
      borderScale: .8, textStroke: 0, radius: 4,
      poiCaption: 'POINT GPS',
    },
    kilometer: {radius: 99, fontSize: 12},
  }),
  broadcast: panelTheme({
    label: 'Broadcast · Sport TV',
    description: 'Chiffres condensés, bandeaux francs et contraste renforcé pour suivre une course comme une retransmission sportive.',
    tokens: {
      '--design-font': BROADCAST_FONT,
      '--design-label-font': OUTDOOR_FONT,
      '--design-unit-font': OUTDOOR_FONT,
      '--design-weight': '400',
      '--design-font-style': 'italic',
      '--design-tracking': '.005em',
      '--design-text-stroke': '0em',
      '--design-text-shadow': 'none',
      '--design-surface-rgb': '13 25 57',
      '--design-edge': '#8ca9ef66',
      '--design-border': 'max(1px, calc(.05cqw + .05cqw * var(--design-outline)))',
      '--design-shadow': '.3cqw .3cqw 0 #050b1e99',
      '--design-panel-image': 'linear-gradient(115deg, #305fc532, transparent 65%)',
      '--design-gauge-height': '.45em',
      '--design-accent-width': '.48cqw',
      '--design-profile-accent-width': '.38cqw',
      '--design-label-tracking': '.09em',
      '--design-label-ink': '#b3c9ff',
      '--design-muted': '#dce6ff',
      '--design-caption-display': 'block',
      '--design-runner-caption': '"COURSE / PERFORMANCE"',
      '--design-profile-caption': '"PARCOURS"',
      '--design-profile-grid': '#b6cfff1f',
      '--design-profile-grid-dash': 'none',
      '--design-profile-area-opacity': '.42',
      '--design-frame-color': '#b9cdff',
      '--design-marker-shadow': 'drop-shadow(3px 3px 0 #050b1e99)',
    },
    marker: {borderScale: .8, textStroke: 0, poiCaption: 'POINT DE PASSAGE'},
    kilometer: {fontSize: 13, radius: 0},
  }),
  topo: panelTheme({
    label: 'Topo · Outdoor',
    description: 'Vert forêt, accents sable et courbes de niveau discrètes pour mettre le relief et les points de passage au premier plan.',
    tokens: {
      '--design-font': OUTDOOR_FONT,
      '--design-label-font': DATA_FONT,
      '--design-unit-font': DATA_FONT,
      '--design-weight': '700',
      '--design-tracking': '-.025em',
      '--design-text-stroke': '0em',
      '--design-text-shadow': 'none',
      '--design-surface-rgb': '34 46 37',
      '--design-edge': '#d9cba36b',
      '--design-border': 'max(1px, calc(.04cqw + .04cqw * var(--design-outline)))',
      '--design-radius': '.8cqw',
      '--design-shadow': '0 .35cqw 1cqw #101c1355',
      '--design-panel-image': 'repeating-radial-gradient(ellipse at 15% 120%, transparent 0 .9cqw, #e6dabc0b .9cqw calc(.9cqw + 1px), transparent calc(.9cqw + 1px) 1.8cqw)',
      '--design-gauge-height': '.22em',
      '--design-accent-width': '.15cqw',
      '--design-profile-accent-width': '.12cqw',
      '--design-label-tracking': '.06em',
      '--design-label-ink': '#dfcfa8',
      '--design-muted': '#e0d6bb',
      '--design-caption-display': 'block',
      '--design-runner-caption': '"SUR LE PARCOURS"',
      '--design-profile-caption': '"RELIEF"',
      '--design-profile-grid': '#daceaa24',
      '--design-profile-grid-dash': '2 6',
      '--design-profile-line': '#e6d8b6',
      '--design-profile-empty-area': '#e6d8b60e',
      '--design-profile-area-opacity': '.18',
      '--design-cursor-dash': '2 4',
      '--design-frame-color': '#e0cfa7',
      '--design-marker-shadow': 'drop-shadow(0 3px 6px #101c1366)',
    },
    marker: {borderScale: .6, textStroke: 0, radius: 8, poiCaption: 'REPÈRE DU PARCOURS'},
    kilometer: {fontSize: 12, radius: 6},
  }),
});
