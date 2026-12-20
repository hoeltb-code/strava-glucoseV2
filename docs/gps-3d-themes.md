# Thèmes du GPS 3D Studio

Styles disponibles : Actuel, GTA · Course, Data · Télémétrie,
Broadcast · Sport TV et Topo · Outdoor. Broadcast privilégie des chiffres
condensés et inclinés, des bandeaux bleu nuit et des jauges épaisses. Topo utilise
des panneaux vert forêt, des accents sable, des courbes de niveau en fond et
des jauges fines. Les deux conservent les couleurs choisies pour les coureurs
et les petites bornes kilométriques de couleur assortie à leur contour.

Le catalogue est dans `static/js/gps-3d-themes.js`. Ajouter une entrée à
`STUDIO_THEMES` suffit pour créer un habillage à partir de la disposition commune :

```js
sunset: panelTheme({
  label: 'Sunset',
  description: 'Un habillage chaud pour les sorties du soir.',
  tokens: {
    '--design-surface-rgb': '28 15 24',
    '--design-frame-color': '#ffc18a',
    '--design-profile-caption': '"RELIEF"',
  },
  marker: {
    poiCaption: 'ÉTAPE',
  },
  kilometer: {fontSize: 12, radius: 99},
}),
```

Le sélecteur, la description et les contrôles viennent du catalogue. Les anciens
projets restent en mode `classic`; les thèmes inconnus reviennent à ce mode.
Le projet sauvegarde uniquement `design.theme`, `outlinePercent` et `frameEnabled`.

- `tokens` règle les polices, surfaces, contours, arrondis, jauges et profil dans
  `static/css/gps-3d-design.css`. Les valeurs par défaut sont dans `PANEL_THEME_TOKENS`.
  `--design-label-font` permet une police distincte pour les légendes et unités ;
  `--design-font-style` règle le style des valeurs. Ces choix sont aussi repris
  dans les marqueurs canvas et SVG.
- Les polices, couleurs de fond et couleurs de contour sont automatiquement
  reprises dans les rendus canvas et SVG. `marker` règle leurs légendes, arrondis
  et épaisseurs, puis fournit aussi ces valeurs aux marqueurs HTML. Les valeurs
  par défaut sont dans `PANEL_MARKER`.
- `kilometer` définit les petites étiquettes KM : taille, marges, arrondi et
  opacité. Elles affichent uniquement la distance sur une ligne, avec un fond
  et un contour de la couleur de la trace. Les POI gardent leurs panneaux et
  leur légende. Ces choix sont partagés par le HTML et le canvas.
- `static/js/gps-3d-design.js` applique le thème et gère le sélecteur ainsi que les
  marqueurs de secours. Il ne contient aucune branche par nom de thème.
- `static/css/gps-3d-studio.css` conserve le style original et la structure de
  l'éditeur. La feuille des thèmes ne s'applique qu'aux scènes utilisant la
  disposition `panel`.

Les indicateurs physio, les fiches coureurs, les comparaisons, les POI, les bornes
et le profil partagent le même thème. Les couleurs choisies pour les coureurs,
les traces et les mesures restent prioritaires. Les captures Chrome utilisent
le même catalogue, les mêmes rendus et le même projet que l'aperçu.

Ne pas ajouter de conditions sur le nom du thème dans les calculs, la caméra ou
les fonctions d'animation. Pour une nouvelle disposition, créer une autre valeur
de `skin` et ses règles CSS, tout en réutilisant les données existantes.

Validation : `npm run test:studio`. Après modification du catalogue, incrémenter
son paramètre `?v=` dans `gps-3d-design.js`, puis ceux des modules et feuilles
modifiés dans leurs imports et dans `templates/gps_3d_studio.html`.


## Types et taille des libellés de POI

Dans l’inspecteur du POI, **Type de POI** propose **Standard**, **Base vie** et
**Ravitaillement**. Les deux derniers affichent un libellé blanc, dans la police
du nom, au-dessus du coin gauche du rectangle. Standard n’ajoute aucun libellé.
Le choix est enregistré dans `poi.serviceType` et les anciens projets conservent
le type Standard par défaut.

Dans **Habillage & HUD → Taille des POI et des bornes km**, le slider
**Base vie et ravitaillement** règle leur taille de 50 % à 250 %. À 100 %, le
libellé mesure 55 % de la taille du nom (contre 45 % initialement). Ce facteur
s’ajoute à l’échelle générale des POI et reste enregistré dans
`project.labelSizes.poiService`. Il ne change pas la taille du nom ou des bornes.

Les marqueurs HTML, le canvas de secours et les templates SVG partagent les
libellés et le même facteur de taille via `gps-3d-poi.js`. L’espace nécessaire
au-dessus du panneau est réservé pour éviter de couper le texte.
