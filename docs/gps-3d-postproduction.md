# Rendu sans POI et export de caméra

Dans la barre de rendu de GPS 3D Studio, cocher **Rendu sans POI + JSON caméra**,
puis lancer le rendu Chrome habituel. L’option fonctionne avec **Film MP4** et
**Images seules**, en HD, 2K et 4K, portrait ou paysage.

Le dossier de sortie reçoit `camera-tracking.json`, en plus du rendu et de
`project.json`. Le suivi décrit chaque image du film à 30 images/seconde,
après le lissage et le roulis. Cette cadence du film est indépendante de la
vitesse à laquelle les images sont calculées.

L’option JSON conserve la fréquence d’attente complète du rendu habituel :
les cinq premières images, les passages près des points caméra, puis toutes
les 10 images en haute qualité, 30 en qualité moyenne et 60 en qualité basse.
Une stabilisation supplémentaire prépare le suivi au démarrage. Entre ces
attentes, deux rafraîchissements navigateur précèdent la lecture de caméra.
Les POI masqués ne sont ni recréés ni attendus à chaque image.

Une lecture de pose encadre chaque capture : si les paramètres de caméra ont
changé pendant la capture, celle-ci est reprise, au maximum trois captures.
Cela ne déclenche ni nouveau calcul du lissage ni attente complète du terrain.
Si la pose reste instable, le rendu s’arrête au lieu d’enregistrer une caméra
incohérente. Ce contrôle des paramètres ne certifie pas le calage des pixels
du moteur Google ; la vérification visuelle décrite plus bas reste nécessaire.

Les centres d’intérêt, repères kilométriques, transitions et points de contrôle
sont retirés du rendu. La trace, son point animé, les titres et les autres
surimpressions restent présents. Les attributions Google et des fournisseurs
d’images sont conservées. Les POI restent dans le projet et dans l’aperçu de
l’onglet principal : le masquage concerne uniquement l’onglet de rendu.

Les altitudes absolues des POI sont résolues avec **Google Elevation API**, par
lots de 512 positions au maximum. Cette API doit être activée et autorisée par
les restrictions de la clé Maps. Si les paramètres nécessaires de la caméra ou
les altitudes sont invalides, l’export s’arrête avec un message précisant les
champs concernés. Un export sans POI défini n’a pas besoin de requête
Elevation supplémentaire pour son catalogue.

Certaines versions du SDK n’exposent pas `cameraPosition`. Dans ce cas, sa
position est reconstruite à partir de la cible, de `heading`, `tilt` et `range`,
avec la conversion WGS84 documentée. `native.position_source` vaut alors
`derived_from_center_heading_tilt_range`, au lieu de `google_camera_position`.
L’export accepte aussi les coordonnées Google avec accesseurs ou `toJSON()`.
Une altitude de cible omise peut être reprise de la dernière cible appliquée
par le studio, uniquement si les coordonnées latitude/longitude correspondent.
Cette origine est indiquée dans `native.target_source` ; aucune altitude zéro
arbitraire n’est substituée à une altitude inconnue.

Si le SDK omet `fov`, l’export utilise l’attribut explicite du composant ou le
[champ de vision par défaut documenté par Google, 35°](https://developers.google.com/maps/documentation/javascript/reference/3d-map#Map3DElement.fov).
`native.vertical_fov_source` distingue ces cas de la valeur lue directement.
La reconstruction demande toujours une vérification du calage dans l’outil de
montage. Une erreur d’initialisation est remontée immédiatement, avec son
message utile, sans attendre tout le délai de démarrage de Chrome.

## Format du fichier

Format propre au studio, inspiré du principe de suivi caméra d’Earth Studio.
Il ne prétend pas être un fichier directement importable par Earth Studio.

Un [exemple JSON complet et fictif](gps-3d-camera-tracking.example.json)
contient une image, un centre d’intérêt et un repère kilométrique. Il sert à
préparer l’import dans l’application de postproduction ; ses données ne sont
pas celles d’un rendu réel.

- `schema` : `gps-3d-studio-camera-tracking` ; `version` : `1.0`.
- `video` : largeur, hauteur, cadence, nombre d’images, durée, type de sortie et
  politique de la première image.
- `media` : type de média réellement disponible, fichier vidéo ou motif des
  images, chemins relatifs et état de finalisation. C’est le champ à utiliser
  pour choisir le média à charger dans le logiciel de montage.
- `coordinates` : origine géographique, unités, axes, conventions des matrices
  et précisions sur leur reconstruction.
- `pois` : catalogue des points géographiques, indépendant des images.
- `frames` : une caméra par image du livrable sélectionné.
- `complete: true` : présent uniquement dans le fichier final complet.
- `usage_guide` : dernière section du fichier, notice courte en français pour
  l’outil de montage. Elle explique le chargement du média, les caméras, les
  types de POI, leur projection et les limites de profondeur. Elle est conservée
  après la finalisation du MP4 ou le repli sur les images, avec une présentation
  lisible en fin de fichier. Le document reste un JSON valide.

## Média à charger dans le logiciel de montage

Le JSON est placé **dans le même dossier que le MP4 ou les images**.
Tous les chemins de `media` sont relatifs à ce dossier (`path_base: "."`) :
le dossier peut être déplacé sans conserver le chemin du Mac d’origine.

Après un MP4 créé, `media.type` vaut `video` et `media.file` contient le nom
réel du film, y compris son éventuel suffixe anti-écrasement :

```json
{
  "media": {
    "type": "video",
    "requested_type": "video",
    "status": "complete",
    "file": "Mon film (2).mp4",
    "path_base": ".",
    "video_validated": true,
    "images": {
      "pattern": "frame-%08d.png",
      "extension": "png",
      "first_index": 0,
      "count": 900,
      "available": false,
      "existing_count": 0
    }
  }
}
```

En **Images seules**, `media.type` vaut `image_sequence`, `media.file` vaut
`null` et `media.images` décrit la séquence disponible. Le motif utilise
`%08d` pour huit chiffres : `frame-00000000.png`, `frame-00000001.png`, etc.
L’extension est `png` en haute qualité et `jpg` pour les autres qualités.
La cadence et les dimensions sont dans `video`.

```json
{
  "media": {
    "type": "image_sequence",
    "requested_type": "image_sequence",
    "status": "complete",
    "file": null,
    "path_base": ".",
    "images": {
      "pattern": "frame-%08d.jpg",
      "extension": "jpg",
      "first_index": 0,
      "count": 900,
      "available": true,
      "existing_count": 900
    }
  }
}
```

Pendant l’encodage du MP4, `media.type` et `media.file` valent `null`, et
`media.status` vaut `awaiting_video`. Le champ `complete` concerne les caméras
capturées ; il ne signifie pas que le MP4 est déjà créé. Le logiciel de montage
doit donc attendre un `media.type` défini avant de charger le livrable.

Si le MP4 échoue et que toutes les images existent, `media.type` devient
`image_sequence`, `requested_type` reste `video` et `status` vaut
`fallback_images`. En cas d’annulation après capture complète, l’état vaut
`cancelled` mais indique toujours les médias présents. Une séquence partielle
porte `images.available: false` avec son `existing_count` ; elle n’est pas
annoncée comme livrable principal. Si la finalisation du JSON échoue, le rendu
est signalé en erreur et les fichiers existants sont conservés.

Chaque POI porte un `id` unique et un `kind` explicite :

| `kind` | Contenu |
|---|---|
| `point_of_interest` | Centre d’intérêt : nom, type de service, éventuel rôle de gare, position, hauteur, dates d’affichage, couleur, taille de texte et orientation du panneau. |
| `kilometer_marker` | Repère de distance : libellé, distance affichée en mètres, valeur et unité (`km` ou `mi`), distance sur le parcours, trace concernée, instant de passage et fenêtre d’affichage. |
| `transition` | Transition de discipline : disciplines avant/après, couleurs, position, hauteur du panneau et fenêtre d’affichage. |
| `checkpoint` | Point de contrôle multi-coureurs : nom et position ; les mesures des athlètes ne sont pas incluses. |

Les repères kilométriques exportés correspondent aux repères activés dans les
réglages du projet. Les centres d’intérêt définis dans le projet sont exportés.
En visite de ville, leurs fenêtres reprennent les arrivées et arrêts planifiés.

Pour chaque point : `position` donne latitude, longitude et altitude absolue
du point avec son décalage vertical ; `ground_altitude_m` donne le sol mesuré ;
`height_above_ground_m` conserve le décalage. `position_enu_m` donne la position
dans le repère local commun. La hauteur du panneau peut être adaptée dans
l’application de postproduction à partir de ces données.

Les centres d’intérêt exportent la hauteur effectivement utilisée : la hauteur
commune du projet ou celle forcée sur le POI. Leur champ `height_mode` vaut
`default` ou `custom`. Voir les [réglages de hauteur des POI](gps-3d-poi.md).

Chaque caméra contient :

- `frame_index` et `time_sec`, indexés à partir de zéro ;
- `source_frame_index` et `source_time_sec`, image réellement capturée ;
- `native.position` et `native.target`, lus dans la carte Google ;
- `native.heading_deg`, `native.tilt_deg`, `native.roll_deg`, `native.range_m`
  et `native.vertical_fov_deg` ;
- `native.position_source`, `native.target_source` et `native.vertical_fov_source`,
  qui indiquent la provenance des valeurs ;
- `position_enu_m`, `camera_to_world_enu`, `view_matrix_enu`,
  `projection_matrix`, `near_m` et `far_m` ;
- `capture_sync.native_pose_checked`, contrôle de pose autour de la capture ;
  `terrain_waited`, passage par l’attente complète ; `capture_attempts`, nombre
  de captures nécessaires (1 à 3).

Le fichier `render-timings.jsonl` échantillonne les temps du rendu : `renderMs`,
`captureMs`, `writeMs`, ainsi que `cameraReadMs`, `cameraRetries` et
`trackingWriteMs`. Les lectures et reprises caméra sont incluses dans
`captureMs` ; l’écriture JSON est incluse dans `writeMs`. Ces sous-mesures ne
doivent pas être additionnées à leurs totaux. Les cinq premières images ont
une attente de démarrage plus longue ; comparer aussi les mesures suivantes.

## Repère 3D et projection

Le repère local est **ENU** : X vers l’est, Y vers le nord, Z vers le haut,
en mètres. L’origine est fournie dans `coordinates.origin`.
La caméra utilise X vers la droite, Y vers le haut et regarde vers **−Z**.
Les matrices sont des tableaux de 16 valeurs en **column-major**. Les coordonnées
de profondeur normalisées suivent OpenGL, entre −1 et +1.

Pour projeter un point local `P = [x, y, z, 1]` :

```text
clip = projection_matrix × view_matrix_enu × P
ndc = clip.xyz / clip.w
pixelX = (ndc.x + 1) × largeur / 2
pixelY = (1 - ndc.y) × hauteur / 2
```

Les paramètres proviennent du moteur ; la provenance de la position et du
champ de vision est détaillée dans les champs `*_source` de chaque caméra.
Les matrices sont une **reconstruction documentée** WGS84 → ECEF → ENU, pas des
matrices internes exposées par Google. Les altitudes absolues Google sont
transmises sans conversion géoïdale. Avant un montage définitif, vérifier le
calage sur quelques repères visibles : la concordance avec le maillage
photoréaliste n’a pas été certifiée par un test visuel réel dans ce correctif.

Le JSON ne contient ni maillage du terrain ni carte de profondeur. Le masquage
d’un POI de postproduction derrière un relief nécessite une source de
profondeur, un modèle du terrain ou un masque dans l’application de montage.

## Synchronisation MP4 / images

En **Images seules**, l’image JSON N correspond à `frame-N.png` ou `.jpg`.

Le MP4 existant remplace la première capture par une copie de la deuxième :
`[capture 1, capture 1, capture 2, …]`, indices à partir de zéro. Le JSON suit
exactement cette même règle. Ses deux premières caméras reprennent la capture 1,
avec les instants de sortie 0 et 1/30 seconde ; les champs `source_*` conservent
l’index et le temps de capture d’origine. Un film d’une seule image conserve
sa caméra unique. La cadence, le nombre d’images et la durée restent identiques.

Après un MP4 réussi, le JSON conserve cette politique vidéo. Si l’encodage
échoue et que les images sont disponibles, le JSON est automatiquement recalé
sur la séquence d’images : les sources 0, 1, 2, etc. retrouvent leurs caméras,
`video.output_type` devient `image_sequence` et `first_frame_policy` vaut
`identity`. La caméra source 0 est conservée dans `source_frames_extra` pour
permettre cette conversion sans perdre la première capture. Le comptage des
images disponibles et les références aux médias sont mis à jour après le
nettoyage du MP4, puis le JSON est remplacé atomiquement.

Le fichier est écrit progressivement dans `camera-tracking.partial.json`.
`camera-tracking.json` n’est publié qu’après réception de toutes les caméras.
Une annulation ou une erreur conserve le partiel et les captures disponibles,
sans annoncer un suivi complet. Un dossier contenant déjà l’un de ces fichiers
est refusé pour éviter son écrasement. Après un MP4 réussi, le nettoyage existant
conserve tous les JSON, y compris le suivi caméra.

## Tests

```bash
npm run test:studio
.venv/bin/python -m unittest tests.test_gps_postproduction tests.test_gps_3d_frame_export tests.test_gps_studio_movie -q
```

Ces tests utilisent une caméra simulée et des dossiers temporaires. Ils
vérifient les matrices, le catalogue typé, les altitudes, le masquage sans
recréation des POI, la fréquence des attentes pour les trois qualités, les
poses sur chaque image, les reprises de capture bornées, l’ordre des images,
le remplacement initial du MP4, les erreurs et la préservation du projet.
