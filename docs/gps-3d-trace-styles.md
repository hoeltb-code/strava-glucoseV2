# Apparence des traces dans GPS 3D Studio

Le panneau **04 – Trace** regroupe les couleurs et les styles de tous les modes
existants : trace simple, physio individuelle, comparaison, plusieurs coureurs,
triathlon, trail/train et trace de visite de ville lorsqu'elle est activée.
Les réglages des jauges et des textes physio restent dans leur panneau actuel.

## Utilisation

1. Ouvrir `/ui/gps-3d-studio` avec le compte autorisé habituel.
2. Importer les GPX dans **01 – Parcours**. Les pastilles indiquent les couleurs.
3. Dans **04 – Trace**, sélectionner un style et les couleurs de chaque trace.
4. Pour personnaliser les styles séparément, décocher **Même style pour toutes
   les traces**. Les choix individuels sont conservés lors des allers-retours.
5. Le style **Comète** propose une longueur de traînée de 50 à 20 000 mètres
   (2 000 m par défaut, limitée à la longueur du parcours lors du rendu).
6. La transparence et l'épaisseur spécifiques de la deuxième trace d'une
   comparaison sont dans **Apparence de la trace 2**.
7. Le curseur **Taille du rond de progression** (6 à 80 px) règle le marqueur
   indépendamment de l’épaisseur de la trace. Ce choix vaut aussi en mode
   plusieurs coureurs et reste enregistré lors d’un changement de style.
8. Par défaut, le rond suit la couleur de sa trace, y compris lors des changements
   de discipline en triathlon. Cocher **Couleur du rond différente** pour afficher
   un sélecteur indépendant. Cette couleur personnalisée s'applique aux ronds
   affichés ; décocher rétablit le suivi de chaque trace. La dernière couleur
   personnalisée est conservée pour une prochaine activation. Les couleurs des
   traces, des noms de coureurs et des blocs physio restent inchangées.
9. Sauvegarder le projet JSON, puis le recharger pour retrouver ces réglages.

## Styles implémentés

- **Classique** : trait de couleur uniforme, sans contour ni reflet blanc central.
  Le rond de progression conserve ses réglages indépendants.
- **Minimal** : ligne uniforme, contour contrasté et tête plus discrète.
- **Néon** : quatre couches géographiques, dont deux couches transparentes
  larges et un cœur clair. Le curseur **Intensité du néon** (50 à 200 %)
  ajuste la largeur et l’opacité des halos. La lueur est simulée par ces couches ; aucun bloom
  ni éclairage réel du terrain n'est ajouté.
- **Comète** : ligne permanente atténuée, tête claire et huit portions de
  traînée dont l'opacité augmente vers la tête. Leur position est calculée
  par distance cumulée, y compris dans les lacets, boucles et croisements.

La Comète utilise une ligne permanente plus discrète et une traînée plus
contrastée et plus épaisse à proximité de la tête. Les longueurs déjà
enregistrées sont conservées : pour allonger une ancienne traînée de 500 m,
augmenter le curseur **Longueur de traînée**.

Les nouveaux styles remplacent les couches Classique de chaque trace concernée.
Le moteur Google Maps 3D, les temporalités de chaque mode, le suivi caméra et le
système de stabilisation des longues traces restent utilisés. Néon ajoute quatre
couches par trace ; Comète ajoute une ligne et jusqu'à huit courtes portions.
Les couches devenues inutiles sont libérées lors du changement de style ou de mode.
Le secours Canvas 2D reprend les mêmes palettes et les mêmes découpes par distance.

## Sauvegarde et compatibilité

`project.traceAppearance` (version 1) contient le style commun, le choix
commun/individuel, la longueur de comète, l’intensité du néon, la taille manuelle
du rond, sa couleur personnalisée facultative (`headColor`, `headColorEnabled`)
et les styles par identifiant de trace.
Les couleurs restent dans leurs champs historiques : `route.style`, style de
comparaison, segments de triathlon/train et objets coureurs. Aucun GPX n'est dupliqué.
Les identifiants des disciplines utilisent leur rôle (`tri-swim`, `train-trail`…),
les coureurs conservent leur identifiant existant. Les réglages des modes inactifs
sont conservés ; seuls ceux des coureurs retirés sont supprimés.

Un ancien projet sans configuration d'apparence utilise Classique et conserve
ses couleurs, ses horaires et son épaisseur. L'initialisation est idempotente.
Les rendus vidéo existants réutilisent la même scène et sérialisent ces paramètres.
Aucune dépendance supplémentaire.

## Vérifications

- `npm run test:studio` : 260 tests réussis, dont 30 sur les traces et le profil du triathlon.
- `.venv/bin/python -m unittest discover -s tests -p test_gps_3d_frame_export.py` :
  4 tests réussis sur les mécanismes d'export existants.
- La suite Python `test_gps*.py` présente trois échecs sur les assertions de
  vidéo de démonstration de la page organisateur, dont le template n'est pas
  modifié par cette évolution.

La vérification visuelle Google Maps 3D et la capture d'une vraie vidéo restent à
faire sur un navigateur : aucun navigateur pilotable n'était disponible pendant
cette modification. Les tests du moteur utilisent des doublures des surcouches
Google ; ils ne valident pas le mélange des transparences par le service réel.

Pour la recette visuelle, tester les quatre styles sur une trace simple, deux
traces de comparaison, plusieurs coureurs physio et un triathlon. Modifier une
couleur, basculer le style commun, déplacer la lecture en avant puis en arrière,
sauvegarder et recharger. Exporter ensuite une séquence courte comportant un
virage et comparer les couleurs, les couches et la progression à l'aperçu.

Plasma, Gradient, Racing, Aqua, Pulse, Electric et Crystal ne font pas partie de
ce premier lot. Aucun de ces styles n'est affiché dans le sélecteur.

## Fichiers de cette évolution

Modifiés :

- `templates/gps_3d_studio.html` : panneau Trace et pastilles des imports.
- `static/css/gps-3d-studio.css` : disposition des lignes de traces.
- `static/js/gps-3d-studio.js` : raccordement du panneau, du moteur et du secours 2D.
- `static/js/gps-3d-race.js` : couleurs centralisées et styles des coureurs physio.
- `static/js/gps-3d-studio-layout.js` : résumé du style dans l'accordéon.

Créés :

- `static/js/gps-3d-elevation-profile.js` : sélection du profil de la discipline active et affichage à plat de la natation.
- `static/js/gps-3d-trace-appearance.js` : registre, accès aux modèles et sauvegarde.
- `static/js/gps-3d-trace-renderer.js` : couches Google 3D et dessin Canvas.
- `static/js/gps-3d-trace-panel.js` : contrôles dynamiques communs aux modes.
- `tests-js/gps-3d-trace-appearance.test.js` : conservation des états, panneau,
  rendu, retours à Classique, longues traces et nettoyage des ressources.
- Ce document.

Les autres modifications déjà présentes dans le répertoire de travail ont été
conservées. Aucun déploiement ni push n'a été effectué.

Le test de cohabitation du panneau Trace avec les résumés des accordéons vérifie
que plusieurs actualisations successives conservent les sélecteurs de couleurs
et de styles en triathlon, comparaison et plusieurs coureurs. Le résumé de
trace utilise `data-trace-summary` ; `data-summary` est réservé aux éléments
textuels gérés par les accordéons.

Les réglages de largeur, de couleur CSS et d’ordre des couches utilisés par les
styles correspondent aux propriétés documentées de
[Polyline3DElement](https://developers.google.com/maps/documentation/javascript/reference/3d-map-draw#Polyline3DElement).

Le Classique utilise désormais uniquement sa ligne colorée : les anciennes
couches de reflet continu et de reflet mobile restent détachées, y compris
en triathlon et après un changement de style ou de mode de carte. Ce changement
vise à éviter l'impression de bordures sombres de part et d'autre du trait.

## Longueur des supports de transition du triathlon

Dans **04 – Trace → Supports des panneaux · T1 / T2**, les deux curseurs règlent
la longueur des supports de **Natation → Vélo** et **Vélo → Course à pied**,
de 0 à 500 m. Le pied du trait 3D reste fixé au parcours ; le panneau est placé
à son extrémité supérieure. À **0 m**, le support disparaît et le bas du panneau
rejoint le parcours. L'ancien support CSS de 44 pixels a été supprimé pour
permettre ce réglage jusqu'au niveau du parcours.

Les logos, les couleurs des panneaux et les horaires d'apparition sont conservés.
Le support et le panneau apparaissent, disparaissent et sont libérés ensemble.
Les longueurs sont sauvegardées dans `traceAppearance.transitionStemLengthsM`
avec les clés `t1` et `t2`. Les anciennes valeurs `transitionHeightsM` restent
lisibles et sont converties en longueurs en tenant compte de l'altitude de la
trace. Les curseurs sont masqués dans les autres modes.

## Profil altimétrique du triathlon

Activer **05 – Habillage & HUD → Profil altimétrique**. Le profil affiche le
sport en cours, son nom et sa couleur. La distance, le D+ et la progression du
graphique sont propres à cette discipline ; la distance officielle de chaque
sport est reprise lorsqu'elle est renseignée. Pendant T1 et T2, le profil
terminé reste affiché jusqu'au départ du sport suivant. Les déplacements
manuels dans la timeline mettent immédiatement le profil à jour.

La natation est toujours représentée à plat, avec un D+ de zéro. L'altitude de
référence est la médiane des altitudes disponibles du GPX ; elle est indiquée
comme référence. Si aucune altitude n'est disponible, la courbe reste un
schéma horizontal et les valeurs d'altitude affichent « — ». Le GPX et ses
altitudes d'origine restent intacts. Le vélo et la course à pied utilisent
leur propre profil altimétrique. Les réglages d'affichage et leur sauvegarde
restent ceux du HUD existant, également utilisé par le rendu vidéo.

Les tests de `tests-js/gps-3d-elevation-profile.test.js` couvrent les changements
de sport, les transitions, les retours en arrière, les compteurs locaux, la
natation à plat, les altitudes manquantes et les commandes du HUD.

Les compteurs du profil utilisent trois colonnes de largeur fixe, avec la
distance ancrée à gauche, l'altitude au centre et le D+ à droite. Les chiffres
utilisent une largeur tabulaire pour éviter les décalages pendant la lecture.
Un compteur affiché seul reste centré.
