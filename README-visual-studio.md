# Studio Visuels — Course Preview et Race Analysis

Accès : **GPS 3D Studio → Posts & stories**. Import GPX classique ou Physio
jusqu’à 100 Mo, traité localement dans le navigateur. La trace fictive sert
d’aperçu initial. Les méthodes ci-dessous décrivent le code actuel ; elles ne
constituent pas une mesure de la technicité réelle du terrain.

L’onglet **Course Preview** conserve les cartes GPX/Physio sous la marque
Running Data Plan. L’onglet **Race Analysis** utilise la même charte graphique
et la marque Running Data Tech. Les deux espaces conservent leur état pendant
la navigation entre onglets ; un rechargement de page nécessite de réimporter
les fichiers locaux.

## Carte finale — abonnements

La section **Carte finale · Suivez-moi** propose une carte commune avec les
nombres d'abonnés Instagram, Facebook et TikTok, modifiables manuellement.
Les valeurs sont conservées dans le stockage local du navigateur, sans appel
aux réseaux sociaux ; un champ vide s'affiche « — ». Les réseaux sont
identifiés par leur nom, sans logo. Un message signale toute erreur de
stockage ou de saisie.

Pour Course Preview et GPX Physio, télécharger la carte finale séparément et
la placer en dernier : ces visuels sont exportés individuellement. Dans Race
Analysis, elle est ajoutée en dernier au ZIP par défaut ; la case du carrousel
permet de la désactiver. Cette option est sauvegardée dans la configuration
Race, tandis que les compteurs restent propres au navigateur. Les anciennes
configurations restent compatibles.

## Race Analysis — première série

Importer un export JSON `RDT_ANALYTICS` **1.0.x**. Le document doit contenir
un événement, au moins une course identifiée et les unités du standard :
km, m, s, km/h, s/km, m/h et ratios entre 0 et 1. Les modèles vides,
versions incompatibles, unités différentes et identifiants de course
dupliqués sont signalés sans remplacer le dernier import valide.

La lecture et la validation se font dans un worker local. Seuls les modules
utilisés par cette série rejoignent l’interface ; les listes complètes de
participants et les analyses avancées ne sont pas dupliquées dans le thread
principal. Aucun résultat n’est envoyé au serveur ni stocké automatiquement.

### Cartes disponibles

| Modèles | Contenu et source JSON |
| --- | --- |
| R01 | Couverture : événement, année, distance officielle (sinon mesurée), D+, partants, finishers et taux de finish. Le dessin relie les altitudes des points de passage disponibles : ce n’est pas un profil GPX détaillé. |
| R02 | Synthèse issue de `analytics.summary`, déclinable Tous / Hommes / Femmes. Blocs bleu/blanc en damier, indicateurs manquants masqués sans laisser de trou ; vrais zéros conservés. Total et intitulé à gauche ; valeurs hommes puis femmes superposées à droite, avec les femmes en rose. |
| R03 | Comparaison H/F issue du même résumé ; effectifs de sexe inconnu indiqués séparément. |
| R04 | Dix tranches de chronos précalculées de `finishTimeDistribution`, effectifs et parts des finishers ; chronos min/médian/max du résumé. Les bornes sont affichées à la seconde arrondie. |
| R05 | Tranches d’Index précalculées de `indexDistribution` : partants, finishers, abandons ou comparaison des partants H/F. Les Index inconnus restent une catégorie distincte. |
| R06 | Chronos min/médian/max et effectif chronométré par tranche d’Index, depuis les statistiques de `indexDistribution`. Courbe et dispersion ou tableau ; les Index inconnus ne sont pas tracés. |
| R07 | Temps de passage médians par tranche d’Index et par POI pour les finishers. |
| R08 / R09 | Top 10 H/F précalculés de `top10` : rang, nom, pays/drapeau, chrono et Index. Écart calculé par soustraction du chrono du rang 1, jamais par reconstruction du classement. |
| R10 / R11 | Passages individuels des huit premiers finishers hommes / femmes, depuis `top10` : noms en lignes, POI en colonnes, temps cumulés au format `xxhxx` sans secondes. Cinq POI au maximum, répartis comme sur R07 ; un passage manquant reste « — ». |
| R12 / R13 | Temps des huit premiers finishers hommes / femmes par tronçon : au maximum six intervalles du départ à l’arrivée sur une carte. Chaque en-tête indique le POI d'arrivée, la distance et le D+ du tronçon. Au-delà, les POI retenus sont répartis sur le parcours et certains intervalles regroupent plusieurs tronçons. |
| R15 | Prénoms H/F depuis `firstNames` : synthèse avec partants, finishers, chrono médian et meilleur temps (`finishTimeSec.min`). Vues détaillées chronos ou Index min/médian/max conservées ; tris par effectif, chrono médian ou Index médian. |
| R16 | Catégories officielles depuis `ageCategories`. Vue cinq ans uniquement si `ageBands` est disponible ; aucun âge inféré. |
| R17 | Pays depuis `countries` : effectifs, représentation, taux de finish, chronos et Index. Le seuil configurable de partants s’applique aux tris de performance, pas au tri par effectif. |

Les statistiques précalculées sont utilisées sans les recalculer depuis les
participants. Seules la représentation d’un pays (ses partants / partants de
la population sélectionnée) et les différences de chronos du top 10 sont
calculées pour la présentation. Les tris ne modifient pas le JSON source.
Les cartes Top 8 utilisent le rang par sexe fourni et les passages individuels
du module `top10` ; elles ne reconstruisent pas le classement. Les temps de
tronçon sont les différences entre temps cumulés aux bornes, pauses comprises,
et restent manquants si une borne manque ou si les temps sont incohérents.
Le D+ provient de `course.segments` : pour un intervalle regroupé, les D+
des tronçons consécutifs sont additionnés uniquement s'ils sont tous disponibles
et non ambigus. Sinon, le D+ affiché est « — ».
Sur ces cartes, chaque colonne compare uniquement les huit coureurs affichés :
vert pour le temps le plus rapide, rouge pour le plus lent, couleurs
intermédiaires selon le rang du temps ; les égalités ont la même couleur.
Gris indique un temps manquant ou une comparaison impossible.
Un effectif chronométré ou avec Index est celui de la distribution concernée,
pas automatiquement le nombre total de finishers.

Les tableaux, tranches d’Index et courbes sont paginés à **dix lignes ou
tranches par carte**. Choisir la page puis l’ajouter au carrousel permet de
publier toutes les tranches sans réduire la lisibilité. Chaque page reste une
carte indépendante et conserve son numéro de page dans l’image et le fichier.
La dispersion relie seulement des tranches voisines ayant leurs trois
chronos ; une tranche absente n’est jamais interpolée. Les distributions
incompatibles (autres que dix tranches de durée égale ou des Index par
50 points) rendent la carte concernée indisponible, sans reconstruire de
tranches ni bloquer les autres cartes.

### Disponibilité et diagnostic

- `AVAILABLE` : générable ; `PARTIAL` : générable avec mention discrète et
  couverture fournie par la source.
- `UNAVAILABLE`, `NOT_APPLICABLE`, `NOT_EVALUATED` : modèle consultable mais
  non exportable pour ces paramètres ; les autres modèles restent utilisables.
- Une population ou une mesure manquante n’est pas remplacée par les
  statistiques « Tous ». `null`, les nombres invalides et les données
  manquantes s’affichent « — » ; un vrai zéro reste zéro. Exception R02 :
  les blocs sans indicateur et les détails H/F manquants sont masqués.
- Les diagnostics GO / PARTIAL / NO GO et `publicationAllowed: false` sont
  **informatifs uniquement**. Aucun verrou global de publication n’en dépend.
  Les signalements restent dans le volet de diagnostic, pas en longs textes
  méthodologiques dans les cartes.

### Composition et exports

Par défaut, le **nom de la course** est le titre Race Analysis ; le libellé
du modèle (par exemple « LES PRÉNOMS DE LA COURSE ») devient le sous-titre.
Les deux champs restent personnalisables ; un champ vide utilise ce défaut,
y compris pour les cartes rechargées. La ligne grise événement / course /
année n’est plus affichée.
Le titre est en **Open Sans 700**, en haut, sur une seule ligne
visant les **936 px disponibles** : la police grandit pour les textes courts
et diminue pour les textes longs, sans plafond fixe à 78 px.
Une limite de hauteur protège les données pour les titres extrêmement courts.
L’échelle du titre vaut 100 % par défaut ; le réglage permet de réduire cette
largeur cible (les configurations conservent leur facteur `titleSize / 78`).
Titres secondaires et sous-titres **Russo One** sont plus petits que l’Open Sans,
avec un plafond respectif de 56 et 44 px dans Course Preview
(56 px pour le sous-titre Race Analysis). Leur taille et leur position
s’adaptent à l’espace restant, sans chevaucher les données.
Titres en majuscules ; sous-titre, échelle,
accent, filigrane, personnage et numérotation sont personnalisables.
Sur tous les modèles, les données féminines (chiffres, textes associés,
barres et courbes) sont roses ; leurs équivalents masculins sont bleus
(`#3157e8`), y compris dans les comparaisons H/F et les mentions de population.
Le rose et le bleu sont éclaircis sur les cases colorées de R02 pour garder
le texte lisible ; les fonds du damier restent inchangés.
Cette convention prime sur la couleur d’accent personnalisée pour les deux sexes.
Exception : tous les en-têtes de tableaux sont blancs sur fond bleu, y compris
pour les populations féminines et masculines. Leurs données restent roses
et bleues respectivement. Les titres, signatures, données physiques du
parcours et éléments communs aux deux sexes conservent leurs couleurs.
Tous les tableaux Race Analysis utilisent **Open Sans Semi-Bold 600** pour les
cellules (zéro non barré), et **Open Sans Extra-Bold 800** pour la première
colonne et les en-têtes. Open Sans ne propose pas de graisse 900.
Le chargement de ces graisses est attendu avant l’export.
Les titres restent Open Sans 700 et les sous-titres Russo One.
La signature **Running Data Tech** est en bas à gauche ; la numérotation
facultative est décalée à droite. Aucune source n’est affichée.
La mention « Données partielles » et sa couverture ne sont pas affichées sur
les cartes ni leurs exports. Le statut et la couverture restent disponibles
dans le Studio ; les valeurs manquantes ne sont pas remplacées.
Les mentions de population utilisent 30 px ; les libellés Hommes / Femmes
utilisent 26 px dans les blocs et légendes comparatives, 32 px dans l’en-tête
du tableau comparatif. Leurs couleurs et les valeurs restent inchangées.
L’export attend les polices et illustrations communes ; aperçu et PNG
utilisent le même moteur Canvas **1080 × 1350**, indépendamment du viewport.

Ajouter la carte courante, puis la sélectionner pour modifier sa copie dans
le carrousel. Duplication, suppression et réorganisation par glisser-déposer
ou boutons ↑ / ↓ sont disponibles. Chaque carte conserve sa course, son
modèle, sa population, ses paramètres et sa page.

Le ZIP contient les PNG dans l’ordre du carrousel, avec préfixes numérotés.
Les PNG étant déjà compressés, le conteneur ZIP utilise des entrées stockées
avec CRC32, sans dépendance de compression. Une carte sans données
exploitables doit être corrigée ou retirée avant l’export du ZIP ; aucun
fichier manquant n’est ignoré silencieusement.

La sauvegarde JSON `RDT_STUDIO_PROJECT` v1 contient la référence du fichier
source, le brouillon et les réglages/ordre des cartes, **pas les résultats**.
Réimporter le JSON source après rechargement. Une configuration peut être
réutilisée sur un autre fichier : choisir la course puis utiliser
**Appliquer les cartes à cette course**. Les disponibilités sont réévaluées.

### R07 — Temps de passage médians selon l’Index

Une carte par population (Tous, Hommes ou Femmes), avec les tranches d’Index
en lignes et les POI en colonnes. Les cellules utilisent exclusivement
`poiAnalytics.data.byIndex`, pour le sexe sélectionné et la cohorte
`FINISHERS`, avec `elapsedSec.median` en temps cumulé depuis le départ.
L’affichage est au format `xxhxx` (par exemple `02h44`), sans secondes :
les minutes sont tronquées, sans arrondi ni modification des médianes source.
Les médianes ne sont ni recalculées ni mélangées à celles des `ALL_PASSERS`.
Les tranches et leurs bornes proviennent d’`indexDistribution.data.groups.ALL`
(50 points), pour afficher les mêmes Index dans toutes les populations.
Une médiane manquante reste « — » ; zéro reste un temps valide.
Les groupes POI `UNKNOWN` et `NOT_PROVIDED` (Index non renseigné) sont
écartés du tableau numérique, sans bloquer la carte ni mélanger leurs temps
aux tranches d’Index renseignées.
Le départ n’est pas affiché. Toutes les tranches numériques référencées dans
le JSON restent affichées, même sans médiane pour le sexe sélectionné.

Le tableau tient sur une seule carte, sans pagination ni suppression de
tranches renseignées. Au-delà de cinq POI exploitables, sélection de points
proches de cinq distances régulièrement espacées depuis le départ, dans
l’ordre du parcours et en conservant l’arrivée. Les POI entièrement sans
médiane sont omis, sauf l’arrivée qui reste visible même si son temps manque.
Le Studio indique combien de POI sont retenus. Les noms longs occupent au
maximum deux lignes ; les noms complets et les temps restent accessibles.
La hauteur des lignes et la taille des chiffres s’adaptent au nombre de
tranches, avec une limite explicite de 24 tranches pour préserver la lisibilité.
Le tableau commence 28 px sous le bas réellement mesuré du sous-titre,
quelle que soit la longueur du nom de course. L’espace gagné est redistribué
dans la hauteur des lignes ; le tableau s’arrête toujours à 1170 px maximum,
avant le personnage et la signature.
La mention de population et de cohorte est placée en bas à côté de
Running Data Tech, pour libérer la place au-dessus du tableau. Les en-têtes restent
blancs sur bleu, et les données féminines roses.

Cette série couvre les fondations, les onze modèles prioritaires et R07.
R10–R14 et R18–R21 (leaders, classements, tronçons, remontadas,
abandons, ravitaillements, Best 25 et historique) restent pour le lot avancé.

### Architecture et tests

- `static/js/gps-3d-visual-brand.js` : typographie, habillage, ressources et
  export PNG communs aux deux espaces.
- `static/js/race-analysis-data.js` et `race-analysis-worker.js` :
  contrat d’import, adaptation, catalogue, disponibilité et configurations.
- `static/js/race-analysis-render.js` : rendus Canvas sans accès aux contrôles.
- `static/js/race-analysis-studio.js` : onglets, filtres, composition et exports.
- `static/js/race-analysis-zip.js` : conteneur ZIP.
- Validation ciblée : `node --test tests-js/race-analysis.test.js tests-js/gps-3d-visual-data.test.js`.

## Course Preview — méthodes de calcul

## 1. Distance, altitude et dénivelé

- Distance géométrique : somme des distances horizontales de Haversine entre
  positions successives, avec un rayon terrestre de **6 371 008,8 m** ; pas
  de correction de distance suivant l’altitude.
- Les segments GPX distincts et les coordonnées invalides ne sont pas reliés.
  Les positions identiques n’ajoutent aucune distance.
- `D+ = Σ max(0, Δaltitude)` ; `D− = Σ max(0, −Δaltitude)`.
  Pas de filtrage du bruit altimétrique pour ces sommes.
- Les limites d’un tronçon peuvent couper un intervalle GPX : positions,
  altitudes et dénivelé sont alors interpolés proportionnellement à la distance.
- Aucune altitude n’est inventée. Un dénivelé incomplet est indisponible
  (« — ») ; les kilomètres sans pente exploitable restent comptabilisés.

## 2. Valeurs officielles communes

Les champs d’import sont facultatifs et réinitialisés à chaque nouveau GPX.

| Saisie | Effet |
| --- | --- |
| Distance | Facteur `distance affichée / distance géométrique`, appliqué aux repères, axes et kilomètres par catégorie. En Physio, la distance appareil exploitable fournit la distance par défaut. |
| D+ | Valeur exacte sur le parcours complet ; sur un tronçon : `D+ officiel × D+ GPX du tronçon / D+ GPX total`, marqué « estimé ». Le D− affiché est également recalé : `D− GPX de la sélection × D+ officiel / D+ GPX total`, y compris sur toute la course. Pas de prorata si le D+ GPX total est nul ou les altitudes nécessaires incomplètes. Zéro saisi est une vraie correction. |
| Chrono Physio | Format `h:mm:ss` ou `m:ss`, strictement positif. Modifie le résumé et son allure moyenne. Dans le tableau Physio par tronçons, les temps sont multipliés par `chrono saisi / chrono mesuré` et les allures recalculées, avec mention « estimé ». Ne modifie pas les performances des passages ni les records. |

Le D− corrigé est marqué « estimé » dans les cartes, passages clés, tronçons
et le résumé de sélection. Sans correction, le D− reste mesuré. Si le ratio
ne peut pas être calculé, le D− estimé est indisponible (« — »).
Les altitudes, les pentes, les seuils de détection, les performances
Physio par pente et les records restent mesurés.
Les saisies invalides sont signalées et bloquent l’export PNG.

## 3. Pentes et catégories

La pente est `100 × Δaltitude / distance horizontale`, en pourcentage.
Pour Terrain, Tronçons, les passages clés et les moyennes Physio, chaque
intervalle est évalué en son milieu sur une fenêtre centrée de **50 m**
(±25 m), avec interpolation des altitudes aux bornes. La fenêtre est raccourcie
aux extrémités des données continues, jamais prolongée à travers une rupture.
Terrain et les passages clés utilisent la distance géométrique ; Physio utilise
la distance appareil si elle est exploitable.

| Catégorie | Pente |
| --- | --- |
| Descente raide | `< −12 %` |
| Descente | `−12 % ≤ pente < −3 %` |
| Roulant | `−3 % ≤ pente ≤ 3 %` |
| Montée | `3 % < pente ≤ 10 %` |
| Raide | `10 % < pente ≤ 20 %` |
| Très raide | `> 20 %` |
| Inconnue | Altitude manquante ou pente non calculable |

Les kilomètres par catégorie sont les longueurs des intervalles classés,
découpées aux limites du tronçon et recalées sur la distance affichée.

**Profil coloré : méthode distincte.** Les bandes partent des pentes brutes
entre points. Les bandes inférieures à **400 m affichés** sont regroupées
avec leurs voisines ; la pente nette moyenne et la catégorie sont recalculées.
Les lacunes d’altitude restent séparées. Une portion trop courte non
regroupable reste grise (« Non classé »). Ce regroupement graphique ne sert
pas à la détection des passages clés ni aux totaux Terrain.

## 4. Passages clés

Les montées vont de la vallée au sommet, les descentes du sommet à la vallée.
La détection suit les extrema d’altitude et tolère une contre-pente jusqu’à
**5 % du dénivelé net maximal déjà parcouru** ; au-delà, le passage se termine
au dernier sommet ou creux. Les segments, coordonnées invalides et altitudes
manquantes coupent la détection ; les doublons stationnaires identiques non.

| Carte | Critère et classement |
| --- | --- |
| Montées 1 et 2 | D+ mesuré **strictement supérieur à 100 m**, trié par D+ décroissant, puis par ordre sur la course. Aucun critère de temps, vitesse ou longueur minimale. |
| Descente la plus raide | Descente entière d’au moins **70 m D−**, contenant une fenêtre de **100 m consécutifs** de pente moyenne **< −20 %**. Classement par la fenêtre la plus raide, puis l’ordre sur la course. |
| Montée la plus difficile | Montée entière contenant un passage continu **>20 %** cumulant à lui seul **au moins 100 m D+**. Classement par pente moyenne de ce passage, puis son D+, puis l’ordre sur la course. |

Les moyennes des pentes locales sont pondérées par la distance. Les fenêtres
de descente font exactement 100 m, avec interpolation aux extrémités :
elles ne sont pas alignées sur des kilomètres ou centaines de mètres fixes.
La pente moyenne de la montée ou descente entière est sa variation nette
d’altitude divisée par sa distance géométrique.

Une carte sans passage admissible est masquée. Un même passage peut figurer
dans plusieurs catégories. Les profils montrent le passage entier ; la fenêtre
de descente ou le passage difficile est surligné. Les corrections officielles
changent la présentation, pas le choix des passages.

## 5. Carte Tronçons

Sur toute la course, indépendamment des poignées de sélection :
`unité = min(1 000, 10^floor(log10(distance / 20)))`, en mètres ;
`longueur = floor(distance / (4 × unité)) × unité`.
Quatre tronçons ont cette longueur, suivis du complément éventuel.
Les erreurs d’arrondi numérique infimes ne créent pas de colonne supplémentaire.

Exemples : **42 km → 4 × 10 km + 2 km** ; **40 km → 4 × 10 km** ;
**83 km → 4 × 20 km + 3 km**. L’unité vaut 1 km dès 20 km de course,
100 m entre 2 et moins de 20 km, puis devient dix fois plus fine à chaque
ordre de grandeur inférieur.

Chaque colonne reprend bornes, distance, D+, D− et kilomètres par catégorie.
Les corrections communes s’appliquent ; les pentes restent celles du GPX.
Une ligne « Inconnue » apparaît si nécessaire ; aucune distance n’est omise.
Les sommes sont calculées sans arrondi, puis les kilomètres sont affichés
à deux décimales au maximum et le dénivelé au mètre : les valeurs affichées
peuvent donc présenter un petit écart de somme dû à l’arrondi.

## 6. Physio : temps, cadence et performances

- L’import reconnaît les extensions `elapsedSeconds`, `distanceMeters`,
  `cadenceSpm`, `cad`, `moving` et `speedMetersPerSecond`, ainsi que `<time>`.
  Les horodatages et les extensions de temps, distance, cadence ou capteurs
  activent l’analyse, à condition de disposer d’un temps et d’une distance
  exploitables.
- Cardio : `heartRateBpm`, `heartrate` ou `hr` (y compris les extensions
  avec espace de noms) ; puissance : `powerWatts`, `power`, `watts` ou
  `PowerInWatts`. Les nombres non finis ne sont pas exploités.
- Temps : `elapsedSeconds` si les extrémités sont exploitables et croissantes,
  sinon `<time>` ; durée totale = temps final − temps initial, pauses comprises.
- Distance : `distanceMeters` si tous les points sont renseignés, non décroissants,
  et le total positif ; sinon distance géométrique. L’origine est soustraite.
- Une série temporelle continue exige `0 < Δt ≤ 60 s`, une distance non
  décroissante, des temps dans la durée totale et deux altitudes connues.
  Aucune fenêtre de performance ne franchit une rupture.
- Moyennes hors arrêts : intervalle marqué en mouvement et vitesse **≥0,2 m/s**.
  À défaut de `moving`, la vitesse fournie sert d’indication, sinon le point
  est considéré en mouvement. Allure = `secondes × 1 000 / mètres`.
- Cadence : `cadenceSpm` directement, sinon `2 × cad` ; seules les valeurs
  **30 à 300 pas/min** sont exploitées. Moyenne pondérée par durée dans chaque
  catégorie de pente et chacun des **cinq tronçons de distance égale**.
  Les intervalles aux frontières sont répartis proportionnellement à la distance.
  L’allure des cellules utilise ces mêmes intervalles avec cadence valide.
- Couleur indicative selon la cadence moyenne **arrondie comme à l’affichage** :
  marche `<125` (rouge), trot `125–154` (jaune), course `≥155` (vert).
  Sans cadence : cellule neutre et « — ».
- Records : fenêtres de **300 secondes écoulées**, pauses comprises, commençant
  à chaque échantillon exploitable, avec fin interpolée. Catégorie donnée par
  la **pente nette moyenne sur ces 300 s**, pas par la pente dominante sur 50 m.
  Meilleure allure = minimum des allures ; VAM maximale = maximum positif
  de `Δaltitude nette × 3 600 / 300`.
- Passages clés : temps et distance interpolés aux bornes géométriques,
  seulement si un même groupe temporel couvre tout le passage. Allure calculée
  sur la distance Physio ; VAM nette = `(D+ − D−) × 3 600 / secondes`,
  négative en descente. Pauses enregistrées comprises ; pas de correction
  par le chrono ou la distance officiels.

### Tableau Physio par tronçons

La carte **4 · Tronçons** réutilise exactement les bornes de la carte course :
quatre longueurs arrondies et un complément éventuel, pas cinq parts égales.
Une ligne par tronçon affiche bornes kilométriques, distance, D+, D−, temps,
allure, cadence moyenne et, lorsqu’ils existent, cardio et puissance.

- Les bornes affichées sont projetées sur la géométrie GPX. Chaque intervalle
  est réparti proportionnellement à sa distance de recouvrement ; les pauses
  enregistrées sont incluses. Une pause sur une borne appartient au tronçon
  suivant, sauf à l’arrivée où elle appartient au dernier.
- Le temps d’un tronçon devient indisponible si son enregistrement comporte
  une rupture, un temps manquant/non croissant ou un intervalle de plus de
  60 s. Les doublons de position et d’horodatage sont ignorés. Aucune altitude
  n’est nécessaire pour calculer le temps ou les moyennes des capteurs.
- Allure = `temps du tronçon × 1 000 / distance affichée`. Les corrections
  communes de distance, D+, D− et chrono s’appliquent sans modifier les mesures.
- Les moyennes pondèrent la mesure de fin d’intervalle par la durée
  effectivement couverte. La cadence conserve les seuils **30–300 pas/min**
  et exclut les arrêts ; le cardio (**>0 et ≤300 bpm**) et la puissance
  (**≥0 W**) incluent les pauses renseignées. Zéro watt reste une vraie mesure.
  Les corrections de chrono n’altèrent pas ces moyennes.
- Une moyenne sans mesure exploitable reste « — ». Les colonnes cardio et
  puissance sont masquées si aucun tronçon n’a de mesure exploitable.
  Les cinq parts égales de la matrice **Cadence** restent inchangées.

## 7. Rendu, cartes et vérification

PNG **1080 × 1350**, sauf Story **1080 × 1920**. Titres en majuscules,
sous-titres facultatifs, personnage et triangles à −15° / 7 % d’opacité.
Course Preview : le nom de course apparaît en premier, en **Open Sans 700**,
sur une seule ligne ajustée à la largeur ; titre et sous-titre sont en
**Russo One**. La signature **Running Data Plan** est en bas à gauche.
Les tableaux ont un en-tête bleu et du texte blanc. L’export attend le
chargement effectif des polices et des illustrations.
Couverture sans topo : encart bleu `#4054db`, trace blanche.
Les explications de calcul restent dans ce document, hors interface et PNG.

Fond OpenTopoMap chargé sur demande et exporté avec ses crédits :
**CC BY-SA 3.0**, contributeurs OpenStreetMap et SRTM. Conserver crédits et
licence lors du partage. L’aperçu Google Maps 3D reste interactif, hors PNG.
Le KML exporte le parcours complet et préserve ses ruptures.

Sources : [mesures et géométrie](static/js/gps-3d-visual-data.js),
[analyse Physio](static/js/gps-3d-visual-physio.js),
[présentation](static/js/gps-3d-visual-studio.js).
Régression : `node --test tests-js/gps-3d-visual-data.test.js`.
