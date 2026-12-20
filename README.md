# Running Data Plan

## Plan de course

L’onglet **Plan** avance écran par écran : choisir, découvrir, estimer, lire.
Le choix entre course officielle et import GPX se fait au même endroit. Le
profil et les points de passage se consultent avant le chrono. Le fond de
carte OpenFreeMap est réservé aux courses officielles : les traces importées
ne déclenchent pas de requêtes de tuiles.

Le chrono est proposé à partir des références personnelles ou collectives ;
les pauses laissées vides ne sont pas incluses. Une interpolation limitée
entre des pentes documentées peut compléter de petites lacunes. La courbe
générique sert uniquement à répartir un objectif saisi sur un relief couvert :
ce n’est ni une estimation personnelle ni un modèle validé sur des courses.
Sans référence, sans altitude ou sans objectif, la fiche **sans chrono**
reste disponible avec les étapes, les pauses renseignées et les barrières
publiées. Elle ne débloque ni le roadbook chronométré ni ses exports.
Les étapes visitées sont accessibles depuis la progression ; le brouillon
enregistre aussi l’écran courant.

Le résumé du plan est visible avant achat ; les passages détaillés et le
roadbook conservent leurs droits d’accès. Les nouvelles cartes de tronçon
indiquent les passages en temps écoulé et reprennent les barrières officielles
sans supposer si elles s’appliquent à l’arrivée ou au départ du ravito.
Le modèle d’intensité adapté à la durée est hors de ce lot.

## Comptes 3D Studio Organizer

Sur l’accueil, les navigateurs compatibles utilisent les visuels WebP, avec
les PNG en repli. Sur la vitrine Organizer, les lecteurs YouTube et Instagram
ne se chargent qu’au clic sur une vignette. Les liens directs restent disponibles.

Les comptes Organizer sont indépendants des comptes coureurs, même avec la
même adresse e-mail. Depuis `/ui/gps-3d-studio-organizer`, ils donnent accès à
**Ma cartographie** et **Mon compte**, jamais aux activités, à Strava ni à
l’atelier administrateur. Le profil permet d’indiquer la structure,
l’événement, le sport, le lieu, la date et le site officiel.

Pour ouvrir les inscriptions en production, configurez `APP_BASE_URL` sur
l’origine publique HTTPS et configurez la messagerie SMTP existante
(`SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASS`, et éventuellement
`SMTP_FROM_EMAIL`). Activez ensuite `ORGANIZER_ACCOUNTS_ENABLED=true` et
redémarrez le service. Les tables dédiées sont créées au démarrage.
La page publique propose **Présenter mon projet**, qui mène au formulaire
sans compte, et **Créer un compte organisateur** lorsque les inscriptions
sont activées.
L’adresse est vérifiée par un code à 6 chiffres envoyé par e-mail (usage
unique, 24 h, 5 essais par heure, stocké en HMAC avec `SECRET_KEY`), saisi dans
une fenêtre après l’inscription ; un code correct ouvre directement la
simulation. La réinitialisation du mot de passe utilise un lien à usage unique
valable 1 h. Une réinitialisation invalide les
anciennes sessions Organizer ; la suppression efface le profil et ses sessions
sans toucher aux comptes coureurs. La validation Turnstile du formulaire
public de contact reste indépendante.

L’onglet **Administration → Organisateurs** affiche les inscriptions, les
dates et le statut de validation des e-mails, séparément des comptes coureurs.

**Ma cartographie** reprend l’assistant GPX du Studio : sport, distance et D+,
repères, durée, caméra, style, profil, titre et lecture 3D. Le GPX est lu
dans le navigateur et n’est transmis qu’à l’envoi d’une demande. L’assistant de
visualisation est chargé dans le navigateur après connexion. Le lecteur
conserve le format vertical (9:16) ou horizontal (16:9) dans l’espace disponible. Utilisez
`GOOGLE_MAPS_API_KEY` avec une clé limitée à Maps JavaScript API et aux
origines autorisées, et configurez les quotas Google Maps. L’atelier
administrateur conserve la validation du projet et l’accès au rendu.
Le panneau de rendu vidéo, le script d’extraction et leurs routes restent
réservés à l’administrateur Studio.
L’espace connecté conserve l’en-tête du site avec **Mon compte**,
**Ma cartographie** et **Se déconnecter**. L’inscription demande la course
(et, en option, téléphone, structure, lieu, date et site). Dans l’étape 9,
l’organisateur peut commander la vidéo standard à 75 € ou cocher **Je
souhaite un devis personnalisé** (points d’intérêt, logo, musique, voix off).
Le téléphone vient du profil ou est demandé dans le formulaire s’il manque.
La date de course est préremplie depuis le profil et modifiable pour la demande.
L’organisateur peut préciser la date souhaitée de mise à disposition et demander
une version 16:9 pour YouTube et un format 4K (TV, salons, partenaires).
Ces choix sont joints aux e-mails et au JSON de paramétrage, sans modifier
automatiquement le tarif : les modalités sont confirmées par l’équipe.
La demande, le téléphone et les éventuelles précisions sont envoyés à
l’administrateur avec les deux JSON habituels
(`parametrage-…json` et `parcours-…json`, rechargeables dans la page de rendu)
via `POST /ui/gps-3d-studio-organizer/cartographie/envoyer` : session
Organizer + jeton CSRF, 10 envois par heure, copie conservée comme pour l’envoi
administrateur. L’équipe recontacte l’organisateur dans les deux cas ; aucun
paiement n’est effectué dans le Studio.
Si l’ancienne URL `/static/js/` a été mise en cache par un CDN, purgez les
anciennes versions après déploiement. Les modules cartographiques partagés
avec d’autres pages restent publics. Le quota mensuel par compte et le
paiement Organizer ne sont pas implémentés.

## Train & Rando

La page connectée `/ui/train-rando` recherche les gares dans le référentiel
[SNCF Gares de voyageurs](https://ressources.data.sncf.com/explore/dataset/gares-de-voyageurs/)
et filtre côté serveur les flux SIRI temps réel de
[transport.data.gouv.fr](https://transport.data.gouv.fr/datasets/horaires-sncf).
Ils couvrent généralement les trains circulant dans les 60 prochaines minutes,
sans garantir l'exhaustivité. Les trajets affichés sont directs et vérifiés
dans les arrêts du même train ; les horaires futurs, correspondances et derniers
trains de la journée ne sont pas calculés. Les catégories sont indicatives.
Les alertes sont rapprochées par numéro de train et période de validité.

Aucun horaire ni historique n'est stocké par cette fonctionnalité. Les demandes
et réponses ne sont pas mises en cache ; les coordonnées sont transmises à
l'API des gares uniquement après accord de géolocalisation. L'import GPX et
l'exploration cartographique restent à venir. L'onglet Rando & Train mène au
générateur de parcours pédestres décrit ci-dessous.

## Route Generator

La page connectée `/ui/route-generator` génère des parcours pédestres réels :
boucles, traversées et marche de gare à gare.
Recherche de lieux et de gares, coordonnées, géolocalisation volontaire,
passages imposés, variantes comparables, carte, profil altimétrique et exports
GPX 1.1 / GeoJSON sont disponibles. Les points peuvent être déplacés, inversés,
annulés et recalculés ; toute modification invalide l'export jusqu'au recalcul.

Le parcours guidé par défaut propose une question à la fois :
gare d'origine, date et heure de départ en France, durée maximale du trajet en train (plusieurs choix rapides),
train direct ou une correspondance, gare atteignable, type de randonnée,
distance souhaitée, D+ approximatif et récapitulatif. Le train va de la gare
d'origine à la gare choisie ; la marche revient à la gare d'origine ou forme
une boucle depuis la gare atteinte. Une seule des neuf questions est ouverte.
Le choix « chemin de retour », disponible uniquement pour le retour à pied,
ignore les objectifs distance/D+ et calcule un seul itinéraire piéton court.
Les autres objectifs sont des préférences, sans bornes min/max à saisir ;
les limites techniques du moteur restent applicables (100 km de parcours,
10 000 m de dénivelé). Le D+ peut être laissé sans préférence.

La recherche de la gare d'origine démarre après deux lettres et peut aussi
être lancée avec Entrée ou « Rechercher ». Les propositions et les erreurs
apparaissent près du champ ; choisissez une gare proposée pour continuer.

Le guide utilise les [horaires prévisionnels SNCF GTFS](https://www.data.gouv.fr/datasets/horaires-sncf),
sans clé API : demain et les autres dates sont possibles selon le calendrier
publié. Les départs sont recherchés sur la date choisie, dans les deux heures
suivant l'heure demandée. Les calendriers hebdomadaires, exceptions et heures
GTFS après minuit sont pris en compte ; les durées incluent la correspondance.
Les cars de substitution et les arrêts sans embarquement/débarquement libre
ne sont pas proposés. Une correspondance nécessite la même gare UIC et
5 à 60 minutes d'attente ; elle n'est pas garantie sur le terrain. La recherche
des gares est limitée à 20 gares et aux 100 premiers points de correspondance.
Les coordonnées des destinations proviennent du GTFS SNCF.

Le référentiel GTFS public est conservé en mémoire au maximum une heure,
jamais les recherches ou parcours des utilisateurs. Une date non couverte,
une recherche vide ou une source indisponible est signalée explicitement :
aucun repli sur les trains du jour. Ces horaires sont prévisionnels, pas des
retards ni une confirmation de circulation ; vérifier les billets, travaux
et perturbations avant de partir. L'onglet Temps réel de Train & Rando garde
son flux SIRI et son horizon des prochaines minutes.

La carte reste épinglée pendant la consultation des questions et des variantes,
sur mobile comme sur ordinateur. Les variantes sont repliées sous la carte :
une seule s'ouvre à la fois, avec son profil et ses exports. Le bouton
« Parcours libre » conserve l'accès aux réglages détaillés et aux autres modes.

Sous les variantes, un résumé affiche les trains de toute la date choisie
entre la gare d'origine et la gare atteinte, selon les critères ferroviaires.
Il n'est pas limité à la fenêtre de deux heures utilisée pour découvrir les
gares. Chaque ligne présente le départ du train, le début de randonnée à
l'arrivée du train et sa fin estimée à partir de la durée du parcours sélectionné,
pauses comprises. La sélection d'une autre variante met ces estimations à jour ;
toute modification non recalculée masque le résumé. Les passages à minuit et
changements d'heure sont calculés en temps écoulé ; l'affichage reste en heure
de France. Les horaires passés sont signalés sans prétendre que le train est
parti. Aucune marge de préparation ni train de retour n'est calculé, y compris
pour la boucle.

Sources sans clé :
- IGN Géoplateforme : géocodage, itinéraires `bdtopo-pgr` / `pedestrian` /
  `shortest`, RGE ALTI. La géométrie du fournisseur est conservée, sans raccord
  droit inventé. Les points heuristiques peuvent être déplacés sur le parcours
  réel à moins de 1 km ; les passages imposés sont vérifiés à 150 m.
- OpenStreetMap via Overpass Kumi : POI et indications d'accès disponibles.
  Les centres d'aires (lac, falaise, etc.) sont uniquement informatifs, jamais
  imposés automatiquement comme passages. Une recherche atteignant le plafond
  de 200 éléments n'est pas utilisée : elle est signalée comme incomplète et
  les composantes POI du score restent inconnues.
- Référentiel SNCF Gares de voyageurs pour les extrémités du mode gare à gare :
  confirmation par code UIC et position, sans dépendre du libellé du GTFS.
  Horaires GTFS pour le parcours guidé et flux SIRI pour le temps réel.
- OpenFreeMap / MapLibre pour l'affichage.

Les cibles de distance et D+ sont des préférences ; les bornes min/max du mode
libre et les limites techniques sont strictes. Une génération peut donc ne
retenir aucun parcours. Le budget est
borné à 20 requêtes de routage, séquentielles et espacées d'au moins une seconde.
Les erreurs HTTP 429 et 500 ne sont pas réessayées automatiquement ; les
variantes déjà calculées restent consultables. L'altitude est échantillonnée
tous les 50 m et lissée sur 50 m ; une altitude manquante empêche la validation.
Le score expose ses composantes et leur couverture, avec dédoublonnage spatial.
La durée est une estimation provisoire fondée sur les vitesses plat/descente,
la vitesse ascensionnelle et les pauses configurées.

La nature IGN des voies n'est **pas** leur revêtement. Bitume, surface naturelle,
balisage et difficulté SAC restent inconnus sans source vérifiable : aucune
valeur inconnue n'est présentée comme zéro bitume ou T1. Les exigences strictes
sur ces données peuvent exclure tous les résultats. ORS, transfert direct vers
Plan/3D Studio et optimisation fine du D+ ne sont pas encore intégrés. Un GPX
de parcours sans timestamps ne convient pas à l'import d'activité chronométrée.

Aucun parcours ni historique n'est sauvegardé par le générateur. Les exports
sont créés dans le navigateur à la demande ; les API privées utilisent
`Cache-Control: no-store`. Les recherches sont envoyées en POST au serveur,
puis aux sources fixes, sans inscrire leurs coordonnées dans les journaux HTTP
du client. Les services externes reçoivent nécessairement les coordonnées et
leurs propres politiques de conservation s'appliquent.

Paramètres optionnels : `ROUTE_GENERATOR_REQUEST_BUDGET`,
`ROUTE_GENERATOR_REQUEST_INTERVAL`, `ROUTE_GENERATOR_SIMILARITY` et
`ROUTE_GENERATOR_SIMILARITY_METERS` (voir `.env.example`).

## Administration

`/ui` sépare les statistiques, les utilisateurs, les synchronisations et les
plans. La période des statistiques utilise les jours UTC, jour en cours inclus.
Les relevés d’intégrations sont collectés une fois par jour par la maintenance
si `ENABLE_BACKGROUND_WORKERS` est activé ; ouvrir le tableau ne déclenche
aucune écriture en base. Les jours sans relevé restent visibles comme absents.
L’administrateur principal se choisit dans `/ui?view=settings` ; sans réglage,
l’utilisateur 1 reste administrateur. Les rapports de glycémie vers Strava
exigent désormais un consentement explicite depuis le profil. Chaque compte
peut télécharger son export JSON avant suppression ; les tentatives de
paiement sont alors remplacées par une archive détachée du compte, sans email
ni contenu de plan. La durée de conservation comptable reste à valider selon
les obligations applicables. Les connexions sont limitées à 8 échecs par
adresse e-mail et 30 par adresse IP sur 15 minutes ; les demandes de
réinitialisation, à 4 par adresse e-mail et 20 par adresse IP sur une heure.
Les compteurs sont pseudonymisés, les entrées expirées sont purgées lors d’un
contrôle d’authentification et les clés associées au compte sont supprimées
avec lui.

Définissez `APP_BASE_URL` sur l’origine canonique de l’application (HTTPS en
production) pour les liens de réinitialisation et le cookie de session sécurisé.
Les nouveaux secrets sont chiffrés avec Fernet ; les anciennes valeurs restent
lisibles jusqu’à leur conversion. `python scripts/migrate_encrypted_secrets.py`
ne fait qu’un aperçu par défaut ; `--apply` persiste la conversion et ne doit
être utilisé qu’après sauvegarde et validation de la base ciblée.

## GPS 3D Studio

La page publique Studio Organizer affiche une demande d'informations à la place
de l'atelier pour les visiteurs et les comptes non administrateurs. L'atelier
et ses API de rendu restent réservés à l'administrateur.
L'envoi du formulaire nécessite Cloudflare Turnstile : configurer
`TURNSTILE_SITE_KEY` et `TURNSTILE_SECRET_KEY` dans l'environnement, avec les
domaines autorisés dans le tableau de bord Cloudflare. La clé secrète reste
côté serveur ; chaque jeton est vérifié avec l'action `organizer_quote` et
les domaines de `TURNSTILE_HOSTNAMES` (liste séparée par des virgules), ou le
domaine de `APP_BASE_URL` si cette liste est absente. En production, utiliser
`TURNSTILE_HOSTNAMES=www.runningdataplan.com`, sans domaine local.
Sans configuration ou si la vérification échoue, aucun e-mail n'est envoyé.
Le destinataire et le SMTP utilisent la configuration Organizer existante.
Voir [la configuration et la validation Turnstile](docs/turnstile.md).

La page `/ui/gps-3d-studio` permet d'importer une trace GPX, KML ou GeoJSON,
de synchroniser sa progression et des POI sur une timeline, d'ajouter une voix
off et de sauvegarder le projet en JSON. Le format **9:16 (vertical)** est
sélectionné à l'ouverture du Studio ; le **16:9 (horizontal)** reste disponible
au-dessus de l'aperçu. Un projet JSON retrouve le format qui y est enregistré.

Dans **Caméra**, dépliez **Réglage global vidéo** : « Gauche / droite » décale l’angle
de suivi sur toute la vidéo, points caméra compris. Les angles des points sont
réglés avant ce décalage. Le réglage est sauvegardé dans le projet JSON.
Les options d’oscillation font alterner l’angle choisi, ou varier l’altitude
et l’inclinaison entre leurs limites, avec une durée d’aller-retour réglable.
Des curseurs permettent d’ajuster ces limites et durées.
Ces options sont activées pour les nouveaux projets et sauvegardées dans le JSON.
Les anciens projets conservent leurs réglages. Les points caméra restent
prioritaires sur ces mouvements automatiques.

Dans **Habillage & HUD → Taille des POI et des bornes km**, deux curseurs
indépendants ajustent les libellés existants et futurs. À 100 %, les tailles
d’origine sont conservées. Sélectionnez un POI sur la timeline pour régler sa
taille de base en pixels, ou une borne pour ajuster son pourcentage relatif.
Ces réglages sont enregistrés dans le projet JSON.

Dans les réglages **Indicateurs physio**, le lissage réduit les variations
des valeurs affichées. **Jauges à afficher** active chaque indicateur
séparément ; les couleurs des jauges et des textes se règlent indépendamment.

1. Copiez `.env.example` vers `.env` et renseignez les variables habituelles.
2. Ajoutez `GOOGLE_MAPS_API_KEY`. Dans Google Cloud, activez **Maps JavaScript
   API**, la facturation et limitez la clé aux domaines du site et à cette API.
3. Démarrez l'application avec `./start.sh`, connectez-vous, puis ouvrez
   `/ui/gps-3d-studio` (un lien est aussi présent sur le tableau de bord).

Sans clé Google, l'éditeur reste utilisable avec son aperçu local 2D. Les
fichiers GPS et audio restent dans le navigateur ; seul le nom de l'audio est
sauvegardé dans le JSON et le fichier doit être resélectionné à la réouverture.

En mode « Une trace GPX », le profil altimétrique est masqué par défaut. Il
peut être activé dans **Habillage et HUD → Profil altimétrique**. Les trois
compteurs — distance (km), D+ cumulé et altitude à la position courante (m) —
se choisissent séparément, avec ou sans le graphique. Ces réglages sont
sauvegardés dans le projet JSON.

Le format **Trail et train** enchaîne le GPX de trail puis celui du train retour,
avec un train aller facultatif. Chaque trajet possède sa couleur, son sens et sa
durée vidéo ; les transitions durent deux secondes. Les gares sont repérées au
départ, aux changements et à l'arrivée sous forme de POI classiques : sélectionnez
« Points d’intérêt » pour modifier leur nom, position, horaire et apparence.
Ils sont créés une fois les traces chargées et restent indépendants des changements
ultérieurs de parcours ; le bouton « Ajouter les gares comme POI » permet d'en
ajouter de nouveaux sans écraser les POI existants.
Les trains accélèrent et ralentissent progressivement ; la caméra passe en
continu d'une trace à l'autre pendant les transitions. Un écart supérieur à 100 m entre les
extrémités, y compris au retour à la gare de départ, est signalé : aucune
liaison fictive n'est dessinée. Les traces et réglages sont inclus dans le JSON
du projet. Les repères kilométriques du trail peuvent être activés et leur
intervalle ajusté ; le kilométrage repart à zéro au début de la course.
En mode triathlon, les transitions affichent les pictogrammes des disciplines
reliés par une flèche.

L'accueil propose un espace sportif et une présentation publique pour les
organisateurs (`/ui/gps-3d-studio-organizer`). Pour le moment, l'atelier
organisateur, son formulaire de devis et le Studio restent réservés au compte 1.

Tests du moteur déterministe :

```bash
npm run test:studio
```

Le studio ne propose volontairement pas d'export vidéo : les conditions Google
Maps Platform doivent être vérifiées avant toute fonctionnalité de capture ou
d'encodage.

### Studio Visuels (prototype)

Depuis **GPS 3D Studio → Posts & stories**, importer un GPX classique ou
Physio jusqu’à 100 Mo, puis choisir une carte et télécharger le PNG.
Les corrections facultatives de distance, D+ et chrono sont regroupées à
l’import dans **Course Preview**. L’onglet **Race Analysis** importe les exports
JSON RDT 1.0.x pour onze modèles statistiques Running Data Tech, avec carrousel,
exports PNG/ZIP et sauvegarde des configurations. L’accès au prototype suit
celui de GPS 3D Studio.

Les méthodes de calcul, seuils, corrections, formats et crédits cartographiques
sont centralisés dans le [README du Studio Visuels](README-visual-studio.md).

## Profil coureur et archives

### Analyse détaillée d’une activité

L’explorateur et les temps forts restent visibles. Les analyses détaillées
s’ouvrent par rubrique, avec un graphique par ligne. Les liens directs et
les anciens paramètres `tab` ouvrent la rubrique correspondante. Le sélecteur
de cartes permet de prévisualiser et télécharger un seul visuel à la fois.

L’explorateur aligne altitude, vitesse, cardio et glycémie sur 240 portions
de distance égale. Les courbes résument les mesures disponibles. Glisser sur
le profil ou régler les curseurs pour sélectionner une portion, puis garder
une référence A et choisir B. Le tableau est recalculé sur les intervalles
originaux, pas sur les courbes simplifiées. Une pause à une frontière est
comptée dans la portion suivante, sauf à l’arrivée.

« Évolution de l’effort » compare chaque kilomètre à la médiane des kilomètres
complets. Les comparaisons début/fin utilisent des tronçons distincts de 200 m
à ±5 bpm et ±1 point de pente nette, en privilégiant les plus proches.
La VAM nette requiert une pente ≥ 3 % avec D− ≤ 15 % du D+. La cadence est
aussi présentée par classe de 10 bpm et en fonction de l’allure ou vitesse.
La glycémie est comparée sur des fenêtres de 5 min entièrement couvertes,
avec au moins 285 s en mouvement et 100 m parcourus. Le dénivelé opposé
ne doit pas dépasser 25 % du dénivelé dominant. Les classes de pente
décrivent la sortie, sans établir de relation causale.

Les courbes synchronisées affichent les mesures brutes ou les médianes
sur 1, 2, 5 ou 10 minutes. Les boîtes représentent les quartiles des mesures
affichées, les moustaches leurs extrêmes, sans pondération temporelle.
Une coupure explicite sépare les distributions même au sein d’une fenêtre.
Les cartes PNG adaptent leur résolution à la durée et indiquent le pas utilisé.

La page d’activité propose aussi des cartes de densité lissées (bleu sans
observation, puis vert pour les observations rares et rouge pour le maximum
de chaque graphique, sans pondération par la durée),
des tronçons et une grille pente × cadence lorsque les mesures le permettent.
La cadence est en pas/min pour la course (cadence Strava multipliée par deux)
et en tours/min pour le vélo ; elle n’est pas supposée pour les autres sports.
Le bilan propose 5, 10 ou 20 tronçons de distance égale. Sélectionner une
barre met en évidence le tronçon dans le tableau. La comparaison par pente
regroupe les passages en mouvement à pente connue, indépendamment du découpage.
Les écarts glycémiques entre premier et dernier tronçon nécessitent au moins
80 % de couverture du capteur sur chacun. Les moyennes sont pondérées
par le temps enregistré. Les intervalles de plus de 30 secondes, les données
absentes et les retours en arrière ne sont pas comblés. Le D+ et le D− ne
couvrent que les intervalles disposant des deux altitudes.

La comparaison cardio à vitesse proche distingue six classes de pente et des
classes de vitesse de 1 km/h. Elle compare 15–48 % et 57–90 % de la sortie :
au moins 45 minutes de sortie, 90 secondes de chaque côté par classe et cinq
minutes comparables au total sont requises. L’écart en bpm ne constitue pas
un diagnostic et ne remplace pas l’indicateur de rendement cardio existant.
La glycémie par tronçon utilise les intervalles couverts du capteur et sa
variation compare la première et la dernière mesures disponibles. Les plages
sans mesures ne sont pas interprétées.

En bas de la page, l’éditeur crée un PNG carré, 4:5 ou 9:16 de la sortie,
d’une sélection ou de la comparaison A/B et permet de copier sa légende.
Le nom et la date ainsi que le cardio et la glycémie sont masqués par défaut.
Selon les options choisies, jusqu’à dix cartes 4:5 reprennent le résumé, les tronçons, le
relief, la vitesse, le cardio, la comparaison cardio, la cadence ou le terrain
et la glycémie. Chaque carte est téléchargeable individuellement en PNG
1080 × 1350. Elles sont générées dans le navigateur à partir des données de
la sortie et signalent les données manquantes ; leur partage est volontaire.

La liste « Mes sorties » privilégie les résumés précalculés. Si un aperçu de
relief, de glycémie ou le D− manque, elle lit les points déjà enregistrés des
sorties affichées, sans modifier la base ni recalculer les indicateurs archivés.

Le profil conserve ses vues historiques et affiche séparément les repères
calculés sur les 28 derniers jours et les chronos issus des 90 derniers jours.
Ces derniers sont indicatifs : les blocs réguliers détectés ne prouvent pas
qu'il s'agit d'une séance de fractionné. Les fenêtres D+ nouvellement calculées
utilisent des portions continues de durée complète ; les anciens records restent
affichés comme non vérifiés.

Les nouveaux résumés par activité incluent le type de sport d'origine, la FC
moyenne disponible et, lorsque calculable, la dérive cardio. Les anciennes
archives ne sont pas réécrites en masse et les mesures déjà purgées ne peuvent
pas toujours être reconstituées. En cas d'échec d'import, une archive en attente
empêche la purge de l'activité jusqu'à un réimport réussi ; une ancienne archive
incomplète sans métadonnées bloque également sa purge et génère un avertissement
`[RETENTION]` dans les journaux. La présence de métadonnées dans une archive
ancienne ne prouve toutefois pas que toutes ses analyses ont réussi. Avant tout
déploiement ou opération de maintenance sur une base existante, effectuer une
sauvegarde vérifiée.

Pour les nouveaux agrégats cardio-terrain, les moyennes de VAM, cadence et
vitesse sont pondérées par la durée effectivement observée par chaque capteur.
Les anciens agrégats sans ces durées conservent leur pondération historique.

La purge ne reconstruit plus un agrégat mensuel déjà présent : elle préserve
ainsi d'éventuelles données anciennes absentes des contributions par sortie.
Si une activité n'a aucune contribution mais que son mois possède déjà un
agrégat, elle est conservée et un avertissement `[RETENTION]` est enregistré.
Lors d'une correction ou d'une suppression, un mois historique dont la
reconstruction n'est pas certifiée reste figé et un avertissement est affiché :
ses calculs peuvent donc être anciens. La migration additive et le verrou
par utilisateur ont été vérifiés sur PostgreSQL 17 avec des données fictives.
Un volume sur 28 jours n'est pas recalculé si sa fenêtre dépend d'un mois
précédent contenant des archives non vérifiables ; un ancien volume éventuel
est conservé et signalé comme potentiellement ancien.

Une suppression explicite retire les contributions individuelles et les
détails de glycémie, de séries et de D+ qui peuvent être rattachés à la sortie
dans les résumés figés, sans effacer leurs totaux historiques ni les mesures
de glucose indépendantes. Les détails anciens sans provenance exploitable
peuvent subsister. La purge de rétention, elle, conserve les résumés.

L'interface pilote d'exclusion s'active avec `RUNNER_PROFILE_EXCLUSION_ENABLED=1`
(désactivée par défaut). Le propriétaire peut exclure une sortie des calculs
sportifs du profil sans la supprimer ni modifier sa glycémie. Exclusion et
réintégration peuvent être refusées si les archives nécessaires ne sont plus
vérifiables. Laisser ce pilote désactivé lors du premier déploiement.

Les repères chrono des 90 derniers jours se limitent aux sorties de course à
pied dont le type déclaré est confirmé, sans mélanger trail et GPX de type
inconnu. Les repères historiques restent regroupés par famille sportive.

Avant déploiement, vérifier la migration sur une copie de préproduction et
disposer d'une sauvegarde restaurable. Après redémarrage, vérifier le profil
coureur, un import et la conservation des archives avant d'envisager
l'activation du pilote.

Les nouveaux pics VAM sont archivés par activité : une correction ou une
suppression permet de reconstruire les records connus. Les anciens records
sans activité identifiable sont conservés comme références non vérifiées et
ne peuvent pas être attribués ou corrigés rétroactivement. Le type de sport
spécifique et sa provenance sont conservés pour les nouveaux imports ; la
famille historique reste inchangée et les GPX classés automatiquement ne sont
pas considérés comme un sport confirmé. Le profil ventile les distances et
durées archivées des 28 derniers jours par sport déclaré lorsque ces données
sont complètes. Pour les sports précis connus, il distingue aussi le temps en
zone 2 et l'allure d'endurance récente, comparée au même sport sur les 28 jours
précédents quand les données suffisent. Les autres analyses restent regroupées
par famille.
