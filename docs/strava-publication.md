# Publication automatique des rapports Strava

Les préférences d'un utilisateur autorisent le contenu ; elles ne démarrent pas
les traitements du serveur. Un verrou global peut arrêter tous les comptes.

La mise à jour du 12 décembre 2026 (commit `2495827`) a ajouté notamment :

- `STRAVA_WEBHOOKS_ENABLED`, désactivé par défaut ;
- la validation obligatoire de `STRAVA_WEBHOOK_SUBSCRIPTION_ID` ;
- l'enregistrement puis le traitement différé des notifications Strava.

Avant cette mise à jour, la réception des activités n'était pas conditionnée par
ces deux variables. Une configuration Render restée inchangée peut donc arrêter
la publication automatique malgré les cases cochées dans le profil. Il faut
confirmer les valeurs de l'environnement de production, pas celles du poste local.

## Configuration attendue sur le serveur

```dotenv
ENABLE_BACKGROUND_WORKERS=1
STRAVA_WEBHOOKS_ENABLED=true
```

`STRAVA_WEBHOOK_SUBSCRIPTION_ID` doit contenir l'identifiant numérique réel de
l'abonnement existant de cette application Strava. Ne pas inventer cet identifiant.
Un identifiant absent entraîne un refus HTTP 503 ; un identifiant différent de
celui de la notification entraîne un refus HTTP 403.

Après déploiement des nouveaux fichiers, une lecture seule des abonnements est
possible depuis le shell du serveur :

```bash
python scripts/list_strava_subscriptions.py
```

Cette commande lit l'abonnement existant et affiche son identifiant et son URL ;
elle ne crée, ne remplace et ne supprime aucun abonnement. Les erreurs n'affichent
pas d'URL contenant le secret client. Ne pas partager les clés, les jetons ou le
contenu complet de l'environnement.

L'URL du webhook (`CALLBACK_URL`, chemin `/webhooks/strava`) est distincte du retour
OAuth (`STRAVA_REDIRECT_URI`, chemin `/auth/callback`). Un abonnement enregistré sur
le domaine Render peut continuer à recevoir les notifications si ce domaine
reste accessible. Changer le domaine de retour OAuth n'implique pas de remplacer
l'abonnement webhook existant.

## Visibilité des blocages

- Le démarrage écrit un avertissement `[STRAVA CONFIG]` pour les conditions
  globales manquantes.
- Le profil affiche un avertissement lorsque la configuration ne permet pas la
  publication automatique. Le détail des variables est réservé à l'administrateur.
- La présence des trois paramètres ne prouve pas qu'un worker tourne ou que les
  notifications arrivent : utiliser aussi **Admin → Synchronisation** pour voir
  la file des activités et les raisons d'échec.

L'affichage de cet avertissement ne modifie aucun consentement utilisateur et
ne déclenche aucune publication. Les contrôles de consentement et de validation
de l'abonnement restent en place ; les estimations sont identifiées séparément
des mesures enregistrées.

## Rapport présent, glycémie absente

Un envoi du rapport sportif ne termine plus un export glycémique dont les
mesures sont encore attendues. Les réponses sans points des quatre fournisseurs
CGM et les mesures reçues mais insuffisantes déclenchent les reprises existantes
(six tentatives par défaut, avec délai croissant). Un simple point au début et
un autre à la fin ne suffisent plus à éviter une récupération des données lorsque
les observations intermédiaires manquent.

La glycémie reste publiée uniquement avec le consentement enregistré, au moins
cinq minutes couvertes par la courbe et une couverture d’au moins 50 % de la
séance entre les mesures encadrantes. Une activité de moins
de cinq minutes n’attend pas inutilement davantage de mesures. Une source absente
ou des identifiants manquants ne sont pas traités comme un retard du capteur.

Ces cinq minutes sont une durée reconstituée entre les horodatages CGM, pas cinq
mesures rapprochées. Des points espacés de quinze minutes ou de trois minutes
peuvent couvrir l’activité, indépendamment de la fréquence des points Strava.
Les mesures juste avant et juste après l’activité restent disponibles pour
calculer la partie de leurs intervalles qui recouvre la séance. Les valeurs
glycémiques proviennent uniquement du CGM ; les flux Strava servent à situer
l’effort et, lorsqu’ils existent, à croiser cardio et terrain avec la glycémie.

La courbe affichée et le rapport utilisent une interpolation cubique continue
entre les mesures, même lorsqu’un intervalle est long. Des points estimés sont
créés toutes les trente secondes, en conservant les horodatages et valeurs des
mesures enregistrées. La série est plafonnée pour les périodes très longues.
La méthode suit les tendances voisines, sans dépasser les valeurs des deux
points encadrants. Avec seulement deux mesures, une transition cubique douce
est utilisée. Il n’y a aucune extrapolation avant la première mesure ou après
la dernière ; un point isolé ne permet pas de reconstituer une durée.

Les valeurs reconstituées portent `estimated=true` ; `gap_filled=true` identifie
les trous plus longs que le pas habituel du capteur. Le graphique indique
« Courbe reconstituée » et les infobulles distinguent les estimations des
mesures enregistrées. Le rapport Strava utilise « Glycémie · moyenne … mg/dL » ; ses
chiffres reposent sur une intégration pondérée par le temps. Les mentions
« (courbe reconstituée) » et « Valeurs intermédiaires estimées entre les mesures
du capteur. » ne sont pas incluses dans les descriptions envoyées à Strava.
Les statistiques de mesures et la couverture native
restent distinctes : aucun point estimé n’est inséré dans `glucose_points`.

Pour cette couverture native uniquement, l’écart accepté s’adapte au pas médian
des mesures (facteur 1,5, plafond de 22,5 minutes). Les longues périodes sans
mesure restent ainsi identifiables, même lorsque leur courbe est reconstituée.

Référence de la méthode à partir de trois points :
[interpolation PCHIP](https://docs.scipy.org/doc/scipy/reference/generated/scipy.interpolate.PchipInterpolator.html).

Les journaux `[STRAVA GLUCOSE]` indiquent l’inclusion ou la raison d’omission,
sans valeur glycémique ni secret. Dans **Admin → Synchronisation**, la colonne
de raison conserve notamment `glucose_data_pending`, `libre_no_points` (ou son
équivalent fournisseur), `glucose_consent_missing` ou
`glucose_activity_too_short`. Une reprise réussie remplace le bloc existant sans
dupliquer le rapport ni supprimer le texte personnel de la description.

Le bloc publié porte le titre **DATA REPORT**, quel que soit le sport. Les anciens
blocs **RUNNING DATA REPORT** restent reconnus : une prochaine mise à jour les
remplace par le nouveau format, sans ajouter un deuxième rapport. Leur suppression
manuelle depuis l’application reste possible. Aucun ancien rapport n’est réécrit
en masse lors du déploiement.

Après déploiement, les anciens traitements déjà marqués terminés ne sont pas
automatiquement relancés en masse. Pour vérifier une activité concernée, ouvrir
**Admin → Synchronisation**, retrouver son traitement et cliquer sur **Relancer**.
Cette action peut mettre à jour sa description Strava selon les préférences
actuelles de son propriétaire. Les nouveaux traitements utilisent directement
la logique corrigée. Aucun changement de variable Render n’est requis par ce
correctif si le rapport sportif est déjà publié normalement.

## Validation

Les tests ciblés couvrent les notifications, les préférences, la publication
simulée, les reprises, le mode de lecture seule des abonnements et le profil.
Les régressions de glycémie sont reproduites avec une base isolée : données
absentes au premier envoi puis disponibles à la reprise, trou au milieu des
mesures, retrait du consentement et arrêt à la limite des tentatives.
Aucun rapport réel ni aucune donnée de glycémie n'a été envoyé à Strava pendant
ces vérifications. Le déploiement et la vérification d’une activité réelle
restent à effectuer sur le serveur de production.
