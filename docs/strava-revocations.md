# Révocations Strava et rapprochement de capacité

Les corrections sont appliquées aux opérations individuelles futures. Le démarrage
ne parcourt pas les autorisations historiques pour les révoquer ou les ajouter à
la file. Aucun appel de révocation réel n’est nécessaire aux tests ou à l’audit SQL.

## Parcours protégés

| Parcours | Traitement |
|---|---|
| Suppression de compte sans token | Événement `revocation_skipped / no_local_token` explicite. Une autorisation antérieure connue sans justificatif est bloquée dans la file comme potentiellement orpheline. Un compte jamais relié ne devient pas automatiquement un orphelin. |
| Suppression de compte avec plusieurs athlètes | Une demande est préparée pour chaque athlète distinct. Chaque révocation est tentée avant la suppression locale. En cas d’échec, le compte est conservé et les demandes sont reprises. Les acquittements déjà obtenus ne sont pas annulables par une transaction locale. |
| Erreur 401 API ou renouvellement | La demande utilise le justificatif de l’autorisation concernée, puis tente la révocation. Si la révocation échoue, une copie chiffrée permet la reprise après l’effacement local et un événement d’orphelin potentiel est conservé. Une requête ancienne ne doit pas effacer une nouvelle connexion. |
| Remplacement A → B | Révocation de A avant de conserver B. En cas d’échec, A est journalisé et son justificatif chiffré reste en reprise ; B est conservé. Même un appel synchrone direct de `_save_tokens()` capture l’ancienne autorisation avant de l’écraser. |
| OAuth accepté mais persistance locale échouée | La réception de l’autorisation est journalisée. Le nouveau justificatif est révoqué ou conservé chiffré en reprise. Le compte doit encore exister avant l’échange de code. Un rattachement déjà actif conserve son propriétaire et les credentials renouvelés ; le refus d’un autre rattachement n’entraîne pas sa révocation. |
| Nettoyage local | La fonction de suppression capture une demande de reprise et une trace d’orphelin avant tout effacement non précédé d’une révocation. Le mode normal du script est un aperçu sans écriture ni appel API. |

L’endpoint utilisé reste `POST /oauth/revoke`, recommandé par Strava. Un HTTP 200
est un **acquittement**, pas une preuve que le token a été retrouvé : Strava répond
également 200 pour un token absent. Les compteurs de la page conservent cette nuance.

## File de reprise

`strava_revocation_jobs` contient les identifiants de liaison internes et le
justificatif **chiffré** avec le mécanisme de secrets existant. Aucun de ces champs
n’est rendu sur la page ni dans les exports. Les transitions du journal utilisent
des codes contrôlés ; ni corps de réponse fournisseur, ni token, ni identifiant
d’athlète ne sont écrits dans les logs.

- Cinq tentatives maximum, première tentative comprise ; délais de reprise de
  1 minute, 5 minutes, 30 minutes puis 2 heures.
- Réservation atomique de chaque demande et bail de 90 secondes pour éviter deux
  traitements simultanés. Un dernier essai abandonné est arrêté après expiration
  du bail, sans sixième appel automatique.
- Une reconnexion neutralise les anciennes reprises pour le même athlète. Les
  demandes en attente sont différées pendant un nouveau parcours OAuth.
- Les justificatifs d’une autorisation remplacée ne sont jamais empruntés à son
  remplaçant. Un renouvellement technique peut actualiser le justificatif du même
  grant. La récupération d’un OAuth non enregistré conserve son nouveau
  justificatif, et n’emprunte pas celui, désormais ancien, de l’inventaire local.
- Les justificatifs de la file sont effacés après succès, résolution webhook,
  annulation par reconnexion ou arrêt définitif. Un échec définitif reste signalé
  comme orphelin potentiel ; il ne crée pas une nouvelle reprise illimitée.
- Sans justificatif utilisable ou sans identité résolue, la demande reste bloquée
  et ne déclenche aucun appel API. Une intervention auprès de l’athlète ou de
  Strava peut être nécessaire ; un identifiant d’athlète seul ne permet pas une
  révocation authentifiée.

Le worker démarre uniquement si les workers de fond sont autorisés et si
`STRAVA_REVOCATION_RETRIES_ENABLED` est vrai (valeur par défaut : vrai).
Le désactiver arrête les reprises automatiques, pas la tentative initiale d’une
action explicitement demandée. Aucune file n’est créée à partir des 263 d’écart.

L’API distante et la transaction locale ne forment pas une transaction distribuée.
Un résultat distant inconnu après une coupure reste une incertitude, et les
réponses HTTP ne suffisent pas à prouver une variation du compteur Strava. Si la
base tombe pendant l’enregistrement d’un OAuth, une révocation immédiate est
tentée ; une indisponibilité simultanée de la base et de Strava ne peut pas offrir
une garantie de journalisation durable sans stockage externe supplémentaire.

## Webhook de désautorisation

La réception écrit un événement durable dédupliqué. Le traitement efface les
identifiants locaux, clôt les reprises associées, écrit au plus un marqueur de
nettoyage en attente et marque l’événement traité dans la même transaction.
Un second traitement est sans effet. Une notification antérieure à une nouvelle
connexion ne supprime pas cette nouvelle autorisation.

## Accord séparé pour une opération en masse

Une suppression administrateur impliquant plusieurs credentials présente d’abord
un écran de confirmation avec des chiffres agrégés et une case d’autorisation
distincte. Aucun appel Strava ne part sur cet écran. La sélection, le nombre
relevé et la génération des autorisations sont contrôlés lors de la confirmation.
Un rattachement modifié impose un nouvel aperçu, même si les nombres restent identiques.

Le script de nettoyage reste en `dry-run` par défaut, sans initialisation de
schéma, rapport écrit en base ou suppression. Son aperçu n’affiche aucun identifiant
ni donnée de santé. Une exécution nécessite simultanément :

1. `STRAVA_CLEANUP_EXECUTE=true` dans l’environnement ;
2. `--execute --confirm DELETE_STRAVA_DERIVED_DATA` ;
3. l’accord séparé `--approve-existing-authorizations` ;
4. `--expected-athletes N` et `--expected-requests M`, identiques aux compteurs de
   l’aperçu examiné ;
5. `--review-digest`, la preuve signée de la sélection entière fournie par l’aperçu.

Cette preuve ne contient aucun identifiant individuel et n’est pas un credential
Strava. Un changement de sélection ou de génération d’autorisation oblige à
examiner un nouvel aperçu, même si les nombres restent identiques.

Ces options ne sont activées par aucun démarrage, audit ou page de capacité.
Aucun nettoyage ou lot réel n’a besoin d’être exécuté pour déployer le correctif.

## SELECT de production : lecture avant exécution

Les six requêtes intégrales sont dans
[strava-capacity-audit.sql](strava-capacity-audit.sql). Elles sont aussi consultables
depuis la page administrateur, lien « Lire chaque SELECT avant toute exécution ».
Le script présente les mêmes SELECT et **ne se connecte pas par défaut** :

```bash
python -m scripts.audit_strava_capacity
```

Après lecture et validation des SELECT, depuis le shell de production où
`DATABASE_URL` désigne PostgreSQL, l’exécution volontaire est :

```bash
python -m scripts.audit_strava_capacity --execute-read-only
```

Le script affiche les SELECT avant la connexion, utilise une transaction
`REPEATABLE READ`, `READ ONLY`, un délai de 15 secondes par requête et termine par
un rollback. Il n’importe pas l’application, n’initialise pas le schéma et ne
contacte pas Strava. Il refuse un fallback SQLite. Aucune URL de connexion ou
exception susceptible de contenir des identifiants n’est imprimée.

Les requêtes portent sur : inventaire, trois populations de comptes, états
conservés, file webhook, candidats dédupliqués par cause et doublons/couverture.
Elles utilisent le schéma du suivi de capacité initial et peuvent être exécutées
avant le déploiement des corrections de révocation, si ce suivi est déjà installé.

La dernière ligne JSON ne contient que les compteurs et dates. Elle peut être
importée sur la page de capacité. Tout champ supplémentaire, notamment un
identifiant ou un token, est refusé. Un rapport stocké invalide est également
exclu du rendu et des exports.

## Interprétation de l’écart de 263

Les chiffres fournis pour le 26/12/2026 restent **994 − 731 = 263**, avec **465**
comptes sans identifiants. Le relevé manuel peut associer ces trois compteurs à
leur date commune. Les nombres ne sont pas injectés dans une autre base.

Les trois populations de comptes sont exclusives : connexion antérieure attestée,
échec enregistré sans connexion antérieure retrouvée, aucune trace. La dernière
ne prouve pas une absence de connexion avant le suivi.

Les candidats de rapprochement sont d’abord dédupliqués par union d’identifiants
internes, absents des tokens et sans sortie ultérieure connue. Ils sont attribués
une fois selon la priorité suivante : suppression sans token, perte locale après
401, remplacement de rattachement, nettoyage, autre trace historique. Le total
de candidats est compté directement sur l’union, jamais obtenu en additionnant
les catégories pour expliquer les 263.

Ces indices ne prouvent pas que chaque candidat est encore autorisé chez Strava.
Les tokens à identité inconnue restent un autre compteur, non additionné à cette
union. Les anciennes suppressions sans aucune trace ne sont pas reconstructibles.
Sans le résultat de production, aucune attribution chiffrée par cause n’est
affirmée. Même avec ces résultats, l’écart net n’est pas automatiquement égal à
la liste des autorisations absentes localement : des tokens locaux déjà invalides
peuvent aussi exister. Les relevés doivent concerner le même client Strava et des
instants comparables.

Le résumé anglais reprend les compteurs datés, les résultats agrégés importés,
leurs limites et l’horodatage réel d’activation des protections au déploiement.
Il ne prétend pas qu’une demande d’augmentation a déjà été soumise.

## Tests

```bash
.venv/bin/python -m unittest tests.test_strava_revocations tests.test_strava_capacity_audit tests.test_strava_capacity tests.test_auth_strava_state tests.test_strava_client tests.test_webhooks tests.test_strava_cleanup tests.test_account_erasure tests.test_admin_configuration tests.test_personal_data_export -q
```

Les tests utilisent des bases en mémoire et des réponses HTTP simulées. Ils
couvrent chaque fuite, les baux concurrents, les reprises bornées, les reconnexions,
les webhooks idempotents, l’accord séparé des lots, le véritable dry-run sans
écriture, les populations exclusives, l’union des candidats, les imports filtrés,
les exports et les logs sans justificatif ni identifiant d’athlète.

## Fichiers de ce correctif

- Application : `app/database.py`, `app/main.py`, `app/models.py`,
  `app/routers/auth_strava.py`, `app/routers/webhooks.py`, `app/settings.py`,
  `app/strava_capacity.py`, `app/strava_client.py`, `app/strava_revocations.py`,
  `app/strava_privacy.py`, `app/strava_capacity_queries.py`.
- Scripts : `scripts/strava_cleanup.py`, `scripts/audit_strava_capacity.py`.
- Interface : `templates/admin_strava_capacity.html`,
  `templates/admin_strava_bulk_delete_confirm.html`.
- Tests : `tests/test_auth_strava_state.py`, `tests/test_strava_capacity.py`,
  `tests/test_strava_cleanup.py`, `tests/test_strava_client.py`,
  `tests/test_strava_revocations.py`, `tests/test_strava_capacity_audit.py`.
- Documentation : `docs/strava-capacity.md`, `docs/strava-revocations.md`,
  `docs/strava-capacity-audit.sql`.

Cette liste concerne ce correctif. Certains fichiers, notamment `app/main.py`,
peuvent aussi contenir des changements de travail antérieurs.
