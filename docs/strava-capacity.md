# Capacité Strava

La page est accessible à l’administrateur principal depuis **Administration →
Capacité Strava**, à `/ui?view=strava-capacity&days=90` ou
`/admin/strava-capacity`. Périodes disponibles : 30, 90 et 180 jours UTC.

## Installation

Redémarrer l’application avec la procédure habituelle. Le démarrage existant
`init_db()` crée deux tables supplémentaires avec `create_all`, puis initialise
le relevé de référence et la reconstruction additive. Aucune table existante
n’est supprimée ou vidée. Aucun appel à Strava n’est nécessaire pour ce démarrage.

Tables du suivi initial : `strava_connection_events`, `strava_capacity_checkpoints`.
Le correctif de révocation ajoute `strava_revocation_jobs`, `strava_capacity_audits`
et les compteurs locaux associés aux relevés datés. Toutes les évolutions sont
additives. Les détails et les garanties de reprise figurent dans
[strava-revocations.md](strava-revocations.md).
Le bouton « Reconstruire les traces disponibles » peut relancer l’import sans
doublons. Il est réservé à l’administrateur et protégé par un jeton CSRF.
Les clés uniques assurent l’idempotence des callbacks et des webhooks ; les
événements ne sont pas soumis à la purge de 14 jours de la file des webhooks.

Les webhooks doivent être activés et leur abonnement configuré pour suivre
les désautorisations externes. Lorsque cette configuration est absente, la page
et les exports signalent la couverture incomplète.

## Ce que les chiffres signifient

- **Inventaire local** : nombre d’identifiants d’athlètes distincts dans les
  tokens conservés. Une expiration d’access token ne retire pas un athlète.
- **Stock suivi** : inventaire relevé lors de l’installation, ajusté par les
  transitions du journal. Un écart avec l’inventaire courant est affiché.
- **Relevé Strava déclaré** : nombre saisi par l’administrateur depuis le
  tableau de bord Strava. Il reste séparé des mesures locales ; sa date et
  sa précision sont exportées. Il ne recale pas silencieusement le journal.
- **Entrées et sorties mesurées** : transitions d’autorisation, dédupliquées
  par athlète. Une réauthentification n’ajoute pas un athlète déjà autorisé.
  Les renouvellements techniques de tokens ne sont pas des connexions OAuth.
  Une révocation et son webhook ne comptent qu’une fois. Si le webhook précède
  de quelques secondes la confirmation de révocation, la sortie est attribuée
  à l’utilisateur lorsqu’elle est corroborée dans les cinq minutes, sans
  reconnexion intermédiaire.
- **Perte locale d’autorisation** : après un 401, la révocation est tentée avant
  l’effacement. Un échec conserve un justificatif chiffré dans la file et signale
  une autorisation potentiellement orpheline. Aucun effacement local seul ne
  prouve qu’une place a été libérée chez Strava.
- **Pic capturé et seuils** : calculés sur les événements intrajournaliers et
  les relevés ponctuels disponibles. Un passage à 999 suivi d’une clôture à
  994 compte comme un jour à capacité. « Au-dessus de 990 » signifie strictement
  `> 990`, et « à capacité » signifie `>= 999`. Les jours manquants empêchent
  d’affirmer un maximum exact sur toute la période.
- **Échecs de capacité** : uniquement les retours explicitement liés au plafond
  d’athlètes. Un 403 générique, `access_denied`, une erreur réseau ou un 429 de
  limitation d’appels ne sont pas des preuves de saturation d’athlètes.
  Les tentatives et les utilisateurs distincts identifiés sont deux chiffres
  séparés. Une tentative sans callback terminal après dix minutes garde un
  motif inconnu ; un refus affiché seulement chez Strava peut rester invisible.

La journée courante est partielle. Les semaines sont des semaines ISO, limitées
aux dates sélectionnées. Les inscriptions comptent les comptes encore présents,
et les comptes sans credentials Strava ne sont pas assimilés à des refus.

## Message destiné aux utilisateurs

Lorsqu’un retour OAuth validé indique explicitement une capacité atteinte,
l’utilisateur voit une page « Limite de connexions Strava atteinte ». Elle explique
que le nombre maximum d’athlètes est atteint, que le développement se poursuit et
qu’une demande d’augmentation de capacité est en préparation. Elle confirme que
son compte reste conservé et propose un retour au profil pour réessayer plus tard.
Cette page remplace l’erreur JSON technique, sans afficher le payload de Strava.

Une aide dépliable apparaît aussi près du bouton Strava, après inscription et
dans le profil des comptes non connectés. Elle explique le message « Limit of
connected athletes exceeded » pour les refus affichés uniquement chez Strava.
Elle n’affirme pas que la connexion en cours est bloquée. Les erreurs génériques,
réseau ou de session ne sont pas présentées comme des refus de capacité.

## Reconstruction et limites

Les dates de création des tokens conservés, ou une date de connexion antérieure
dans un état encore connecté correspondant au même athlète, donnent des connexions **reconstruites**,
pas un historique complet des athlètes partis. La création d’un compte n’est
jamais transformée en connexion Strava. Les anciens webhooks apportent des
événements mesurés ponctuels ; les traces de nettoyage peuvent apporter des
sorties reconstruites. Un nettoyage corroborant un webhook ne crée pas une sortie
supplémentaire.

Les anciens instantanés donnent le stock à l’heure de leur relevé, pas une
clôture ou un maximum quotidien. La courbe historique en pointillés remonte
depuis l’inventaire de référence avec les traces restantes : c’est une estimation
partielle, affectée notamment par la disparition des anciens tokens. Une ligne
plate ne prouve pas l’absence de mouvements.

La croissance nette sur toute la période reste `null` si le suivi ne couvre pas
la période, si les webhooks sont indisponibles ou si l’inventaire diverge. Le flux
net enregistré et l’estimation restent séparés. Les champs de qualité et de
couverture sont présents dans les deux exports.

## Ajouter les chiffres de contexte connus

Utiliser le formulaire « Ajouter un relevé déclaré » :

| Mesure | Précision | Date ou mois | Nombre |
|---|---|---|---:|
| Athlètes connectés | Mois | `2026-08` | 744 |
| Athlètes connectés | Jour | `2026-12-26` | 994 |
| Inscriptions du mois | Mois | `2026-11` | 32 |

Pour le relevé du 26/12/2026, les champs associés permettent de saisir
`731` athlètes dans l’inventaire local et `465` comptes sans identifiants : l’écart
daté est alors **994 − 731 = 263**. Les trois populations des comptes sans
identifiants sont calculées sur la base de production, sans double comptage.
Ces valeurs ne sont pas injectées automatiquement dans une base locale.

Ces valeurs fournies par le propriétaire ne sont pas injectées automatiquement
dans une base locale ou de production. Une nouvelle saisie identique est ignorée.
Le relevé d’août est présenté comme un contexte extérieur à la fenêtre actuelle
de 90 jours, et les 32 inscriptions de novembre portent sur le mois complet.

Extrait du résumé anglais généré avec ces trois relevés :

```text
Developer-reported observation, 2026-08: 744 connected athletes (outside the selected period); declared, not independently verified.
Developer-reported observation, 2026-11: 32 account registrations (whole month); declared, not independently verified.
Developer-reported observation, 2026-12-26: 994 connected athletes; declared, not independently verified.
Growth between the developer-reported observations (2026-08 to 2026-12-26): +250 athletes (+33.6%). Latest reported capacity usage: 994/999 (99.5%). This comparison is separate from the selected-period measured growth.
```

## Exports et confidentialité

`GET /admin/strava-capacity/export?days=90&format=csv` accepte aussi `json` et
`txt`. Ces routes sont réservées à l’administrateur et utilisent `no-store`.
Le JSON et le CSV contiennent uniquement des agrégats, dates, sources et qualités.
Les valeurs inconnues sont `null` en JSON et des cellules vides en CSV.

Le journal ne reçoit aucun payload OAuth brut, token, secret, code d’autorisation,
state, URL de callback ou motif libre. Les raisons sont normalisées sur une liste
de codes contrôlés. Les identifiants internes d’athlètes et de comptes servent à
dédupliquer les événements et n’apparaissent jamais dans les exports. Les nouvelles
tables et les requêtes de rapport ne lisent aucune valeur de santé ; seuls les
champs Strava des anciens instantanés sont repris.

## Tests

Depuis la racine du projet :

```bash
.venv/bin/python -m unittest tests.test_strava_revocations tests.test_strava_capacity_audit tests.test_strava_capacity tests.test_auth_strava_state tests.test_strava_client tests.test_webhooks tests.test_admin_configuration tests.test_strava_cleanup tests.test_account_erasure tests.test_personal_data_export -q
```

Les nouveaux tests utilisent uniquement des bases SQLite en mémoire et des
réponses HTTP simulées : pic intrajournalier, frontières UTC et semaines, croissance
nette, reconnexions, doubles notifications, 401 local, webhook retardé, refus OAuth,
reconstruction idempotente, accès administrateur, CSRF, exports et absence de
données individuelles. Aucun accès à la production n’est requis.
