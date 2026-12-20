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
ne déclenche aucune publication. Les contrôles de consentement, de qualité des
mesures et de validation de l'abonnement ne sont pas retirés.

## Validation

25 tests ciblés passent sur les notifications, les préférences, la publication
simulée, les reprises, le mode de lecture seule des abonnements et le profil.
Aucun rapport réel ni aucune donnée de glycémie n'a été envoyé à Strava pendant
ces vérifications. Le changement de configuration de production reste à effectuer
par l'administrateur après vérification de ses valeurs.
