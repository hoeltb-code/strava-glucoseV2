# Connexion Strava : état OAuth invalide ou expiré

Cette erreur provient de la validation du retour dans l'application, avant
l'échange du code avec Strava. Elle ne permet pas de conclure à une limite du
nombre d'athlètes autorisés par Strava.

## Configuration de production à vérifier

Utiliser la même origine publique, avec le même schéma HTTPS et le même hôte :

```dotenv
APP_BASE_URL=https://www.runningdataplan.com
STRAVA_REDIRECT_URI=https://www.runningdataplan.com/auth/callback
```

L'incident signalé utilisait `APP_BASE_URL=https://www.runningdataplan.com` et
`STRAVA_REDIRECT_URI=https://strava-glucosev2.onrender.com/auth/callback`.
Le cookie de session du premier hôte n'est pas envoyé au second. Corriger la
variable de production pour revenir sur le domaine public, puis configurer
**Authorization Callback Domain** sur `www.runningdataplan.com` dans les réglages
API Strava (sans protocole ni chemin). Appliquer le changement d'environnement
sur Render et recommencer une nouvelle connexion depuis le site public.
La configuration locale ne prouve pas celle de la production. Le domaine de retour doit aussi
correspondre à celui configuré dans l'application Strava. La clé `SECRET_KEY`
doit rester stable et identique entre les processus de l'application ; ne jamais
l'afficher ni l'envoyer pour ce diagnostic.

La vérification signée, la durée de validité de 10 minutes, l'association à la
session du navigateur et le contrôle du compte connecté sont conservés.
Cinq demandes récentes peuvent coexister dans la session : relancer une connexion
ne remplace plus immédiatement la précédente. Seule une demande validée est
retirée ; un retour invalide ne supprime pas les autres demandes.

## Diagnostic

Les journaux `[STRAVA OAUTH]` donnent la raison, la présence d'une session, le
nombre de demandes et les noms d'hôtes, sans code d'autorisation, state ni jeton :

- `configuration_mismatch` : domaine public et retour Strava incohérents. La
  connexion est arrêtée avant de générer un state ; corriger les URL du serveur.
- `expired_state` : plus de 10 minutes. Si la personne doit créer son compte
  Strava, terminer cette inscription avant de recommencer la liaison.
- `missing_session` : demande absente de la session. Vérifier le même navigateur,
  les cookies et les hôtes de départ/retour ; sur téléphone, vérifier si la
  navigation revient dans une autre application ou un autre navigateur.
- `session_mismatch` : le retour ne correspond à aucune demande conservée.
  Recommencer depuis le compte connecté ; seules les cinq dernières demandes
  sont conservées.
- `invalid_state` : demande invalide. Vérifier notamment la stabilité de la
  configuration serveur et la cohérence des processus après un déploiement.
- `missing_state` : retour incomplet. Repartir du bouton de connexion du site.

Une page d'erreur explique la reprise et conserve le compte de l'utilisateur.
Les redirections OAuth et les réponses de retour ne doivent pas être mises en
cache. Aucun état expiré ou reçu d'un autre navigateur n'est accepté pour
contourner une perte de session.

Strava documente le retour du paramètre `state` lorsqu'il a été fourni au départ :
[Authentication — Strava](https://developers.strava.com/docs/authentication/).

## Validation locale

```bash
.venv/bin/python -m unittest tests.test_auth_strava_state -q
```

Les tests utilisent des sessions et des réponses Strava isolées, sans appel au
service ni écriture dans une base utilisateur. Ils couvrent les connexions
relancées, l'expiration, la perte de session, le compte connecté, la consommation
d'une demande, la rétrocompatibilité et les journaux sans données sensibles.
Une validation sur le serveur reste nécessaire pour confirmer la cause de
l'incident signalé et la configuration effective de production.
