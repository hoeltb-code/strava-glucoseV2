# Turnstile — formulaire public Organizer

Le widget existant `0x4AAAAAAGsrGEgR-uraMiCh` protège uniquement la demande
d’informations `/ui/gps-3d-studio-organizer/quote`. Son action est
`organizer_quote`. Le traitement et l’envoi du formulaire restent dans le
backend Python existant.

## Configuration Render

- `TURNSTILE_SITE_KEY=0x4AAAAAAGsrGEgR-uraMiCh`
- `TURNSTILE_SECRET_KEY` : secret correspondant au widget, enregistré dans les
  variables secrètes Render. Ne pas le coller dans une discussion ni dans Git.
- `TURNSTILE_HOSTNAMES=www.runningdataplan.com`
- `APP_BASE_URL=https://www.runningdataplan.com`

Le tableau de bord Cloudflare doit autoriser `www.runningdataplan.com` pour ce
widget. Si un autre domaine sert réellement le formulaire, l’ajouter au widget
et explicitement à `TURNSTILE_HOSTNAMES` pour ce déploiement.

En local seulement, utiliser `TURNSTILE_HOSTNAMES=localhost,127.0.0.1` et
autoriser ces domaines sur le widget. Ne jamais les inclure dans la liste du
backend de production. Sans liste explicite, le backend utilise le domaine de
`APP_BASE_URL` ; il ne fait jamais confiance à l’en-tête Host pour cette décision.

Le secret présent dans l’exemple d’environnement local pendant l’intégration
doit être renouvelé dans Cloudflare puis remplacé dans Render et le fichier
local `.env` ignoré par Git. `.env.example` contient uniquement un emplacement
réservé. La récupération et la rotation du secret n’ont pas été effectuées par
cette modification.

## Vérification

Le navigateur envoie le jeton au backend. Celui-ci appelle exclusivement
`https://challenges.cloudflare.com/turnstile/v0/siteverify` avec un délai maximal
de 10 secondes et exige `success` égal à `true`, l’action attendue et un domaine
autorisé. Un jeton manquant, refusé, expiré ou déjà utilisé empêche l’envoi.
Une panne de vérification empêche également l’envoi. Le navigateur désactive le
bouton tant qu’un nouveau jeton n’est pas disponible et réinitialise son propre
widget après chaque tentative d’envoi.

Les tests automatisés simulent Cloudflare. Ils vérifient les rejets et l’absence
d’effet métier en cas de réponse de rejeu, mais ne prouvent pas la configuration
du vrai widget.

Avant de déclarer l’intégration validée en production :

1. Confirmer le secret et les domaines dans Cloudflare et Render, puis redéployer.
2. Soumettre le vrai formulaire avec un nouveau jeton et vérifier son succès.
   Ce test déclenche l’envoi habituel du formulaire.
3. Rejouer la même requête avec le même jeton : elle doit être rejetée avant
   l’envoi. Ne jamais enregistrer les jetons dans les journaux ou dans Git.

Cette validation réelle reste à effectuer. La récupération automatique d’un
secret suit le [flux Cloudflare pour widget existant](https://developers.cloudflare.com/turnstile/spin/prompt.md)
et nécessite notamment un Wrangler externe approuvé, son chemin/version exacts,
le compte Cloudflare, les domaines et la destination secrète approuvée.
