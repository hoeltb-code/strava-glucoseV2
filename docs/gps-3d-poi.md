# Hauteur commune et exceptions des POI

Dans **Points d’intérêt**, le curseur **Hauteur commune des POI** règle la
hauteur de tous les centres d’intérêt qui suivent le réglage commun, ainsi
que celle des nouveaux POI. La plage est de 0 à 3 000 mètres au-dessus du sol.
À zéro, le panneau est ancré au sol et aucun trait de liaison n’est créé.
Pour une hauteur positive, le trait relie le sol à la hauteur sélectionnée.
L’ancien décalage automatique de 65 mètres a été retiré : 30 m affichés donnent
désormais un ancrage à 30 m au-dessus du sol, sans supplément caché.

Pour une exception, sélectionner le POI et cocher **Forcer une hauteur pour
ce POI** dans l’inspecteur. Le curseur individuel devient actif, avec la hauteur
courante comme point de départ. Le POI garde ensuite sa hauteur lorsque la
hauteur commune change. Une hauteur personnalisée de zéro est possible.
Décocher la case rétablit immédiatement le réglage commun.

Ces choix sont enregistrés dans le projet JSON :

- `poiSettings.elevationM` : hauteur commune ; zéro si le réglage est absent ;
- `pois[].elevationOverride` : `true` pour une hauteur personnalisée, `false`
  pour suivre le réglage commun ;
- `pois[].elevationM` : valeur individuelle, utilisée uniquement quand
  `elevationOverride` vaut `true`.

Les projets anciens gardent leurs hauteurs non nulles comme exceptions. Les
POI dont la hauteur était zéro suivent le réglage commun. Les hauteurs entre
1 500 et 3 000 mètres restent conservées après rechargement, conformément à
la plage du curseur. Les repères kilométriques conservent leur réglage de
hauteur dans **Bornes de distance**.

L’aperçu Google, le rendu Chrome, les cibles de caméra en visite de ville et
l’export `camera-tracking.json` utilisent le même calcul de hauteur. L’export
des centres d’intérêt contient la hauteur résolue dans `height_above_ground_m`
et sa provenance dans `height_mode` (`default` ou `custom`).

Pour vérifier le comportement :

```bash
npm run test:studio
```
