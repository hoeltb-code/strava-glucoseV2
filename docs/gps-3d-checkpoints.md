# Points chronométriques

Disponibles dans **Plusieurs coureurs · GPX physio**, avec deux coureurs ou plus.
Le sélecteur **Mode de comparaison** du **Tableau chrono** propose **Points chrono**
(par défaut) et **Écart GPS instantané**. Les réglages de position, d’échelle, de
polices et de transparence sont communs aux deux modes.

La comparaison simple de deux traces sans chronologie reste un affichage de
parcours ; elle ne permet pas de déduire les écarts de course.

1. Sélectionner le coureur suivi par la caméra.
2. Arrêter la lecture à l'endroit voulu, puis cliquer sur **Point chrono ici**.
   Cliquer pendant la lecture la met en pause avant de créer le point.
3. Renommer le point. Sa position reste attachée à la trace et au kilométrage
   du coureur utilisé lors de sa création.
4. Recommencer aux points suivants. Ils sont classés par ordre de passage du
   coureur actuellement sélectionné pour la caméra.

Les POI sont indépendants. Les repères chrono affichent uniquement
« CHRONO » et le nom du point, sans distance. Ils apparaissent 2 secondes de vidéo
avant le passage de chaque coureur et disparaissent 3 secondes après. Les fenêtres
qui se chevauchent gardent le repère visible ; il réapparaît au coureur suivant. **Voir** rejoint le passage sur la timeline ;
**Replacer ici** remplace sa position par la position actuelle du coureur suivi ;
**Retirer** supprime uniquement ce point chrono.

## Détection et écarts

La détection projette le repère sur les segments GPS, même si aucun échantillon
ne tombe exactement dessus. Le temps est interpolé à partir des chronos GPX.
La tolérance de proximité est réglable, avec 50 m par défaut.

- L'écart départ est `chrono du coureur − chrono de la référence` au même point.
- L'écart section est la variation de cet écart depuis le point précédent.
  Une valeur négative indique du temps repris, une valeur positive du temps perdu.
  Pour le premier point, la section commence au départ.
- Un arrêt sur le point conserve son premier temps d'arrivée ; l'arrêt compte
  ensuite dans la durée de la section suivante.
- Un passage hors tolérance n'a pas de chrono. Si le point précédent manque,
  l'écart cumulé peut rester calculable mais l'écart section reste indisponible.
- Les boucles et allers-retours peuvent produire plusieurs passages. Le panneau
  permet de choisir le bon pour chaque coureur. Le point de création garde son
  ancrage exact ; le système ne choisit pas silencieusement un autre tour.

La référence des écarts est toujours le **coureur suivi par la caméra**. Le coureur
qui définit le temps de course reste un réglage indépendant. Changer la référence
ne déplace pas les points physiques. Si le nouveau parcours repasse plusieurs fois
au même endroit, vérifier les passages proposés.

## Affichage vidéo et export

Avant le premier passage, le tableau affiche **Départ · 0 KM** et `— / —`
pour chaque coureur comparé.

Le premier coureur qui atteint un point fait basculer le tableau sur ce point,
même si le coureur suivi par la caméra est derrière. Le tableau reste sur ce point
jusqu’au premier passage au suivant. Les passages tardifs à un ancien point
ne font pas revenir le tableau en arrière. La première ligne indique la référence
et le point précédent.
L’en-tête du tableau aligne le point actuel et son kilométrage avec les libellés
Écart / Section ; chaque ligne suivante présente un coureur et ses deux écarts.
Le rappel en bas et le libellé Coureur sont supprimés.

Pour chaque coureur comparé à la référence, les deux cellules commencent à `—`.
Dès qu’un des deux franchit le point, seul l’écart **Écart** défile en secondes de course :
positif si la référence est passée en premier, négatif si elle arrive après.
Quand le second franchit le point, le cumul depuis le départ se fige sur l’écart
réel au passage. La colonne **Section** reste `—` pendant l’attente, puis affiche
uniquement la valeur définitive quand les deux coureurs sont passés au point
actuel. Elle soustrait le cumul au point précédent ; elle reste indisponible si
un passage précédent manque. Si aucun des deux n’est encore passé, ou si un passage est introuvable,
les cellules restent `—`. Aucun chrono GPX futur ne sert à afficher un écart final
avant les passages. Les coureurs se mettent à jour indépendamment.
Les écarts courts utilisent `+3:15` ou `−0:45` ;
les heures apparaissent seulement si nécessaire.

L’ancienne durée d’affichage n’est plus utilisée : le tableau reste affiché entre
les points. Le repère sur la carte conserve sa fenêtre de −2 / +3 secondes de vidéo.
La position X/Y, l’échelle et les polices (titre, noms, écarts, libellés) se règlent
avec des sliders en direct et restent enregistrées dans le projet. Le slider
**Transparence du fond** va de 0 % (opaque) à 100 % (transparent), sans atténuer
les textes. Sa valeur par défaut est 5 %. Le liseré coloré supérieur est supprimé. Le bloc s’adapte
au 9:16 et son placement horizontal reste à l’intérieur du cadre.
**Aperçu du bloc chrono** affiche les écarts connus du point le plus récent (ou du
premier point) même hors passage, pour régler la mise en page à l’arrêt. Cet
aperçu temporaire montre les écarts finaux pour régler le design à l’arrêt. Il
n’est pas enregistré et ne s’applique ni pendant la lecture ni aux exports.
La tolérance et la visibilité se règlent également dans le panneau. Les repères sur la carte peuvent être affichés indépendamment du tableau.
Les passages postérieurs au temps de course simulé ne déclenchent pas de bloc ;
choisir un coureur de durée adaptée dans le réglage du temps de course si nécessaire.

Les points et réglages sont enregistrés dans `project.race.checkpoints`. Les
résultats dérivés sont conservés hors du projet et mis en cache pour ne pas
reparcourir les GPX à chaque image. Le rendu est déterministe lors des déplacements
avant/arrière dans la timeline et utilise le même affichage pour les captures.

Implémentation : `gps-3d-checkpoints-core.js` (calculs sans DOM),
`gps-3d-checkpoints.js` (édition et rendus) et `gps-3d-checkpoints.css` (habillage).
Validation : `npm run test:studio`.

## Échelle d’allure des coureurs

Dans **Échelle d’allure commune**, activer les bornes fixes puis saisir une allure
mini rapide et une allure maxi lente, au format `minutes:secondes` (par exemple
`4:00` et `10:00`). La même allure remplit alors la même proportion de jauge pour
tous les coureurs, quelle que soit leur plage individuelle. Les allures au-delà
des bornes sont plafonnées sur la jauge ; les valeurs numériques restent réelles.
Désactiver l’option restaure les plages automatiques individuelles. Les deux
bornes doivent être comprises entre `0:30` et `120:00`, dans l’ordre rapide/lent.
Les réglages sont enregistrés dans `project.race.paceScale`.

## Écart GPS instantané

Ce mode fonctionne sans créer de points. Le tableau contient tous les coureurs,
y compris la référence suivie par la caméra, avec les colonnes **Écart** et
**Allure /km**. Une petite jauge accompagne chaque allure, avec la couleur du
coureur et le style de l’habillage choisi. Elle reprend l’échelle automatique du
coureur ou les bornes mini/maxi communes lorsqu’elles sont activées.
L’allure est celle du coureur à l’instant simulé (avec le lissage
réglé sur son GPX) ; une arrivée terminée n’affiche plus d’allure. La référence
est indiquée par « Réf. » dans la colonne d’écart ; la ligne de référence au-dessus
du tableau est masquée dans ce mode. Chaque nom est accompagné de sa distance
avec une décimale. À côté de « 1er », l’en-tête affiche en blanc la distance (une
décimale) et le D+ du coureur en tête selon sa progression GPS sur le parcours commun, même si ce
coureur n’est pas celui suivi par la caméra.

À la position actuelle du coureur suivi, on cherche le même emplacement sur les
segments de chaque autre trace, puis on compare leurs temps écoulés depuis le
départ. Un écart négatif indique de l’avance. Les distances enregistrées ou les
pourcentages d’arrivée ne servent pas à calculer le temps comparé. Le résultat
est une estimation à partir des GPX, et non le compteur d’attente du mode Points
chrono. Au départ les écarts restent `—`.

La tolérance de proximité est commune aux deux modes (50 m par défaut). Une
trace trop éloignée ou une correspondance trop ambiguë est compensée par une
interpolation entre les écarts fiables qui encadrent cette zone dans le GPX.
L’interpolation suit le temps de course et garde une valeur pendant les pertes
de GPS, y compris à l’arrêt. En dehors des mesures fiables, la première ou
la dernière valeur connue est conservée. Si aucune correspondance fiable
n’existe entre les deux traces, l’écart reste `—` ; l’allure reste disponible. La direction et la continuité de progression aident à
rester sur le bon passage dans les boucles et les allers-retours. Des ancrages
espacés d’environ 25 m sont interpolés et la proximité réelle est vérifiée à
chaque requête. Les arrêts sont conservés dans les chronos.

Les blocs individuels sont masqués tant que le tableau instantané est activé.
Leur visibilité personnalisée n’est pas modifiée ; ils reviennent en changeant
de mode ou en désactivant le tableau. Les points chrono sont conservés dans le
projet et leurs repères sont masqués pendant la mesure instantanée.

Le choix est enregistré dans `project.race.checkpoints.mode` (`checkpoints` ou
`instant`). Les index spatiaux et correspondances restent hors du projet et sont
mis en cache. Le calcul est indépendant de l’ordre de lecture : un retour arrière
ou un export image par image donne le même écart au même instant.
Implémentation : `gps-3d-instant-gaps.js`.
