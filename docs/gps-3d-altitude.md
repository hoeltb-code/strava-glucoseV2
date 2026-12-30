# Altitudes dans GPS 3D Studio

Le panneau **Trace → Placement de la trace** propose :

- **Terrain** : hauteur relative au sol, plus le décalage choisi. À 0 m, la trace est plaquée au terrain.
- **Altitude GPX** : `max(altitude GPX, altitude terrain Google) + décalage`. Les ponts restent à la hauteur du GPX si celle-ci dépasse le terrain.
- **Vol d’oiseau** : altitude absolue du GPX, plus le décalage ; pas de correction terrain.

Le **décalage vertical** va de 0 à 20 mètres, par pas de 0,5 mètre, et vaut 3 mètres par défaut. Il est enregistré dans `route.altitudeOffsetM`, y compris quand il vaut zéro. Il s’applique à toutes les traces du projet et à leur rond de progression, dans tous les styles et les modes multi-traces.

Les polylignes du parcours, leurs parties progressives déjà parcourues, les effets de style et le rond animé utilisent `drawsOccludedSegments: false`. Les reliefs et les surfaces situées devant eux les masquent, dans les trois placements et tous les modes du studio. Le mode **Vol d’oiseau** change uniquement l’altitude du tracé : il ne permet pas de voir à travers les montagnes. Les supports de POI et autres panneaux conservent leurs réglages propres.

## Google Elevation

Le mode **Altitude GPX** nécessite [Elevation API](https://developers.google.com/maps/documentation/javascript/elevation) activée dans le projet Google Cloud de la clé Maps utilisée par le studio. Les restrictions d’API de la clé doivent aussi autoriser Elevation API.

Le studio interroge les sommets GPX et ajoute des échantillons de rendu pour limiter leur espacement à 30 mètres. Les requêtes contiennent au maximum 512 positions. Les résultats restent dans un cache de rendu en mémoire ; modifier le décalage ne relance pas ces requêtes. Un autre onglet de rendu recharge les altitudes nécessaires.

Pendant le chargement, l’aperçu affiche provisoirement GPX + décalage. Le panneau indique l’état du calcul. Si Google refuse la requête, le panneau l’explique et propose **Recharger les altitudes du terrain**. Les exports attendent le calcul et s’arrêtent sur une erreur ; ils ne capturent pas silencieusement le rendu provisoire.

Le plancher dépend des altitudes renvoyées par Google Elevation et de cet échantillonnage. Il ne garantit pas une correspondance exacte avec chaque détail du maillage photoréaliste, notamment les tabliers routiers. Le décalage vertical peut limiter ces différences visuelles, sans désactiver le masquage par les surfaces.

Les points GPX importés, les statistiques, les distances, le profil altimétrique et les trajectoires caméra restent fondés sur les données originales. Les copies corrigées sont utilisées uniquement pour dessiner les parcours et leurs marqueurs. Si les altitudes d’une trace sont absentes ou incomplètes, elle utilise Terrain, avec une indication dans le panneau.
