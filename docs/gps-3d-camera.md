# Inclinaison de la caméra dans GPS 3D Studio

Les contrôles d’inclinaison vont de **20° à 180°**, par pas d’un degré :
réglage par défaut, points caméra, bornes du mouvement automatique et réglages
propres aux disciplines. La valeur par défaut reste 68°.

Selon le paramètre [`tilt` de Google Maps 3D](https://developers.google.com/maps/documentation/javascript/reference/3d-map#Map3DElement.tilt),
0° regarde verticalement vers le bas, 90° vers l’horizon et les valeurs
supérieures à 90° orientent la vue vers le haut. Ce réglage conserve le pivot
de la caméra : la position et la portion de terrain visible dépendent aussi de
la distance au pivot et de son altitude.

Les angles supérieurs à 90° sont conservés dans le JSON du projet, les
transitions entre points caméra, les mouvements automatiques et le rendu des
images exportées. Les points caméra gardent leur priorité sur les mouvements.
Le choix d’un angle ne désactive pas le masquage de la trace par les reliefs.
