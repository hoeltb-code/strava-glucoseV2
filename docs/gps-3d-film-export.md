# Film après le rendu image par image

Dans la barre supérieure de GPS 3D Studio, **Sortie → Film MP4** lance automatiquement l’assemblage après la dernière capture Chrome.

Le préréglage dépend du format choisi :

| Format | Résolution | Taille des POI | Hauteur des sous-titres | Taille de police |
|---|---|---|---|---|
| 9:16 | HD (1080 × 1920) | 65 % | 22 % | 2,6 % |
| 16:9 | 2K (2560 × 1440) | 100 % | 13 % | 4,5 % |

Les deux formats utilisent **3 mots par affichage**, une largeur de **58 %**,
la police **Russo One** et le style **Karaoké mot à mot**. Un autre choix de
résolution est mémorisé séparément pour chaque format dans le navigateur.
Lors du changement de format, les tailles des POI et réglages de sous-titres
encore égaux au préréglage précédent suivent le nouveau format ; les valeurs
personnalisées restent disponibles. Les réglages explicites d’un projet chargé
sont repris tels quels.

L’option **Rendu sans POI + JSON caméra** ajoute le fichier de suivi nécessaire
à la postproduction et retire les POI du rendu. Le catalogue distingue les
centres d’intérêt des repères kilométriques ; voir
[le format et les instructions de postproduction](gps-3d-postproduction.md).

Le MP4 est créé dans le dossier sélectionné pour les images, sous le nom **`Première ligne - Deuxième ligne.mp4`**, à partir des deux champs du titre de la vidéo. Une seule ligne renseignée est utilisée seule ; sans titre, le nom du projet est utilisé, puis `Film GPS 3D` en dernier recours. Les accents sont conservés, les caractères incompatibles avec un nom de fichier sont retirés et un suffixe ` (2)`, ` (3)`, etc. évite d’écraser un MP4 existant.

Après l’encodage, le studio vérifie le MP4 avec FFprobe : lecture des paquets vidéo, nombre d’images, résolution, durée et présence de l’audio attendu. Cette vérification ne réencode pas le film. **Uniquement après validation et publication du MP4**, les images du rendu et les copies locales de la voix off et de la musique sont supprimées. Le dossier conserve le **MP4 et tous les JSON**, notamment `project.json` et `render-manifest.json`. Les fichiers audio d’origine, les GPX et les autres fichiers présents dans le dossier restent intacts. En cas d’échec, d’annulation avant publication ou d’absence de FFprobe, les intermédiaires sont conservés. Une suppression impossible est signalée sans supprimer le MP4 réussi.

La résolution et la durée sont celles du rendu ; le film utilise H.264 High, 30 images/seconde et Rec.709 (plage vidéo limitée). Le profil **2K portrait** produit du **1440 × 2560**, avec un débit cible de **34 Mbit/s**, proche de la référence à 33,8 Mbit/s. En paysage, les dimensions sont 2560 × 1440. Les débits cibles HD et 4K sont respectivement 20 et 60 Mbit/s. Le débit réel varie selon le contenu des images.

Sur un Mac Apple Silicon, le studio privilégie le FFmpeg natif installé dans `/opt/homebrew/bin/ffmpeg` plutôt qu’un ancien exécutable Intel trouvé dans le PATH. L’assemblage essaie l’encodeur matériel **VideoToolbox H.264** du Mac ; s’il est indisponible, il recommence automatiquement avec **libx264, preset fast**. La progression et le message final indiquent « H.264 matériel » ou « H.264 logiciel (repli automatique) ». Toute cette étape intervient après la fin des captures Chrome.

La vidéo ignore systématiquement la première image capturée et commence avec **deux exemplaires de la deuxième image**, puis poursuit avec les images 3, 4, etc. Le nombre d’images, la durée et les décalages audio restent identiques. Ce remplacement se fait pendant l’encodage, avant le nettoyage des images. Une séquence d’une seule image utilise cette image.

Si une voix off est sélectionnée dans le studio, elle est copiée dans ce dossier au démarrage puis intégrée au film en AAC stéréo, 48 kHz, 256 kbit/s. Son décalage sur la timeline est respecté. Une voix plus courte laisse la vidéo aller jusqu’à sa fin ; une voix plus longue est limitée à la durée du film. Aucune piste n’est ajoutée lorsqu’aucun audio n’est sélectionné.

Le bouton **+ Musique**, le nom du fichier et le curseur de volume sont dans la barre de lecture, juste à côté de **+ Voix off**. La musique possède sa piste **MUSIQUE** dans la timeline. Son volume se règle de **−60 à 0 dB**, par pas de 0,5 dB, avec **−16 dB** par défaut. **0 dB** conserve le niveau original ; les valeurs négatives baissent le volume. Le bouton haut-parleur coupe ou réactive la musique sans perdre le réglage choisi. Le volume de la voix off reste indépendant, à 100 % par défaut.

La durée du film détermine celle de la musique : une source trop courte est répétée automatiquement et une source plus longue est coupée à la fin de la vidéo. Le début reste réglable dans **Médias → Musique**. La piste suit cette durée dans l’aperçu, la timeline et le MP4, et ne modifie jamais la durée de la vidéo. Les anciens réglages de répétition désactivée sont remplacés par cet ajustement automatique.

Le mélange est audible dans l’aperçu et intégré au MP4 final ; la musique peut aussi être utilisée sans voix off. Les volumes en dB, l’état muet et le décalage sont conservés dans le JSON du projet. Les anciens volumes en pourcentage sont convertis sans changement de niveau. Les fichiers sources restent inchangés.

Les projets JSON conservent les noms des fichiers audio, pas leur contenu. Il faut donc resélectionner la voix off et la musique après l’ouverture d’un projet si elles ne sont plus chargées ; le studio le demande avant de démarrer le rendu MP4.

L’application vérifie la présence de toutes les images attendues avant l’assemblage, affiche la progression de l’encodage, de la vérification et du nettoyage, puis indique le chemin du film terminé. En cas d’erreur d’encodage, de vérification ou d’annulation avant publication, les images et copies audio sont conservées et le MP4 partiel est supprimé.

**Images seules** permet de conserver l’export sans assemblage. Le choix de sortie est mémorisé dans le navigateur. FFmpeg doit être installé sur la machine qui exécute le studio pour créer le MP4.
