import {open, rename, access} from 'node:fs/promises';
import {join} from 'node:path';

export function trackingUsageGuide() {
  return {
    language: 'fr',
    summary: 'Ce fichier accompagne le rendu GPS 3D Studio et permet d’ajouter des POI ancrés dans le paysage en postproduction.',
    steps: [
      'Vérifier complete=true et media.type. Si media.status vaut awaiting_video ou si media.type est null, attendre la finalisation du rendu.',
      'Si media.type vaut video, charger media.file. Si le type vaut image_sequence, charger media.images.pattern avec first_index et count, en vérifiant images.available=true. Les chemins partent du dossier de ce JSON.',
      'Utiliser video.width, video.height et video.frame_rate. Chaque entrée de frames donne la caméra de l’image frame_index, à time_sec secondes ; les indices commencent à zéro.',
      'Les caméras incluent déjà le lissage et le roulis. Utiliser frames directement : la correspondance avec la vidéo ou les images est déjà appliquée. Les champs source_* et source_frames_extra servent au suivi des captures d’origine.',
      'Lire pois : kind=point_of_interest désigne un centre d’intérêt et kind=kilometer_marker un repère de distance. Utiliser son nom, sa position, sa hauteur, son style et sa fenêtre start_sec/end_sec. Les repères de distance précisent distance_value et distance_unit.',
      'Pour la projection 3D, utiliser position_enu_m et projection_matrix × view_matrix_enu × [x,y,z,1], puis diviser par la coordonnée w. Les matrices sont column-major ; les axes du monde sont X=est, Y=nord, Z=haut, en mètres. La caméra regarde vers -Z. Convertir ensuite les coordonnées normalisées en pixels de la vidéo.',
    ],
    notes: [
      'capture_sync précise le contrôle de pose autour de la capture, l’attente éventuelle du terrain et le nombre de captures. Le terrain est attendu périodiquement selon la qualité, pas à chaque image. Ce contrôle de pose ne certifie pas le calage des pixels.',
      'Les champs native.position_source, target_source et vertical_fov_source précisent les valeurs natives, reconstruites ou par défaut. Les matrices sont reconstruites : vérifier le calage sur des repères visibles avant le montage définitif.',
      'Aucune profondeur ni géométrie du terrain n’est incluse. Masquer un POI derrière un relief nécessite une profondeur, un terrain 3D ou un masque supplémentaire.',
    ],
  };
}

export async function createTrackingWriter(directory, metadata, {width, height, frameRate, totalFrames, imageExtension='png'}) {
  if (metadata?.schema !== 'gps-3d-studio-camera-tracking' || metadata.version !== '1.0'
    || metadata.video?.width !== width || metadata.video?.height !== height
    || metadata.video?.frame_rate !== frameRate || metadata.video?.frame_count !== totalFrames
    || !Array.isArray(metadata.pois) || !['png','jpg'].includes(imageExtension)) throw Error('Métadonnées de suivi caméra incompatibles avec le rendu.');
  const filename = 'camera-tracking.json', finalPath = join(directory, filename), partialPath = join(directory, 'camera-tracking.partial.json');
  try {await access(finalPath); throw Error('Le fichier de suivi caméra existe déjà.');} catch (error) {if (error.code !== 'ENOENT') throw error;}
  const file = await open(partialPath, 'wx');
  let captures = 0, written = 0, closed = false, firstCapture;
  await file.write(JSON.stringify(metadata).slice(0,-1) + ',"frames":[\n');
  const replaceFirst = metadata.video.first_frame_policy === 'replace_first_with_second' && totalFrames>1;
  async function writeFrame(sample, index) {
    await file.write((written ? ',\n' : '') + JSON.stringify({...sample, frame_index: index, time_sec: index/frameRate,
      source_frame_index: sample.frame_index, source_time_sec: sample.time_sec}));
    written++;
  }
  return {filename, path: finalPath,
    async append(sample) {
      if (closed || sample?.frame_index !== captures || !Number.isFinite(sample.time_sec) || Math.abs(sample.time_sec-captures/frameRate)>1e-8
        || !sample.native?.position || !Array.isArray(sample.view_matrix_enu) || sample.view_matrix_enu.length!==16
        || !Array.isArray(sample.projection_matrix) || sample.projection_matrix.length!==16
        || ![...sample.view_matrix_enu,...sample.projection_matrix].every(Number.isFinite)) throw Error('Image de suivi caméra absente, invalide ou désynchronisée.');
      if(replaceFirst&&captures===0)firstCapture=sample;
      if (replaceFirst && captures===1) await writeFrame(sample,0);
      if (!replaceFirst || captures!==0) await writeFrame(sample,captures);
      captures++;
    },
    async finish() {
      if (closed || captures!==totalFrames || written!==totalFrames) throw Error('Suivi caméra incomplet ; aucun JSON final publié.');
      const requestedType=metadata.video.output_type==='mp4'?'video':'image_sequence';
      const media={type:requestedType==='video'?null:'image_sequence',requested_type:requestedType,
        status:requestedType==='video'?'awaiting_video':'complete',file:null,path_base:'.',
        images:{pattern:`frame-%08d.${imageExtension}`,extension:imageExtension,first_index:0,count:totalFrames,available:true,existing_count:totalFrames}};
      await file.write('\n],"source_frames_extra":'+JSON.stringify(firstCapture?[firstCapture]:[])+',"media":'+JSON.stringify(media)+',"complete":true,\n"usage_guide":'+JSON.stringify(trackingUsageGuide(),null,2)+'\n}\n');
      await file.sync(); await file.close(); closed=true;
      await rename(partialPath,finalPath);
      return finalPath;
    },
    async abort() {if (!closed) {await file.close(); closed=true;}}
  };
}
