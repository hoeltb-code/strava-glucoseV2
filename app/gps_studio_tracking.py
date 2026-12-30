"""Finalize portable media references after encoding and input cleanup."""
import json
import os
from pathlib import Path
import tempfile


def finalize_tracking_media(job: dict) -> None:
    directory = Path(job['output_directory']).resolve()
    path = directory / 'camera-tracking.json'
    data = json.loads(path.read_text(encoding='utf-8'))
    if data.get('schema') != 'gps-3d-studio-camera-tracking' or data.get('complete') is not True:
        raise ValueError('Le suivi caméra est absent ou incomplet.')
    video = data['video']
    count, fps = video['frame_count'], video['frame_rate']
    if type(count) is not int or count < 1 or len(data.get('frames', [])) != count or fps <= 0:
        raise ValueError('Le nombre de caméras ne correspond pas au rendu.')
    media = data.get('media', {})
    images = media.get('images', {})
    extension = images.get('extension', 'png')
    if extension not in {'png', 'jpg'}:
        raise ValueError('Format des images de suivi inconnu.')
    names = {entry.name for entry in directory.iterdir() if entry.is_file()}
    existing = sum(f'frame-{index:08d}.{extension}' in names for index in range(count))
    images = {'pattern': f'frame-%08d.{extension}', 'extension': extension,
              'first_index': 0, 'count': count, 'available': existing == count, 'existing_count': existing}
    movie = Path(job['movie_path']).resolve() if job.get('movie_path') else None
    if movie and movie.parent != directory:
        raise ValueError('La vidéo du suivi doit être dans le dossier du rendu.')
    movie_exists = bool(movie and movie.is_file() and movie.stat().st_size > 0)
    media = {'type': 'video' if movie_exists else 'image_sequence' if images['available'] else None,
             'requested_type': media.get('requested_type', 'video' if job.get('create_movie') else 'image_sequence'),
             'status': 'complete' if movie_exists else 'cancelled' if job.get('cancelled') else 'fallback_images' if images['available'] else 'failed',
             'file': movie.name if movie_exists else None, 'path_base': '.', 'images': images}
    if movie_exists:
        media['video_validated'] = bool(job.get('movie_validated'))
        video['output_type'] = 'mp4'
    elif images['available']:
        # Undo the MP4's [source 1, source 1, source 2, ...] mapping for the
        # actual image sequence. Source 0 is retained by the streaming writer.
        sources = {}
        for frame in data['frames']:
            sources.setdefault(frame.get('source_frame_index', frame['frame_index']), frame)
        for frame in data.get('source_frames_extra', []):
            sources.setdefault(frame['frame_index'], frame)
        if set(sources) != set(range(count)):
            raise ValueError('Les caméras sources sont insuffisantes pour charger les images.')
        data['frames'] = [{**sources[index], 'frame_index': index, 'time_sec': index / fps,
                           'source_frame_index': index, 'source_time_sec': index / fps} for index in range(count)]
        video.update(output_type='image_sequence', first_frame_policy='identity')
    data['media'] = media
    usage_guide = data.pop('usage_guide', None)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=directory,
                                         prefix='.camera-tracking-', suffix='.tmp', delete=False) as output:
            temporary = Path(output.name)
            output.write('{')
            for index, (key, value) in enumerate(data.items()):
                if index:
                    output.write(',')
                json.dump(key, output, ensure_ascii=False)
                output.write(':')
                json.dump(value, output, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
            if usage_guide is not None:
                output.write(',\n"usage_guide":')
                json.dump(usage_guide, output, ensure_ascii=False, indent=2, allow_nan=False)
            output.write('\n}\n')
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
