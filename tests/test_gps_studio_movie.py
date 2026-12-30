import asyncio
import json
from pathlib import Path
import shutil
import struct
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
import wave

from PIL import Image

from app.gps_studio_movie import assemble_render_movie, find_movie_ffmpeg, movie_basename, read_render_sequence, validate_render_movie

FFMPEG = find_movie_ffmpeg()


def make_sequence(directory, extension="png", count=30):
    folder = Path(directory)
    manifest = {"frameRate": 30, "totalFrames": count, "width": 64, "height": 48,
                "imageFormat": extension, "qualityMode": "quality" if extension == "png" else "fast"}
    (folder / "render-manifest.json").write_text(json.dumps(manifest))
    for index in range(count):
        Image.new("RGB", (64, 48), (index * 8 % 256, 80, 120)).save(folder / f"frame-{index:08d}.{extension}")
    return manifest


class RenderSequenceTests(unittest.TestCase):
    def test_movie_name_uses_both_title_lines_with_safe_fallbacks_and_unicode(self):
        cases = [
            ({'titleOverlay': {'title': ' Mont-Blanc ', 'subtitle': 'Ses cols et sommets'}}, 'Mont-Blanc - Ses cols et sommets'),
            ({'titleOverlay': {'title': 'Été à Annecy', 'subtitle': ''}}, 'Été à Annecy'),
            ({'titleOverlay': {'subtitle': 'Deuxième ligne seule'}}, 'Deuxième ligne seule'),
            ({'cityTour': {'title': 'Ancien titre', 'subtitle': 'Ancienne ligne 2'}}, 'Ancien titre - Ancienne ligne 2'),
            ({'titleOverlay': {}, 'name': 'Ma randonnée'}, 'Ma randonnée'),
            ({}, 'Film GPS 3D'),
            ({'titleOverlay': {'title': '../../Mon / film\\test', 'subtitle': '  Paris\n\x00Lyon?  '}}, 'Mon film test - Paris Lyon'),
        ]
        for project, expected in cases:
            with self.subTest(project=project):
                self.assertEqual(movie_basename(project), expected)
        long_name = movie_basename({'titleOverlay': {'title': '🌄' * 80, 'subtitle': 'É' * 120}})
        self.assertLessEqual(len(long_name.encode('utf-8')), 220)

    def test_native_ffmpeg_is_preferred_only_on_apple_silicon_when_available(self):
        with patch('app.gps_studio_movie.platform.system', return_value='Darwin'), \
             patch('app.gps_studio_movie.platform.machine', return_value='arm64'), \
             patch('app.gps_studio_movie.os.path.isfile', return_value=True), \
             patch('app.gps_studio_movie.os.access', return_value=True), \
             patch('app.gps_studio_movie.shutil.which', return_value='/usr/local/bin/ffmpeg'):
            self.assertEqual(find_movie_ffmpeg(), '/opt/homebrew/bin/ffmpeg')
            with patch('app.gps_studio_movie.os.access', return_value=False):
                self.assertEqual(find_movie_ffmpeg(), '/usr/local/bin/ffmpeg')
            with patch('app.gps_studio_movie.platform.machine', return_value='x86_64'):
                self.assertEqual(find_movie_ffmpeg(), '/usr/local/bin/ffmpeg')
            with patch('app.gps_studio_movie.platform.system', return_value='Linux'):
                self.assertEqual(find_movie_ffmpeg(), '/usr/local/bin/ffmpeg')

    def test_incomplete_empty_and_mixed_sequences_are_rejected_before_encoding(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            with self.assertRaises(ValueError):
                read_render_sequence(directory)
            make_sequence(directory, count=3)
            self.assertEqual(read_render_sequence(directory)["total_frames"], 3)
            with self.assertRaises(ValueError):
                read_render_sequence(directory, expected_frames=4)
            missing = folder / "frame-00000001.png"
            original = missing.read_bytes()
            missing.unlink()
            with self.assertRaisesRegex(ValueError, "manquante"):
                read_render_sequence(directory)
            missing.write_bytes(b"")
            with self.assertRaisesRegex(ValueError, "vide"):
                read_render_sequence(directory)
            missing.write_bytes(original)
            (folder / "frame-00000003.jpg").write_bytes(original)
            with self.assertRaisesRegex(ValueError, "supplémentaires"):
                read_render_sequence(directory)


@unittest.skipUnless(FFMPEG and shutil.which("ffprobe"), "FFmpeg and ffprobe required")
class MovieAssemblyTests(unittest.IsolatedAsyncioTestCase):
    async def test_successful_movie_uses_titles_and_keeps_only_mp4_and_json_after_copy_cleanup(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as originals:
            folder = Path(directory)
            make_sequence(directory, count=3)
            project = {'titleOverlay': {'title': 'Philadelphie', 'subtitle': 'Les lieux historiques'}}
            (folder / 'project.json').write_text(json.dumps(project))
            (folder / 'sous-titres.json').write_text('{"words": []}')
            saved_json = {path.name: path.read_bytes() for path in folder.glob('*.json')}
            copies, source_bytes = [], {}
            for prefix in ('voix-off', 'musique'):
                original = Path(originals) / f'{prefix}.wav'
                with wave.open(str(original), 'wb') as destination:
                    destination.setparams((1, 2, 48000, 0, 'NONE', 'not compressed'))
                    destination.writeframes(struct.pack('<h', 4000) * 4800)
                source_bytes[original.name] = original.read_bytes()
                copied = folder / f'{prefix}-{"a" * 32}.wav'
                shutil.copyfile(original, copied)
                copies.append(str(copied))
            job = {'output_directory': directory, 'total_frames': 3, 'project': project,
                   'audio_path': copies[0], 'music_path': copies[1], 'movie_audio_copies': copies}
            await assemble_render_movie(job, FFMPEG)
            movie = Path(job['movie_path'])
            self.assertEqual(movie.name, 'Philadelphie - Les lieux historiques.mp4')
            self.assertEqual({path.name for path in folder.iterdir()}, {movie.name, *saved_json})
            self.assertTrue(job['movie_validated'])
            self.assertTrue(job['movie_inputs_removed'])
            self.assertIsNone(job['movie_cleanup_error'])
            for name, content in saved_json.items():
                self.assertEqual((folder / name).read_bytes(), content)
            for name, content in source_bytes.items():
                self.assertEqual((Path(originals) / name).read_bytes(), content)

    async def test_failed_validation_preserves_all_images_audio_copies_json_and_existing_movies(self):
        for failure in ('truncated', 'missing_frames'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                folder = Path(directory)
                make_sequence(directory, count=3)
                voice = folder / f'voix-off-{"a" * 32}.wav'
                with wave.open(str(voice), 'wb') as destination:
                    destination.setparams((1, 2, 48000, 0, 'NONE', 'not compressed'))
                    destination.writeframes(struct.pack('<h', 4000) * 4800)
                (folder / 'Film GPS 3D.mp4').write_bytes(b'existing-movie')
                before = {path.name: path.read_bytes() for path in folder.iterdir()}
                job = {'output_directory': directory, 'total_frames': 3, 'audio_path': str(voice),
                       'movie_audio_copies': [str(voice)]}

                async def invalid(job, binary, movie, sequence):
                    if failure == 'truncated':
                        movie.write_bytes(b'broken-mp4')
                    else:
                        sequence = {**sequence, 'total_frames': 4}
                    return await validate_render_movie(job, binary, movie, sequence)

                with patch('app.gps_studio_movie.validate_render_movie', side_effect=invalid):
                    with self.assertRaisesRegex(ValueError, 'Vérification du MP4'):
                        await assemble_render_movie(job, FFMPEG)
                self.assertNotIn('movie_path', job)
                self.assertFalse(job['movie_inputs_removed'])
                self.assertEqual({path.name: path.read_bytes() for path in folder.iterdir()}, before)

    async def test_cancel_during_verification_keeps_inputs_without_publishing_a_movie(self):
        with tempfile.TemporaryDirectory() as directory:
            make_sequence(directory, count=3)
            before = {path.name: path.read_bytes() for path in Path(directory).iterdir()}
            job = {'output_directory': directory, 'total_frames': 3}

            async def cancel(*args):
                job['cancelled'] = True
                return False

            with patch('app.gps_studio_movie.validate_render_movie', side_effect=cancel):
                await assemble_render_movie(job, FFMPEG)
            self.assertNotIn('movie_path', job)
            self.assertEqual({path.name: path.read_bytes() for path in Path(directory).iterdir()}, before)

    async def test_missing_verifier_keeps_created_movie_and_all_inputs_with_a_notice(self):
        with tempfile.TemporaryDirectory() as directory:
            make_sequence(directory, count=3)
            before = {path.name: path.read_bytes() for path in Path(directory).iterdir()}
            job = {'output_directory': directory, 'total_frames': 3}
            with patch('app.gps_studio_movie.find_movie_ffprobe', return_value=None):
                await assemble_render_movie(job, FFMPEG)
            self.assertTrue(Path(job['movie_path']).is_file())
            self.assertFalse(job['movie_inputs_removed'])
            self.assertFalse(job['movie_validated'])
            self.assertIn('FFprobe', job['movie_cleanup_error'])
            for name, content in before.items():
                self.assertEqual((Path(directory) / name).read_bytes(), content)

    async def test_cleanup_failure_keeps_valid_movie_and_reports_undeleted_file(self):
        with tempfile.TemporaryDirectory() as directory:
            make_sequence(directory, count=3)
            job = {'output_directory': directory, 'total_frames': 3}
            real_unlink = Path.unlink

            def unlink(path, *args, **kwargs):
                if path.name == 'frame-00000000.png':
                    raise PermissionError('file locked')
                return real_unlink(path, *args, **kwargs)

            with patch.object(Path, 'unlink', unlink):
                await assemble_render_movie(job, FFMPEG)
            self.assertTrue(Path(job['movie_path']).is_file())
            self.assertTrue(job['movie_validated'])
            self.assertFalse(job['movie_inputs_removed'])
            self.assertIn('frame-00000000.png', job['movie_cleanup_error'])
            self.assertEqual(len(list(Path(directory).glob('frame-*.png'))), 1)

    async def test_video_replaces_first_image_with_second_without_losing_last_frame_then_removes_images(self):
        colors = [(255, 0, 0), (0, 255, 0), (0, 0, 255), (255, 0, 255)]
        for extension, count in (('png', 4), ('jpg', 4), ('png', 2), ('png', 1)):
            with self.subTest(extension=extension, count=count), tempfile.TemporaryDirectory() as directory:
                make_sequence(directory, extension, count)
                for index, color in enumerate(colors[:count]):
                    Image.new('RGB', (64, 48), color).save(Path(directory) / f'frame-{index:08d}.{extension}')
                sources = {path.name: path.read_bytes() for path in Path(directory).iterdir()}
                job = {'output_directory': directory, 'total_frames': count}
                await assemble_render_movie(job, FFMPEG)
                decoded = await asyncio.to_thread(subprocess.run, [FFMPEG, '-v', 'error', '-i', job['movie_path'],
                    '-map', '0:v:0', '-f', 'rawvideo', '-pix_fmt', 'rgb24', 'pipe:1'], capture_output=True, check=True)
                frame_size = 64 * 48 * 3
                self.assertEqual(len(decoded.stdout), count * frame_size)
                expected = ([colors[1]] + colors[1:count]) if count > 1 else colors[:1]
                for index, color in enumerate(expected):
                    actual = decoded.stdout[index * frame_size:index * frame_size + 3]
                    for channel, reference in zip(actual, color):
                        self.assertAlmostEqual(channel, reference, delta=5)
                for name, content in sources.items():
                    if name.endswith('.json'):
                        self.assertEqual((Path(directory) / name).read_bytes(), content)
                    else:
                        self.assertFalse((Path(directory) / name).exists())
                self.assertTrue(job['movie_inputs_removed'])

    async def test_hardware_failure_restarts_with_fast_software_and_discards_partial_output(self):
        async def stream(*lines):
            for line in lines:
                yield line

        with tempfile.TemporaryDirectory() as directory:
            make_sequence(directory, count=3)
            job = {'output_directory': directory, 'total_frames': 3}
            commands = []
            real_spawn = asyncio.create_subprocess_exec

            async def spawn(*args, **kwargs):
                if '-c:v' not in args:
                    return await real_spawn(*args, **kwargs)
                commands.append(args)
                if args[args.index('-c:v') + 1] == 'h264_videotoolbox':
                    Path(args[-1]).write_bytes(b'incomplete-hardware-output')
                    return SimpleNamespace(returncode=1, stdout=stream(b'frame=1\n'),
                        stderr=stream(b'VideoToolbox compression session unavailable\n'), wait=AsyncMock(return_value=1))
                self.assertFalse(Path(args[-1]).exists())
                return await real_spawn(*args, **kwargs)

            with patch('app.gps_studio_movie.platform.system', return_value='Darwin'), \
                 patch('app.gps_studio_movie.asyncio.create_subprocess_exec', side_effect=spawn):
                await assemble_render_movie(job, FFMPEG)
            self.assertEqual(len(commands), 2)
            self.assertEqual(commands[0][commands[0].index('-allow_sw') + 1], '0')
            self.assertEqual(commands[1][commands[1].index('-preset') + 1], 'fast')
            self.assertEqual(job['movie_encoder'], 'libx264')
            self.assertTrue(job['movie_encoder_fallback'])
            self.assertEqual(job['movie_current_frame'], 3)
            self.assertNotIn('process', job)
            self.assertTrue(Path(job['movie_path']).is_file())
            self.assertFalse(list(Path(directory).glob('.*.mp4')))

    async def test_real_2k_portrait_export_uses_reference_profile_with_stereo_audio(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            manifest = make_sequence(directory, count=12)
            manifest.update(width=1440, height=2560)
            (folder / 'render-manifest.json').write_text(json.dumps(manifest))
            for index in range(12):
                Image.new('RGB', (1440, 2560), (index * 20, 80, 120)).save(folder / f'frame-{index:08d}.png')
            voice, music = folder / 'voice.wav', folder / 'music.wav'
            for path, amplitude in ((voice, 8000), (music, 2000)):
                with wave.open(str(path), 'wb') as destination:
                    destination.setparams((1, 2, 48000, 0, 'NONE', 'not compressed'))
                    destination.writeframes(struct.pack('<h', amplitude) * 4800)
            job = {'output_directory': directory, 'total_frames': 12, 'audio_path': str(voice),
                   'music_path': str(music), 'music_gain_db': -16}
            await assemble_render_movie(job, FFMPEG)
            result = await asyncio.to_thread(subprocess.run, [shutil.which('ffprobe'), '-v', 'error', '-count_frames',
                '-show_streams', '-show_format', '-of', 'json', job['movie_path']], capture_output=True, text=True, check=True)
            info = json.loads(result.stdout)
            video = next(stream for stream in info['streams'] if stream['codec_type'] == 'video')
            audio = next(stream for stream in info['streams'] if stream['codec_type'] == 'audio')
            self.assertEqual((video['width'], video['height'], int(video['nb_read_frames'])), (1440, 2560, 12))
            self.assertEqual(video['codec_name'], 'h264')
            self.assertEqual(video['r_frame_rate'], '30/1')
            self.assertEqual((video['color_primaries'], video['color_transfer'], video['color_space']), ('bt709',) * 3)
            self.assertEqual(job['movie_bitrate'], 34_000_000)
            self.assertTrue(job['movie_inputs_removed'])
            self.assertAlmostEqual(float(info['format']['duration']), .4, places=2)
            self.assertEqual((audio['codec_name'], audio['channels'], audio['sample_rate']), ('aac', 2, '48000'))

    async def test_real_png_and_jpeg_sequences_keep_resolution_duration_and_json_then_remove_images(self):
        for extension in ("png", "jpg"):
            with self.subTest(extension=extension), tempfile.TemporaryDirectory() as directory:
                make_sequence(directory, extension)
                before = {path.name: path.read_bytes() for path in Path(directory).iterdir()}
                job = {"output_directory": directory, "total_frames": 30}
                await assemble_render_movie(job, FFMPEG)
                movie = Path(job["movie_path"])
                self.assertEqual(movie.parent, Path(directory).resolve())
                probe = await asyncio.to_thread(subprocess.run, [shutil.which("ffprobe"), "-v", "error", "-count_frames", "-show_streams", "-show_format", "-of", "json", str(movie)], capture_output=True, text=True, check=True)
                info = json.loads(probe.stdout)
                video = next(stream for stream in info["streams"] if stream["codec_type"] == "video")
                self.assertEqual((video["width"], video["height"], int(video["nb_read_frames"])), (64, 48, 30))
                self.assertEqual(video["r_frame_rate"], "30/1")
                self.assertEqual(video['codec_name'], 'h264')
                self.assertEqual(video['profile'], 'High')
                self.assertEqual(video['pix_fmt'], 'yuv420p')
                self.assertEqual(video['color_space'], 'bt709')
                self.assertEqual(video['color_transfer'], 'bt709')
                self.assertEqual(video['color_primaries'], 'bt709')
                self.assertEqual(video['color_range'], 'tv')
                self.assertAlmostEqual(float(info["format"]["duration"]), 1, places=2)
                for name, content in before.items():
                    if name.endswith('.json'):
                        self.assertEqual((Path(directory) / name).read_bytes(), content)
                    else:
                        self.assertFalse((Path(directory) / name).exists())
                self.assertEqual(job["movie_current_frame"], 30)
                self.assertNotIn("process", job)
                self.assertFalse(list(Path(directory).glob("*.part.mp4")))
                # Encoding again preserves the previous movie.
                original_movie = movie.read_bytes()
                make_sequence(directory, extension)
                await assemble_render_movie(job, FFMPEG)
                self.assertNotEqual(job["movie_path"], str(movie))
                self.assertEqual(Path(job['movie_path']).name, 'Film GPS 3D (2).mp4')
                self.assertEqual(movie.read_bytes(), original_movie)

    async def test_short_voice_over_is_delayed_padded_and_never_shortens_the_movie(self):
        with tempfile.TemporaryDirectory() as directory:
            make_sequence(directory)
            audio = Path(directory) / "voix.wav"
            with wave.open(str(audio), "wb") as destination:
                destination.setparams((1, 2, 48000, 0, "NONE", "not compressed"))
                destination.writeframes(struct.pack("<h", 8000) * 12000)
            original_audio = audio.read_bytes()
            job = {"output_directory": directory, "total_frames": 30, "audio_path": str(audio), "audio_start_at_sec": .2}
            await assemble_render_movie(job, FFMPEG)
            probe = await asyncio.to_thread(subprocess.run, [shutil.which("ffprobe"), "-v", "error", "-show_streams", "-show_format", "-of", "json", job["movie_path"]], capture_output=True, text=True, check=True)
            info = json.loads(probe.stdout)
            self.assertEqual({stream["codec_type"] for stream in info["streams"]}, {"video", "audio"})
            audio_stream = next(stream for stream in info['streams'] if stream['codec_type'] == 'audio')
            self.assertEqual(audio_stream['channels'], 2)
            self.assertEqual(audio_stream['sample_rate'], '48000')
            self.assertAlmostEqual(float(info["format"]["duration"]), 1, places=2)
            decoded = await asyncio.to_thread(subprocess.run, [FFMPEG, "-v", "error", "-i", job["movie_path"], "-map", "0:a:0", "-f", "s16le", "-ac", "1", "-ar", "48000", "pipe:1"], capture_output=True, check=True)
            samples = struct.unpack(f"<{len(decoded.stdout)//2}h", decoded.stdout)
            self.assertLess(max(abs(value) for value in samples[:6000]), 100)
            self.assertGreater(max(abs(value) for value in samples[12000:18000]), 1000)
            self.assertLess(max(abs(value) for value in samples[36000:42000]), 100)
            self.assertEqual(audio.read_bytes(), original_audio)

    async def test_cancelled_jobs_do_not_encode_and_invalid_audio_leaves_no_partial_movie(self):
        with tempfile.TemporaryDirectory() as directory:
            make_sequence(directory)
            job = {"output_directory": directory, "total_frames": 30, "cancelled": True}
            await assemble_render_movie(job, FFMPEG)
            self.assertNotIn("movie_path", job)
            job.update(cancelled=False, audio_path=str(Path(directory) / "absent.wav"))
            with self.assertRaisesRegex(ValueError, "MP4 impossible"):
                await assemble_render_movie(job, FFMPEG)
            self.assertFalse(list(Path(directory).glob("*.mp4")))
            self.assertFalse(list(Path(directory).glob(".*.mp4")))
            self.assertEqual(len(list(Path(directory).glob("frame-*.png"))), 30)

    async def test_music_and_voice_mix_at_independent_volumes_with_looping_and_offsets(self):
        with tempfile.TemporaryDirectory() as directory:
            make_sequence(directory)
            voice, music = Path(directory) / 'voice.wav', Path(directory) / 'music.wav'
            for path, amplitude, samples in ((voice, 8000, 9600), (music, 4000, 5760)):
                with wave.open(str(path), 'wb') as destination:
                    destination.setparams((1, 2, 48000, 0, 'NONE', 'not compressed'))
                    destination.writeframes(struct.pack('<h', amplitude) * samples)
            sources = (voice.read_bytes(), music.read_bytes())
            job = {'output_directory': directory, 'total_frames': 30, 'audio_path': str(voice), 'audio_start_at_sec': .3,
                   'music_path': str(music), 'music_start_at_sec': .1, 'music_volume_percent': 20, 'music_loop': True}

            async def decode():
                make_sequence(directory)
                await assemble_render_movie(job, FFMPEG)
                result = await asyncio.to_thread(subprocess.run, [FFMPEG, '-v', 'error', '-i', job['movie_path'], '-map', '0:a:0', '-f', 's16le', '-ac', '1', '-ar', '48000', 'pipe:1'], capture_output=True, check=True)
                return struct.unpack(f'<{len(result.stdout)//2}h', result.stdout)

            samples = await decode()
            peak = lambda data, start, end: max(abs(value) for value in data[int(start*48000):int(end*48000)])
            self.assertLess(peak(samples, 0, .07), 100)
            self.assertGreater(peak(samples, .14, .2), 300)
            self.assertLess(peak(samples, .14, .2), 1800)
            self.assertGreater(peak(samples, .35, .43), 5000)
            self.assertGreater(peak(samples, .75, .85), 300, 'short music repeats through the end')
            job['music_loop'] = False
            samples = await decode()
            self.assertGreater(peak(samples, .75, .85), 300, 'film length takes precedence over an older non-looping setting')
            job.update(music_loop=True, music_volume_percent=0)
            samples = await decode()
            self.assertLess(peak(samples, .14, .2), 100, 'zero music volume remains muted')
            self.assertGreater(peak(samples, .35, .43), 5000)
            job.update(music_gain_db=-6, music_muted=False)
            louder = await decode()
            job['music_gain_db'] = -26
            quieter = await decode()
            self.assertGreater(peak(louder, .14, .2), peak(quieter, .14, .2)*7)
            self.assertGreater(peak(quieter, .75, .85), 20, 'attenuated music still fills the entire film')
            job['music_muted'] = True
            muted = await decode()
            self.assertLess(peak(muted, .14, .2), 100)
            self.assertGreater(peak(muted, .35, .43), 5000, 'muting music preserves the voice')
            self.assertEqual((voice.read_bytes(), music.read_bytes()), sources)

    async def test_music_only_export_has_audio_and_keeps_video_duration(self):
        for sample_count in (4800, 96000):
            with self.subTest(sample_count=sample_count), tempfile.TemporaryDirectory() as directory:
                make_sequence(directory)
                music = Path(directory) / 'music.wav'
                with wave.open(str(music), 'wb') as destination:
                    destination.setparams((1, 2, 48000, 0, 'NONE', 'not compressed'))
                    destination.writeframes(struct.pack('<h', 4000) * sample_count)
                job = {'output_directory': directory, 'total_frames': 30, 'music_path': str(music), 'music_gain_db': -14}
                await assemble_render_movie(job, FFMPEG)
                result = await asyncio.to_thread(subprocess.run, [shutil.which('ffprobe'), '-v', 'error', '-show_streams', '-show_format', '-of', 'json', job['movie_path']], capture_output=True, text=True, check=True)
                info = json.loads(result.stdout)
                self.assertEqual({stream['codec_type'] for stream in info['streams']}, {'video', 'audio'})
                self.assertAlmostEqual(float(info['format']['duration']), 1, places=2)


if __name__ == "__main__":
    unittest.main()
