"""Postproduction options against isolated folders; no Chrome or external API."""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from app import main
from tests.test_gps_3d_frame_export import make_client


class GpsPostproductionTests(unittest.TestCase):
    def test_render_option_round_trips_without_altering_project_or_exporting_session(self):
        client, stack = make_client()
        try:
            for enabled in (False, True):
                with self.subTest(enabled=enabled), tempfile.TemporaryDirectory() as output, \
                     patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {}, clear=True), \
                     patch.object(main, '_run_gps_studio_browser_render', new=AsyncMock()):
                    project = {'schemaVersion': '1.0', 'durationSec': 1, 'route': {}, 'pois': [
                        {'id': 'poi-1', 'name': 'Refuge', 'position': {'lat': 45, 'lng': 6}},
                    ]}
                    payload = {'project': project, 'output_directory': output, 'postproduction': enabled, 'create_movie': False}
                    response = client.post('/ui/gps-3d-studio/browser-render-jobs', json=payload)
                    self.assertEqual(response.status_code, 200, response.text)
                    result = response.json()
                    self.assertEqual(result['postproduction'], enabled)
                    self.assertIsNone(result['camera_tracking_path'])
                    self.assertNotIn('session_cookie', result)
                    saved = json.loads((Path(output) / 'project.json').read_text())
                    self.assertEqual(saved, project)
                    config = client.get(f"/ui/gps-3d-studio/browser-render/{result['job_id']}/project").json()
                    self.assertEqual(config['postproduction'], enabled)
                    self.assertFalse(config['create_movie'])
                    self.assertEqual(config['total_frames'], 30)
                    self.assertEqual(config['project']['pois'], project['pois'])
        finally:
            client.close()
            stack.close()

    def test_tracking_files_are_never_overwritten_and_option_requires_boolean(self):
        client, stack = make_client()
        try:
            with tempfile.TemporaryDirectory() as output:
                payload = {'project': {'durationSec': 1, 'route': {}}, 'output_directory': output, 'create_movie': False}
                self.assertEqual(client.post('/ui/gps-3d-studio/browser-render-jobs', json={**payload, 'postproduction': 'yes'}).status_code, 400)
                for filename in ('camera-tracking.json', 'camera-tracking.partial.json'):
                    path = Path(output) / filename
                    path.write_text('existing')
                    response = client.post('/ui/gps-3d-studio/browser-render-jobs', json={**payload, 'postproduction': True})
                    self.assertEqual(response.status_code, 409)
                    self.assertEqual(path.read_text(), 'existing')
                    path.unlink()
        finally:
            client.close()
            stack.close()

    def test_worker_requires_tracking_before_movie_and_passes_option_to_chrome(self):
        async def empty_stream():
            if False:
                yield b''
        for sidecar_present in (False, True):
            with self.subTest(sidecar_present=sidecar_present), tempfile.TemporaryDirectory() as output:
                if sidecar_present:
                    (Path(output) / 'camera-tracking.json').write_text('{"complete":true}')
                job = {'base_url': 'http://localhost:8000', 'session_cookie': 'private-session',
                       'output_directory': output, 'width': 64, 'height': 48, 'total_frames': 30,
                       'quality_mode': 'quality', 'create_movie': True, 'postproduction': True}
                process = SimpleNamespace(stdout=empty_stream(), stderr=empty_stream(), returncode=0, wait=AsyncMock(return_value=0))
                with patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {'tracking-test': job}, clear=True), \
                     patch.object(main, '_gps_studio_chrome_binary', return_value='/test/chrome'), \
                     patch.object(main.shutil, 'which', return_value='/test/tool'), \
                     patch.object(main, 'find_movie_ffmpeg', return_value='/test/ffmpeg'), \
                     patch.object(main.asyncio, 'create_subprocess_exec', new=AsyncMock(return_value=process)) as spawn, \
                     patch.object(main, 'finalize_tracking_media'), \
                     patch.object(main, 'assemble_render_movie', new=AsyncMock()) as assemble:
                    asyncio.run(main._run_gps_studio_browser_render('tracking-test'))
                args = spawn.await_args.args
                self.assertEqual(args[args.index('--postproduction') + 1], 'true')
                if sidecar_present:
                    self.assertEqual(job['status'], 'complete')
                    self.assertEqual(job['camera_tracking_path'], str(Path(output) / 'camera-tracking.json'))
                    assemble.assert_awaited_once()
                else:
                    self.assertEqual(job['status'], 'failed')
                    assemble.assert_not_awaited()


class TrackingMediaTests(unittest.TestCase):
    def tracking(self, directory):
        frames = [{'frame_index': index, 'time_sec': index / 30,
                   'source_frame_index': source, 'source_time_sec': source / 30,
                   'native': {'pose': source}} for index, source in enumerate([1, 1, 2])]
        data = {'schema': 'gps-3d-studio-camera-tracking', 'version': '1.0', 'complete': True,
                'video': {'frame_count': 3, 'frame_rate': 30, 'output_type': 'mp4',
                          'first_frame_policy': 'replace_first_with_second'},
                'frames': frames, 'source_frames_extra': [{'frame_index': 0, 'time_sec': 0, 'native': {'pose': 0}}],
                'usage_guide': {'language': 'fr', 'summary': 'Notice à conserver'},
                'media': {'requested_type': 'video', 'status': 'awaiting_video', 'type': None, 'images': {'extension': 'png'}}}
        path = Path(directory) / 'camera-tracking.json'
        path.write_text(json.dumps(data))
        return path

    def test_video_uses_actual_portable_filename_and_reports_deleted_images(self):
        from app.gps_studio_tracking import finalize_tracking_media
        with tempfile.TemporaryDirectory() as output:
            path = self.tracking(output)
            movie = Path(output) / 'Mon film (2).mp4'
            movie.write_bytes(b'validated-movie')
            finalize_tracking_media({'output_directory': output, 'create_movie': True,
                                     'movie_path': str(movie), 'movie_validated': True})
            result = json.loads(path.read_text())
            self.assertEqual(result['media']['type'], 'video')
            self.assertEqual(result['media']['file'], 'Mon film (2).mp4')
            self.assertEqual(result['media']['path_base'], '.')
            self.assertFalse(result['media']['images']['available'])
            self.assertEqual(result['media']['images']['existing_count'], 0)
            self.assertTrue(result['media']['video_validated'])
            self.assertEqual([frame['native']['pose'] for frame in result['frames']], [1, 1, 2])
            self.assertNotIn(str(Path(output).resolve()), path.read_text())
            self.assertEqual(list(result)[-1], 'usage_guide')
            self.assertEqual(result['usage_guide']['summary'], 'Notice à conserver')
            self.assertIn('\n"usage_guide":{\n', path.read_text())

    def test_failed_or_cancelled_video_falls_back_to_images_with_the_correct_camera_mapping(self):
        from app.gps_studio_tracking import finalize_tracking_media
        for cancelled in (False, True):
            with self.subTest(cancelled=cancelled), tempfile.TemporaryDirectory() as output:
                path = self.tracking(output)
                for index in range(3):
                    (Path(output) / f'frame-{index:08d}.png').write_bytes(b'image')
                job = {'output_directory': output, 'create_movie': True, 'movie_error': 'encoding failed', 'cancelled': cancelled}
                finalize_tracking_media(job)
                result = json.loads(path.read_text())
                self.assertEqual(result['media']['type'], 'image_sequence')
                self.assertEqual(result['media']['requested_type'], 'video')
                self.assertEqual(result['media']['status'], 'cancelled' if cancelled else 'fallback_images')
                self.assertIsNone(result['media']['file'])
                self.assertEqual(result['media']['images']['pattern'], 'frame-%08d.png')
                self.assertTrue(result['media']['images']['available'])
                self.assertEqual(result['video']['output_type'], 'image_sequence')
                self.assertEqual(result['video']['first_frame_policy'], 'identity')
                self.assertEqual([frame['native']['pose'] for frame in result['frames']], [0, 1, 2])
                self.assertEqual([frame['source_frame_index'] for frame in result['frames']], [0, 1, 2])
                self.assertEqual(list(result)[-1], 'usage_guide')
                self.assertEqual(result['usage_guide']['summary'], 'Notice à conserver')
                finalize_tracking_media(job)
                self.assertEqual(json.loads(path.read_text()), result)

    def test_incomplete_images_are_not_advertised_as_a_loadable_sequence(self):
        from app.gps_studio_tracking import finalize_tracking_media
        with tempfile.TemporaryDirectory() as output:
            path = self.tracking(output)
            (Path(output) / 'frame-00000000.png').write_bytes(b'image')
            finalize_tracking_media({'output_directory': output, 'create_movie': True})
            result = json.loads(path.read_text())
            self.assertIsNone(result['media']['type'])
            self.assertEqual(result['media']['status'], 'failed')
            self.assertFalse(result['media']['images']['available'])
            self.assertEqual(result['media']['images']['existing_count'], 1)

    def test_missing_source_camera_preserves_the_original_json(self):
        from app.gps_studio_tracking import finalize_tracking_media
        with tempfile.TemporaryDirectory() as output:
            path = self.tracking(output)
            data = json.loads(path.read_text())
            data.pop('source_frames_extra')
            path.write_text(json.dumps(data))
            original = path.read_bytes()
            for index in range(3):
                (Path(output) / f'frame-{index:08d}.png').write_bytes(b'image')
            with self.assertRaises(ValueError):
                finalize_tracking_media({'output_directory': output, 'create_movie': True})
            self.assertEqual(path.read_bytes(), original)


if __name__ == '__main__':
    unittest.main()
