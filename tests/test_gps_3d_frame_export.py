from contextlib import ExitStack
import asyncio
import json
from pathlib import Path
import struct
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch, AsyncMock, Mock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import main


def make_client():
    app = FastAPI()
    app.include_router(main.app.router)
    @app.middleware('http')
    async def owner_session(request, call_next):
        request.scope['session'] = {'user_id': 1}
        return await call_next(request)
    stack = ExitStack()
    stack.enter_context(patch.object(main, "_guard_user_route", lambda *_: None))
    stack.enter_context(patch.object(main.shutil, "which", lambda _: "/usr/bin/ffmpeg"))
    stack.enter_context(patch.object(main, "find_movie_ffmpeg", return_value="/usr/bin/ffmpeg"))
    return TestClient(app), stack


class Gps3DFrameExportTests(unittest.TestCase):
    def test_cancel_stops_verification_but_leaves_published_movie_cleanup_running(self):
        client, stack = make_client()
        try:
            for published in (False, True):
                with self.subTest(published=published):
                    process = SimpleNamespace(returncode=None, terminate=Mock())
                    job = {'job_id': 'cleanup-test', 'status': 'assembling', 'width': 64, 'height': 48,
                           'total_frames': 3, 'quality_mode': 'quality', 'image_format': 'PNG',
                           'output_directory': '/test/render', 'cancelled': False, 'process': process,
                           'movie_phase': 'cleaning' if published else 'validating',
                           'movie_path': '/test/render/Titre 1 - Titre 2.mp4' if published else None}
                    with patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {'cleanup-test': job}, clear=True):
                        response = client.delete('/ui/gps-3d-studio/browser-render-jobs/cleanup-test')
                    self.assertEqual(response.status_code, 200)
                    if published:
                        self.assertFalse(job['cancelled'])
                        self.assertEqual(response.json()['status'], 'assembling')
                        process.terminate.assert_not_called()
                    else:
                        self.assertTrue(job['cancelled'])
                        self.assertEqual(response.json()['status'], 'cancelled')
                        process.terminate.assert_called_once()
        finally:
            client.close()
            stack.close()

    def test_browser_render_accepts_independent_voice_and_music_files_and_settings(self):
        client, stack = make_client()
        try:
            for with_voice in (False, True):
                with self.subTest(with_voice=with_voice), tempfile.TemporaryDirectory() as output, \
                     patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {}, clear=True), \
                     patch.object(main, '_run_gps_studio_browser_render', new=AsyncMock()):
                    project = {'route': {}, 'durationSec': 1, 'music': {'filename': 'fond.mp3', 'volumePercent': 0, 'gainDb': -24, 'muted': True, 'startAtSec': .1, 'loop': False}}
                    files = {'music_file': ('fond.mp3', b'provided-music', 'audio/mpeg')}
                    if with_voice:
                        project['audio'] = {'filename': 'voix.wav', 'volumePercent': 75}
                        files['audio_file'] = ('voix.wav', b'provided-voice', 'audio/wav')
                    payload = {'project': project, 'output_directory': output, 'resolution': 'hd'}
                    response = client.post('/ui/gps-3d-studio/browser-render-jobs-with-audio', data={'payload': json.dumps(payload)}, files=files)
                    self.assertEqual(response.status_code, 200, response.text)
                    result = response.json()
                    job = main.GPS_STUDIO_BROWSER_RENDER_JOBS[result['job_id']]
                    self.assertEqual(Path(job['music_path']).read_bytes(), b'provided-music')
                    self.assertEqual(Path(job['music_path']).parent, Path(output).resolve())
                    self.assertEqual(job['music_volume_percent'], 0)
                    self.assertEqual(job['music_start_at_sec'], .1)
                    self.assertTrue(job['music_loop'])
                    self.assertEqual(job['music_gain_db'], -24)
                    self.assertTrue(job['music_muted'])
                    self.assertTrue(result['movie_has_music'])
                    self.assertEqual(result['movie_has_voice'], with_voice)
                    self.assertEqual(set(job['movie_audio_copies']), {job['music_path'], *([job['audio_path']] if with_voice else [])})
                    self.assertNotIn('movie_audio_copies', result)
                    if with_voice:
                        self.assertEqual(Path(job['audio_path']).read_bytes(), b'provided-voice')
                        self.assertEqual(job['audio_volume_percent'], 75)
        finally:
            client.close()
            stack.close()

    def test_missing_music_is_reported_and_failed_second_upload_leaves_no_partial_files(self):
        client, stack = make_client()
        try:
            with tempfile.TemporaryDirectory() as output, patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {}, clear=True), \
                 patch.object(main, '_run_gps_studio_browser_render', new=AsyncMock()):
                payload = {'project': {'route': {}, 'durationSec': 1, 'music': {'filename': 'fond.mp3'}}, 'output_directory': output, 'resolution': 'hd'}
                response = client.post('/ui/gps-3d-studio/browser-render-jobs', json=payload)
                self.assertEqual(response.status_code, 400)
                self.assertIn('musique', response.json()['detail'])
                payload['project']['audio'] = {'filename': 'voix.wav'}
                response = client.post('/ui/gps-3d-studio/browser-render-jobs-with-audio', data={'payload': json.dumps(payload)},
                                       files={'audio_file': ('voix.wav', b'voice', 'audio/wav'), 'music_file': ('fond.mp3', b'', 'audio/mpeg')})
                self.assertEqual(response.status_code, 400)
                self.assertEqual(list(Path(output).iterdir()), [])
                self.assertFalse(main.GPS_STUDIO_BROWSER_RENDER_JOBS)
        finally:
            client.close()
            stack.close()

    def test_browser_render_keeps_uploaded_voice_for_automatic_movie_in_the_output_folder(self):
        client, stack = make_client()
        try:
            with tempfile.TemporaryDirectory() as output, patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {}, clear=True), \
                 patch.object(main, '_run_gps_studio_browser_render', new=AsyncMock()):
                payload = {'project': {'route': {}, 'durationSec': 1, 'audio': {'filename': 'voix.wav', 'startAtSec': .3}},
                           'output_directory': output, 'resolution': 'hd', 'aspect_ratio': '16:9', 'quality_mode': 'fast'}
                response = client.post('/ui/gps-3d-studio/browser-render-jobs-with-audio',
                                       data={'payload': json.dumps(payload)}, files={'audio_file': ('voix.wav', b'user-provided-audio', 'audio/wav')})
                self.assertEqual(response.status_code, 200, response.text)
                result = response.json()
                job = main.GPS_STUDIO_BROWSER_RENDER_JOBS[result['job_id']]
                self.assertTrue(job['create_movie'])
                self.assertEqual(Path(job['audio_path']).parent, Path(output).resolve())
                self.assertEqual(Path(job['audio_path']).read_bytes(), b'user-provided-audio')
                self.assertEqual(job['audio_start_at_sec'], .3)
                self.assertTrue(result['movie_has_audio'])
                self.assertNotIn('audio_path', result)
                self.assertNotIn('session_cookie', result)
        finally:
            client.close()
            stack.close()

    def test_missing_voice_is_reported_but_images_only_still_works(self):
        client, stack = make_client()
        try:
            with tempfile.TemporaryDirectory() as output, patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {}, clear=True), \
                 patch.object(main, '_run_gps_studio_browser_render', new=AsyncMock()):
                payload = {'project': {'route': {}, 'durationSec': 1, 'audio': {'filename': 'voix.wav'}},
                           'output_directory': output, 'resolution': 'hd'}
                response = client.post('/ui/gps-3d-studio/browser-render-jobs', json=payload)
                self.assertEqual(response.status_code, 400)
                self.assertIn('voix off', response.json()['detail'])
                self.assertEqual(list(Path(output).iterdir()), [])
                response = client.post('/ui/gps-3d-studio/browser-render-jobs', json={**payload, 'create_movie': False})
                self.assertEqual(response.status_code, 200, response.text)
                job = main.GPS_STUDIO_BROWSER_RENDER_JOBS[response.json()['job_id']]
                self.assertFalse(job['create_movie'])
                self.assertIsNone(job['audio_path'])
        finally:
            client.close()
            stack.close()

    def test_automatic_movie_starts_only_after_successful_image_capture(self):
        async def empty_stream():
            if False:
                yield b''
        for returncode in (0, 1):
            with self.subTest(returncode=returncode), tempfile.TemporaryDirectory() as output:
                job = {'base_url': 'http://localhost:8000', 'session_cookie': 'private-session',
                       'output_directory': output, 'width': 64, 'height': 48, 'total_frames': 30,
                       'quality_mode': 'quality', 'create_movie': True}
                process = SimpleNamespace(stdout=empty_stream(), stderr=empty_stream(), returncode=returncode, wait=AsyncMock(return_value=returncode))
                with patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS, {'movie-test': job}, clear=True), \
                     patch.object(main, '_gps_studio_chrome_binary', return_value='/test/chrome'), \
                     patch.object(main.shutil, 'which', return_value='/test/tool'), \
                     patch.object(main, 'find_movie_ffmpeg', return_value='/test/native-ffmpeg'), \
                     patch.object(main.asyncio, 'create_subprocess_exec', new=AsyncMock(return_value=process)), \
                     patch.object(main, 'assemble_render_movie', new=AsyncMock()) as assemble:
                    asyncio.run(main._run_gps_studio_browser_render('movie-test'))
                if returncode == 0:
                    assemble.assert_awaited_once_with(job, '/test/native-ffmpeg')
                    self.assertEqual(job['status'], 'complete')
                else:
                    assemble.assert_not_awaited()
                    self.assertEqual(job['status'], 'failed')

    def test_poi_panel_is_served_as_a_valid_cached_glb(self):
        client, stack = make_client()
        try:
            response = client.get(
                "/ui/gps-3d-studio/poi-panel.glb",
                params={"name": "Hippodrome", "color": "#f9d423", "font_size": 72},
            )
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.headers["content-type"], "model/gltf-binary")
            self.assertEqual(response.headers["cache-control"], "private, no-store")
            self.assertEqual(response.content[:4], b"glTF")
            self.assertEqual(int.from_bytes(response.content[8:12], "little"), len(response.content))
            json_length = struct.unpack_from("<I", response.content, 12)[0]
            gltf = json.loads(response.content[20:20 + json_length])
            texture_view = gltf["bufferViews"][4]
            binary_start = 20 + json_length + 8
            png_start = binary_start + texture_view["byteOffset"]
            self.assertEqual(response.content[png_start:png_start + 8], b"\x89PNG\r\n\x1a\n")
            self.assertEqual(struct.unpack(">II", response.content[png_start + 16:png_start + 24]), (4096, 1024))
        finally:
            client.close()
            stack.close()

    def test_direct_mp4_export_uses_4k_ultra_high_quality_encoding(self):
        client, stack = make_client()
        try:
            def fake_ffmpeg(args, **_kwargs):
                self.assertEqual(args[args.index("-c:v") + 1], "libx264")
                self.assertEqual(args[args.index("-preset") + 1], "medium")
                self.assertEqual(args[args.index("-crf") + 1], "6")
                self.assertEqual(args[args.index("-tune") + 1], "film")
                self.assertIn("scale=3840:2160", args[args.index("-vf") + 1])
                self.assertIn("setpts=PTS/1", args[args.index("-vf") + 1])
                self.assertIn("fps=6", args[args.index("-vf") + 1])
                self.assertIn("unsharp=5:5:0.40", args[args.index("-vf") + 1])
                self.assertEqual(args[args.index("-map", args.index("-map") + 1) + 1], "1:a:0?")
                self.assertEqual(args[args.index("-color_primaries") + 1], "bt709")
                with open(args[-1], "wb") as output:
                    output.write(b"test-mp4")
                return SimpleNamespace(returncode=0, stderr="")

            with patch.object(main.subprocess, "run", side_effect=fake_ffmpeg):
                response = client.post(
                    "/ui/gps-3d-studio/export-mp4",
                    files={
                        "video": ("capture.webm", b"webm-source", "video/webm"),
                        "audio_file": ("voice.wav", b"audio-source", "audio/wav"),
                    },
                    data={"aspect_ratio": "16:9", "speed_factor": "1", "output_frame_rate": "6"},
                )

            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.headers["content-type"], "video/mp4")
            self.assertEqual(response.content, b"test-mp4")
        finally:
            client.close()
            stack.close()

    def test_frame_sequence_is_assembled_as_prores_hq_and_temporary_files_are_removed(self):
        client, stack = make_client()
        try:
            start = client.post(
                "/ui/gps-3d-studio/frame-jobs",
                data={"total_frames": "2", "frame_rate": "30", "aspect_ratio": "16:9"},
            )
            self.assertEqual(start.status_code, 200)
            job_id = start.json()["job_id"]

            uploaded = client.post(
                f"/ui/gps-3d-studio/frame-jobs/{job_id}/frames",
                files=[
                    ("frames", ("frame-00000000.png", b"png-frame-0", "image/png")),
                    ("frames", ("frame-00000001.png", b"png-frame-1", "image/png")),
                ],
            )
            self.assertEqual(uploaded.status_code, 200)
            self.assertEqual(uploaded.json()["received_frames"], 2)

            ffmpeg_calls = []

            def fake_ffmpeg(args, **_kwargs):
                ffmpeg_calls.append(args)
                self.assertEqual(args[args.index("-framerate") + 1], "30")
                self.assertTrue(args[args.index("-i") + 1].endswith("frame-%08d.png"))
                self.assertEqual(args[args.index("-r") + 1], "30")
                self.assertEqual(args[args.index("-vsync") + 1], "cfr")
                self.assertNotIn("-fps_mode", args)
                self.assertEqual(args[args.index("-t") + 1], "0.066667")
                self.assertEqual(args[args.index("-c:v") + 1], "prores_ks")
                self.assertEqual(args[args.index("-profile:v") + 1], "3")
                self.assertEqual(args[args.index("-pix_fmt") + 1], "yuv422p10le")
                self.assertEqual(args[args.index("-vendor") + 1], "apl0")
                self.assertEqual(args[args.index("-color_primaries") + 1], "bt709")
                self.assertEqual(args[args.index("-f") + 1], "mov")
                self.assertIn("scale=3840:2160", args[args.index("-vf") + 1])
                self.assertNotIn("-crf", args)
                with open(args[-1], "wb") as output:
                    output.write(b"test-mov")
                return SimpleNamespace(returncode=0, stderr="")

            with patch.object(main.subprocess, "run", side_effect=fake_ffmpeg):
                response = client.post(f"/ui/gps-3d-studio/frame-jobs/{job_id}/export-mov")

            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.headers["content-type"], "video/quicktime")
            self.assertEqual(response.content, b"test-mov")
            self.assertEqual(len(ffmpeg_calls), 1)
            self.assertNotIn(job_id, main.GPS_STUDIO_FRAME_JOBS)
        finally:
            client.close()
            stack.close()

    def test_incomplete_frame_sequence_cannot_be_exported(self):
        client, stack = make_client()
        try:
            start = client.post(
                "/ui/gps-3d-studio/frame-jobs",
                data={"total_frames": "2", "frame_rate": "30", "aspect_ratio": "9:16"},
            )
            job_id = start.json()["job_id"]
            uploaded = client.post(
                f"/ui/gps-3d-studio/frame-jobs/{job_id}/frames",
                files={"frames": ("frame-00000000.png", b"png-frame-0", "image/png")},
            )
            self.assertEqual(uploaded.status_code, 200)

            response = client.post(f"/ui/gps-3d-studio/frame-jobs/{job_id}/export-mov")
            self.assertEqual(response.status_code, 400)
            self.assertIn("incomplète", response.json()["detail"])

            client.delete(f"/ui/gps-3d-studio/frame-jobs/{job_id}")
        finally:
            client.close()
            stack.close()
