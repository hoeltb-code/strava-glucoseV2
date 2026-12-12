from contextlib import ExitStack
import json
import struct
from types import SimpleNamespace
import unittest
from unittest.mock import patch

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
    return TestClient(app), stack


class Gps3DFrameExportTests(unittest.TestCase):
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
