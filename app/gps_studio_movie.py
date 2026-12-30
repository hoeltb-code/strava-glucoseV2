"""Assemble un rendu, valide le MP4 puis supprime les fichiers intermédiaires."""

import asyncio
from collections import deque
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import time
import unicodedata
import uuid

DEFAULT_MUSIC_VOLUME_PERCENT = 100 * 10 ** (-16 / 20)


def find_movie_ffmpeg() -> str | None:
    # Homebrew's native Apple Silicon build avoids an older Intel executable
    # earlier in PATH (and its Rosetta overhead).
    native = "/opt/homebrew/bin/ffmpeg"
    if (platform.system() == "Darwin" and platform.machine() == "arm64"
            and os.path.isfile(native) and os.access(native, os.X_OK)):
        return native
    return shutil.which("ffmpeg")


def movie_bitrate(width: int, height: int) -> int:
    pixels = width * height
    if pixels <= 1920 * 1080:
        return 20_000_000
    if pixels <= 2560 * 1440:
        return 34_000_000
    return 60_000_000


def movie_basename(project: dict) -> str:
    title = project.get("titleOverlay")
    if not isinstance(title, dict):
        title = project.get("cityTour") if isinstance(project.get("cityTour"), dict) else {}
    lines = [str(title.get(key) or "").strip() for key in ("title", "subtitle")]
    name = " - ".join(line for line in lines if line) or str(project.get("name") or "Film GPS 3D")
    name = unicodedata.normalize("NFC", name)
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f\x7f]', " ", name)
    name = re.sub(r"\s+", " ", name).strip(" .-") or "Film GPS 3D"
    # Leave room for .mp4 and a collision suffix within common filesystem limits.
    return name.encode("utf-8")[:220].decode("utf-8", errors="ignore").rstrip(" .")


def publish_movie(temporary: Path, basename: str) -> Path:
    index = 1
    while True:
        suffix = "" if index == 1 else f" ({index})"
        output = temporary.parent / f"{basename}{suffix}.mp4"
        try:
            # Reserve the name exclusively so an existing movie is never replaced.
            with output.open("xb"):
                pass
        except FileExistsError:
            index += 1
            continue
        try:
            os.replace(temporary, output)
        except BaseException:
            output.unlink(missing_ok=True)
            raise
        return output


def find_movie_ffprobe(ffmpeg: str) -> str | None:
    adjacent = Path(ffmpeg).with_name("ffprobe")
    return str(adjacent) if adjacent.is_file() and os.access(adjacent, os.X_OK) else shutil.which("ffprobe")


async def validate_render_movie(job: dict, ffmpeg: str, movie: Path, sequence: dict) -> bool:
    ffprobe = find_movie_ffprobe(ffmpeg)
    if not ffprobe:
        job["movie_cleanup_error"] = "FFprobe introuvable : les images et copies audio sont conservées faute de vérification du MP4."
        return False
    # Count compressed packets, without decoding/encoding the video again.
    process = await asyncio.create_subprocess_exec(
        ffprobe, "-v", "error", "-count_packets", "-show_entries",
        "stream=codec_type,codec_name,width,height,nb_read_packets,duration:format=duration",
        "-of", "json", str(movie), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    job["process"] = process
    try:
        if job.get("cancelled"):
            process.terminate()
        stdout, stderr = await process.communicate()
    finally:
        if process.returncode is None:
            process.terminate()
            await process.wait()
        job.pop("process", None)
    if job.get("cancelled"):
        return False
    try:
        if process.returncode or stderr.strip():
            raise ValueError("Lecture du MP4 impossible.")
        info = json.loads(stdout)
        streams = info["streams"]
        video = next(stream for stream in streams if stream["codec_type"] == "video")
        duration = sequence["total_frames"] / sequence["frame_rate"]
        tolerance = max(.05, 1 / sequence["frame_rate"])
        if (video["codec_name"] != "h264" or int(video["nb_read_packets"]) != sequence["total_frames"]
                or (int(video["width"]), int(video["height"])) != (sequence["width"], sequence["height"])
                or not math.isclose(float(video["duration"]), duration, abs_tol=tolerance)
                or not math.isclose(float(info["format"]["duration"]), duration, abs_tol=tolerance)):
            raise ValueError("Le MP4 ne contient pas la totalité du rendu.")
        if job.get("audio_path") or job.get("music_path"):
            audio = next(stream for stream in streams if stream["codec_type"] == "audio")
            if (int(audio["nb_read_packets"]) < 1
                    or not math.isclose(float(audio["duration"]), duration, abs_tol=max(.1, tolerance))):
                raise ValueError("La piste audio du MP4 est incomplète.")
    except (ValueError, KeyError, TypeError, StopIteration, OverflowError) as exc:
        raise ValueError("Vérification du MP4 impossible ; images et copies audio conservées.") from exc
    return True


def cleanup_render_inputs(job: dict, sequence: dict) -> str | None:
    directory = Path(sequence["directory"])
    paths = [directory / f"frame-{index:08d}.{sequence['extension']}" for index in range(sequence["total_frames"])]
    # Only delete audio copies explicitly recorded when handling the uploads.
    # The original audio selected by the user may live anywhere, even nearby.
    audio_inputs = {job.get("audio_path"), job.get("music_path")} - {None}
    for source in job.get("movie_audio_copies", []):
        path = Path(source)
        if (source in audio_inputs and path.parent.resolve() == directory
                and re.fullmatch(r"(?:voix-off|musique)-[0-9a-f]{32}\.[a-z0-9]+", path.name)):
            paths.append(path)
    failures = []
    for path in paths:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            failures.append(path.name)
    if failures:
        return "Nettoyage incomplet : " + ", ".join(failures[:3]) + ("…" if len(failures) > 3 else "")
    return None


def audio_setting(value, default, maximum):
    try:
        number = float(value)
    except (ValueError, TypeError):
        return default
    return max(0, min(maximum, number)) if math.isfinite(number) else default


def music_gain(job):
    if job.get("music_muted") is True:
        return 0
    try:
        db = float(job.get("music_gain_db"))
    except (ValueError, TypeError):
        db = None
    if db is not None and math.isfinite(db):
        return 10 ** (max(-60, min(0, db)) / 20)
    return audio_setting(job.get("music_volume_percent"), DEFAULT_MUSIC_VOLUME_PERCENT, 100) / 100


def read_render_sequence(directory: str, expected_frames: int | None = None) -> dict:
    folder = Path(directory).expanduser().resolve()
    try:
        with (folder / "render-manifest.json").open(encoding="utf-8") as source:
            manifest = json.load(source)
        count = int(manifest["totalFrames"])
        fps = float(manifest["frameRate"])
        width, height = int(manifest["width"]), int(manifest["height"])
        extension = str(manifest["imageFormat"]).lower()
        if not (1 <= count <= 36000 and math.isfinite(fps) and 1 <= fps <= 120
                and 2 <= width <= 8192 and 2 <= height <= 8192 and width % 2 == height % 2 == 0
                and extension in {"png", "jpg", "jpeg"}):
            raise ValueError("Paramètres de séquence invalides.")
        if expected_frames is not None and count != expected_frames:
            raise ValueError("Le nombre d'images ne correspond pas au rendu demandé.")
        actual = {entry.name for entry in folder.iterdir() if re.fullmatch(r"frame-\d{8}\.(?:png|jpe?g)", entry.name, re.IGNORECASE)}
        expected = {f"frame-{index:08d}.{extension}" for index in range(count)}
        missing, extra = expected - actual, actual - expected
        if missing:
            raise ValueError(f"Séquence incomplète : image manquante {min(missing)}.")
        if extra:
            raise ValueError("Le dossier contient des images supplémentaires ou de formats différents.")
        if any(not (folder / name).is_file() or (folder / name).stat().st_size == 0 for name in expected):
            raise ValueError("La séquence contient une image vide ou illisible.")
    except (OSError, KeyError, TypeError, json.JSONDecodeError, OverflowError) as exc:
        raise ValueError("Choisissez un rendu terminé contenant ses images et render-manifest.json.") from exc
    return {"directory": str(folder), "total_frames": count, "frame_rate": fps,
            "width": width, "height": height, "extension": extension,
            "quality_mode": manifest.get("qualityMode", "quality")}


async def assemble_render_movie(job: dict, ffmpeg: str) -> None:
    sequence = await asyncio.to_thread(read_render_sequence, job["output_directory"], job["total_frames"])
    if job.get("cancelled"):
        return
    directory = Path(sequence["directory"])
    identifier = uuid.uuid4().hex[:12]
    temporary = directory / f".film-{identifier}.part.mp4"
    replace_first = sequence["total_frames"] > 1
    command = [ffmpeg, "-hide_banner", "-nostdin", "-n", "-framerate", str(sequence["frame_rate"]),
               "-start_number", "1" if replace_first else "0", "-i", str(directory / f"frame-%08d.{sequence['extension']}")]
    audio_filters, audio_labels = [], []
    duration = sequence["total_frames"] / sequence["frame_rate"]
    for kind, path, start, volume in (
        ("voice", job.get("audio_path"), job.get("audio_start_at_sec"), job.get("audio_volume_percent", 100)),
        ("music", job.get("music_path"), job.get("music_start_at_sec"), job.get("music_volume_percent", DEFAULT_MUSIC_VOLUME_PERCENT)),
    ):
        if not path:
            continue
        index = len(audio_labels) + 1
        if kind == "music":
            command += ["-stream_loop", "-1"]
        command += ["-i", str(path)]
        gain = music_gain(job) if kind == "music" else audio_setting(volume, 100, 100) / 100
        delay_ms = round(audio_setting(start, 0, duration) * 1000)
        audio_filters.append(f"[{index}:a:0]aformat=channel_layouts=stereo,volume={gain:.6f},adelay={delay_ms}|{delay_ms},apad[{kind}]")
        audio_labels.append(f"[{kind}]")
    # Read from image 2 and prepend its clone: [2, 2, 3, ..., N]. This keeps
    # the original frame count, timestamps and audio sync without copying or
    # modifying any source image. A single-image film keeps its only image.
    video_filters = (["tpad=start=1:start_mode=clone"] if replace_first else [])
    video_filters += ["scale=iw:ih:out_color_matrix=bt709:out_range=tv",
                      "setparams=range=limited:color_primaries=bt709:color_trc=bt709:colorspace=bt709"]
    bitrate = movie_bitrate(sequence["width"], sequence["height"])
    command += ["-map", "0:v:0", "-t", f"{duration:.9f}",
               "-vf", ",".join(video_filters), "-pix_fmt", "yuv420p",
               "-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709",
               "-color_range", "tv",
               "-movflags", "+faststart"]
    if audio_labels:
        if len(audio_labels) > 1:
            # Both inputs are padded through the film. Compensate amix's
            # default averaging (also supported by older FFmpeg versions),
            # then limit peaks without automatic gain changes to the voice.
            audio_filters.append("".join(audio_labels) + "amix=inputs=2:duration=longest:dropout_transition=0,volume=2,alimiter=limit=0.95:level=0[mix]")
            mixed = "[mix]"
        else:
            mixed = audio_labels[0]
        command += ["-filter_complex", ";".join(audio_filters), "-map", mixed,
                    "-c:a", "aac", "-b:a", "256k", "-ac", "2", "-ar", "48000"]
    job.update(status="assembling", movie_current_frame=0, movie_error=None,
               movie_bitrate=bitrate, movie_encoder_fallback=False, movie_phase="encoding",
               movie_inputs_removed=False, movie_cleanup_error=None, movie_validated=False, remaining_ms=0)
    started = time.monotonic()
    process = None
    try:
        encoders = (["h264_videotoolbox"] if platform.system() == "Darwin" else []) + ["libx264"]
        for attempt, encoder in enumerate(encoders):
            if job.get("cancelled"):
                return
            temporary.unlink(missing_ok=True)
            stderr = deque(maxlen=30)
            attempt_started = time.monotonic()
            job.update(movie_encoder=encoder, movie_encoder_fallback=attempt > 0,
                       movie_current_frame=0, remaining_ms=0)
            options = ["-c:v", encoder, "-profile:v", "high", "-b:v", str(bitrate),
                       "-g", str(round(sequence["frame_rate"] * 2))]
            if encoder == "h264_videotoolbox":
                options += ["-allow_sw", "0"]
            else:
                options += ["-preset", "fast", "-maxrate", str(bitrate * 3 // 2),
                            "-bufsize", str(bitrate * 2)]
            process = await asyncio.create_subprocess_exec(
                *command, *options, "-progress", "pipe:1", "-nostats", str(temporary),
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            job["process"] = process
            if job.get("cancelled"):
                process.terminate()

            async def progress() -> None:
                async for line in process.stdout:
                    key, _, value = line.decode(errors="replace").strip().partition("=")
                    if key == "frame":
                        try:
                            frame = max(0, min(sequence["total_frames"], int(value)))
                        except ValueError:
                            continue
                        job["movie_current_frame"] = frame
                        job["movie_elapsed_ms"] = int((time.monotonic() - started) * 1000)
                        attempt_ms = int((time.monotonic() - attempt_started) * 1000)
                        job["remaining_ms"] = int(attempt_ms / frame * (sequence["total_frames"] - frame)) if frame else 0

            async def errors() -> None:
                async for line in process.stderr:
                    stderr.append(line.decode(errors="replace").strip())

            await asyncio.gather(progress(), errors(), process.wait())
            if job.get("cancelled"):
                return
            if process.returncode == 0 and temporary.is_file() and temporary.stat().st_size > 0:
                job.update(movie_phase="validating", remaining_ms=0)
                validated = await validate_render_movie(job, ffmpeg, temporary, sequence)
                if job.get("cancelled"):
                    return
                output = publish_movie(temporary, movie_basename(job.get("project") or {}))
                job.update(movie_path=str(output), movie_current_frame=sequence["total_frames"],
                           movie_validated=validated, movie_phase="cleaning" if validated else "complete")
                if validated:
                    job["movie_cleanup_error"] = await asyncio.to_thread(cleanup_render_inputs, job, sequence)
                    job["movie_inputs_removed"] = job["movie_cleanup_error"] is None
                job.update(movie_phase="complete", movie_elapsed_ms=int((time.monotonic() - started) * 1000), remaining_ms=0)
                return
            if encoder == "libx264":
                raise ValueError("Assemblage MP4 impossible : " + ("\n".join(stderr)[-1200:] or "erreur FFmpeg inconnue."))
    finally:
        if process is not None and process.returncode is None:
            process.terminate()
            await process.wait()
        job.pop("process", None)
        temporary.unlink(missing_ok=True)
