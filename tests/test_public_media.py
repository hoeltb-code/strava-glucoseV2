from pathlib import Path
import unittest

from jinja2 import Environment, FileSystemLoader
from PIL import Image


ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = Environment(loader=FileSystemLoader(ROOT / "templates"), autoescape=True)
ORGANIZER = "/ui/gps-3d-studio-organizer"


def render(name, path, **context):
    request = dict(session={}, url=dict(path=path), query_params={})
    return TEMPLATES.get_template(name).render(request=request, **context)


class PublicMediaTest(unittest.TestCase):
    def test_home_images_have_smaller_webp_and_png_fallback(self):
        html = render("login.html", "/")
        for name in ("running-data-plan-logo-horizontal", "login-running-data-technician"):
            path = ROOT / "static/images" / name
            self.assertIn(f'srcset="/static/images/{name}.webp"', html)
            self.assertIn(f'src="/static/images/{name}.png"', html)
            with Image.open(path.with_suffix(".webp")) as image:
                image.load()
                self.assertEqual(image.format, "WEBP")
            self.assertLess(path.with_suffix(".webp").stat().st_size,
                            path.with_suffix(".png").stat().st_size)
        self.assertNotIn("logo-horizontal.webp", render("base.html", "/aide"))

    def test_organizer_has_local_placeholders_and_direct_links(self):
        for can_render in (False, True):
            html = render("gps_3d_organizer.html", ORGANIZER, organizer_can_render=can_render)
            self.assertNotIn("<iframe", html)
            self.assertIn("logo-horizontal.webp", html)
            self.assertEqual(html.count('class="organizer-video-button"'), 6)
            self.assertEqual(html.count('href="https://www.instagram.com/p/'), 4)
            self.assertEqual(html.count('href="https://www.youtube.com/watch?v=5uH6hxPv7_M"'), 2)
            self.assertIn("gps-3d-organizer-videos.js", html)
            self.assertEqual('id="organizer-landing-import"' in html, can_render)

    def test_no_gallery_in_workshop_only_views(self):
        for flag in ("organizer_admin", "organizer_render_job_id", "organizer_preview_only"):
            html = render("gps_3d_organizer.html", ORGANIZER, organizer_account={}, **{flag: True})
            self.assertNotIn("organizer-video-button", html)
            self.assertNotIn("gps-3d-organizer-videos.js", html)
