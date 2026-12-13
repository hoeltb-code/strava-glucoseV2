import tempfile
import os
import json
import re
import unittest
from contextlib import ExitStack
from datetime import timedelta
from urllib.parse import urlsplit
from unittest.mock import patch

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import tests.test_env  # noqa: F401

from app import main
from app.database import get_db
from app.models import AuthRateLimitBucket, OrganizerAccount, OrganizerSession, User
from app.routers.organizer_accounts import ACCOUNT, COOKIE, PREVIEW, STUDIO, now
from app.settings import settings


class OrganizerAccountTests(unittest.TestCase):
    password = "Un mot de passe à changer"
    email = "organizer@example.test"

    def setUp(self):
        self.engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
        self.addCleanup(self.engine.dispose)
        for model in (User, AuthRateLimitBucket, OrganizerAccount, OrganizerSession):
            model.__table__.create(self.engine)
        self.session = sessionmaker(bind=self.engine)
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.object(main, "SessionLocal", self.session))
        self.stack.enter_context(patch.multiple(
            settings, APP_BASE_URL="https://testserver", ORGANIZER_ACCOUNTS_ENABLED=True,
            SMTP_HOST="smtp.example.test", SMTP_PORT=465, SMTP_USER="sender@example.test", SMTP_PASS="test",
        ))

        def override():
            with self.session() as db:
                yield db

        self.stack.enter_context(patch.dict(main.app.dependency_overrides, {get_db: override}))
        self.smtp = self.stack.enter_context(patch.object(main, "_deliver_smtp_message"))
        self.client = TestClient(main.app, base_url="https://testserver", follow_redirects=False)
        self.addCleanup(self.client.close)

    def csrf(self, action="connexion"):
        response = self.client.get(f"{ACCOUNT}/{action}")
        self.assertEqual(response.status_code, 200, response.text[:500])
        return re.search(r'name="csrf" value="([^"]+)"', response.text)[1]

    def post(self, action, csrf=None, **fields):
        return self.client.post(f"{ACCOUNT}/{action}", data={"csrf": csrf or self.csrf(action), **fields})

    def mail_link(self):
        message = self.smtp.call_args.args[0]
        self.assertEqual(message["To"], self.email)
        link = urlsplit(next(line for line in message.get_content().splitlines() if line.startswith("https://")))
        self.assertEqual(link.netloc, "testserver")
        response = self.client.get(link.path)
        self.assertEqual(response.headers["referrer-policy"], "no-referrer")
        self.assertNotIn(link.fragment, response.text)
        return link.fragment

    def mail_code(self):
        message = self.smtp.call_args.args[0]
        self.assertEqual(message["To"], self.email)
        self.assertNotIn("http", message.get_content())
        return re.search(r"\b(\d{6})\b", message.get_content())[1]

    def verify(self, code):
        return self.post("verification", email=self.email, code=code)

    def signup(self, phone=""):
        response = self.post("inscription", email=self.email.upper(), name="Camille",
                             race="Trail des Crêtes", website="https://cretes.example", phone=phone,
                             password=self.password, confirmation=self.password, terms="true")
        self.assertEqual(response.status_code, 200)
        self.assertIn("organizer-code-dialog", response.text)
        return self.mail_code()

    def login(self, password=None):
        return self.post("connexion", email=self.email, password=password or self.password)

    def test_public_landing_offers_contact_and_optional_signup(self):
        for enabled in (False, True):
            with self.subTest(enabled=enabled), patch.object(settings, "ORGANIZER_ACCOUNTS_ENABLED", enabled):
                response = self.client.get(STUDIO)
                self.assertEqual(response.status_code, 200)
                hero = response.text.split('class="organizer-landing-copy">', 1)[1].split("<figure", 1)[0]
                self.assertIn('href="#organizer-quote">Présenter mon projet', hero)
                self.assertEqual('organizer-landing-cta-signup' in hero, enabled)
                contact = response.text.split('id="organizer-quote"', 1)[1].split("</section>", 1)[0]
                self.assertIn('id="organizer-quote-form"', contact)
                signup_link = f'href="{ACCOUNT}/inscription"'
                if enabled:
                    self.assertIn(signup_link, hero)
                    self.assertIn(f'href="{ACCOUNT}/connexion">Se connecter', hero)
                    self.assertNotIn('organizer-landing-nav', response.text)
                    self.assertIn("explorez gratuitement votre parcours en 3D", hero)
                    self.assertEqual(self.client.get(f"{ACCOUNT}/inscription").status_code, 200)
                else:
                    self.assertNotIn(signup_link, response.text)

    def test_preview_requires_organizer_session_even_with_runner_login(self):
        with patch.object(main, "_get_session_user_id", return_value=2):
            response = self.client.get(PREVIEW)
        self.assertEqual(response.status_code, 303)
        self.assertEqual(response.headers["location"], f"{ACCOUNT}/connexion")
        self.assertNotIn('id="organizer-gpx"', response.text)
        self.assertEqual(self.client.get(f"{STUDIO}/atelier-assets/gps-3d-organizer.js").status_code, 403)
        with patch.object(settings, "ORGANIZER_ACCOUNTS_ENABLED", False):
            self.assertEqual(self.client.get(PREVIEW).status_code, 404)

    def test_account_lifecycle_is_independent_of_runner(self):
        with self.session.begin() as db:
            db.add(User(id=9, email=self.email, password_hash="runner-hash"))
        self.assertIn("Créer mon compte", self.client.get(STUDIO).text)
        verification = self.signup()
        self.assertEqual(self.login().status_code, 403)
        wrong = "000000" if verification != "000000" else "111111"
        self.assertEqual(self.verify(wrong).status_code, 400)
        verified = self.verify(verification)
        self.assertEqual(verified.status_code, 303)
        self.assertEqual(verified.headers["location"], PREVIEW)
        self.assertIn("HttpOnly", verified.headers["set-cookie"])
        self.assertEqual(self.client.get(PREVIEW).status_code, 200)
        self.assertEqual(self.verify(verification).status_code, 400)
        self.client.cookies.clear()
        login = self.login()
        self.assertEqual(login.headers["location"], PREVIEW)
        self.assertIn("HttpOnly", login.headers["set-cookie"])
        self.assertIn("Secure", login.headers["set-cookie"])
        self.assertEqual(self.client.get(STUDIO).headers["location"], PREVIEW)
        with patch.object(main, "_get_session_user_id", return_value=1), patch.object(main, "dotenv_values", return_value={}):
            owner_workshop = self.client.get(STUDIO)
        self.assertEqual(owner_workshop.status_code, 200)
        self.assertIn('id="organizer-submit"', owner_workshop.text)
        self.assertNotIn('id="organizer-send-form"', owner_workshop.text)
        self.assertIn(f'href="{STUDIO}/render"', owner_workshop.text)
        with patch.multiple(settings, GOOGLE_MAPS_API_KEY="test-browser-key",
                            TURNSTILE_SITE_KEY="test-site-key", TURNSTILE_SECRET_KEY="test-secret"):
            preview = self.client.get(PREVIEW)
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.headers["cache-control"], "private, no-store")
        self.assertIn('id="organizer-gpx"', preview.text)
        for step in range(1, 10):
            self.assertIn(f'data-step="{step}"', preview.text)
        self.assertNotIn('data-step="10"', preview.text)
        for control in ("organizer-profile-enabled", "organizer-confirm-title", "organizer-play"):
            self.assertIn(f'id="{control}"', preview.text)
        self.assertEqual(preview.text.count('id="organizer-send-form"'), 1)
        last_step = preview.text.split('data-step="9"', 1)[1].split('</aside>', 1)[0]
        self.assertIn('id="organizer-send-form"', last_step.split('id="organizer-preview-play"', 1)[1])
        self.assertNotIn('id="organizer-quote-form"', preview.text)
        self.assertNotIn('challenges.cloudflare.com', preview.text)
        self.assertNotIn('id="organizer-submit"', preview.text)
        nav = preview.text.split('<nav ', 1)[1].split("</nav>", 1)[0]
        self.assertIn(f'href="{PREVIEW}" aria-current="page">Ma cartographie', nav)
        self.assertIn(f'href="{ACCOUNT}/profil">Mon compte', nav)
        self.assertEqual(nav.count("<a "), 2)
        self.assertIn(f'action="{ACCOUNT}/deconnexion"', nav)
        self.assertIn("Se déconnecter", nav)
        header = preview.text.split('<header class=', 1)[1].split("</header>", 1)[0]
        self.assertIn("running-data-plan-logo-horizontal.png", header)
        self.assertIn('aria-label="Espace organisateurs"', header)
        self.assertNotIn('href="/logout"', header)
        self.assertNotIn('href="/ui/user/', header)
        self.assertNotIn("/organizer-assets/", preview.text)
        self.assertNotIn(f"{STUDIO}/render", preview.text)
        assets = f"{STUDIO}/atelier-assets"
        wizard = self.client.get(f"{assets}/gps-3d-organizer.js")
        self.assertEqual(wizard.status_code, 200)
        self.assertEqual(wizard.headers["cache-control"], "private, no-store")
        self.assertNotIn("__gps3dRenderFrame", wizard.text)
        self.assertEqual(self.client.get(f"{assets}/gps-3d-organizer-tri.js").status_code, 200)
        for script in ("gps-3d-organizer-admin.js", "gps-3d-organizer-record.js"):
            self.assertEqual(self.client.get(f"{assets}/{script}").status_code, 404)
        with patch.object(settings, "GOOGLE_MAPS_API_KEY", None):
            self.assertIn("la clé Google Maps du site n’est pas configurée", self.client.get(PREVIEW).text)
        admin = self.client.get("/ui?view=organizers")
        self.assertEqual(admin.status_code, 302)
        self.assertNotIn(self.email, admin.text)
        self.assertEqual(self.client.get("/ui/user/9/profile").status_code, 302)
        self.assertEqual(self.client.get(f"{STUDIO}/render").status_code, 403)
        self.assertEqual(self.client.post(f"{STUDIO}/submit", json={}).status_code, 403)
        for script in ("gps-3d-organizer.js", "gps-3d-organizer-admin.js"):
            self.assertEqual(self.client.get(f"/ui/gps-3d-studio/organizer-assets/{script}").status_code, 403)
        self.assertEqual(self.post("profil", csrf="invalid", name="Camille").status_code, 403)
        self.assertEqual(self.post("profil", name="Camille", phone="123").status_code, 400)
        saved = self.post("profil", name="Camille", race="Trail du lac", website="https://example.test",
                          race_date="2027-06-03", phone="06 12 34 56 78")
        self.assertIn("Profil enregistré", saved.text)
        profile = self.client.get(f"{ACCOUNT}/profil").text
        self.assertIn("Trail du lac", profile)
        self.assertIn('value="06 12 34 56 78"', profile)
        self.assertIn(f'href="{PREVIEW}">Ma cartographie', profile)
        self.assertIn(f'href="{ACCOUNT}/profil" aria-current="page">Mon compte', profile)
        self.assertIn("organizer-site-header", profile)
        csrf = self.csrf("profil")
        self.assertEqual(self.post("suppression", csrf=csrf, password="incorrect", terms="true").status_code, 400)
        self.assertEqual(self.post("suppression", csrf=csrf, password=self.password, terms="true").status_code, 303)
        self.assertEqual(self.client.get(f"{ACCOUNT}/profil").status_code, 303)
        self.assertEqual(self.client.get(PREVIEW).headers["location"], f"{ACCOUNT}/connexion")
        self.assertEqual(self.client.get(f"{assets}/gps-3d-organizer.js").status_code, 403)
        with self.session() as db:
            self.assertIsNone(db.query(OrganizerAccount).first())
            self.assertIsNone(db.query(OrganizerSession).first())
            self.assertEqual(db.get(User, 9).password_hash, "runner-hash")

    def test_reset_invalidates_previous_sessions_and_cannot_be_reused(self):
        self.assertEqual(self.verify(self.signup()).status_code, 303)
        old_cookie = self.client.cookies.get(COOKIE)
        self.post("oubli", email=self.email)
        token = self.mail_link()
        new = "Nouveau mot de passe 2027"
        data = {"token": token, "password": new, "confirmation": new}
        self.assertIn("anciennes sessions ne sont plus valides", self.post("reinitialisation", **data).text)
        self.assertEqual(self.post("reinitialisation", **data).status_code, 400)
        self.assertEqual(self.client.get(f"{ACCOUNT}/profil").status_code, 303)
        self.assertEqual(self.login().status_code, 400)
        self.assertEqual(self.login(new).status_code, 303)
        self.assertNotEqual(self.client.cookies.get(COOKIE), old_cookie)
        self.assertEqual(self.post("deconnexion", csrf=self.csrf("profil")).status_code, 303)
        self.assertEqual(self.client.get(f"{ACCOUNT}/profil").status_code, 303)
        self.assertEqual(self.client.get(PREVIEW).headers["location"], f"{ACCOUNT}/connexion")

    def test_public_assets_and_feature_flag(self):
        for name in ("gps-3d-organizer.js", "gps-3d-organizer-admin.js", "gps-3d-organizer-tri.js"):
            self.assertEqual(self.client.get(f"/static/js/{name}").status_code, 404)
            self.assertEqual(self.client.get(f"/ui/gps-3d-studio/organizer-assets/{name}").status_code, 403)
        self.assertEqual(self.client.get("/static/js/gps-3d-organizer-quote.js").status_code, 200)
        with patch.object(main, "_get_session_user_id", return_value=1):
            response = self.client.get("/ui/gps-3d-studio/organizer-assets/gps-3d-organizer.js")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.headers["cache-control"], "private, no-store")
            self.assertIn("gps-3d-organizer-tri.js", response.text)
        with patch.object(settings, "ORGANIZER_ACCOUNTS_ENABLED", False):
            self.assertEqual(self.client.get(f"{ACCOUNT}/inscription").status_code, 404)
            self.assertNotIn("Créer mon compte", self.client.get(STUDIO).text)

    def test_video_order_requires_phone_and_emails_the_standard_price_and_json_files(self):
        self.assertEqual(self.verify(self.signup()).status_code, 303)
        page = self.client.get(PREVIEW).text
        self.assertIn('id="organizer-send-phone"', page)
        self.assertIn('id="organizer-send-quote"', page)
        self.assertIn('<strong>75 €</strong>', page)
        csrf = re.search(r'data-csrf="([^"]+)"', page)[1]
        project = {"settings": {"schema": "gps-3d-organizer/settings", "contact": {"email": "spoof@example.test"},
                                "order": {"type": "quote", "priceEUR": 5}},
                   "route": {"schema": "gps-3d-organizer/route", "segments": [{"points": [[45, 6, 1000, 0], [45.1, 6, 1100, 9]]}]},
                   "message": "Format vertical", "quoteRequested": False}
        url = f"{STUDIO}/cartographie/envoyer"
        self.assertEqual(self.client.post(url, json=project).status_code, 403)
        headers = {"X-CSRF-Token": csrf}
        phone = "06 12 34 56 78"
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(main, "GPS_ORGANIZER_EXPORT_DIR", folder), \
                patch.object(main, "_gps_organizer_admin_email", return_value="admin@example.test"), \
                patch.object(main, "_send_email_with_attachments") as send:
            for invalid in (project, {**project, "phone": "123"}, {**project, "phone": phone, "quoteRequested": "false"}):
                self.assertEqual(self.client.post(url, json=invalid, headers=headers).status_code, 400)
            send.assert_not_called()
            response = self.client.post(url, json={**project, "phone": phone}, headers=headers)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertTrue(response.json()["routeSent"])
            names = [call.kwargs["attachments"][0][0] for call in send.call_args_list]
            self.assertTrue(names[0].startswith("parametrage-trail-des-cretes") and names[1].startswith("parcours-"))
            for call in send.call_args_list:
                self.assertEqual(call.kwargs["reply_to"], self.email)
                for text in ("https://cretes.example", "Format vertical", phone, "Commande de la vidéo standard (75 €)"):
                    self.assertIn(text, call.kwargs["body"])
            with open(next(os.path.join(root, f) for root, _, files in os.walk(folder)
                           for f in files if f.startswith("parametrage-")), encoding="utf-8") as handle:
                saved = json.load(handle)
            self.assertEqual(saved["contact"]["email"], self.email)
            self.assertEqual(saved["contact"]["phone"], phone)
            self.assertEqual(saved["event"]["raceName"], "Trail des Crêtes")
            self.assertEqual(saved["order"], {"type": "standard", "priceEUR": 75,
                                             "landscapeRequested": False, "fourKRequested": False})
        self.client.cookies.clear()
        self.assertEqual(self.client.post(url, json=project, headers=headers).status_code, 401)

    def test_video_quote_uses_the_phone_from_the_account(self):
        phone = "+33 6 12 34 56 78"
        self.assertEqual(self.verify(self.signup(phone=phone)).status_code, 303)
        page = self.client.get(PREVIEW).text
        self.assertIn(phone, page)
        self.assertNotIn('id="organizer-send-phone"', page)
        for control in ("organizer-send-race-date", "organizer-send-publish-date",
                        "organizer-send-landscape", "organizer-send-4k"):
            self.assertIn(f'id="{control}"', page)
        csrf = re.search(r'data-csrf="([^"]+)"', page)[1]
        project = {"settings": {}, "route": {"segments": [{"points": [[45, 6, 1000, 0], [45.1, 6, 1100, 9]]}]},
                   "phone": "01 23 45 67 89", "quoteRequested": True, "message": "Pour le logo et la voix off",
                   "raceDate": "2027-06-03", "publishDate": "2027-05-20",
                   "landscapeRequested": True, "fourKRequested": True}
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(main, "GPS_ORGANIZER_EXPORT_DIR", folder), \
                patch.object(main, "_gps_organizer_admin_email", return_value="admin@example.test"), \
                patch.object(main, "_send_email_with_attachments") as send:
            headers = {"X-CSRF-Token": csrf}
            for invalid in ({**project, "raceDate": "2027-02-30"},
                            {**project, "publishDate": "not-a-date"},
                            {**project, "fourKRequested": "false"}):
                self.assertEqual(self.client.post(f"{PREVIEW}/envoyer", json=invalid, headers=headers).status_code, 400)
            send.assert_not_called()
            response = self.client.post(f"{PREVIEW}/envoyer", json=project, headers=headers)
            self.assertEqual(response.status_code, 200, response.text)
            for call in send.call_args_list:
                for text in ("Devis personnalisé", phone, "Pour le logo et la voix off", "03/06/2027", "20/05/2027",
                             "Version 16:9 pour YouTube : oui", "Format 4K (salons, TV, partenaires) : oui"):
                    self.assertIn(text, call.kwargs["body"])
                self.assertNotIn(project["phone"], call.kwargs["body"])
                self.assertNotIn("75 €", call.kwargs["body"])
            settings_attachment = send.call_args_list[0].kwargs["attachments"][0]
            saved = json.loads(settings_attachment[1])
            self.assertEqual(saved["order"], {"type": "quote", "priceEUR": None,
                                             "landscapeRequested": True, "fourKRequested": True})
            self.assertEqual(saved["event"]["raceDate"], project["raceDate"])
            self.assertEqual(saved["event"]["publishDate"], project["publishDate"])

    def test_signup_marks_required_fields(self):
        page = self.client.get(f"{ACCOUNT}/inscription").text
        labels = re.findall(r'<label\b[^>]*>(.*?)</label>', page, re.S)
        for label in labels:
            if re.search(r'\brequired\b', label):
                self.assertIn('class="organizer-required"', label)
        self.assertIn("Champs obligatoires", page)

    def test_code_guessing_is_rate_limited(self):
        code = self.signup()
        wrong = "000000" if code != "000000" else "111111"
        for _ in range(5):
            self.assertEqual(self.verify(wrong).status_code, 400)
        self.assertEqual(self.verify(code).status_code, 429)
        with self.session() as db:
            self.assertIsNone(db.query(OrganizerAccount).one().verified_at)

    def test_expired_link_resend_and_malformed_credentials(self):
        verification = self.signup()
        with self.session.begin() as db:
            db.query(OrganizerAccount).one().verification_expires_at = now() - timedelta(minutes=1)
        self.assertEqual(self.verify(verification).status_code, 400)
        self.assertEqual(self.post("renvoyer", email=self.email).status_code, 200)
        new_code = self.mail_code()
        with self.session() as db:
            self.assertNotIn(new_code, db.query(OrganizerAccount).one().verification_hash)
        if new_code != verification:
            self.assertEqual(self.verify(verification).status_code, 400)
        self.assertEqual(self.verify(new_code).status_code, 303)
        self.client.cookies.clear()
        oversized_password = "this-must-not-appear-" * 10
        response = self.login(oversized_password)
        self.assertEqual(response.status_code, 400)
        self.assertNotIn(oversized_password, response.text)
        self.assertIn("no-store", response.headers["cache-control"])
