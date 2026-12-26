import unittest

from fastapi import HTTPException

import tests.test_env  # noqa: F401

from app.routers.auth_strava import _decode_state, _encode_state


class StravaOAuthStateTests(unittest.TestCase):
    def test_signed_state_is_bound_to_the_session_nonce(self):
        state = _encode_state(42, "/ui/user/42/profile", "session-nonce")
        self.assertEqual(
            _decode_state(state, "session-nonce"),
            (42, "/ui/user/42/profile"),
        )

        with self.assertRaises(HTTPException) as error:
            _decode_state(state, "different-session")
        self.assertEqual(error.exception.status_code, 400)

    def test_external_redirect_is_removed_from_signed_state(self):
        state = _encode_state(42, "//example.com/steal", "session-nonce")
        self.assertEqual(_decode_state(state, "session-nonce"), (42, None))


class StravaOAuthFlowTests(unittest.TestCase):
    def setUp(self):
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, Mock, patch
        from fastapi import FastAPI, Request
        from fastapi.testclient import TestClient
        from starlette.middleware.sessions import SessionMiddleware
        from app.routers import auth_strava

        self.module = auth_strava
        app = FastAPI()
        app.add_middleware(SessionMiddleware, secret_key="isolated-strava-flow-test", same_site="lax", https_only=True)
        app.include_router(auth_strava.router)

        @app.get("/test/login/{user_id}")
        def login(request: Request, user_id: int):
            request.session["user_id"] = user_id
            return {"ok": True}

        @app.get("/test/session")
        def session(request: Request):
            return dict(request.session)

        @app.get("/test/legacy/{nonce}")
        def legacy(request: Request, nonce: str):
            request.session["strava_oauth_nonce"] = nonce
            return {"ok": True}

        self.client = TestClient(app, base_url="https://app.example.test")
        self.addCleanup(self.client.close)
        self.strava = Mock()
        self.strava._prepare_athlete_replacement = AsyncMock()
        self.strava.exchange_code_payload = AsyncMock(return_value={
            "access_token": "synthetic-access", "refresh_token": "synthetic-refresh",
            "expires_at": 0, "athlete": {},
        })
        for target, replacement in (
            ("settings", SimpleNamespace(STRAVA_CLIENT_ID="test-client", STRAVA_REDIRECT_URI="https://app.example.test/auth/callback")),
            ("StravaClient", Mock(return_value=self.strava)),
            ("SessionLocal", Mock(return_value=Mock())),
        ):
            patcher = patch.object(auth_strava, target, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.client.get("/test/login/42")

    def start(self):
        from urllib.parse import parse_qs, urlsplit
        response = self.client.get("/auth/strava?user_id=42&next=/ui/user/42/profile", follow_redirects=False)
        self.assertEqual(response.status_code, 307)
        self.assertEqual(response.headers["cache-control"], "no-store")
        return parse_qs(urlsplit(response.headers["location"]).query)["state"][0]

    def callback(self, state):
        return self.client.get("/auth/callback", params={"state": state, "code": "synthetic-code"}, follow_redirects=False)

    def test_two_recent_attempts_can_complete_without_replacing_each_other(self):
        first, second = self.start(), self.start()
        response = self.callback(first)
        self.assertEqual(response.status_code, 307)
        self.assertEqual(response.headers["location"], "/ui/user/42/profile")
        self.assertEqual(len(self.client.get("/test/session").json()["strava_oauth_nonces"]), 1)
        response = self.callback(second)
        self.assertEqual(response.status_code, 307)
        self.assertNotIn("strava_oauth_nonces", self.client.get("/test/session").json())
        self.assertEqual(self.strava.exchange_code_payload.await_count, 2)

    def test_failed_return_preserves_the_valid_pending_connection(self):
        state = self.start()
        invalid = self.callback("invalid-state")
        self.assertEqual(invalid.status_code, 400)
        self.assertIn("Reprendre la connexion Strava", invalid.text)
        self.strava.exchange_code_payload.assert_not_awaited()
        self.assertEqual(self.callback(state).status_code, 307)
        replay = self.callback(state)
        self.assertEqual(replay.status_code, 400)
        self.assertEqual(self.strava.exchange_code_payload.await_count, 1)

    def test_missing_browser_session_returns_a_recovery_page_without_exchanging_the_code(self):
        state = self.start()
        self.client.cookies.clear()
        response = self.callback(state)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertIn("La session n’a pas été retrouvée", response.text)
        self.assertIn("Me reconnecter à Running Data Plan", response.text)
        self.assertNotIn('href="/auth/strava?', response.text)
        self.strava.exchange_code_payload.assert_not_awaited()

    def test_expiration_still_rejects_the_return_and_explains_the_strava_signup_case(self):
        from unittest.mock import patch
        from itsdangerous import SignatureExpired
        state = self.start()
        with patch.object(self.module._STATE_SERIALIZER, "loads", side_effect=SignatureExpired("expired")) as loader:
            response = self.callback(state)
        loader.assert_called_once_with(state, max_age=600)
        self.assertEqual(response.status_code, 400)
        self.assertIn("expiré après 10 minutes", response.text)
        self.assertIn("créer ton compte Strava", response.text)
        self.strava.exchange_code_payload.assert_not_awaited()
        self.assertEqual(self.callback(state).status_code, 307)

    def test_a_return_cannot_be_associated_with_another_logged_in_account(self):
        state = self.start()
        self.client.get("/test/login/43")
        response = self.callback(state)
        self.assertEqual(response.status_code, 403)
        self.strava.exchange_code_payload.assert_not_awaited()

    def test_old_pending_session_nonces_remain_compatible(self):
        self.client.get("/test/legacy/legacy-nonce")
        state = self.module._encode_state(42, "/ui/user/42/profile", "legacy-nonce")
        self.assertEqual(self.callback(state).status_code, 307)
        self.assertNotIn("strava_oauth_nonce", self.client.get("/test/session").json())

    def test_only_the_five_most_recent_attempts_are_retained(self):
        states = [self.start() for _ in range(6)]
        self.assertEqual(len(self.client.get("/test/session").json()["strava_oauth_nonces"]), 5)
        self.assertEqual(self.callback(states[0]).status_code, 400)
        self.strava.exchange_code_payload.assert_not_awaited()
        self.assertEqual(self.callback(states[-1]).status_code, 307)

    def test_recovery_logs_do_not_include_the_returned_state_or_authorization_code(self):
        state = self.start()
        self.client.cookies.clear()
        with self.assertLogs(self.module.logger, level="WARNING") as logs:
            self.callback(state)
        message = "\n".join(logs.output)
        self.assertIn("reason=missing_session", message)
        self.assertNotIn(state, message)
        self.assertNotIn("synthetic-code", message)

    def test_reported_render_callback_domain_mismatch_is_detected_before_redirecting(self):
        from unittest.mock import patch
        public = "https://www.runningdataplan.com"
        self.client.get(public + "/test/login/42")
        with patch.object(self.module.settings, "APP_BASE_URL", public, create=True), patch.object(
            self.module.settings, "STRAVA_REDIRECT_URI", "https://strava-glucosev2.onrender.com/auth/callback"
        ):
            response = self.client.get(public + "/auth/strava?user_id=42", follow_redirects=False)
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("location", response.headers)
        self.assertIn("même domaine que le site", response.text)
        self.assertNotIn('href="/auth/strava?', response.text)
        self.assertNotIn("strava_oauth_nonce", self.client.get(public + "/test/session").json())
        self.strava.exchange_code_payload.assert_not_awaited()

    def test_matching_public_callback_domain_completes_with_the_original_session(self):
        from unittest.mock import patch
        from urllib.parse import parse_qs, urlsplit
        public = "https://www.runningdataplan.com"
        self.client.get(public + "/test/login/42")
        with patch.object(self.module.settings, "APP_BASE_URL", public, create=True), patch.object(
            self.module.settings, "STRAVA_REDIRECT_URI", public + "/auth/callback"
        ):
            start = self.client.get(public + "/auth/strava?user_id=42", follow_redirects=False)
            self.assertEqual(start.status_code, 307)
            query = parse_qs(urlsplit(start.headers["location"]).query)
            self.assertEqual(query["redirect_uri"], [public + "/auth/callback"])
            response = self.client.get(public + "/auth/callback", params={"state": query["state"][0], "code": "synthetic-code"}, follow_redirects=False)
        self.assertEqual(response.status_code, 200)
        self.strava.exchange_code_payload.assert_awaited_once_with("synthetic-code")


if __name__ == "__main__":
    unittest.main()
