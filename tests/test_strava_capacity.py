"""Capacity accounting, exports and OAuth integration in isolated memory DBs."""
import asyncio
import csv
import io
import json
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

import tests.test_env  # noqa: F401
from app import models
from app.database import Base
from app.strava_capacity import (
    add_event, build_report, event_effects, export_csv, initialize_history, oauth_failure_reason,
)


NOW = datetime(2026, 12, 26, 18)
START = datetime(2026, 11, 27)


def request(session=None, query=b"", path="/admin/strava-capacity", method="GET"):
    return Request({"type": "http", "http_version": "1.1", "method": method, "scheme": "http",
                    "server": ("testserver", 80), "client": ("testclient", 50000), "root_path": "",
                    "path": path, "raw_path": path.encode(), "query_string": query,
                    "headers": [], "session": {} if session is None else session})


class CapacityFixture(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.addCleanup(self.engine.dispose)

    def inventory(self, count=2):
        with self.factory.begin() as db:
            db.add_all([models.User(id=i, email=f"private-{i}@example.test", password_hash="private-password",
                                    first_name="Private name", created_at=datetime(2026, 8, 1))
                        for i in range(1, count + 1)])
            db.add_all([models.StravaToken(user_id=i, athlete_id=i, access_token="private-access-secret",
                                          refresh_token="private-refresh-secret", expires_at=1,
                                          created_at=datetime(2026, 8, 2)) for i in range(1, count + 1)])

    def baseline(self, count=2, at=START):
        with self.factory.begin() as db:
            db.add(models.StravaCapacityCheckpoint(observed_at=at, metric="connected_athletes", count=count,
                                                   capacity=999, source="local_inventory", quality="measured",
                                                   precision="instant", deduplication_key="instrumentation-start"))


class CapacityDatabaseTests(CapacityFixture):
    def test_intraday_capacity_is_seen_even_when_close_returns_to_994(self):
        self.inventory(994)
        self.baseline(994)
        day = datetime(2026, 12, 15)
        with self.factory.begin() as db:
            for i in range(5):
                add_event(db, event_type="connected", source="oauth", athlete_id=1001 + i,
                          occurred_at=day + timedelta(hours=10, minutes=i))
                add_event(db, event_type="disconnected" if i < 3 else "webhook_deauthorized",
                          source="user" if i < 3 else "webhook", athlete_id=1001 + i,
                          occurred_at=day + timedelta(hours=14, minutes=i))
            add_event(db, event_type="webhook_deauthorized", source="webhook", athlete_id=1001,
                      occurred_at=day + timedelta(hours=14, minutes=10))
        with self.factory() as db:
            report = build_report(db, days=30, now=NOW)
        row = next(r for r in report["daily"] if r["date"] == "2026-12-15")
        self.assertEqual(row["stock_close"], 994)
        self.assertEqual(row["observed_peak"], 999)
        self.assertEqual((row["connections"], row["disconnections"]), (5, 5))
        self.assertEqual((row["user_disconnects"], row["webhook_deauthorizations"]), (3, 2))
        self.assertEqual(report["totals"]["days_at_capacity"], 1)
        self.assertEqual(report["totals"]["days_above_990"], 30)
        self.assertEqual(report["totals"]["net_growth"], 0)
        self.assertTrue(report["coverage_complete"])
        self.assertEqual(sum(r["connections"] for r in report["weekly"]), 5)

    def test_replay_orders_late_webhooks_and_ignores_duplicate_and_refresh_signals(self):
        def ev(id, kind, hour, quality="measured", reason=None):
            return SimpleNamespace(id=id, athlete_id=7, event_type=kind, occurred_at=START + timedelta(hours=hour),
                                   quality=quality, reason_code=reason)
        events = [ev(4, "connected", 4), ev(1, "connected", 1), ev(3, "webhook_deauthorized", 2),
                  ev(2, "disconnected", 2), ev(5, "connected", 5), ev(6, "local_authorization_lost", 6)]
        self.assertEqual([d for _, d in event_effects(events)], [1, -1, 0, 1, 0, 0])
        self.assertEqual(event_effects([ev(1, "connected", 1, reason="reauthorized")])[0][1], 0)

    def test_positive_growth_and_repeated_authorization_count_one_entry(self):
        self.inventory(2)
        self.baseline(1)
        with self.factory.begin() as db:
            add_event(db, event_type="connected", source="oauth", athlete_id=2, occurred_at=START + timedelta(days=1))
            add_event(db, event_type="connected", source="oauth", athlete_id=2, occurred_at=START + timedelta(days=2))
        with self.factory() as db:
            report = build_report(db, days=30, now=NOW)
        self.assertEqual(report["totals"]["connections"], 1)
        self.assertEqual(report["totals"]["net_growth"], 1)
        self.assertEqual(report["daily"][0]["stock_close"], 1)
        self.assertEqual(report["daily"][-1]["stock_close"], 2)

    def test_webhook_before_revoke_response_is_still_one_voluntary_departure(self):
        self.inventory(1)
        self.baseline(2)
        with self.factory.begin() as db:
            add_event(db, event_type="webhook_deauthorized", source="webhook", athlete_id=2,
                      occurred_at=START + timedelta(days=1, hours=12))
            add_event(db, event_type="disconnected", source="user", athlete_id=2,
                      occurred_at=START + timedelta(days=1, hours=12, seconds=2))
        with self.factory() as db:
            report = build_report(db, days=30, now=NOW)
        self.assertEqual(report["totals"]["disconnections"], 1)
        self.assertEqual(report["totals"]["user_disconnects"], 1)
        self.assertEqual(report["totals"]["webhook_deauthorizations"], 0)

    def test_utc_boundary_week_buckets_and_strict_990_threshold(self):
        self.inventory(990)
        self.baseline(990)
        with self.factory.begin() as db:
            add_event(db, event_type="connected", source="oauth", athlete_id=1001,
                      occurred_at=datetime(2026, 12, 14, 1, tzinfo=timezone(timedelta(hours=1))))
            add_event(db, event_type="disconnected", source="user", athlete_id=1001,
                      occurred_at=datetime(2026, 12, 14, 23, 59))
        with self.factory() as db:
            report = build_report(db, days=30, now=NOW)
        sunday = next(r for r in report["daily"] if r["date"] == "2026-12-13")
        monday = next(r for r in report["daily"] if r["date"] == "2026-12-14")
        self.assertEqual(sunday["connections"], 0)
        self.assertEqual((monday["connections"], monday["disconnections"], monday["stock_close"]), (1, 1, 990))
        self.assertEqual(report["totals"]["days_above_990"], 1)
        week = next(r for r in report["weekly"] if r["week_start"] == "2026-12-14")
        self.assertEqual((week["connections"], week["disconnections"]), (1, 1))

    def test_backfill_is_additive_idempotent_and_does_not_infer_connection_from_signup(self):
        self.inventory(1)
        with self.factory.begin() as db:
            db.add(models.User(id=2, email="never-connected@example.test", password_hash="unused", created_at=START))
            db.add(models.ConnectionDailySnapshot(snapshot_date=START.date(), recorded_at=START,
                                                  strava_users=1, cgm_users=987654, dexcom_users=123456))
            db.add(models.StravaWebhookEvent(event_key="old-event", subscription_id=1, object_type="athlete",
                                            object_id=8, owner_id=8, aspect_type="update",
                                            event_time=int(START.replace(tzinfo=timezone.utc).timestamp()),
                                            athlete_authorized=False, received_at=START, expires_at=START + timedelta(days=14)))
            db.add(models.StravaCleanupRun(athlete_id=8, reason="deauthorization", mode="pending", started_at=START))
        with self.factory.begin() as db:
            self.assertEqual(initialize_history(db, now=NOW), 2)
            self.assertEqual(initialize_history(db, now=NOW + timedelta(days=1)), 0)
            self.assertEqual(db.query(models.StravaCapacityCheckpoint).filter_by(metric="connected_athletes").count(), 2)
            self.assertEqual(db.query(models.StravaCapacityCheckpoint).filter_by(metric="revocation_protections").count(), 1)
            self.assertEqual(db.query(models.StravaToken).count(), 1)
            self.assertEqual(db.query(models.User).count(), 2)
            self.assertIsNone(db.query(models.StravaConnectionEvent).filter_by(user_id=2).first())
            report = build_report(db, days=90, now=NOW)
        self.assertFalse(report["coverage_complete"])
        self.assertIsNone(report["totals"]["net_growth"])
        self.assertEqual(report["totals"]["fully_covered_days"], 0)
        self.assertEqual(report["totals"]["registered_without_strava"], 1)
        self.assertEqual(report["totals"]["reconstructed_connections"], 0)  # August lies outside 90 days.

    def test_failures_are_distinct_users_not_signups_and_no_return_is_unknown(self):
        self.inventory(2)
        self.baseline()
        with self.factory.begin() as db:
            for number, user_id in enumerate((1, 1, 2, None)):
                add_event(db, event_type="oauth_failed", source="oauth", reason_code="capacity_reached",
                          user_id=user_id, occurred_at=NOW - timedelta(hours=1), deduplication_key=f"oauth-failed:{number}")
            add_event(db, event_type="oauth_started", source="oauth", user_id=1,
                      occurred_at=NOW - timedelta(hours=1), deduplication_key="oauth-start:0")
            add_event(db, event_type="oauth_started", source="oauth", user_id=1,
                      occurred_at=NOW - timedelta(hours=1), deduplication_key="oauth-start:abandoned")
            add_event(db, event_type="oauth_started", source="oauth", user_id=1,
                      occurred_at=NOW - timedelta(minutes=5), deduplication_key="oauth-start:pending")
        with self.factory() as db:
            report = build_report(db, days=30, now=NOW, webhooks_available=False)
        t = report["totals"]
        self.assertEqual((t["capacity_failure_attempts"], t["capacity_failure_users"], t["capacity_failures_without_user"]), (4, 2, 1))
        self.assertEqual(t["oauth_attempts_without_return"], 1)
        self.assertFalse(report["coverage_complete"])
        self.assertIsNone(t["net_growth"])

    def test_existing_connection_date_can_predate_a_recreated_token(self):
        self.inventory(1)
        with self.factory.begin() as db:
            db.query(models.StravaToken).update({models.StravaToken.created_at: START})
            db.add(models.StravaConnectionState(user_id=1, athlete_id=1, connected_at=datetime(2026, 10, 15),
                                                connection_status="connected"))
        with self.factory.begin() as db:
            initialize_history(db, now=NOW)
            event = db.query(models.StravaConnectionEvent).one()
            self.assertEqual(event.source, "state_date")
            self.assertEqual(event.occurred_at, datetime(2026, 10, 15))
            self.assertEqual(event.quality, "reconstructed")
            report = build_report(db, days=90, now=NOW)
        self.assertEqual(report["totals"]["reconstructed_connections"], 1)
        self.assertEqual(report["totals"]["connections"], 0)
        self.assertIsNone(report["totals"]["net_growth"])

    def test_json_and_csv_only_export_aggregates_with_quality_and_unknowns(self):
        self.inventory()
        with self.factory.begin() as db:
            initialize_history(db, now=NOW)
        with self.factory() as db:
            report = build_report(db, days=180, now=NOW)
        encoded = json.dumps(report)
        csv_text = export_csv(report)
        for secret in ("private-1@example.test", "Private name", "private-access-secret", "private-refresh-secret",
                       "private-password", "glucose", "mgdl", "glycem", "987654"):
            self.assertNotIn(secret, encoded + csv_text)
        def check(value):
            if isinstance(value, dict):
                for key, child in value.items():
                    self.assertNotIn(key, {"user_id", "athlete_id", "email", "access_token", "refresh_token", "event_key", "id"})
                    check(child)
            elif isinstance(value, list):
                for child in value:
                    check(child)
        check(report)
        rows = list(csv.DictReader(io.StringIO(csv_text)))
        unknown = next(row for row in rows if row["record_type"] == "summary" and row["metric"] == "net_growth")
        self.assertEqual(unknown["value"], "")
        self.assertEqual(len([r for r in rows if r["record_type"] == "daily"]), 180)
        self.assertIn('"net_growth": null', encoded)

    def test_no_baseline_has_unknown_stock_and_invalid_period_is_rejected(self):
        with self.factory() as db:
            report = build_report(db, days=30, now=NOW)
            with self.assertRaises(ValueError):
                build_report(db, days=7, now=NOW)
        self.assertTrue(all(r["stock_close"] is None for r in report["daily"]))
        self.assertIsNone(report["totals"]["observed_peak"])

    def test_reported_real_figures_stay_declared_and_do_not_replace_local_stock(self):
        self.inventory(1)
        with self.factory.begin() as db:
            initialize_history(db, now=NOW)
            for key, at, metric, count, precision in (
                ("august", datetime(2026, 8, 1), "connected_athletes", 744, "month"),
                ("november", datetime(2026, 11, 1), "registrations", 32, "month"),
                ("today", NOW, "connected_athletes", 994, "day"),
            ):
                db.add(models.StravaCapacityCheckpoint(observed_at=at, metric=metric, count=count, capacity=999,
                                                       source="manual", quality="declared", precision=precision,
                                                       deduplication_key=key))
        with self.factory() as db:
            report = build_report(db, days=90, now=NOW)
        text = report["summary_text"]
        self.assertEqual(report["totals"]["current_connected"], 1)
        self.assertIsNone(report["totals"]["net_growth"])
        for expected in ("+250 athletes (+33.6%)", "994/999 (99.5%)", "32 account registrations", "outside the selected period", "declared, not independently verified"):
            self.assertIn(expected, text)

    def test_admin_page_exports_and_csrf_are_guarded(self):
        from app import main
        self.inventory()
        with self.factory.begin() as db:
            initialize_history(db)
        with patch.object(main, "SessionLocal", self.factory):
            for session in ({}, {"user_id": 2}):
                self.assertEqual(main.admin_strava_capacity(request(session)).status_code, 302)
                self.assertEqual(main.admin_strava_capacity_export(request(session)).status_code, 302)
                self.assertEqual(main.admin_strava_capacity_backfill(request(session), csrf_token="").status_code, 302)
            session = {"user_id": 1}
            page = main.admin_strava_capacity(request(session, b"days=180"))
            self.assertEqual(page.status_code, 200)
            self.assertIn("Capacité Strava".encode(), page.body)
            self.assertIn(b"Stock jour par jour", page.body)
            self.assertNotIn(b"private-access-secret", page.body)
            self.assertNotIn(b"private-1@example.test", page.body)
            overview = main.ui_home(request(session, b"view=overview&days=7", path="/ui"))
            self.assertIn(b"view=strava-capacity&amp;days=90", overview.body)
            for kind, content_type in (("json", "application/json"), ("csv", "text/csv"), ("txt", "text/plain")):
                response = main.admin_strava_capacity_export(request(session, f"days=30&format={kind}".encode()))
                self.assertEqual(response.status_code, 200)
                self.assertIn(content_type, response.headers["content-type"])
                self.assertIn("no-store", response.headers["cache-control"])
                self.assertIn("attachment", response.headers["content-disposition"])
            with self.assertRaises(HTTPException):
                main.admin_strava_capacity_backfill(request(session), csrf_token="bad")
            with self.assertRaises(HTTPException):
                main.admin_strava_capacity_export(request(session, b"days=7"))
            with self.assertRaises(HTTPException):
                main.admin_strava_capacity_export(request(session, b"format=html"))
            main.admin_strava_capacity_checkpoint(request(session), csrf_token=session["strava_capacity_csrf"],
                                                  count=744, observation_date="2026-08", metric="connected_athletes", precision="month")
            main.admin_strava_capacity_checkpoint(request(session), csrf_token=session["strava_capacity_csrf"],
                                                  count=744, observation_date="2026-08", metric="connected_athletes", precision="month")
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaCapacityCheckpoint).filter_by(source="manual").count(), 1)


class OAuthErrorClassificationTests(unittest.TestCase):
    def test_only_explicit_capacity_reason_counts(self):
        self.assertEqual(oauth_failure_reason("athlete_capacity_exceeded"), "capacity_reached")
        self.assertEqual(oauth_failure_reason(payload={"message": "Limit of connected athletes exceeded"}, status=403), "capacity_reached")
        self.assertEqual(oauth_failure_reason("access_denied"), "access_denied")
        self.assertEqual(oauth_failure_reason(status=403), "provider_error")
        self.assertEqual(oauth_failure_reason(payload={"message": "API rate limit exceeded"}, status=429), "rate_limited")
        self.assertEqual(oauth_failure_reason("private-secret=foo"), "provider_error")


class CapacityOAuthIntegrationTests(CapacityFixture):
    def setUp(self):
        super().setUp()
        from app.routers import auth_strava
        self.module = auth_strava
        self.inventory(1)
        app = FastAPI()
        app.add_middleware(SessionMiddleware, secret_key="test-only-capacity-key")
        app.include_router(auth_strava.router)

        @app.get("/test/login")
        def login(request: Request):
            request.session["user_id"] = 1
            return {"ok": True}

        self.client = TestClient(app, base_url="http://testserver")
        self.addCleanup(self.client.close)
        self.client.get("/test/login")
        self.stack = []
        for target, value in (("SessionLocal", self.factory),
                              ("settings", SimpleNamespace(STRAVA_REDIRECT_URI="http://testserver/auth/callback", STRAVA_CLIENT_ID="test"))):
            patcher = patch.object(auth_strava, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def start_oauth(self):
        response = self.client.get("/auth/strava?user_id=1", follow_redirects=False)
        return parse_qs(urlsplit(response.headers["location"]).query)["state"][0]

    def test_callback_capacity_failure_is_saved_without_provider_payload(self):
        state = self.start_oauth()
        response = self.client.get("/auth/callback", params={"state": state, "error": "athlete_capacity_exceeded",
                                                              "error_description": "private-access-secret"})
        self.assertEqual(response.status_code, 400)
        self.assertIn("text/html", response.headers["content-type"])
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertIn("Limite de connexions Strava atteinte", response.text)
        self.assertIn("nombre maximum d’athlètes", response.text)
        self.assertIn("Le développement de Running Data Plan se poursuit", response.text)
        self.assertIn("demande d’augmentation de capacité auprès de Strava", response.text)
        self.assertIn("Ton compte Running Data Plan reste conservé", response.text)
        self.assertIn('href="/ui/user/1/profile"', response.text)
        self.assertNotIn("même navigateur", response.text)
        self.assertNotIn("Recommencer la connexion Strava", response.text)
        self.assertNotIn("private-access-secret", response.text)
        with self.factory() as db:
            events = db.query(models.StravaConnectionEvent).all()
            self.assertEqual(len(events), 2)
            self.assertEqual(events[-1].reason_code, "capacity_reached")
            self.assertEqual(events[-1].user_id, 1)
            self.assertIsNone(events[-1].athlete_id)
            self.assertNotIn("private-access-secret", repr([vars(e) for e in events]))
        replay = self.client.get("/auth/callback", params={"state": state, "error": "athlete_capacity_exceeded"})
        self.assertEqual(replay.status_code, 400)
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(reason_code="capacity_reached").count(), 1)

    def test_token_exchange_failure_keeps_safe_reason_and_http_status(self):
        state = self.start_oauth()
        provider_response = httpx.Response(403, request=httpx.Request("POST", "https://www.strava.com/oauth/token"),
                                           json={"message": "Limit of connected athletes exceeded", "access_token": "private-access-secret"})
        error = httpx.HTTPStatusError("private-refresh-secret", request=provider_response.request, response=provider_response)
        with patch.object(self.module.StravaClient, "exchange_code_payload", AsyncMock(side_effect=error)):
            response = self.client.get("/auth/callback", params={"state": state, "code": "private-code"})
        self.assertEqual(response.status_code, 400)
        self.assertIn("text/html", response.headers["content-type"])
        self.assertIn("Limite de connexions Strava atteinte", response.text)
        self.assertIn("demande d’augmentation de capacité auprès de Strava", response.text)
        with self.factory() as db:
            failure = db.query(models.StravaConnectionEvent).filter_by(event_type="oauth_failed").one()
            self.assertEqual((failure.reason_code, failure.http_status), ("capacity_reached", 403))
        self.assertNotIn("private-code", response.text)

    def test_generic_refusal_and_generic_403_do_not_claim_capacity_was_reached(self):
        state = self.start_oauth()
        response = self.client.get("/auth/callback", params={"state": state, "error": "access_denied"})
        self.assertEqual(response.status_code, 400)
        self.assertNotIn("Limite de connexions Strava atteinte", response.text)
        self.assertIn("access_denied", response.text)
        state = self.start_oauth()
        provider_response = httpx.Response(403, request=httpx.Request("POST", "https://www.strava.com/oauth/token"),
                                           json={"message": "Forbidden"})
        error = httpx.HTTPStatusError("Forbidden", request=provider_response.request, response=provider_response)
        with patch.object(self.module.StravaClient, "exchange_code_payload", AsyncMock(side_effect=error)):
            response = self.client.get("/auth/callback", params={"state": state, "code": "private-code"})
        self.assertEqual(response.status_code, 502)
        self.assertNotIn("Limite de connexions Strava atteinte", response.text)
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(reason_code="capacity_reached").count(), 0)

    def test_capacity_claim_with_invalid_state_still_uses_session_recovery(self):
        response = self.client.get("/auth/callback", params={"state": "invalid", "error": "athlete_capacity_exceeded"})
        self.assertEqual(response.status_code, 400)
        self.assertIn("Reprendre la connexion Strava", response.text)
        self.assertNotIn("Limite de connexions Strava atteinte", response.text)
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(reason_code="capacity_reached").count(), 0)

    def test_external_capacity_help_is_visible_near_connection_buttons_only_when_disconnected(self):
        from app import main
        def page(handler, path):
            req = request({"user_id": 1}, path=path)
            req.scope.update({"app": main.app, "router": main.app.router})
            return handler(1, req).body.decode()
        with patch.object(main, "SessionLocal", self.factory), patch.object(main, "_maybe_refresh_glucose_for_page_view"):
            for connected in (True, False):
                if not connected:
                    with self.factory.begin() as db:
                        db.query(models.StravaToken).delete()
                for handler, path in ((main.ui_user_welcome, "/ui/user/1/welcome"),
                                      (main.ui_user_profile, "/ui/user/1/profile")):
                    with self.subTest(path=path, connected=connected):
                        html = page(handler, path)
                        if connected:
                            self.assertNotIn("Limit of connected athletes exceeded", html)
                        else:
                            self.assertIn("Limit of connected athletes exceeded", html)
                            self.assertIn("demande d’augmentation de capacité auprès de Strava", html)
                            self.assertIn('href="/auth/strava?user_id=1', html)

    def test_connect_disconnect_refresh_and_local_401_accounting(self):
        from app.strava_client import StravaClient
        with self.factory.begin() as db:
            initialize_history(db, now=START)
        with self.factory() as db:
            client = StravaClient(user_id=1)
            client._save_tokens(db, "new-access", "new-refresh", 9999999999, athlete_id=1, oauth_attempt_id="first")
            client._save_tokens(db, "refreshed-access", "refreshed-refresh", 9999999999, athlete_id=1)
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="connected", quality="measured").count(), 1)
            client._delete_tokens(db)
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="local_authorization_lost").count(), 1)
            client._save_tokens(db, "new-access", "new-refresh", 9999999999, athlete_id=1, oauth_attempt_id="second")
            client._delete_tokens(db, connection_status="disconnected")
            effects = event_effects(db.query(models.StravaConnectionEvent).all())
            self.assertEqual(sum(d for e, d in effects if e.quality == "measured"), 0)
            self.assertGreater(db.query(models.StravaConnectionEvent).filter_by(event_type="authorization_orphaned").count(), 0)

    def test_webhook_is_durable_on_receipt_and_old_deauthorization_preserves_new_tokens(self):
        from app.routers import webhooks
        from app.settings import settings
        with self.factory.begin() as db:
            db.add(models.StravaConnectionState(user_id=1, athlete_id=1, connected_at=NOW, connection_status="connected"))
        payload = webhooks.StravaWebhookPayload(object_type="athlete", object_id=1, owner_id=1, aspect_type="update",
                                                subscription_id=1, event_time=int(START.replace(tzinfo=timezone.utc).timestamp()),
                                                updates={"authorized": "false"})
        with patch.object(webhooks, "SessionLocal", self.factory), patch.object(settings, "STRAVA_WEBHOOKS_ENABLED", True), patch.object(settings, "STRAVA_WEBHOOK_SUBSCRIPTION_ID", 1):
            self.assertEqual(asyncio.run(webhooks.webhook_event(payload)), {"status": "queued"})
            self.assertEqual(asyncio.run(webhooks.webhook_event(payload)), {"status": "duplicate"})
            with self.factory() as db:
                self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="webhook_deauthorized").count(), 1)
                queued = db.query(models.StravaWebhookEvent).one()
                event_id = queued.id
            asyncio.run(webhooks._process_event(event_id))
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).count(), 1)
            self.assertEqual(db.query(models.StravaConnectionState).one().connection_status, "connected")
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="webhook_deauthorized").count(), 1)


if __name__ == "__main__":
    unittest.main()
