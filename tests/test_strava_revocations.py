"""Revocation leaks against isolated databases and mocked provider responses."""
import asyncio
import io
import json
import logging
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

import httpx
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import tests.test_env  # noqa: F401
from app import models
from app.database import Base
from app.secrets import decrypt_secret, encrypt_secret
from app.strava_client import StravaClient
from app import strava_revocations as revocations
from tests.test_strava_capacity import request


class RevocationTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
        Base.metadata.create_all(self.engine)
        self.factory = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.addCleanup(self.engine.dispose)
        with self.factory.begin() as db:
            db.add(models.User(id=2, email="private@example.test", password_hash="unused"))
        patcher = patch("app.strava_client.SessionLocal", self.factory)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.client = StravaClient(user_id=2)

    def token(self, athlete=123456789, credential="private-refresh-token"):
        with self.factory.begin() as db:
            row = models.StravaToken(user_id=2, athlete_id=athlete, access_token=encrypt_secret("private-access-token"),
                                     refresh_token=encrypt_secret(credential), expires_at=1,
                                     created_at=datetime(2026, 8, 1))
            db.add(row)
            db.flush()
            return row.id

    def provider(self, status=200, *, side_effect=None):
        response = httpx.Response(status, request=httpx.Request("POST", revocations.REVOKE_URL))
        fake = AsyncMock()
        fake.post = AsyncMock(return_value=response, side_effect=side_effect)
        fake.request = AsyncMock(return_value=httpx.Response(401, request=httpx.Request("GET", "https://www.strava.com/api/v3/athlete")))
        fake.__aenter__.return_value = fake
        return fake

    def test_account_delete_without_local_token_is_logged_and_preserves_orphan_evidence(self):
        from app import main
        with self.factory.begin() as db:
            db.add(models.StravaConnectionState(user_id=2, athlete_id=123456789, connection_status="reauth_required"))
        fake = self.provider()
        with patch.object(main, "SessionLocal", self.factory), patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            response = asyncio.run(main.ui_user_delete_account(request({"user_id": 2}, method="POST"), 2))
        self.assertEqual(response.status_code, 303)
        fake.post.assert_not_awaited()
        with self.factory() as db:
            self.assertIsNone(db.get(models.User, 2))
            self.assertGreater(db.query(models.StravaConnectionEvent).filter_by(event_type="revocation_skipped", reason_code="no_local_token").count(), 0)
            job = db.query(models.StravaRevocationJob).one()
            self.assertEqual(job.status, "blocked_missing_token")
            self.assertTrue(job.potentially_orphaned)
            self.assertEqual(job.attempts, 0)

    def test_account_delete_revokes_before_local_deletion(self):
        from app import main
        self.token()
        async def verify(*args, **kwargs):
            with self.factory() as db:
                self.assertIsNotNone(db.get(models.User, 2))
                self.assertEqual(db.query(models.StravaToken).count(), 1)
            return httpx.Response(200)
        fake = self.provider(side_effect=verify)
        with patch.object(main, "SessionLocal", self.factory), patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            response = asyncio.run(main.ui_user_delete_account(request({"user_id": 2}, method="POST"), 2))
        self.assertEqual(response.status_code, 303)
        with self.factory() as db:
            self.assertIsNone(db.get(models.User, 2))
            self.assertEqual(db.query(models.StravaToken).count(), 0)
            job = db.query(models.StravaRevocationJob).one()
            self.assertEqual((job.status, job.purpose, job.attempts), ("succeeded", "account_delete", 1))
            self.assertIsNone(job.credential_encrypted)

    def test_failed_account_revocation_retains_account_and_tokens_and_queues_retry(self):
        from app import main
        self.token()
        with patch.object(main, "SessionLocal", self.factory), patch.object(revocations.httpx, "AsyncClient", return_value=self.provider(503)):
            response = asyncio.run(main.ui_user_delete_account(request({"user_id": 2}, method="POST"), 2))
        self.assertEqual(response.status_code, 502)
        with self.factory() as db:
            self.assertIsNotNone(db.get(models.User, 2))
            self.assertEqual(db.query(models.StravaToken).count(), 1)
            job = db.query(models.StravaRevocationJob).one()
            self.assertEqual(job.status, "retry")
            self.assertTrue(job.credential_encrypted.startswith("fernet1:"))
            self.assertEqual(decrypt_secret(job.credential_encrypted), "private-refresh-token")

    def test_api_401_attempts_revocation_before_erasing_and_keeps_encrypted_retry(self):
        self.token()
        fake = self.provider(503)
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            with self.assertRaises(httpx.HTTPStatusError):
                asyncio.run(self.client._request("GET", "https://www.strava.com/api/v3/athlete", path="/athlete",
                                                headers={"Authorization": "Bearer private-access-token"}))
        fake.post.assert_awaited_once()
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).count(), 0)
            job = db.query(models.StravaRevocationJob).one()
            self.assertEqual((job.status, job.attempts), ("retry", 1))
            self.assertTrue(job.potentially_orphaned)
            self.assertEqual(decrypt_secret(job.credential_encrypted), "private-refresh-token")
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="authorization_orphaned").count(), 1)

    def test_api_401_successful_revocation_clears_tokens_without_orphan(self):
        self.token()
        with patch.object(revocations.httpx, "AsyncClient", return_value=self.provider()):
            with self.assertRaises(httpx.HTTPStatusError):
                asyncio.run(self.client._request("GET", "https://www.strava.com/api/v3/athlete", path="/athlete",
                                                headers={"Authorization": "Bearer private-access-token"}))
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).count(), 0)
            job = db.query(models.StravaRevocationJob).one()
            self.assertEqual(job.status, "succeeded")
            self.assertFalse(job.potentially_orphaned)

    def test_refresh_401_also_revokes_before_erasing(self):
        self.token()
        fake = self.provider()
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            with self.assertRaises(httpx.HTTPStatusError):
                asyncio.run(self.client.ensure_token())
        fake.post.assert_awaited_once()
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).count(), 0)
            self.assertEqual(db.query(models.StravaRevocationJob).one().status, "succeeded")

    def test_401_without_credentials_is_explicitly_orphaned_without_network(self):
        fake = self.provider()
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            asyncio.run(revocations.retire_unauthorized(None, user_id=2, session_factory=self.factory))
        fake.post.assert_not_awaited()
        with self.factory() as db:
            job = db.query(models.StravaRevocationJob).one()
            self.assertEqual(job.status, "blocked_missing_token")
            self.assertTrue(job.potentially_orphaned)

    def test_replacement_revokes_old_athlete_before_saving_new_one(self):
        self.token()
        fake = self.provider()
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            asyncio.run(self.client._prepare_athlete_replacement(987654321))
        with self.factory() as db:
            self.client._save_tokens(db, "new-access", "new-refresh", 9999999999, athlete_id=987654321, oauth_attempt_id="new")
            self.assertEqual(db.query(models.StravaToken).one().athlete_id, 987654321)
            self.assertEqual(db.query(models.StravaRevocationJob).one().status, "succeeded")

    def test_failed_replacement_retries_original_grant_without_revoking_new_athlete(self):
        self.token()
        with patch.object(revocations.httpx, "AsyncClient", return_value=self.provider(503)):
            asyncio.run(self.client._prepare_athlete_replacement(987654321))
        with self.factory() as db:
            self.client._save_tokens(db, "new-access", "new-refresh", 9999999999, athlete_id=987654321, oauth_attempt_id="new")
            job = db.query(models.StravaRevocationJob).one()
            self.assertTrue(job.potentially_orphaned)
            identifier = job.id
        fake = self.provider()
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            asyncio.run(revocations.process_job(identifier, session_factory=self.factory, now=revocations.now_utc() + timedelta(days=1)))
        self.assertEqual(fake.post.await_args.kwargs["data"]["token"], "private-refresh-token")
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).one().athlete_id, 987654321)
            self.assertEqual(db.query(models.StravaRevocationJob).one().status, "succeeded")

    def test_sync_save_fallback_journals_old_authorization_before_overwriting(self):
        self.token()
        with self.factory() as db:
            self.client._save_tokens(db, "new-access", "new-refresh", 9999999999, athlete_id=987654321, oauth_attempt_id="new")
            job = db.query(models.StravaRevocationJob).one()
            self.assertEqual(job.athlete_id, 123456789)
            self.assertTrue(job.potentially_orphaned)
            self.assertEqual(decrypt_secret(job.credential_encrypted), "private-refresh-token")

    def test_all_athletes_of_one_account_are_revoked(self):
        self.token(123456789, "first-secret")
        self.token(987654321, "second-secret")
        fake = self.provider()
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            self.assertTrue(asyncio.run(self.client.revoke_authorization()))
        self.assertEqual(fake.post.await_count, 2)
        self.assertEqual({call.kwargs["data"]["token"] for call in fake.post.await_args_list}, {"first-secret", "second-secret"})
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).count(), 0)
            self.assertEqual(db.query(models.StravaRevocationJob).filter_by(status="succeeded").count(), 2)

    def test_retry_limit_is_enforced_and_secret_is_erased_after_exhaustion(self):
        self.token()
        with self.factory.begin() as db:
            item = revocations.snapshots(db, 2)[0]
            job = revocations.enqueue(db, item, "user_disconnect")
            identifier = job.id
        fake = self.provider(503)
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            for attempt in range(7):
                asyncio.run(revocations.process_job(identifier, session_factory=self.factory,
                                                     now=revocations.now_utc() + timedelta(days=attempt + 1)))
        self.assertEqual(fake.post.await_count, 5)
        with self.factory() as db:
            job = db.get(models.StravaRevocationJob, identifier)
            self.assertEqual((job.status, job.attempts), ("failed", 5))
            self.assertIsNone(job.credential_encrypted)
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="revocation_failed").count(), 5)

    def test_new_authorization_cancels_stale_retry(self):
        self.token()
        with patch.object(revocations.httpx, "AsyncClient", return_value=self.provider(503)):
            with self.assertRaises(revocations.RevocationPendingError):
                asyncio.run(self.client.revoke_authorization())
        with self.factory() as db:
            self.client._save_tokens(db, "new-access", "new-refresh", 9999999999, athlete_id=123456789, oauth_attempt_id="reconnected")
            identifier = db.query(models.StravaRevocationJob).one().id
        fake = self.provider()
        with patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            status = asyncio.run(revocations.process_job(identifier, session_factory=self.factory, now=revocations.now_utc() + timedelta(days=1)))
        self.assertEqual(status, "cancelled_reconnected")
        fake.post.assert_not_awaited()
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).count(), 1)

    def test_no_historical_sweep_is_queued_by_history_initialization(self):
        from app.strava_capacity import initialize_history
        self.token()
        with self.factory.begin() as db:
            initialize_history(db)
            self.assertEqual(db.query(models.StravaRevocationJob).count(), 0)

    def test_account_never_linked_has_explicit_skip_without_false_orphan(self):
        fake=self.provider()
        with patch.object(revocations.httpx,"AsyncClient",return_value=fake):
            self.assertFalse(asyncio.run(self.client.revoke_authorization(purpose="account_delete")))
        fake.post.assert_not_awaited()
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaRevocationJob).count(),0)
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="revocation_skipped",reason_code="no_local_token").count(),1)

    def test_revocation_page_and_exports_never_include_job_identity_or_credentials(self):
        from app import main
        from app.strava_capacity import build_report,export_csv
        self.token()
        with patch.object(revocations.httpx,"AsyncClient",return_value=self.provider(503)):
            with self.assertRaises(revocations.RevocationPendingError):
                asyncio.run(self.client.revoke_authorization())
        with self.factory() as db:
            report=build_report(db,days=30)
        with patch.object(main,"SessionLocal",self.factory):
            page=main.admin_strava_capacity(request({"user_id":1})).body.decode()
        exported=json.dumps(report)+export_csv(report)+page
        for secret in ("123456789","private-refresh-token","private-access-token","private@example.test"):
            self.assertNotIn(secret,exported)
        self.assertEqual(report["totals"]["revocation_queue_current"],1)
        self.assertEqual(report["totals"]["revocation_failure_attempts"],1)

    def test_expired_last_processing_lease_is_stopped_without_a_sixth_request(self):
        self.token()
        with self.factory.begin() as db:
            job=revocations.enqueue(db,revocations.snapshots(db,2)[0],"user_disconnect")
            job.status="processing"
            job.attempts=5
            job.lease_until=revocations.now_utc()-timedelta(seconds=1)
            job.lease_owner="abandoned"
            identifier=job.id
        fake=self.provider()
        with patch.object(revocations.httpx,"AsyncClient",return_value=fake):
            asyncio.run(revocations.process_pending_once(session_factory=self.factory))
        fake.post.assert_not_awaited()
        with self.factory() as db:
            job=db.get(models.StravaRevocationJob,identifier)
            self.assertEqual(job.status,"failed")
            self.assertIsNone(job.credential_encrypted)
            self.assertTrue(job.potentially_orphaned)

    def test_concurrent_workers_claim_one_attempt(self):
        self.token()
        with self.factory.begin() as db:
            identifier=revocations.enqueue(db,revocations.snapshots(db,2)[0],"user_disconnect").id
        async def provider(*args,**kwargs):
            await asyncio.sleep(.01)
            return httpx.Response(200)
        fake=self.provider(side_effect=provider)
        async def both():
            return await asyncio.gather(revocations.process_job(identifier,session_factory=self.factory),
                                        revocations.process_job(identifier,session_factory=self.factory))
        with patch.object(revocations.httpx,"AsyncClient",return_value=fake):
            asyncio.run(both())
        self.assertEqual(fake.post.await_count,1)
        with self.factory() as db:
            self.assertEqual(db.get(models.StravaRevocationJob,identifier).attempts,1)

    def test_unpersisted_oauth_uses_newly_issued_credential_for_recovery(self):
        self.token()
        data={"athlete":{"id":123456789},"access_token":"issued-access","refresh_token":"issued-refresh","expires_at":9999999999}
        fake=self.provider()
        with patch.object(self.client,"exchange_code_payload",AsyncMock(return_value=data)), patch.object(
            self.client,"_save_tokens",side_effect=RuntimeError("local storage unavailable")), patch.object(
            revocations.httpx,"AsyncClient",return_value=fake):
            with self.assertRaises(RuntimeError):
                asyncio.run(self.client.exchange_code("private-code"))
        self.assertEqual(fake.post.await_args.kwargs["data"]["token"],"issued-refresh")
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaRevocationJob).one().purpose,"oauth_persistence_failure")
            self.assertEqual(db.query(models.StravaRevocationJob).one().status,"succeeded")

    def test_webhook_resolution_is_atomic_idempotent_and_stops_retry(self):
        from app.routers import webhooks
        from app.settings import settings
        self.token()
        with patch.object(revocations.httpx,"AsyncClient",return_value=self.provider(503)):
            with self.assertRaises(revocations.RevocationPendingError):
                asyncio.run(self.client.revoke_authorization())
        payload=webhooks.StravaWebhookPayload(object_type="athlete",object_id=123456789,owner_id=123456789,
            aspect_type="update",subscription_id=1,event_time=int(datetime.now().timestamp()),updates={"authorized":False})
        with patch.object(webhooks,"SessionLocal",self.factory),patch.object(settings,"STRAVA_WEBHOOKS_ENABLED",True),patch.object(settings,"STRAVA_WEBHOOK_SUBSCRIPTION_ID",1):
            asyncio.run(webhooks.webhook_event(payload))
            with self.factory() as db:
                identifier=db.query(models.StravaWebhookEvent).one().id
            asyncio.run(webhooks._process_event(identifier))
            asyncio.run(webhooks._process_event(identifier))
        fake=self.provider()
        with patch.object(revocations.httpx,"AsyncClient",return_value=fake):
            asyncio.run(revocations.process_pending_once(session_factory=self.factory,now=revocations.now_utc()+timedelta(days=1)))
        fake.post.assert_not_awaited()
        with self.factory() as db:
            self.assertEqual(db.query(models.StravaToken).count(),0)
            self.assertEqual(db.query(models.StravaRevocationJob).one().status,"resolved_webhook")
            self.assertEqual(db.query(models.StravaCleanupRun).count(),1)
            self.assertEqual(db.query(models.StravaConnectionEvent).filter_by(event_type="webhook_deauthorized").count(),1)

    def test_bulk_delete_needs_separate_explicit_revocation_approval(self):
        from app import main
        from starlette.datastructures import FormData
        self.token()
        with self.factory.begin() as db:
            db.add(models.User(id=3,email="other@example.test",password_hash="unused"))
            db.add(models.StravaToken(user_id=3,athlete_id=987654321,access_token="other-access",refresh_token="other-refresh",expires_at=1))
        session={"user_id":1}
        req=request(session,path="/admin/users/bulk-delete",method="POST")
        req._form=FormData([("selected_user_ids","2"),("selected_user_ids","3")])
        fake=self.provider()
        with patch.object(main,"SessionLocal",self.factory),patch.object(revocations.httpx,"AsyncClient",return_value=fake):
            preview=asyncio.run(main.admin_bulk_delete_users(req))
            self.assertEqual(preview.status_code,200)
            self.assertIn("Autorisation séparée".encode(),preview.body)
            self.assertNotIn(b"123456789",preview.body)
            fake.post.assert_not_awaited()
            approved=request(session,path="/admin/users/bulk-delete",method="POST")
            approved._form=FormData([("selected_user_ids","2"),("selected_user_ids","3"),
                ("approve_strava_revocations","yes"),("revocation_confirmation",session["bulk_strava_revocations_csrf"])])
            result=asyncio.run(main.admin_bulk_delete_users(approved))
            self.assertEqual(result.status_code,303)
        self.assertEqual(fake.post.await_count,2)

    def test_bulk_delete_changed_authorization_requires_a_new_preview(self):
        from app import main
        from starlette.datastructures import FormData
        self.token()
        self.token(987654321, "another-secret")
        session = {"user_id": 1}
        preview_request = request(session, path="/admin/users/bulk-delete", method="POST")
        preview_request._form = FormData([("selected_user_ids", "2")])
        fake = self.provider()
        with patch.object(main, "SessionLocal", self.factory), patch.object(revocations.httpx, "AsyncClient", return_value=fake):
            self.assertEqual(asyncio.run(main.admin_bulk_delete_users(preview_request)).status_code, 200)
            previous_confirmation = session["bulk_strava_revocations_csrf"]
            with self.factory.begin() as db:
                row = db.query(models.StravaToken).filter_by(athlete_id=987654321).one()
                row.athlete_id = 444444444
            approved = request(session, path="/admin/users/bulk-delete", method="POST")
            approved._form = FormData([("selected_user_ids", "2"), ("approve_strava_revocations", "yes"),
                                       ("revocation_confirmation", previous_confirmation)])
            self.assertEqual(asyncio.run(main.admin_bulk_delete_users(approved)).status_code, 200)
            self.assertNotEqual(session["bulk_strava_revocations_csrf"], previous_confirmation)
            fake.post.assert_not_awaited()
        with self.factory() as db:
            self.assertIsNotNone(db.get(models.User, 2))
            self.assertEqual(db.query(models.StravaToken).count(), 2)


class StravaLogPrivacyTests(unittest.TestCase):
    def test_access_logs_omit_callback_secrets_and_athlete_path(self):
        from app.strava_privacy import StravaPrivacyFilter
        for raw in ('HTTP Request GET https://app.test/auth/callback?code=private-code&state=private-state',
                    '127.0.0.1 GET /auth/callback?error_description=private-token HTTP/1.1',
                    'GET https://www.strava.com/api/v3/athletes/123456789/stats'):
            record=logging.LogRecord("httpx",logging.INFO,"",0,raw,(),None)
            StravaPrivacyFilter().filter(record)
            for value in ("private-code","private-state","private-token","123456789"):
                self.assertNotIn(value,record.getMessage())


if __name__ == "__main__":
    unittest.main()
