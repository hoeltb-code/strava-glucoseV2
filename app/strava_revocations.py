"""Bounded outbox for new revocation requests; never scans historical grants.

Identifiers and encrypted credentials stay internal. All logging uses fixed codes
or aggregate counts. HTTP 200 means provider acknowledgement, not proof that the
provider found a token or that its dashboard counter has already decreased.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import func, or_
from sqlalchemy.exc import IntegrityError

from app.database import SessionLocal
from app.models import StravaConnectionEvent, StravaConnectionState, StravaRevocationJob, StravaToken
from app.secrets import decrypt_secret, encrypt_secret
from app.settings import settings
from app.strava_capacity import add_event

logger = logging.getLogger(__name__)
REVOKE_URL = "https://www.strava.com/oauth/revoke"
ACTIVE = ("pending", "retry", "processing", "blocked_missing_token", "blocked_identity")
PURPOSES = {"account_delete", "user_disconnect", "unauthorized", "athlete_replacement", "cleanup", "oauth_persistence_failure"}
RETRY_DELAYS = (60, 300, 1800, 7200, 21600)


def now_utc():
    return datetime.now(timezone.utc).replace(tzinfo=None)


@dataclass(frozen=True)
class AuthorizationSnapshot:
    user_id: int
    athlete_id: int | None
    token_id: int | None
    token_created_at: datetime | None
    authorization_at: datetime | None
    credential: str | None = field(repr=False)
    credential_kind: str = "refresh_token"
    captured_at: datetime = field(default_factory=now_utc)


class RevocationPendingError(httpx.HTTPError):
    def __init__(self):
        super().__init__("Strava revocation is pending retry; no account data was deleted.")


def snapshots(db, user_id, *, excluding_athlete=None):
    dates = {athlete: at for athlete, at in db.query(StravaConnectionEvent.athlete_id, func.max(StravaConnectionEvent.occurred_at)).filter(
        StravaConnectionEvent.user_id == user_id, StravaConnectionEvent.event_type == "connected",
        StravaConnectionEvent.quality == "measured",
    ).group_by(StravaConnectionEvent.athlete_id)}
    rows = db.query(StravaToken).filter_by(user_id=user_id).order_by(StravaToken.id.desc()).all()
    found, result = set(), []
    for row in rows:
        if excluding_athlete is not None and row.athlete_id == excluding_athlete:
            continue
        key = ("athlete", row.athlete_id) if row.athlete_id is not None else ("token", row.id)
        if key in found:
            continue
        found.add(key)
        result.append(AuthorizationSnapshot(row.user_id, row.athlete_id, row.id, row.created_at,
                                           dates.get(row.athlete_id) or row.created_at, row.refresh_token or row.access_token,
                                           "refresh_token" if row.refresh_token else "access_token"))
    return result


def snapshot_of(db, row):
    at = db.query(func.max(StravaConnectionEvent.occurred_at)).filter(
        StravaConnectionEvent.athlete_id == row.athlete_id, StravaConnectionEvent.event_type == "connected",
        StravaConnectionEvent.quality == "measured",
    ).scalar() if row.athlete_id else None
    return AuthorizationSnapshot(row.user_id, row.athlete_id, row.id, row.created_at,
                                 at or row.created_at, row.refresh_token or row.access_token,
                                 "refresh_token" if row.refresh_token else "access_token")


def _event(db, job, kind, reason, *, suffix="", status=None):
    return add_event(db, event_type=kind, source="revocation", user_id=job.user_id,
                     athlete_id=job.athlete_id, reason_code=reason, http_status=status,
                     deduplication_key=f"revocation:{job.id}:{kind}:{suffix}")


def enqueue(db, snapshot, purpose, *, orphaned=False):
    if purpose not in PURPOSES:
        raise ValueError("Unsupported revocation purpose")
    # Hashing is only an internal deduplication key; no digest is exported.
    try:
        plaintext = decrypt_secret(snapshot.credential) if snapshot.credential else None
    except ValueError:
        plaintext = None
    key = hashlib.sha256(repr((snapshot.user_id, snapshot.athlete_id, snapshot.token_id,
                               snapshot.token_created_at, snapshot.authorization_at, settings.STRAVA_CLIENT_ID)).encode()).hexdigest()
    job = db.query(StravaRevocationJob).filter_by(active_key=key).first()
    if job is not None:
        if orphaned and not job.potentially_orphaned:
            job.potentially_orphaned = True
            _event(db, job, "authorization_orphaned", purpose)
        return job
    timestamp = now_utc()
    status = "pending" if plaintext else "blocked_missing_token"
    if purpose == "athlete_replacement" and snapshot.athlete_id is None:
        status = "blocked_identity"
    job = StravaRevocationJob(
        id=str(uuid.uuid4()), active_key=key, user_id=snapshot.user_id, athlete_id=snapshot.athlete_id,
        token_id=snapshot.token_id, token_created_at=snapshot.token_created_at,
        authorization_at=snapshot.authorization_at, client_id=str(settings.STRAVA_CLIENT_ID),
        credential_encrypted=encrypt_secret(plaintext) if plaintext else None,
        credential_kind=snapshot.credential_kind, purpose=purpose, status=status,
        potentially_orphaned=orphaned or status in {"blocked_missing_token", "blocked_identity"},
        requested_at=timestamp, next_attempt_at=timestamp,
        captured_at=snapshot.captured_at,
    )
    try:
        with db.begin_nested():
            db.add(job)
            db.flush()
    except IntegrityError:
        return db.query(StravaRevocationJob).filter_by(active_key=key).one()
    _event(db, job, "revocation_requested", purpose)
    if status != "pending":
        _event(db, job, "revocation_skipped", "no_local_token" if not plaintext else "identity_unresolved")
    if job.potentially_orphaned:
        _event(db, job, "authorization_orphaned", purpose)
    return job


def protect_local_removal(db, rows, *, purpose):
    """Synchronous fallback: persist encrypted recovery material before deletion."""
    for row in rows:
        enqueue(db, snapshot_of(db, row), purpose, orphaned=True)


def cancel_for_new_authorization(db, *, user_id=None, athlete_id=None):
    query = db.query(StravaRevocationJob).filter(StravaRevocationJob.status.in_(ACTIVE + ("failed",)))
    query = query.filter(StravaRevocationJob.athlete_id == athlete_id) if athlete_id is not None else query.filter_by(user_id=user_id)
    for job in query.all():
        job.status = "cancelled_reconnected"
        job.completed_at = now_utc()
        job.credential_encrypted = None
        job.active_key = None
        job.lease_owner = None
        job.lease_until = None
        if athlete_id is not None:
            job.potentially_orphaned = False
        _event(db, job, "revocation_cancelled", "new_authorization")


def delay_for_oauth(db, user_id):
    db.query(StravaRevocationJob).filter(
        StravaRevocationJob.user_id == user_id, StravaRevocationJob.status.in_(("pending", "retry")),
    ).update({StravaRevocationJob.next_attempt_at: now_utc() + timedelta(minutes=15)}, synchronize_session=False)


def _newer_authorization(db, job):
    if job.athlete_id is None:
        row = db.get(StravaToken, job.token_id) if job.token_id else None
        return bool(row and row.athlete_id is not None)
    return db.query(StravaConnectionEvent.id).filter(
        StravaConnectionEvent.athlete_id == job.athlete_id,
        StravaConnectionEvent.event_type == "connected", StravaConnectionEvent.quality == "measured",
        StravaConnectionEvent.occurred_at > job.captured_at,
    ).first() is not None


def _remove_matching_tokens(db, job):
    query = db.query(StravaToken).filter(StravaToken.user_id == job.user_id)
    query = query.filter(or_(StravaToken.created_at <= job.captured_at, StravaToken.created_at.is_(None)))
    if job.athlete_id is not None:
        query = query.filter(StravaToken.athlete_id == job.athlete_id)
    else:
        query = query.filter(StravaToken.id == job.token_id, StravaToken.athlete_id.is_(None))
    query.delete(synchronize_session=False)
    if job.athlete_id is not None:
        db.query(StravaConnectionState).filter_by(athlete_id=job.athlete_id).update(
            {StravaConnectionState.connection_status: "disconnected"}, synchronize_session=False)


async def process_job(job_id, *, session_factory=SessionLocal, now=None):
    timestamp = now or now_utc()
    owner = str(uuid.uuid4())
    with session_factory() as db:
        job = db.query(StravaRevocationJob).filter_by(id=job_id).first()
        if job is None or job.status not in ("pending", "retry", "processing"):
            return job.status if job else "missing"
        if _newer_authorization(db, job):
            cancel_for_new_authorization(db, user_id=job.user_id, athlete_id=job.athlete_id)
            db.commit()
            return "cancelled_reconnected"
        claimed = db.query(StravaRevocationJob).filter(
            StravaRevocationJob.id == job_id, StravaRevocationJob.attempts < StravaRevocationJob.max_attempts,
            or_(StravaRevocationJob.status.in_(("pending", "retry")),
                (StravaRevocationJob.status == "processing") & (StravaRevocationJob.lease_until <= timestamp)),
            or_(StravaRevocationJob.next_attempt_at.is_(None), StravaRevocationJob.next_attempt_at <= timestamp),
        ).update({StravaRevocationJob.status: "processing", StravaRevocationJob.lease_owner: owner,
                  StravaRevocationJob.lease_until: timestamp + timedelta(seconds=90),
                  StravaRevocationJob.attempts: StravaRevocationJob.attempts + 1,
                  StravaRevocationJob.last_attempt_at: timestamp}, synchronize_session=False)
        db.commit()
        if not claimed:
            return "not_due"
        db.expire_all()
        job = db.get(StravaRevocationJob, job_id)
        # A refresh may have rotated the credential for the same authorization.
        # Never borrow credentials from a newer OAuth authorization.
        if job.athlete_id is not None and job.purpose != "oauth_persistence_failure":
            current = db.query(StravaToken).filter_by(user_id=job.user_id, athlete_id=job.athlete_id).order_by(StravaToken.id.desc()).first()
            if current and current.refresh_token:
                try:
                    job.credential_encrypted = encrypt_secret(decrypt_secret(current.refresh_token))
                    job.credential_kind = "refresh_token"
                except ValueError:
                    pass
        credential_encrypted, kind = job.credential_encrypted, job.credential_kind
        client_matches = job.client_id == str(settings.STRAVA_CLIENT_ID)
        db.commit()
    reason, http_status, acknowledged = None, None, False
    try:
        if not client_matches:
            reason = "client_mismatch"
        else:
            credential = decrypt_secret(credential_encrypted) if credential_encrypted else None
            if not credential:
                reason = "invalid_credential"
            else:
                async with httpx.AsyncClient() as client:
                    response = await client.post(REVOKE_URL,
                        auth=(str(settings.STRAVA_CLIENT_ID), str(settings.STRAVA_CLIENT_SECRET)),
                        data={"token": credential, "token_type_hint": kind}, timeout=15.0)
                http_status = response.status_code
                acknowledged = http_status == 200
                reason = "provider_acknowledged" if acknowledged else "provider_error"
    except (ValueError, TypeError):
        reason = "invalid_credential"
    except httpx.HTTPError:
        reason = "network_error"
    with session_factory() as db:
        job = db.query(StravaRevocationJob).filter_by(id=job_id, lease_owner=owner, status="processing").first()
        if job is None:
            return "superseded"
        job.last_http_status, job.last_reason = http_status, reason
        job.lease_owner, job.lease_until = None, None
        if _newer_authorization(db, job):
            cancel_for_new_authorization(db, user_id=job.user_id, athlete_id=job.athlete_id)
        elif acknowledged:
            _remove_matching_tokens(db, job)
            job.status = "succeeded"
            job.succeeded_at = job.completed_at = timestamp
            job.credential_encrypted, job.active_key = None, None
            job.potentially_orphaned = False
            _event(db, job, "revocation_succeeded", reason, status=http_status)
            _event(db, job, "disconnected", job.purpose)
        else:
            job.status = "retry" if job.attempts < job.max_attempts and reason not in {"client_mismatch", "invalid_credential"} else "failed"
            job.next_attempt_at = timestamp + timedelta(seconds=RETRY_DELAYS[min(job.attempts - 1, len(RETRY_DELAYS) - 1)])
            if job.status == "failed":
                job.completed_at = timestamp
                job.credential_encrypted = None
                job.potentially_orphaned = True
            _event(db, job, "revocation_failed", reason, suffix=str(job.attempts), status=http_status)
        status = job.status
        db.commit()
        return status


async def revoke_snapshots(items, *, purpose, session_factory=SessionLocal, allow_orphan=False):
    identifiers = []
    with session_factory() as db:
        for item in items:
            job = enqueue(db, item, purpose)
            if job.status in {"pending", "retry"}:
                job.next_attempt_at = now_utc()
            identifiers.append(job.id)
        db.commit()
    failed = False
    for identifier in dict.fromkeys(identifiers):
        status = await process_job(identifier, session_factory=session_factory)
        if status not in {"succeeded", "resolved_webhook"}:
            failed = True
            if allow_orphan:
                with session_factory() as db:
                    job = db.get(StravaRevocationJob, identifier)
                    if job:
                        job.potentially_orphaned = True
                        _event(db, job, "authorization_orphaned", purpose)
                        db.commit()
    return not failed


async def revoke_user(user_id, *, purpose="user_disconnect", session_factory=SessionLocal):
    with session_factory() as db:
        items = snapshots(db, user_id)
        if not items:
            # Only known earlier grants are potentially orphaned; no historical sweep.
            states = db.query(StravaConnectionState).filter_by(user_id=user_id).all()
            recorded = False
            for state in states:
                if state.connection_status not in {"disconnected", "deauthorized"}:
                    enqueue(db, AuthorizationSnapshot(user_id, state.athlete_id, None, None,
                                                     state.connected_at, None), purpose, orphaned=True)
                    recorded = True
            if not recorded:
                add_event(db, event_type="revocation_skipped", source="revocation", user_id=user_id,
                          reason_code="no_local_token")
            db.commit()
            logger.info("Révocation non effectuée : aucun token local")
            return False
    if not await revoke_snapshots(items, purpose=purpose, session_factory=session_factory):
        raise RevocationPendingError()
    return True


async def retire_unauthorized(item, *, user_id, session_factory=SessionLocal):
    if item is None:
        with session_factory() as db:
            enqueue(db, AuthorizationSnapshot(user_id, None, None, None, None, None), "unauthorized", orphaned=True)
            db.commit()
        return
    await revoke_snapshots([item], purpose="unauthorized", session_factory=session_factory, allow_orphan=True)
    with session_factory() as db:
        rows = db.query(StravaToken).filter_by(id=item.token_id, athlete_id=item.athlete_id).all()
        if rows and not db.query(StravaConnectionEvent.id).filter(
            StravaConnectionEvent.athlete_id == item.athlete_id, StravaConnectionEvent.event_type == "connected",
            StravaConnectionEvent.quality == "measured", StravaConnectionEvent.occurred_at > item.captured_at,
        ).first():
            protect_local_removal(db, rows, purpose="unauthorized")
            for row in rows:
                db.delete(row)
            db.query(StravaConnectionState).filter_by(athlete_id=item.athlete_id).update(
                {StravaConnectionState.connection_status: "reauth_required"}, synchronize_session=False)
            add_event(db, event_type="local_authorization_lost", source="api", user_id=user_id,
                      athlete_id=item.athlete_id, reason_code="unauthorized")
        db.commit()


def resolve_from_webhook(db, athlete_id):
    for job in db.query(StravaRevocationJob).filter(
        StravaRevocationJob.athlete_id == athlete_id, StravaRevocationJob.status.in_(ACTIVE + ("failed",)),
    ).all():
        job.status = "resolved_webhook"
        job.succeeded_at = job.completed_at = now_utc()
        job.credential_encrypted, job.active_key = None, None
        job.potentially_orphaned = False
        job.lease_owner, job.lease_until = None, None
        _event(db, job, "revocation_succeeded", "webhook_confirmed")


async def process_pending_once(*, session_factory=SessionLocal, limit=2, now=None):
    timestamp = now or now_utc()
    with session_factory() as db:
        for job in db.query(StravaRevocationJob).filter(
            StravaRevocationJob.status == "processing", StravaRevocationJob.lease_until <= timestamp,
            StravaRevocationJob.attempts >= StravaRevocationJob.max_attempts,
        ).all():
            job.status = "failed"
            job.completed_at = timestamp
            job.credential_encrypted = None
            job.lease_owner, job.lease_until = None, None
            job.potentially_orphaned = True
            job.last_reason = "retry_exhausted"
            _event(db, job, "revocation_failed", "retry_exhausted", suffix="abandoned-final-attempt")
        db.commit()
        identifiers = [value for value, in db.query(StravaRevocationJob.id).filter(
            or_(StravaRevocationJob.status.in_(("pending", "retry")),
                (StravaRevocationJob.status == "processing") & (StravaRevocationJob.lease_until <= timestamp)),
            StravaRevocationJob.attempts < StravaRevocationJob.max_attempts,
            or_(StravaRevocationJob.next_attempt_at.is_(None), StravaRevocationJob.next_attempt_at <= timestamp),
        ).order_by(StravaRevocationJob.requested_at).limit(limit)]
    for identifier in identifiers:
        await process_job(identifier, session_factory=session_factory, now=timestamp)
    return len(identifiers)


def run_worker():
    stop = threading.Event()
    while not stop.wait(20):
        if not settings.STRAVA_REVOCATION_RETRIES_ENABLED:
            continue
        try:
            asyncio.run(process_pending_once())
        except Exception:
            logger.error("Strava revocation retry worker failed; details withheld")
