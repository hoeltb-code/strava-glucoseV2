import asyncio
import hashlib
import hmac
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from fastapi import APIRouter, Body, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy.exc import IntegrityError
from sqlalchemy import or_

from app.database import SessionLocal
from app.models import (
    Activity,
    ActivityEnrichmentJob,
    StravaCleanupRun,
    StravaConnectionState,
    StravaToken,
    StravaWebhookEvent,
)
from app.settings import settings
from app.strava_capacity import add_event
from app.strava_revocations import resolve_from_webhook

logger = logging.getLogger(__name__)
router = APIRouter(tags=["webhooks"])
WEBHOOK_EVENT_TTL_DAYS = 14
WEBHOOK_MAX_ATTEMPTS = 10
WEBHOOK_PROCESSING_LEASE_MINUTES = 5


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class StravaWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    object_type: str
    object_id: int = Field(gt=0, le=9_223_372_036_854_775_807)
    aspect_type: str
    owner_id: int = Field(gt=0, le=9_223_372_036_854_775_807)
    subscription_id: int = Field(gt=0, le=2_147_483_647)
    event_time: int = Field(gt=0, le=9_223_372_036_854_775_807)
    updates: dict[str, Any] = Field(default_factory=dict)

    @field_validator("updates", mode="before")
    @classmethod
    def normalize_empty_updates(cls, value):
        return {} if value is None else value


@router.get("/webhooks/strava")
async def strava_webhook_verify(
    hub_mode: str | None = Query(None, alias="hub.mode"),
    hub_challenge: str | None = Query(None, alias="hub.challenge"),
    hub_verify_token: str | None = Query(None, alias="hub.verify_token"),
):
    if hub_mode != "subscribe":
        raise HTTPException(status_code=400, detail="invalid hub.mode")
    if not settings.STRAVA_VERIFY_TOKEN:
        raise HTTPException(status_code=503, detail="webhook verify token is not configured")
    if not hub_verify_token or not hmac.compare_digest(
        hub_verify_token,
        settings.STRAVA_VERIFY_TOKEN,
    ):
        raise HTTPException(status_code=403, detail="verify token mismatch")
    if not hub_challenge:
        raise HTTPException(status_code=400, detail="missing hub.challenge")
    return JSONResponse({"hub.challenge": hub_challenge}, status_code=200)


def _event_key(payload: StravaWebhookPayload) -> str:
    event_fingerprint = {
        "subscription_id": payload.subscription_id,
        "object_type": payload.object_type,
        "object_id": payload.object_id,
        "owner_id": payload.owner_id,
        "aspect_type": payload.aspect_type,
        "event_time": payload.event_time,
        "updates": payload.updates,
    }
    encoded = json.dumps(event_fingerprint, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _event_flags(payload: StravaWebhookPayload) -> tuple[Optional[bool], Optional[bool]]:
    is_private = payload.updates.get("private")
    if isinstance(is_private, str) and is_private.lower() in ("true", "false"):
        is_private = is_private.lower() == "true"
    elif not isinstance(is_private, bool):
        is_private = None

    authorized = payload.updates.get("authorized")
    if isinstance(authorized, bool):
        is_authorized = authorized
    elif isinstance(authorized, str) and authorized.lower() in ("true", "false"):
        is_authorized = authorized.lower() == "true"
    else:
        is_authorized = None
    return is_private, is_authorized


@router.post("/webhooks/strava")
async def webhook_event(body: StravaWebhookPayload = Body(...)):
    if not settings.STRAVA_WEBHOOKS_ENABLED:
        raise HTTPException(status_code=503, detail="Strava webhooks are disabled")
    expected_subscription_id = settings.STRAVA_WEBHOOK_SUBSCRIPTION_ID
    if expected_subscription_id is None:
        raise HTTPException(status_code=503, detail="Strava subscription ID is not configured")
    if body.subscription_id != expected_subscription_id:
        raise HTTPException(status_code=403, detail="unknown Strava subscription")

    is_deauthorization = (
        body.object_type == "athlete"
        and body.aspect_type == "update"
        and _event_flags(body)[1] is False
    )
    supported_activity_event = (
        body.object_type == "activity"
        and body.aspect_type in ("create", "update", "delete")
    )
    if not is_deauthorization and not supported_activity_event:
        return {"status": "ignored"}

    activity_private, athlete_authorized = _event_flags(body)
    event = StravaWebhookEvent(
        event_key=_event_key(body),
        subscription_id=body.subscription_id,
        object_type=body.object_type,
        object_id=body.object_id,
        owner_id=body.owner_id,
        aspect_type=body.aspect_type,
        event_time=body.event_time,
        activity_private=activity_private,
        athlete_authorized=athlete_authorized,
        status="pending",
        expires_at=_utcnow_naive() + timedelta(days=WEBHOOK_EVENT_TTL_DAYS),
    )
    db = SessionLocal()
    try:
        db.add(event)
        try:
            if is_deauthorization:
                _record_capacity_deauthorization(db, event)
            db.commit()
        except IntegrityError:
            db.rollback()
            duplicate = (
                db.query(StravaWebhookEvent)
                .filter(StravaWebhookEvent.event_key == event.event_key)
                .first()
            )
            if duplicate is None:
                raise
            return {"status": "duplicate"}
        return {"status": "queued"}
    finally:
        db.close()


def _record_capacity_deauthorization(db, event, user_id=None):
    try:
        occurred_at = datetime.fromtimestamp(event.event_time, timezone.utc)
    except (ValueError, OverflowError, OSError):
        occurred_at = _utcnow_naive()
    if user_id is None:
        owner = db.query(StravaConnectionState.user_id).filter_by(athlete_id=event.owner_id).first()
        if owner is None:
            owner = db.query(StravaToken.user_id).filter_by(athlete_id=event.owner_id).first()
        user_id = owner.user_id if owner else None
    add_event(db, event_type="webhook_deauthorized", source="webhook", athlete_id=event.owner_id,
              user_id=user_id, occurred_at=occurred_at, deduplication_key=f"webhook:{event.event_key}")


def _finish_event(db, event_id: int) -> None:
    event = db.query(StravaWebhookEvent).filter(StravaWebhookEvent.id == event_id).first()
    if event:
        event.status = "processed"
        event.processed_at = _utcnow_naive()
        event.next_attempt_at = None
        event.last_error = None
        db.commit()


async def _process_event(event_id: int) -> None:
    db = SessionLocal()
    try:
        event = db.query(StravaWebhookEvent).filter(StravaWebhookEvent.id == event_id).first()
        if not event:
            return
        if event.status == "processed":
            return

        token = (
            db.query(StravaToken)
            .filter(StravaToken.athlete_id == event.owner_id)
            .order_by(StravaToken.id.desc())
            .first()
        )
        state = (
            db.query(StravaConnectionState)
            .filter(StravaConnectionState.athlete_id == event.owner_id)
            .first()
        )
        user_id = token.user_id if token else state.user_id if state else None

        if event.object_type == "athlete":
            _record_capacity_deauthorization(db, event, user_id)
            # A delayed notification must not revoke a newer authorization.
            if state and state.connection_status == "connected" and event.event_time < int(state.connected_at.replace(tzinfo=timezone.utc).timestamp()):
                _finish_event(db, event_id)
                return
            resolve_from_webhook(db, event.owner_id)
            if user_id is not None:
                db.query(StravaToken).filter(
                    StravaToken.athlete_id == event.owner_id
                ).delete(synchronize_session=False)
                if state:
                    state.connection_status = "deauthorized"
                    state.last_webhook_at = _utcnow_naive()
                elif token:
                    state = StravaConnectionState(
                        user_id=user_id,
                        athlete_id=event.owner_id,
                        connection_status="deauthorized",
                        last_webhook_at=_utcnow_naive(),
                    )
                    db.add(state)
                now = _utcnow_naive()
                pending_cleanup = db.query(StravaCleanupRun.id).filter_by(
                    athlete_id=event.owner_id, reason="deauthorization", mode="pending",
                ).first()
                if pending_cleanup is None:
                    db.add(StravaCleanupRun(
                        user_id=user_id,
                        athlete_id=event.owner_id,
                        reason="deauthorization",
                        mode="pending",
                        started_at=now,
                    ))
                logger.info("Processed Strava deauthorization")
            _finish_event(db, event_id)
            return

        if user_id is None:
            logger.info("Ignoring webhook for an unknown authorization")
            _finish_event(db, event_id)
            return

        if state:
            state.last_webhook_at = _utcnow_naive()
            if event.aspect_type in ("create", "update"):
                state.last_activity_received_at = _utcnow_naive()
            db.commit()

        should_delete = event.aspect_type == "delete" or (
            event.aspect_type == "update" and event.activity_private is True
        )
        if should_delete:
            from app.logic import (
                delete_activity_live_data,
                lock_runner_archive,
                remove_archived_activity_contributions,
            )

            lock_runner_archive(db, user_id)
            activity = (
                db.query(Activity)
                .filter(
                    Activity.user_id == user_id,
                    Activity.strava_activity_id == event.object_id,
                )
                .first()
            )
            if activity:
                delete_activity_live_data(db, activity=activity, rebuild_month_cache=True)
            else:
                remove_archived_activity_contributions(
                    db,
                    user_id=user_id,
                    strava_activity_id=event.object_id,
                )
            db.query(ActivityEnrichmentJob).filter(
                ActivityEnrichmentJob.user_id == user_id,
                ActivityEnrichmentJob.strava_activity_id == event.object_id,
            ).delete(synchronize_session=False)
            db.commit()
        elif event.aspect_type in ("create", "update"):
            from app.main import request_activity_enrichment

            await request_activity_enrichment(
                event.object_id,
                user_id=user_id,
                trigger_source="webhook",
                immediate=False,
            )
        _finish_event(db, event_id)
    finally:
        db.close()


async def process_pending_strava_webhooks_once(limit: int = 20) -> int:
    now = _utcnow_naive()
    db = SessionLocal()
    try:
        db.query(StravaWebhookEvent).filter(
            StravaWebhookEvent.expires_at <= now,
            StravaWebhookEvent.status.in_(("processed", "failed")),
        ).delete(synchronize_session=False)
        db.commit()
        candidate_ids = [
            event_id
            for (event_id,) in (
                db.query(StravaWebhookEvent.id)
                .filter(
                    StravaWebhookEvent.attempts < WEBHOOK_MAX_ATTEMPTS,
                    or_(
                        StravaWebhookEvent.status.in_(("pending", "retry")),
                        (
                            StravaWebhookEvent.status == "processing"
                        )
                        & (StravaWebhookEvent.next_attempt_at <= now),
                    ),
                    or_(
                        StravaWebhookEvent.next_attempt_at.is_(None),
                        StravaWebhookEvent.next_attempt_at <= now,
                    ),
                )
                .order_by(StravaWebhookEvent.received_at.asc())
                .limit(limit)
                .all()
            )
        ]
    finally:
        db.close()

    processed = 0
    for event_id in candidate_ids:
        db = SessionLocal()
        try:
            claimed = (
                db.query(StravaWebhookEvent)
                .filter(
                    StravaWebhookEvent.id == event_id,
                    StravaWebhookEvent.attempts < WEBHOOK_MAX_ATTEMPTS,
                    or_(
                        StravaWebhookEvent.status.in_(("pending", "retry")),
                        (
                            StravaWebhookEvent.status == "processing"
                        )
                        & (StravaWebhookEvent.next_attempt_at <= _utcnow_naive()),
                    ),
                    or_(
                        StravaWebhookEvent.next_attempt_at.is_(None),
                        StravaWebhookEvent.next_attempt_at <= _utcnow_naive(),
                    ),
                )
                .update(
                    {
                        StravaWebhookEvent.status: "processing",
                        StravaWebhookEvent.attempts: StravaWebhookEvent.attempts + 1,
                        StravaWebhookEvent.next_attempt_at: _utcnow_naive()
                        + timedelta(minutes=WEBHOOK_PROCESSING_LEASE_MINUTES),
                    },
                    synchronize_session=False,
                )
            )
            db.commit()
        finally:
            db.close()
        if not claimed:
            continue

        try:
            await _process_event(event_id)
            processed += 1
        except Exception as exc:
            logger.error("Could not process Strava webhook; details withheld")
            db = SessionLocal()
            try:
                event = (
                    db.query(StravaWebhookEvent)
                    .filter(StravaWebhookEvent.id == event_id)
                    .first()
                )
                if event:
                    event.status = "failed" if event.attempts >= WEBHOOK_MAX_ATTEMPTS else "retry"
                    event.next_attempt_at = (
                        None
                        if event.status == "failed"
                        else _utcnow_naive()
                        + timedelta(seconds=min(2 ** event.attempts, 3600))
                    )
                    event.last_error = type(exc).__name__[:64]
                    db.commit()
            finally:
                db.close()
    return processed


def run_strava_webhook_worker() -> None:
    while True:
        try:
            processed = asyncio.run(process_pending_strava_webhooks_once())
            if processed:
                logger.info("Processed %s Strava webhook event(s)", processed)
        except Exception:
            logger.error("Error in Strava webhook worker; details withheld")
        # Keep the worker cadence independent from activity enrichment retries.
        time.sleep(2)
