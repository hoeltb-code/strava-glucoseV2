import asyncio
import hmac
import logging
import math
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional

import httpx
from sqlalchemy import or_

from app.database import SessionLocal
from app.models import StravaApiRequestMetric, StravaConnectionState, StravaToken
from app.secrets import decrypt_secret, encrypt_secret
from app.settings import settings
from app.strava_capacity import add_event
from app.strava_revocations import (
    cancel_for_new_authorization, protect_local_removal, retire_unauthorized,
    revoke_snapshots, revoke_user, snapshot_of, snapshots,
    AuthorizationSnapshot,
)

logger = logging.getLogger(__name__)

STRAVA_CLIENT_ID = settings.STRAVA_CLIENT_ID
STRAVA_CLIENT_SECRET = settings.STRAVA_CLIENT_SECRET
STRAVA_REDIRECT_URI = settings.STRAVA_REDIRECT_URI
STRAVA_BASE_URL = settings.STRAVA_API_BASE_URL.rstrip("/")
STRAVA_OAUTH_TOKEN_URL = "https://www.strava.com/oauth/token"
STRAVA_OAUTH_REVOKE_URL = "https://www.strava.com/oauth/revoke"
STRAVA_REQUEST_SEMAPHORE = threading.BoundedSemaphore(4)
TOKEN_REFRESH_LEASE_SECONDS = 30
TOKEN_REFRESH_WAIT_SECONDS = 35


def _read_strava_token(value: Optional[str]) -> str:
    token = decrypt_secret(value)
    if not token:
        raise RuntimeError("Un jeton Strava est absent ou invalide.")
    return token


def _store_strava_token(value: str) -> str:
    encrypted = encrypt_secret(value)
    if encrypted is None:
        raise ValueError("Impossible de chiffrer un jeton Strava absent.")
    return encrypted


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class StravaRateLimitError(httpx.HTTPStatusError):
    def __init__(self, response: httpx.Response):
        super().__init__(
            "Strava rate limit exceeded",
            request=response.request,
            response=response,
        )
        self.retry_after_seconds = self._retry_after(response.headers.get("Retry-After"))

    @staticmethod
    def _retry_after(value: Optional[str]) -> Optional[float]:
        if not value:
            return None
        try:
            seconds = float(value)
            return max(0.0, seconds) if math.isfinite(seconds) else None
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(value)
                if retry_at.tzinfo is None:
                    retry_at = retry_at.astimezone()
                return max(0.0, (retry_at - datetime.now(retry_at.tzinfo)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                return None


class StravaClient:
    """Client Strava connecté à un utilisateur."""

    def __init__(self, user_id: int = 1):
        if not STRAVA_CLIENT_ID or not STRAVA_CLIENT_SECRET:
            raise RuntimeError("STRAVA_CLIENT_ID ou STRAVA_CLIENT_SECRET manquants dans l'environnement.")
        self.user_id = user_id

    def _get_token_record(self, db) -> Optional[StravaToken]:
        return (
            db.query(StravaToken)
            .filter(StravaToken.user_id == self.user_id)
            .order_by(StravaToken.id.desc())
            .first()
        )

    @staticmethod
    def _normalized_scopes(scopes: Any) -> Optional[str]:
        if isinstance(scopes, (list, tuple, set)):
            return ",".join(sorted(str(scope) for scope in scopes))
        if isinstance(scopes, str):
            return scopes[:255]
        return None

    def _save_tokens(
        self,
        db,
        access_token: str,
        refresh_token: str,
        expires_at: int,
        athlete_id: Optional[int] = None,
        scopes: Any = None,
        *,
        oauth_attempt_id: Optional[str] = None,
    ) -> StravaToken:
        token = self._get_token_record(db)
        already_authorized = bool(token and token.athlete_id == athlete_id)
        if token and athlete_id is not None and token.athlete_id != athlete_id:
            protect_local_removal(db, [token], purpose="athlete_replacement")
        if oauth_attempt_id and athlete_id is not None:
            cancel_for_new_authorization(db, athlete_id=athlete_id)
        if token:
            token.access_token = _store_strava_token(access_token)
            token.refresh_token = _store_strava_token(refresh_token)
            token.expires_at = expires_at
            token.refresh_lock_owner = None
            token.refresh_lock_until = None
            if athlete_id is not None:
                token.athlete_id = athlete_id
        else:
            token = StravaToken(
                user_id=self.user_id,
                access_token=_store_strava_token(access_token),
                refresh_token=_store_strava_token(refresh_token),
                expires_at=expires_at,
                athlete_id=athlete_id,
            )
            db.add(token)

        if athlete_id is not None:
            state = (
                db.query(StravaConnectionState)
                .filter(StravaConnectionState.user_id == self.user_id)
                .first()
            )
            if state is None:
                state = StravaConnectionState(
                    user_id=self.user_id,
                    athlete_id=athlete_id,
                )
                db.add(state)
            elif state.connection_status != "connected" or oauth_attempt_id:
                state.connected_at = _utcnow_naive()
            state.athlete_id = athlete_id
            state.granted_scopes = self._normalized_scopes(scopes) or state.granted_scopes
            state.connection_status = "connected"
            state.refresh_failure_count = 0
            state.last_refresh_failure_at = None
            state.last_refresh_error = None

        if oauth_attempt_id:
            add_event(
                db, event_type="connected", source="oauth", user_id=self.user_id,
                athlete_id=athlete_id,
                reason_code="reauthorized" if already_authorized else None,
                deduplication_key=f"oauth-connected:{oauth_attempt_id}",
            )
        db.commit()
        db.refresh(token)
        return token

    def _delete_tokens(self, db, connection_status: str = "reauth_required") -> None:
        token_records = (
            db.query(StravaToken)
            .filter(StravaToken.user_id == self.user_id)
            .all()
        )
        protect_local_removal(db, token_records, purpose="unauthorized")
        athlete_ids = {token.athlete_id for token in token_records if token.athlete_id is not None}
        for athlete_id in athlete_ids:
            add_event(
                db, event_type="local_authorization_lost", source="api",
                user_id=self.user_id, athlete_id=athlete_id,
            )
        db.query(StravaToken).filter(StravaToken.user_id == self.user_id).delete(
            synchronize_session=False
        )
        if athlete_ids:
            (
                db.query(StravaConnectionState)
                .filter(StravaConnectionState.athlete_id.in_(athlete_ids))
                .update(
                    {StravaConnectionState.connection_status: "reauth_required"},
                    synchronize_session=False,
                )
            )
        db.commit()

    def _request_authorization_snapshot(self, kwargs):
        authorization = (kwargs.get("headers") or {}).get("Authorization", "")
        if not authorization.startswith("Bearer "):
            return None
        db = SessionLocal()
        try:
            for row in db.query(StravaToken).filter_by(user_id=self.user_id).all():
                if hmac.compare_digest(_read_strava_token(row.access_token), authorization[7:]):
                    return snapshot_of(db, row)
        finally:
            db.close()
        return None

    async def _delete_tokens_after_unauthorized(self, snapshot=None) -> None:
        await retire_unauthorized(snapshot, user_id=self.user_id, session_factory=SessionLocal)

    async def _prepare_athlete_replacement(self, athlete_id):
        if athlete_id is None:
            return
        db = SessionLocal()
        try:
            items = snapshots(db, self.user_id, excluding_athlete=athlete_id)
        finally:
            db.close()
        if items:
            await revoke_snapshots(items, purpose="athlete_replacement", session_factory=SessionLocal, allow_orphan=True)

    def _record_received_authorization(self, data, attempt_id):
        athlete_id = data.get("athlete", {}).get("id")
        if athlete_id is None:
            return
        db = SessionLocal()
        try:
            known = db.query(StravaToken.id).filter_by(athlete_id=athlete_id).first() is not None
            cancel_for_new_authorization(db, athlete_id=athlete_id)
            add_event(db, event_type="connected", source="oauth", user_id=self.user_id, athlete_id=athlete_id,
                      reason_code="reauthorized" if known else None,
                      deduplication_key=f"oauth-connected:{attempt_id}")
            db.commit()
        except Exception:
            db.rollback()
            logger.error("Received OAuth grant accounting unavailable; details withheld")
        finally:
            db.close()

    async def _recover_unpersisted_authorization(self, data, attempt_id):
        credential = data.get("refresh_token") or data.get("access_token")
        if not credential:
            return
        item = AuthorizationSnapshot(self.user_id, data.get("athlete", {}).get("id"), None, None,
                                     _utcnow_naive(), credential,
                                     "refresh_token" if data.get("refresh_token") else "access_token")
        try:
            await revoke_snapshots([item], purpose="oauth_persistence_failure", session_factory=SessionLocal, allow_orphan=True)
        except Exception:
            # A database outage must not prevent the immediate best-effort revoke.
            # Never include the in-memory credential or provider body in a log.
            try:
                async with httpx.AsyncClient() as client:
                    result = await client.post(STRAVA_OAUTH_REVOKE_URL,
                        auth=(str(STRAVA_CLIENT_ID), str(STRAVA_CLIENT_SECRET)),
                        data={"token": credential, "token_type_hint": item.credential_kind}, timeout=15.0)
                if result.status_code != 200:
                    logger.error("Unpersisted OAuth grant may be orphaned; durable recovery unavailable")
            except Exception:
                logger.error("Unpersisted OAuth grant may be orphaned; durable recovery unavailable")

    def _record_refresh_failure(self, error: Exception) -> None:
        db = SessionLocal()
        try:
            state = (
                db.query(StravaConnectionState)
                .filter(StravaConnectionState.user_id == self.user_id)
                .first()
            )
            if state:
                state.refresh_failure_count += 1
                state.last_refresh_failure_at = _utcnow_naive()
                state.last_refresh_error = type(error).__name__[:64]
                db.commit()
        except Exception:
            db.rollback()
            logger.error("Could not persist Strava refresh failure; details withheld")
        finally:
            db.close()

    def _record_api_metric(
        self,
        method: str,
        path: str,
        response: Optional[httpx.Response],
        duration_ms: int,
        error: Optional[Exception] = None,
    ) -> None:
        safe_segments = [
            "{id}" if segment.isdigit() else segment
            for segment in path.split("?")[0].strip("/").split("/")
            if segment
        ]
        endpoint = "/" + "/".join(safe_segments[:4])
        db = SessionLocal()
        try:
            headers = response.headers if response is not None else {}
            db.add(
                StravaApiRequestMetric(
                    method=method[:8],
                    endpoint=endpoint[:64],
                    is_write=method.upper() not in ("GET", "HEAD"),
                    status_code=response.status_code if response is not None else None,
                    duration_ms=max(0, duration_ms),
                    rate_limit_limit=headers.get("X-RateLimit-Limit"),
                    rate_limit_usage=headers.get("X-RateLimit-Usage"),
                    read_rate_limit_limit=headers.get("X-ReadRateLimit-Limit"),
                    read_rate_limit_usage=headers.get("X-ReadRateLimit-Usage"),
                    error_class=type(error).__name__[:32] if error else None,
                )
            )
            db.commit()
        except Exception:
            db.rollback()
            logger.error("Could not persist Strava API metric; details withheld")
        finally:
            db.close()

    async def _request(
        self,
        method: str,
        url: str,
        *,
        path: str,
        track_metric: bool = True,
        **kwargs,
    ) -> httpx.Response:
        authorization_snapshot = self._request_authorization_snapshot(kwargs) if url.startswith(STRAVA_BASE_URL) else None
        await asyncio.to_thread(STRAVA_REQUEST_SEMAPHORE.acquire)
        started = time.monotonic()
        response = None
        error = None
        try:
            async with httpx.AsyncClient() as client:
                response = await client.request(method, url, **kwargs)
            if response.status_code == 429:
                error = StravaRateLimitError(response)
                raise error
            if response.status_code == 401 and url.startswith(STRAVA_BASE_URL):
                await self._delete_tokens_after_unauthorized(authorization_snapshot)
            response.raise_for_status()
            return response
        except Exception as exc:
            error = error or exc
            raise
        finally:
            if track_metric:
                self._record_api_metric(
                    method,
                    path,
                    response,
                    round((time.monotonic() - started) * 1000),
                    error,
                )
            STRAVA_REQUEST_SEMAPHORE.release()

    async def _acquire_refresh_lease(self, owner: str) -> None:
        deadline = time.monotonic() + TOKEN_REFRESH_WAIT_SECONDS
        while True:
            db = SessionLocal()
            try:
                now = _utcnow_naive()
                claimed = (
                    db.query(StravaToken)
                    .filter(
                        StravaToken.user_id == self.user_id,
                        or_(
                            StravaToken.refresh_lock_until.is_(None),
                            StravaToken.refresh_lock_until <= now,
                            StravaToken.refresh_lock_owner == owner,
                        ),
                    )
                    .update(
                        {
                            StravaToken.refresh_lock_owner: owner,
                            StravaToken.refresh_lock_until: now
                            + timedelta(seconds=TOKEN_REFRESH_LEASE_SECONDS),
                        },
                        synchronize_session=False,
                    )
                )
                db.commit()
                if claimed:
                    return
                if not self._get_token_record(db):
                    raise RuntimeError("Aucun token Strava trouvé pour cet utilisateur.")
            finally:
                db.close()

            if time.monotonic() >= deadline:
                raise TimeoutError("Timed out waiting for the Strava token refresh lease.")
            await asyncio.sleep(0.2)

    def _release_refresh_lease(self, owner: str) -> None:
        db = SessionLocal()
        try:
            (
                db.query(StravaToken)
                .filter(
                    StravaToken.user_id == self.user_id,
                    StravaToken.refresh_lock_owner == owner,
                )
                .update(
                    {
                        StravaToken.refresh_lock_owner: None,
                        StravaToken.refresh_lock_until: None,
                    },
                    synchronize_session=False,
                )
            )
            db.commit()
        except Exception:
            db.rollback()
            logger.error("Could not release Strava refresh lease; details withheld")
        finally:
            db.close()

    async def revoke_authorization(self, *, purpose="user_disconnect") -> bool:
        return await revoke_user(self.user_id, purpose=purpose, session_factory=SessionLocal)

    async def exchange_code(self, code: str) -> Dict[str, Any]:
        """Échange le code OAuth Strava et enregistre les tokens en base."""
        data = await self.exchange_code_payload(code)
        attempt_id = uuid.uuid4().hex
        self._record_received_authorization(data, attempt_id)
        db = SessionLocal()
        try:
            await self._prepare_athlete_replacement(data.get("athlete", {}).get("id"))
            self._save_tokens(
                db,
                data["access_token"],
                data["refresh_token"],
                data["expires_at"],
                data.get("athlete", {}).get("id"),
                data.get("scope"),
                oauth_attempt_id=attempt_id,
            )
        except Exception:
            db.rollback()
            await self._recover_unpersisted_authorization(data, attempt_id)
            raise RuntimeError("Strava authorization could not be persisted; recovery recorded when available") from None
        finally:
            db.close()
        logger.info("Strava OAuth authorization saved")
        return data

    async def exchange_code_payload(self, code: str) -> Dict[str, Any]:
        """Échange le code OAuth Strava et renvoie la charge utile sans persister les tokens."""
        response = await self._request(
            "POST",
            STRAVA_OAUTH_TOKEN_URL,
            path="/oauth/token",
            track_metric=False,
            data={
                "client_id": STRAVA_CLIENT_ID,
                "client_secret": STRAVA_CLIENT_SECRET,
                "code": code,
                "grant_type": "authorization_code",
            },
            timeout=15.0,
        )
        return response.json()

    async def ensure_token(self) -> str:
        """Renvoie un token valide et sérialise son renouvellement entre workers."""
        db = SessionLocal()
        try:
            token = self._get_token_record(db)
            if not token:
                raise RuntimeError("Aucun token Strava trouvé pour cet utilisateur.")
            if token.expires_at > int(time.time()) + 60:
                return _read_strava_token(token.access_token)
        finally:
            db.close()

        lease_owner = uuid.uuid4().hex
        await self._acquire_refresh_lease(lease_owner)
        try:
            db = SessionLocal()
            try:
                token = self._get_token_record(db)
                if not token:
                    raise RuntimeError("Aucun token Strava trouvé pour cet utilisateur.")
                if token.expires_at > int(time.time()) + 60:
                    return _read_strava_token(token.access_token)

                try:
                    authorization_snapshot = snapshot_of(db, token)
                    response = await self._request(
                        "POST",
                        STRAVA_OAUTH_TOKEN_URL,
                        path="/oauth/token",
                        track_metric=False,
                        data={
                            "client_id": STRAVA_CLIENT_ID,
                            "client_secret": STRAVA_CLIENT_SECRET,
                            "grant_type": "refresh_token",
                            "refresh_token": _read_strava_token(token.refresh_token),
                        },
                        timeout=15.0,
                    )
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code == 401:
                        await self._delete_tokens_after_unauthorized(authorization_snapshot)
                    self._record_refresh_failure(exc)
                    raise
                except Exception as exc:
                    db.rollback()
                    self._record_refresh_failure(exc)
                    raise

                data = response.json()
                token = self._save_tokens(
                    db,
                    data["access_token"],
                    data["refresh_token"],
                    data["expires_at"],
                    data.get("athlete", {}).get("id", token.athlete_id),
                )
                logger.info("Strava authorization refreshed")
                return _read_strava_token(token.access_token)
            finally:
                db.close()
        finally:
            self._release_refresh_lease(lease_owner)

    async def _get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        access_token = await self.ensure_token()
        response = await self._request(
            "GET",
            f"{STRAVA_BASE_URL}{path}",
            path=path,
            headers={"Authorization": f"Bearer {access_token}"},
            params=params or {},
            timeout=20.0,
        )
        return response.json()

    async def _put(self, path: str, data: Dict[str, Any]) -> Any:
        access_token = await self.ensure_token()
        response = await self._request(
            "PUT",
            f"{STRAVA_BASE_URL}{path}",
            path=path,
            headers={"Authorization": f"Bearer {access_token}"},
            data=data,
            timeout=20.0,
        )
        return response.json()

    async def list_activities(self, per_page: int = 1) -> List[Dict[str, Any]]:
        return await self._get("/athlete/activities", params={"per_page": per_page, "page": 1})

    async def get_activity(self, activity_id: int) -> Dict[str, Any]:
        return await self._get(f"/activities/{activity_id}")

    async def update_activity_description(self, activity_id: int, description: str) -> Dict[str, Any]:
        if len(description or "") > 1800:
            raise ValueError("Description Strava supérieure à 1800 caractères ; aucune modification envoyée.")
        return await self._put(f"/activities/{activity_id}", data={"description": description or ""})

    async def get_streams(
        self,
        activity_id: int,
        keys: str = "time,latlng,altitude,heartrate,cadence,velocity_smooth,moving,distance,watts,grade_smooth,temp",
        key_by_type: bool = True,
    ) -> Dict[str, Any]:
        params = {"keys": keys, "key_by_type": "true" if key_by_type else "false"}
        return await self._get(f"/activities/{activity_id}/streams", params=params)
