# app/routers/auth_strava.py

from typing import Optional
import hmac
import logging
import secrets
import uuid
from urllib.parse import urlencode, urlsplit

import httpx
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

from app.database import SessionLocal
from app.models import StravaConnectionState, StravaToken, User
from app.settings import settings
from app.strava_client import StravaClient
from app.strava_capacity import add_event, oauth_failure_reason
from app.strava_revocations import delay_for_oauth
from app.strava_privacy import install_strava_privacy_filters

install_strava_privacy_filters()

router = APIRouter(tags=["auth-strava"])
templates = Jinja2Templates(directory="templates")
_STATE_SERIALIZER = URLSafeTimedSerializer(settings.SECRET_KEY, salt="strava-oauth-state")
OAUTH_STATE_MAX_AGE_SECONDS = 600
MAX_PENDING_STATES = 5
logger = logging.getLogger(__name__)


def _record_oauth(event_type, user_id=None, *, attempt_id=None, reason=None, http_status=None):
    db = SessionLocal()
    try:
        add_event(
            db, event_type=event_type, source="oauth", user_id=user_id,
            reason_code=reason, provider_error_code=reason, http_status=http_status,
            deduplication_key=f"oauth-{'start' if event_type == 'oauth_started' else 'failed'}:{attempt_id or uuid.uuid4().hex}",
        )
        if event_type == "oauth_started":
            delay_for_oauth(db, user_id)
        db.commit()
    except Exception:
        db.rollback()
        # Do not log exceptions or request URLs: they may carry OAuth secrets.
        logger.error("[STRAVA CAPACITY] OAuth accounting could not be persisted")
    finally:
        db.close()


class OAuthStateError(HTTPException):
    def __init__(self, reason: str):
        super().__init__(400, "Invalid or expired OAuth state returned by Strava")
        self.reason = reason


def _pending_nonces(session: dict) -> list[str]:
    pending = session.get("strava_oauth_nonces", [])
    nonces = [value for value in pending if isinstance(value, str) and value] if isinstance(pending, list) else []
    legacy = session.get("strava_oauth_nonce")
    if isinstance(legacy, str) and legacy and legacy not in nonces:
        nonces.append(legacy)
    return nonces[-MAX_PENDING_STATES:]


def _consume_nonce(session: dict, nonce: str) -> None:
    remaining = [value for value in _pending_nonces(session) if not hmac.compare_digest(value, nonce)]
    if remaining:
        session["strava_oauth_nonces"] = remaining
        session["strava_oauth_nonce"] = remaining[-1]
    else:
        session.pop("strava_oauth_nonces", None)
        session.pop("strava_oauth_nonce", None)


def _encode_state(user_id: int, next_path: Optional[str], nonce: str) -> str:
    return _STATE_SERIALIZER.dumps({"user_id": user_id, "next": next_path, "nonce": nonce})


def _validated_state(state: Optional[str], session_nonce) -> tuple[int, Optional[str], str]:
    if not state:
        raise OAuthStateError("missing_state")
    try:
        data = _STATE_SERIALIZER.loads(state, max_age=OAUTH_STATE_MAX_AGE_SECONDS)
    except SignatureExpired:
        raise OAuthStateError("expired_state") from None
    except (BadSignature, TypeError, ValueError):
        raise OAuthStateError("invalid_state") from None
    if not isinstance(data, dict):
        raise OAuthStateError("invalid_state")
    nonce = data.get("nonce")
    if not isinstance(nonce, str) or not nonce:
        raise OAuthStateError("invalid_state")
    candidates = [session_nonce] if isinstance(session_nonce, str) else session_nonce if isinstance(session_nonce, list) else []
    candidates = [value for value in candidates if isinstance(value, str) and value]
    if not candidates:
        raise OAuthStateError("missing_session")
    if not any(hmac.compare_digest(nonce, value) for value in candidates):
        raise OAuthStateError("session_mismatch")
    try:
        user_id = int(data["user_id"])
        next_path = data.get("next")
        if next_path:
            parsed = urlsplit(next_path)
            if not next_path.startswith("/") or next_path.startswith("//") or parsed.netloc or parsed.scheme:
                next_path = None
        return user_id, next_path, nonce
    except (KeyError, TypeError, ValueError):
        raise OAuthStateError("invalid_state") from None


def _decode_state(state: Optional[str], session_nonce) -> tuple[int, Optional[str]]:
    user_id, next_path, _ = _validated_state(state, session_nonce)
    return user_id, next_path


def _callback_origin_matches(request: Request) -> bool:
    callback = urlsplit(settings.STRAVA_REDIRECT_URI)
    public = urlsplit((getattr(settings, "APP_BASE_URL", None) or settings.STRAVA_REDIRECT_URI).strip())
    return (
        callback.scheme in {"http", "https"}
        and bool(callback.hostname)
        and (public.scheme.lower(), public.netloc.lower()) == (callback.scheme.lower(), callback.netloc.lower())
        and request.url.hostname == callback.hostname
    )


def _state_error_response(request: Request, reason: str):
    try:
        user_id = int(request.session.get("user_id"))
    except (TypeError, ValueError):
        user_id = None
    _record_oauth("oauth_failed", user_id, reason=reason)
    logger.warning(
        "[STRAVA OAUTH] reason=%s session_present=%s pending_requests=%s callback_host=%s configured_callback_host=%s",
        reason, user_id is not None, len(_pending_nonces(request.session)),
        request.url.hostname, urlsplit(settings.STRAVA_REDIRECT_URI).hostname,
    )
    messages = {
        "configuration_mismatch": "La connexion Strava est temporairement indisponible : l’adresse de retour doit utiliser le même domaine que le site. La configuration du serveur doit être corrigée.",
        "expired_state": "La demande de connexion à Strava a expiré après 10 minutes. Si tu viens de créer ton compte Strava, relance maintenant la connexion depuis Running Data Plan.",
        "missing_session": "La session n’a pas été retrouvée au retour de Strava. Reconnecte-toi à Running Data Plan et relance la connexion Strava dans le même navigateur et sur la même adresse du site.",
        "session_mismatch": "Cette demande de connexion ne correspond plus à celles en cours. Relance la connexion Strava depuis Running Data Plan, dans ce navigateur.",
        "missing_state": "Le retour de Strava ne contient pas la demande de connexion attendue. Relance la connexion depuis Running Data Plan.",
        "invalid_state": "Cette demande de connexion Strava n’est plus valide. Relance la connexion depuis Running Data Plan.",
    }
    return templates.TemplateResponse(
        request=request,
        name="auth_strava_error.html",
        context={"message": messages[reason], "user_id": user_id, "configuration_error": reason == "configuration_mismatch"},
        status_code=503 if reason == "configuration_mismatch" else 400,
        headers={"Cache-Control": "no-store"},
    )


def _capacity_error_response(request: Request, user_id: int):
    return templates.TemplateResponse(
        request=request,
        name="auth_strava_error.html",
        context={
            "message": (
                "Strava a bloqué la connexion car le nombre maximum d’athlètes "
                "autorisés pour Running Data Plan est atteint."
            ),
            "user_id": user_id,
            "configuration_error": False,
            "capacity_error": True,
        },
        status_code=400,
        headers={"Cache-Control": "no-store"},
    )


@router.get("/auth/strava")
def auth_strava(
    request: Request,
    user_id: int = 1,
    next: Optional[str] = Query(default=None),
):
    """
    Démarre le flux OAuth Strava pour un utilisateur donné (user_id).

    L'utilisateur doit déjà être connecté à Running Data Plan dans ce navigateur.
    Le state signé lie la demande à ce compte et à la session pendant 10 minutes.
    """
    try:
        session_user_id = int(request.session.get("user_id"))
    except (TypeError, ValueError):
        session_user_id = None
    if session_user_id != user_id:
        raise HTTPException(status_code=403, detail="Authenticated user does not match Strava account")
    if not _callback_origin_matches(request):
        return _state_error_response(request, "configuration_mismatch")
    next_path = next if next and next.startswith("/") and not next.startswith("//") else None
    nonce = secrets.token_urlsafe(32)
    request.session["strava_oauth_nonces"] = (_pending_nonces(request.session) + [nonce])[-MAX_PENDING_STATES:]
    request.session["strava_oauth_nonce"] = nonce
    state = _encode_state(user_id, next_path, nonce)
    attempt_id = uuid.uuid4().hex
    attempts = request.session.get("strava_oauth_attempts", {})
    attempts = {key: value for key, value in attempts.items() if key in _pending_nonces(request.session)} if isinstance(attempts, dict) else {}
    attempts[nonce] = attempt_id
    request.session["strava_oauth_attempts"] = attempts
    _record_oauth("oauth_started", user_id, attempt_id=attempt_id)
    scopes = "activity:read_all,activity:write"
    url = "https://www.strava.com/oauth/authorize?" + urlencode(
        {
            "client_id": settings.STRAVA_CLIENT_ID,
            "redirect_uri": settings.STRAVA_REDIRECT_URI,
            "response_type": "code",
            "approval_prompt": "auto",
            "scope": scopes,
            "state": state,
        }
    )
    return RedirectResponse(url, headers={"Cache-Control": "no-store"})


@router.get("/auth/callback", response_class=HTMLResponse)
async def auth_callback(
    request: Request,
    code: str = "",
    error: str = "",
    state: Optional[str] = Query(default=None),
):
    """
    Callback Strava : reçoit le code d'autorisation et vérifie le state signé.
    Enregistre les tokens Strava en base, puis affiche une page
    qui redirige vers le dashboard utilisateur.
    """
    try:
        user_id, next_path, nonce = _validated_state(state, _pending_nonces(request.session))
    except OAuthStateError as exc:
        return _state_error_response(request, exc.reason)
    try:
        callback_session_user_id = int(request.session.get("user_id"))
    except (TypeError, ValueError):
        callback_session_user_id = None
    if callback_session_user_id != user_id:
        _record_oauth("oauth_failed", reason="session_user_mismatch")
        raise HTTPException(status_code=403, detail="Authenticated user does not match OAuth state")

    attempts = request.session.get("strava_oauth_attempts", {})
    attempt_id = attempts.pop(nonce, None) if isinstance(attempts, dict) else None
    request.session["strava_oauth_attempts"] = attempts if isinstance(attempts, dict) else {}
    attempt_id = attempt_id or uuid.uuid4().hex
    _consume_nonce(request.session, nonce)
    if error:
        reason = oauth_failure_reason(error, {"error_description": request.query_params.get("error_description", "")})
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason=reason)
        if reason == "capacity_reached":
            return _capacity_error_response(request, user_id)
        raise HTTPException(400, f"Strava OAuth: {reason}")
    if not code:
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason="missing_code")
        raise HTTPException(400, "Missing Strava authorization code")
    db = SessionLocal()
    try:
        account_exists = db.query(User.id).filter(User.id == user_id).first() is not None
    except Exception:
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason="local_persistence_failure")
        raise HTTPException(503, "La connexion Strava est temporairement indisponible. Réessaie plus tard.") from None
    finally:
        db.close()
    if not account_exists:
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason="local_persistence_failure")
        raise HTTPException(404, "Compte introuvable. Reconnecte-toi avant de lier Strava.")
    cli = StravaClient(user_id=user_id)
    try:
        data = await cli.exchange_code_payload(code)
    except httpx.HTTPStatusError as exc:
        try:
            payload = exc.response.json()
        except ValueError:
            payload = None
        reason = oauth_failure_reason(payload=payload, status=exc.response.status_code)
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason=reason, http_status=exc.response.status_code)
        if reason == "capacity_reached":
            return _capacity_error_response(request, user_id)
        raise HTTPException(502, f"Strava OAuth: {reason}") from None
    except httpx.HTTPError:
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason="network_error")
        raise HTTPException(502, "Strava OAuth: network_error") from None

    athlete_id = data.get("athlete", {}).get("id")
    if athlete_id is not None:
        cli._record_received_authorization(data, attempt_id)
    db = SessionLocal()
    try:
        existing_token = None
        existing_state = None
        if athlete_id is not None:
            existing_token = (
                db.query(StravaToken)
                .filter(StravaToken.athlete_id == athlete_id, StravaToken.user_id != user_id)
                .order_by(StravaToken.id.desc())
                .first()
            )
            existing_state = (
                db.query(StravaConnectionState)
                .filter(
                    StravaConnectionState.athlete_id == athlete_id,
                    StravaConnectionState.user_id != user_id,
                )
                .first()
            )
        existing_owner_id = (
            existing_token.user_id if existing_token else
            existing_state.user_id if existing_state else None
        )
        if existing_owner_id is not None:
            _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason="account_conflict", http_status=409)
            if existing_token is not None:
                # Preserve the established owner and its newly rotated credentials.
                # Do not revoke an authorization already retained by another account.
                StravaClient(user_id=existing_owner_id)._save_tokens(db, data["access_token"],
                    data["refresh_token"], data["expires_at"], athlete_id, data.get("scope"))
            else:
                await cli._recover_unpersisted_authorization(data, attempt_id)
            return templates.TemplateResponse(
                "error.html",
                {
                    "request": request,
                    "title": "Compte Strava déjà rattaché",
                    "message": (
                        "Ce compte Strava est déjà attaché à un autre compte Running Data Plan. Déconnecte d'abord Strava de ce compte "
                        "avant de l'associer à un nouvel utilisateur."
                    ),
                    "back_url": next_path or f"/ui/user/{user_id}/welcome",
                },
                status_code=409,
            )
    except Exception:
        db.rollback()
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason="local_persistence_failure")
        if existing_token is None:
            await cli._recover_unpersisted_authorization(data, attempt_id)
        raise HTTPException(502, "La connexion Strava n’a pas pu être enregistrée. Réessaie plus tard.") from None
    finally:
        db.close()

    db = SessionLocal()
    try:
        await cli._prepare_athlete_replacement(athlete_id)
        cli._save_tokens(
            db,
            data["access_token"],
            data["refresh_token"],
            data["expires_at"],
            athlete_id,
            data.get("scope"),
            oauth_attempt_id=attempt_id,
        )
    except Exception:
        db.rollback()
        _record_oauth("oauth_failed", user_id, attempt_id=attempt_id, reason="local_persistence_failure")
        await cli._recover_unpersisted_authorization(data, attempt_id)
        raise HTTPException(502, "La connexion Strava n’a pas pu être enregistrée. Réessaie plus tard.") from None
    finally:
        db.close()

    logger.info("Strava OAuth authorization saved")

    if next_path and next_path.startswith("/"):
        return RedirectResponse(url=next_path, headers={"Cache-Control": "no-store"})

    return templates.TemplateResponse(
        "auth_strava_callback.html",
        {
            "request": request,
            "user_id": user_id,
        },
        headers={"Cache-Control": "no-store"},
    )
