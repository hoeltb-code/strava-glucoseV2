# app/routers/auth_strava.py

from typing import Optional
import hmac
import secrets
from urllib.parse import urlencode, urlsplit

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

from app.database import SessionLocal
from app.models import StravaConnectionState, StravaToken, User
from app.settings import settings
from app.strava_client import StravaClient

router = APIRouter(tags=["auth-strava"])
templates = Jinja2Templates(directory="templates")
_STATE_SERIALIZER = URLSafeTimedSerializer(settings.SECRET_KEY, salt="strava-oauth-state")
OAUTH_STATE_MAX_AGE_SECONDS = 600


def _encode_state(user_id: int, next_path: Optional[str], nonce: str) -> str:
    return _STATE_SERIALIZER.dumps({"user_id": user_id, "next": next_path, "nonce": nonce})


def _decode_state(state: Optional[str], session_nonce: Optional[str]) -> tuple[int, Optional[str]]:
    try:
        if not state or not isinstance(session_nonce, str) or not session_nonce:
            raise BadSignature("missing OAuth state")
        data = _STATE_SERIALIZER.loads(state, max_age=OAUTH_STATE_MAX_AGE_SECONDS)
        if not hmac.compare_digest(str(data.get("nonce", "")), session_nonce):
            raise BadSignature("OAuth state does not match the session")
        user_id = int(data["user_id"])
        next_path = data.get("next")
        if next_path:
            parsed = urlsplit(next_path)
            if not next_path.startswith("/") or next_path.startswith("//") or parsed.netloc or parsed.scheme:
                next_path = None
        return user_id, next_path
    except (BadSignature, SignatureExpired, KeyError, TypeError, ValueError):
        raise HTTPException(400, "Invalid or expired OAuth state returned by Strava")


@router.get("/auth/strava")
def auth_strava(
    request: Request,
    user_id: int = 1,
    next: Optional[str] = Query(default=None),
):
    """
    Démarre le flux OAuth Strava pour un utilisateur donné (user_id).

    En pratique :
      1) Tu fais /auth/login → tu récupères user_id dans la réponse
      2) Tu appelles /auth/strava?user_id=CE_ID
    Le user_id est passé à Strava via le paramètre 'state'.
    """
    try:
        session_user_id = int(request.session.get("user_id"))
    except (TypeError, ValueError):
        session_user_id = None
    if session_user_id != user_id:
        raise HTTPException(status_code=403, detail="Authenticated user does not match Strava account")
    next_path = next if next and next.startswith("/") and not next.startswith("//") else None
    nonce = secrets.token_urlsafe(32)
    request.session["strava_oauth_nonce"] = nonce
    state = _encode_state(user_id, next_path, nonce)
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
    return RedirectResponse(url)


@router.get("/auth/callback", response_class=HTMLResponse)
async def auth_callback(
    request: Request,
    code: str = "",
    error: str = "",
    state: Optional[str] = Query(default=None),
):
    """
    Callback Strava : reçoit le code d'autorisation + le state (ici user_id).
    Enregistre les tokens Strava en base, puis affiche une page
    qui redirige vers le dashboard utilisateur.
    """
    if error:
        raise HTTPException(400, f"OAuth error: {error}")

    user_id, next_path = _decode_state(
        state,
        request.session.pop("strava_oauth_nonce", None),
    )
    try:
        callback_session_user_id = int(request.session.get("user_id"))
    except (TypeError, ValueError):
        callback_session_user_id = None
    if callback_session_user_id != user_id:
        raise HTTPException(status_code=403, detail="Authenticated user does not match OAuth state")

    cli = StravaClient(user_id=user_id)
    data = await cli.exchange_code_payload(code)

    athlete_id = data.get("athlete", {}).get("id")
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
            existing_user = db.query(User).filter(User.id == existing_owner_id).first()
            existing_email = existing_user.email if existing_user else "un autre compte"
            return templates.TemplateResponse(
                "error.html",
                {
                    "request": request,
                    "title": "Compte Strava déjà rattaché",
                    "message": (
                        "Ce compte Strava est déjà attaché au compte "
                        f"{existing_email}. Déconnecte d'abord Strava de ce compte "
                        "avant de l'associer à un nouvel utilisateur."
                    ),
                    "back_url": next_path or f"/ui/user/{user_id}/welcome",
                },
                status_code=409,
            )
    finally:
        db.close()

    db = SessionLocal()
    try:
        cli._save_tokens(
            db,
            data["access_token"],
            data["refresh_token"],
            data["expires_at"],
            athlete_id,
            data.get("scope"),
        )
    finally:
        db.close()

    print(
        "✅ Strava tokens enregistrés en base pour :",
        {"user_id": user_id, "athlete_id": athlete_id},
    )

    if next_path and next_path.startswith("/"):
        return RedirectResponse(url=next_path)

    return templates.TemplateResponse(
        "auth_strava_callback.html",
        {
            "request": request,
            "user_id": user_id,
        },
    )
