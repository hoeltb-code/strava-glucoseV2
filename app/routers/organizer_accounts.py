import hashlib
import hmac
import logging
import re
import secrets
import smtplib
from datetime import date, datetime, timedelta, timezone
from typing import Callable
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.routing import APIRoute
from fastapi.templating import Jinja2Templates
from passlib.hash import pbkdf2_sha256
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.auth_security import organizer_rate_limited_attempt
from app.database import get_db
from app.models import OrganizerAccount, OrganizerSession
from app.settings import settings

STUDIO = "/ui/gps-3d-studio-organizer"
ACCOUNT = f"{STUDIO}/compte"
PREVIEW = f"{STUDIO}/cartographie"
COOKIE = "organizer_session"
PRIVATE_HEADERS = {"Cache-Control": "private, no-store", "Referrer-Policy": "no-referrer"}
SESSION_TTL = timedelta(days=7)
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}")
CODE_PATTERN = re.compile(r"[0-9]{6}")
CODE_TTL = timedelta(hours=24)
EMAIL_PATTERN = re.compile(r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
TITLES = {
    "inscription": "Créer un compte organisateur",
    "connexion": "Connexion Organizer",
    "verification": "Valider mon adresse e-mail",
    "renvoyer": "Recevoir un nouveau code",
    "oubli": "Mot de passe oublié",
    "reinitialisation": "Choisir un nouveau mot de passe",
    "profil": "Mon profil Organizer",
}
logger = logging.getLogger(__name__)
password_hasher = pbkdf2_sha256.using(rounds=600_000)
dummy_password_hash = password_hasher.hash(secrets.token_urlsafe(32))


class AccountRoute(APIRoute):
    def get_route_handler(self):
        handle = super().get_route_handler()

        async def validated(request: Request):
            try:
                return await handle(request)
            except RequestValidationError:
                # Never send a submitted password or verification code back in validation errors.
                return JSONResponse({"detail": "Vérifiez les données du formulaire."}, 400, headers=PRIVATE_HEADERS)

        return validated


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def code_digest(email: str, code: str) -> str:
    # Keyed so a leaked database cannot be brute-forced over the small 6-digit space.
    return hmac.new(settings.SECRET_KEY.encode(), f"organizer-code:{email}:{code}".encode(), hashlib.sha256).hexdigest()


def is_valid_phone(phone: str) -> bool:
    return re.fullmatch(r"\+?[0-9 .()-]+", phone) is not None and 10 <= len(re.sub(r"\D", "", phone)) <= 15


def parse_event(website: str, race_date: str) -> tuple[str, date | None]:
    website = website.strip()
    url = urlsplit(website)
    if website and (url.scheme not in {"http", "https"} or not url.hostname or url.username is not None
                    or url.password is not None or re.search(r"[\s\\]", website)):
        raise ValueError
    return website, date.fromisoformat(race_date) if race_date else None


def session_hash(request: Request) -> str | None:
    token = request.cookies.get(COOKIE, "")
    return digest(token) if TOKEN_PATTERN.fullmatch(token) else None


def current_account(db: Session, request: Request) -> OrganizerAccount | None:
    hashed = session_hash(request)
    if not settings.ORGANIZER_ACCOUNTS_ENABLED or not hashed:
        return None
    return (
        db.query(OrganizerAccount)
        .join(OrganizerSession, OrganizerSession.account_id == OrganizerAccount.id)
        .filter(OrganizerSession.token_hash == hashed, OrganizerSession.expires_at > now(),
                OrganizerSession.version == OrganizerAccount.session_version, OrganizerAccount.verified_at.is_not(None))
        .first()
    )


def make_router(templates: Jinja2Templates, base_url: Callable[[], str], send_email: Callable[..., None]) -> APIRouter:
    router = APIRouter(prefix=ACCOUNT, tags=["organizer-accounts"], route_class=AccountRoute)

    def enabled() -> None:
        if not settings.ORGANIZER_ACCOUNTS_ENABLED:
            raise HTTPException(404)

    def page(request: Request, action: str, *, error="", notice="", account=None, email="", token="", status_code=200,
             code_popup=False, form=None):
        csrf = request.session.setdefault("organizer_csrf", secrets.token_urlsafe(32))
        return templates.TemplateResponse(
            "organizer_account.html",
            {"request": request, "studio": STUDIO, "account_base": ACCOUNT, "preview_url": PREVIEW, "action": action,
             "title": TITLES[action], "csrf": csrf, "error": error, "notice": notice,
             "organizer_space": action == "profil" and account is not None,
             "account": account, "email": email, "token": token, "code_popup": code_popup, "form": form or {}},
            status_code=status_code, headers={
                **PRIVATE_HEADERS,
                "Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'",
            },
        )

    def redirect(path: str):
        return RedirectResponse(path, status_code=303, headers=PRIVATE_HEADERS)

    def check_csrf(request: Request, csrf: str) -> None:
        expected = request.session.get("organizer_csrf")
        if not expected or not TOKEN_PATTERN.fullmatch(csrf) or not secrets.compare_digest(csrf, expected):
            raise HTTPException(403, "Formulaire expiré. Rechargez la page.")

    def limit(db: Session, request: Request, identity: str, action: str, *, attempts: int, ip: int) -> None:
        retry = organizer_rate_limited_attempt(db, request, identity, action=action, email_limit=attempts, ip_limit=ip)
        if retry:
            raise HTTPException(429, "Trop de tentatives. Réessayez plus tard.", headers={"Retry-After": str(retry)})

    def mail_ready() -> bool:
        origin = urlsplit(base_url())
        return bool(settings.SMTP_HOST and settings.SMTP_PORT and settings.SMTP_USER and settings.SMTP_PASS
                    and origin.hostname and not origin.username and not origin.password
                    and not origin.query and not origin.fragment and origin.path in ("", "/")
                    and (origin.scheme == "https" or
                         (origin.scheme == "http" and origin.hostname in {"localhost", "127.0.0.1", "::1"})))

    def issue_link(db: Session, account: OrganizerAccount, *, verification: bool) -> None:
        email = account.email
        if verification:
            code = f"{secrets.randbelow(1_000_000):06d}"
            account.verification_hash = code_digest(email, code)
            account.verification_expires_at = now() + CODE_TTL
            subject = f"{code} : votre code Organizer"
            body = (f"Votre code de validation Organizer : {code}\n\nSaisissez-le sur la page d’inscription pour accéder "
                    "à la simulation. Ce code est valable 24 heures et ne fonctionne qu’une fois. "
                    "Si vous n’êtes pas à l’origine de cette demande, ignorez ce message.")
        else:
            token = secrets.token_urlsafe(32)
            account.reset_hash = digest(token)
            account.reset_expires_at = now() + timedelta(hours=1)
            subject = "Réinitialisez votre mot de passe Organizer"
            body = (f"{subject} :\n\n{base_url().rstrip('/')}{ACCOUNT}/reinitialisation#{token}\n\n"
                    "Ce lien est valable une heure et ne fonctionne qu’une fois. "
                    "Si vous n’êtes pas à l’origine de cette demande, ignorez ce message.")
        db.commit()
        try:
            send_email(to_email=email, subject=subject, attachments=[], body=body)
        except (OSError, smtplib.SMTPException) as exc:
            logger.warning("Organizer : échec de livraison d’un e-mail (%s)", type(exc).__name__)

    def valid_password(password: str) -> bool:
        return 12 <= len(password) <= 128

    def open_session(db: Session, request: Request, account: OrganizerAccount):
        token = secrets.token_urlsafe(32)
        timestamp = now()
        old_hash = session_hash(request)
        if old_hash:
            db.query(OrganizerSession).filter_by(token_hash=old_hash).delete()
        db.query(OrganizerSession).filter(OrganizerSession.expires_at <= timestamp).delete()
        db.add(OrganizerSession(token_hash=digest(token), account_id=account.id,
                                version=account.session_version, expires_at=timestamp + SESSION_TTL))
        db.commit()
        request.session.pop("organizer_csrf", None)
        response = redirect(PREVIEW)
        response.set_cookie(COOKIE, token, max_age=int(SESSION_TTL.total_seconds()),
                            path=STUDIO, secure=urlsplit(base_url()).scheme == "https", httponly=True, samesite="lax")
        return response

    @router.get("/{action}", dependencies=[Depends(enabled)])
    def show(request: Request, action: str, db: Session = Depends(get_db)):
        if action not in TITLES:
            raise HTTPException(404)
        account = current_account(db, request)
        if action == "profil" and account is None:
            return redirect(f"{ACCOUNT}/connexion")
        if action in {"connexion", "inscription"} and account is not None:
            return redirect(PREVIEW)
        return page(request, action, account=account)

    @router.post("/{action}", dependencies=[Depends(enabled)])
    def submit(
        request: Request, action: str, csrf: str = Form(max_length=43),
        email: str = Form("", max_length=254), name: str = Form("", max_length=120), phone: str = Form("", max_length=30),
        password: str = Form("", max_length=128), confirmation: str = Form("", max_length=128),
        token: str = Form("", max_length=43), code: str = Form("", max_length=12), terms: bool = Form(False),
        organization: str = Form("", max_length=120), race: str = Form("", max_length=160),
        sport: str = Form("", max_length=100), website: str = Form("", max_length=300),
        location: str = Form("", max_length=160), race_date: str = Form("", max_length=10),
        db: Session = Depends(get_db),
    ):
        check_csrf(request, csrf)
        email = email.strip().lower()
        phone = phone.strip()
        if action in {"inscription", "renvoyer", "oubli"}:
            if not EMAIL_PATTERN.fullmatch(email):
                return page(request, action, error="Vérifiez votre adresse e-mail.", email=email, status_code=400)
            limit(db, request, email, "email", attempts=6, ip=40)
            if not mail_ready():
                logger.error("Organizer : SMTP ou URL publique non configuré")
                return page(request, action, error="L’envoi d’e-mails est temporairement indisponible.",
                            email=email, status_code=503)
            if action == "inscription":
                form = {"name": name.strip(), "phone": phone, "organization": organization.strip(), "race": race.strip(),
                        "location": location.strip(), "race_date": race_date, "website": website.strip()}
                try:
                    website, event_date = parse_event(website, race_date)
                except ValueError:
                    return page(request, action, email=email, form=form, status_code=400,
                                error="Vérifiez la date et l’adresse du site (http:// ou https://).")
                if (not name.strip() or not race.strip() or not valid_password(password)
                        or password != confirmation or not terms):
                    return page(request, action, email=email, form=form, status_code=400,
                                error="Indiquez votre nom et votre course, acceptez les conditions et confirmez un mot de passe de 12 à 128 caractères.")
                if phone and not is_valid_phone(phone):
                    return page(request, action, email=email, form=form, status_code=400,
                                error="Indiquez un numéro de téléphone valide ou laissez le champ vide.")
                if not db.query(OrganizerAccount.id).filter_by(email=email).first():
                    account = OrganizerAccount(email=email, name=name.strip(), phone=phone, password_hash=password_hasher.hash(password),
                                               organization=organization.strip(), race=race.strip(), location=location.strip(),
                                               website=website, race_date=event_date, accepted_at=now())
                    db.add(account)
                    try:
                        db.flush()
                    except IntegrityError:
                        db.rollback()
                    else:
                        issue_link(db, account, verification=True)
                return page(request, "inscription", email=email, code_popup=True)
            account = db.query(OrganizerAccount).filter_by(email=email).first()
            if account and (action == "oubli" or account.verified_at is None):
                issue_link(db, account, verification=action == "renvoyer")
            if action == "renvoyer":
                return page(request, action, email=email, code_popup=True)
            return page(request, action, email=email,
                        notice="Si votre demande correspond à un compte, un lien vous sera envoyé. Pensez à vérifier les courriers indésirables.")

        if action == "verification":
            limit(db, request, email, "code", attempts=6, ip=40)
            code = re.sub(r"\s", "", code)
            if not EMAIL_PATTERN.fullmatch(email) or not CODE_PATTERN.fullmatch(code):
                return page(request, action, email=email, error="Saisissez le code à 6 chiffres reçu par e-mail.",
                            status_code=400, code_popup=True)
            timestamp = now()
            count = db.query(OrganizerAccount).filter(
                OrganizerAccount.email == email, OrganizerAccount.verification_hash == code_digest(email, code),
                OrganizerAccount.verification_expires_at > timestamp, OrganizerAccount.verified_at.is_(None),
            ).update({"verified_at": timestamp, "verification_hash": None, "verification_expires_at": None},
                     synchronize_session=False)
            db.commit()
            if not count:
                return page(request, action, email=email, status_code=400, code_popup=True,
                            error="Code incorrect ou expiré. Vérifiez-le ou demandez un nouveau code.")
            return open_session(db, request, db.query(OrganizerAccount).filter_by(email=email).one())

        if action == "reinitialisation":
            limit(db, request, "lien", action, attempts=1000, ip=40)
            if not TOKEN_PATTERN.fullmatch(token):
                return page(request, action, error="Lien invalide. Demandez un nouveau lien.", status_code=400)
            timestamp = now()
            if not valid_password(password) or password != confirmation:
                return page(request, action, token=token, error="Confirmez un mot de passe de 12 à 128 caractères.", status_code=400)
            count = db.query(OrganizerAccount).filter(
                OrganizerAccount.reset_hash == digest(token), OrganizerAccount.reset_expires_at > timestamp,
            ).update({"password_hash": password_hasher.hash(password), "reset_hash": None, "reset_expires_at": None,
                      "session_version": OrganizerAccount.session_version + 1}, synchronize_session=False)
            db.commit()
            if not count:
                return page(request, action, error="Lien expiré ou déjà utilisé. Demandez un nouveau lien.", status_code=400)
            return page(request, "connexion", notice="Mot de passe modifié. Les anciennes sessions ne sont plus valides.")

        if action == "connexion":
            limit(db, request, email, action, attempts=12, ip=60)
            account = db.query(OrganizerAccount).filter_by(email=email).first()
            if not password_hasher.verify(password, account.password_hash if account else dummy_password_hash) or not account:
                return page(request, action, email=email, error="Identifiants incorrects.", status_code=400)
            if account.verified_at is None:
                return page(request, action, email=email, status_code=403, code_popup=True,
                            error="Validez votre adresse e-mail avec le code reçu avant de vous connecter.")
            return open_session(db, request, account)

        if action not in {"profil", "suppression", "deconnexion"}:
            raise HTTPException(404)
        account = current_account(db, request)
        if account is None:
            return redirect(f"{ACCOUNT}/connexion")
        if action == "profil":
            try:
                website, event_date = parse_event(website, race_date)
            except ValueError:
                return page(request, action, account=account, error="Vérifiez la date et l’adresse du site (http:// ou https://).",
                            status_code=400)
            if not name.strip():
                return page(request, action, account=account, error="Le nom est obligatoire.", status_code=400)
            if phone and not is_valid_phone(phone):
                return page(request, action, account=account, error="Indiquez un numéro de téléphone valide ou laissez le champ vide.",
                            status_code=400)
            account.name, account.organization, account.race = name.strip(), organization.strip(), race.strip()
            account.phone = phone
            account.sport, account.website, account.location, account.race_date = sport.strip(), website, location.strip(), event_date
            db.commit()
            return page(request, action, account=account, notice="Profil enregistré.")
        if action == "suppression":
            limit(db, request, account.email, action, attempts=8, ip=40)
            if not terms or not password_hasher.verify(password, account.password_hash):
                return page(request, "profil", account=account, error="Confirmez la suppression et vérifiez le mot de passe.",
                            status_code=400)
            db.query(OrganizerSession).filter_by(account_id=account.id).delete()
            db.delete(account)
        else:
            db.query(OrganizerSession).filter_by(token_hash=session_hash(request)).delete()
        db.commit()
        request.session.pop("organizer_csrf", None)
        response = redirect(STUDIO)
        response.delete_cookie(COOKIE, path=STUDIO)
        return response

    return router
