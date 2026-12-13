from __future__ import annotations

import hashlib
import hmac
import math
from datetime import datetime, timedelta, timezone

from sqlalchemy import case
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session
from starlette.requests import Request

from app.models import AuthRateLimitBucket
from app.settings import settings


LOGIN_RATE_WINDOW = timedelta(minutes=15)
LOGIN_EMAIL_FAILURE_LIMIT = 8
LOGIN_IP_FAILURE_LIMIT = 30
PASSWORD_RESET_RATE_WINDOW = timedelta(hours=1)
PASSWORD_RESET_EMAIL_ATTEMPT_LIMIT = 4
PASSWORD_RESET_IP_ATTEMPT_LIMIT = 20
_BUCKET_RETENTION = timedelta(days=1)


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _rate_limit_bucket_keys(
    request: Request,
    identity: str,
    *,
    action: str,
    email_limit: int,
    ip_limit: int,
) -> list[tuple[str, int]]:
    client = request.client
    remote_host = client.host if client else "unknown"
    secret = settings.SECRET_KEY.encode("utf-8")
    values = (
        (f"{action}:ip:{remote_host}", ip_limit),
        (f"{action}:email:{identity.strip().casefold()}", email_limit),
    )
    return [
        (
            hmac.new(secret, f"auth:{value}".encode("utf-8"), hashlib.sha256).hexdigest(),
            limit,
        )
        for value, limit in values
    ]


def _email_bucket_key(email: str, action: str) -> str:
    secret = settings.SECRET_KEY.encode("utf-8")
    identity = email.strip().casefold()
    return hmac.new(
        secret,
        f"auth:{action}:email:{identity}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _rate_limit_retry_after(
    db: Session,
    buckets: list[tuple[str, int]],
    window: timedelta,
    *,
    now: datetime,
) -> int | None:
    deleted_count = db.query(AuthRateLimitBucket).filter(
        AuthRateLimitBucket.window_started_at <= now - _BUCKET_RETENTION
    ).delete(synchronize_session=False)
    if deleted_count:
        db.commit()

    cutoff = now - window
    rows = db.query(AuthRateLimitBucket).filter(
        AuthRateLimitBucket.key.in_([key for key, _ in buckets])
    ).all()
    rows_by_key = {row.key: row for row in rows}

    retry_after = []
    for key, limit in buckets:
        row = rows_by_key.get(key)
        if (
            row is not None
            and row.failure_count >= limit
            and row.window_started_at > cutoff
        ):
            window_ends_at = row.window_started_at + window
            retry_after.append(max(1, math.ceil((window_ends_at - now).total_seconds())))
    return max(retry_after) if retry_after else None


def _record_rate_limited_attempt(
    db: Session,
    buckets: list[tuple[str, int]],
    window: timedelta,
    *,
    now: datetime,
) -> int | None:
    cutoff = now - window
    dialect = db.get_bind().dialect.name
    if dialect == "sqlite":
        insert = sqlite_insert
    elif dialect == "postgresql":
        insert = postgresql_insert
    else:
        raise RuntimeError(f"Authentication rate limiting is unsupported for database dialect {dialect}.")

    db.query(AuthRateLimitBucket).filter(
        AuthRateLimitBucket.window_started_at <= now - _BUCKET_RETENTION
    ).delete(synchronize_session=False)

    for key, _ in buckets:
        statement = insert(AuthRateLimitBucket).values(
            key=key,
            failure_count=1,
            window_started_at=now,
            updated_at=now,
        )
        statement = statement.on_conflict_do_update(
            index_elements=[AuthRateLimitBucket.key],
            set_={
                "failure_count": case(
                    (AuthRateLimitBucket.window_started_at <= cutoff, 1),
                    else_=AuthRateLimitBucket.failure_count + 1,
                ),
                "window_started_at": case(
                    (AuthRateLimitBucket.window_started_at <= cutoff, now),
                    else_=AuthRateLimitBucket.window_started_at,
                ),
                "updated_at": now,
            },
        )
        db.execute(statement)

    db.commit()
    return _rate_limit_retry_after(db, buckets, window, now=now)


def _login_buckets(request: Request, email: str) -> list[tuple[str, int]]:
    return _rate_limit_bucket_keys(
        request,
        email,
        action="login",
        email_limit=LOGIN_EMAIL_FAILURE_LIMIT,
        ip_limit=LOGIN_IP_FAILURE_LIMIT,
    )


def login_rate_limit_retry_after(
    db: Session,
    request: Request,
    email: str,
    *,
    now: datetime | None = None,
) -> int | None:
    return _rate_limit_retry_after(
        db,
        _login_buckets(request, email),
        LOGIN_RATE_WINDOW,
        now=now or _utcnow_naive(),
    )


def record_login_failure(
    db: Session,
    request: Request,
    email: str,
    *,
    now: datetime | None = None,
) -> int | None:
    return _record_rate_limited_attempt(
        db,
        _login_buckets(request, email),
        LOGIN_RATE_WINDOW,
        now=now or _utcnow_naive(),
    )


def _password_reset_buckets(request: Request, email: str) -> list[tuple[str, int]]:
    return _rate_limit_bucket_keys(
        request,
        email,
        action="password-reset",
        email_limit=PASSWORD_RESET_EMAIL_ATTEMPT_LIMIT,
        ip_limit=PASSWORD_RESET_IP_ATTEMPT_LIMIT,
    )


def password_reset_rate_limit_retry_after(
    db: Session,
    request: Request,
    email: str,
    *,
    now: datetime | None = None,
) -> int | None:
    return _rate_limit_retry_after(
        db,
        _password_reset_buckets(request, email),
        PASSWORD_RESET_RATE_WINDOW,
        now=now or _utcnow_naive(),
    )


def record_password_reset_attempt(
    db: Session,
    request: Request,
    email: str,
    *,
    now: datetime | None = None,
) -> int | None:
    return _record_rate_limited_attempt(
        db,
        _password_reset_buckets(request, email),
        PASSWORD_RESET_RATE_WINDOW,
        now=now or _utcnow_naive(),
    )


def clear_login_failures(db: Session, request: Request, email: str) -> None:
    db.query(AuthRateLimitBucket).filter(
        AuthRateLimitBucket.key.in_([key for key, _ in _login_buckets(request, email)])
    ).delete(synchronize_session=False)
    db.commit()


def organizer_rate_limited_attempt(
    db: Session, request: Request, identity: str, *, action: str, email_limit: int, ip_limit: int,
) -> int | None:
    now = _utcnow_naive()
    window = timedelta(hours=1)
    buckets = _rate_limit_bucket_keys(
        request, identity, action=f"organizer-{action}", email_limit=email_limit, ip_limit=ip_limit,
    )
    # Record before deciding, so parallel requests cannot all pass a stale read.
    retry_after = _record_rate_limited_attempt(db, buckets, window, now=now)
    return retry_after


def clear_auth_email_buckets(db: Session, email: str) -> None:
    db.query(AuthRateLimitBucket).filter(
        AuthRateLimitBucket.key.in_([
            _email_bucket_key(email, "login"),
            _email_bucket_key(email, "password-reset"),
        ])
    ).delete(synchronize_session=False)
