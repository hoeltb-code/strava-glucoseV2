from __future__ import annotations

import datetime as dt
import ipaddress
import socket
from typing import Any
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter

from app.providers.base import ProviderConnectionResult, common_point, ensure_utc
from app.secrets import decrypt_secret


NIGHTSCOUT_TIMEOUT_SECONDS = 20
NIGHTSCOUT_ALLOWED_TYPES = {"sgv", "mbg", "cal"}


class NightscoutError(RuntimeError):
    pass


class NightscoutNoRecentDataError(NightscoutError):
    """L'API répond, mais ne contient pas de glycémie exploitable sur la période."""


class _PinnedAddressAdapter(HTTPAdapter):
    def __init__(self, hostname: str, address: str):
        super().__init__()
        self.hostname = hostname
        self.address = address

    def get_connection_with_tls_context(self, request, verify, proxies=None, cert=None):
        if proxies:
            raise NightscoutError("Les proxys réseau ne sont pas autorisés pour Nightscout.")
        parsed = urlparse(request.url)
        _, pool_kwargs = self.build_connection_pool_key_attributes(request, verify, cert)
        if parsed.scheme.lower() == "https":
            pool_kwargs["server_hostname"] = self.hostname
            pool_kwargs["assert_hostname"] = self.hostname
        return self.poolmanager.connection_from_host(
            self.address,
            port=parsed.port or (443 if parsed.scheme.lower() == "https" else 80),
            scheme=parsed.scheme,
            pool_kwargs=pool_kwargs,
        )


def is_configured(user) -> bool:
    cred = getattr(user, "nightscout_credentials", None)
    return bool(cred and getattr(cred, "base_url", None))


def normalize_base_url(raw_url: str) -> str:
    value = (raw_url or "").strip()
    if not value:
        raise NightscoutError("URL Nightscout requise.")
    if not value.lower().startswith(("http://", "https://")):
        raise NightscoutError("L'URL Nightscout doit commencer par http:// ou https://.")

    parsed = urlparse(value)
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise NightscoutError("URL Nightscout invalide.")
    return value.rstrip("/")


def _validate_public_host(base_url: str) -> str:
    parsed = urlparse(base_url)
    host = parsed.hostname
    if not host or host.lower() == "localhost" or host.lower().endswith((".localhost", ".local", ".internal")):
        raise NightscoutError("L'URL Nightscout doit pointer vers un hôte public.")

    try:
        resolved = [
            ipaddress.ip_address(item[4][0].split("%", 1)[0])
            for item in socket.getaddrinfo(
                host,
                parsed.port or (443 if parsed.scheme.lower() == "https" else 80),
                type=socket.SOCK_STREAM,
            )
        ]
    except (OSError, ValueError) as exc:
        raise NightscoutError("Impossible de vérifier l'hôte Nightscout.") from exc

    if not resolved or any(not address.is_global for address in resolved):
        raise NightscoutError("L'URL Nightscout doit résoudre uniquement vers des adresses publiques.")
    return str(resolved[0])


def _build_headers(token: str | None) -> dict[str, str]:
    headers = {
        "Accept": "application/json",
        "User-Agent": "strava-glucose-nightscout/1.0",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _request_entries(base_url: str, token: str | None, params: dict[str, Any]) -> list[dict[str, Any]]:
    parsed_base_url = urlparse(base_url)
    hostname = parsed_base_url.hostname
    if not hostname:
        raise NightscoutError("URL Nightscout invalide.")
    if token and parsed_base_url.scheme.lower() != "https":
        raise NightscoutError("Un token Nightscout ne peut être envoyé qu'en HTTPS.")
    resolved_address = _validate_public_host(base_url)
    headers = _build_headers(token)
    headers["Host"] = parsed_base_url.netloc
    request_params = dict(params)

    try:
        with requests.Session() as session:
            session.trust_env = False
            session.mount(
                f"{parsed_base_url.scheme.lower()}://",
                _PinnedAddressAdapter(hostname, resolved_address),
            )
            response = session.get(
                f"{base_url}/api/v1/entries.json",
                headers=headers,
                params=request_params,
                timeout=NIGHTSCOUT_TIMEOUT_SECONDS,
                allow_redirects=False,
            )
    except requests.Timeout as exc:
        raise NightscoutError("Nightscout ne répond pas dans le délai imparti.") from exc
    except requests.RequestException as exc:
        raise NightscoutError(f"Impossible de joindre Nightscout : {exc}") from exc

    if 300 <= response.status_code < 400:
        raise NightscoutError("Nightscout a demandé une redirection, refusée pour des raisons de sécurité.")
    if response.status_code in {401, 403}:
        raise NightscoutError("Connexion impossible : vérifiez l'URL ou le token.")
    if response.status_code >= 400:
        raise NightscoutError(f"Nightscout a répondu avec une erreur HTTP {response.status_code}.")

    try:
        payload = response.json()
    except ValueError as exc:
        raise NightscoutError("Réponse Nightscout invalide (JSON illisible).") from exc

    if not isinstance(payload, list):
        raise NightscoutError("Réponse Nightscout invalide.")
    return payload


def _entry_timestamp(entry: dict[str, Any]) -> dt.datetime | None:
    raw_date = entry.get("date")
    if isinstance(raw_date, (int, float)) and raw_date > 0:
        if raw_date > 10_000_000_000:
            raw_date = raw_date / 1000
        return dt.datetime.fromtimestamp(raw_date, tz=dt.timezone.utc)
    return ensure_utc(entry.get("dateString"))


def _entry_is_usable(entry: dict[str, Any]) -> bool:
    raw_type = str(entry.get("type") or entry.get("entryType") or "sgv").strip().lower()
    return raw_type in NIGHTSCOUT_ALLOWED_TYPES


def normalize_entries(
    entries: list[dict[str, Any]],
    *,
    start: dt.datetime | None = None,
    end: dt.datetime | None = None,
) -> list[dict[str, Any]]:
    start_utc = ensure_utc(start)
    end_utc = ensure_utc(end)
    out: list[dict[str, Any]] = []

    for entry in entries:
        if not isinstance(entry, dict) or not _entry_is_usable(entry):
            continue

        sgv = entry.get("sgv")
        if not isinstance(sgv, (int, float)):
            continue

        ts = _entry_timestamp(entry)
        if ts is None:
            continue
        if start_utc and ts < start_utc:
            continue
        if end_utc and ts > end_utc:
            continue

        out.append(
            common_point(
                timestamp=ts,
                glucose=float(sgv),
                trend=entry.get("direction"),
                source="nightscout",
                raw=entry,
            )
        )

    out.sort(key=lambda row: row["timestamp"])
    return out


def fetch_nightscout_glucose(user, start: dt.datetime, end: dt.datetime) -> list[dict[str, Any]]:
    cred = getattr(user, "nightscout_credentials", None)
    if cred is None or not cred.base_url:
        return []

    base_url = normalize_base_url(cred.base_url)
    token = decrypt_secret(cred.read_token_encrypted) or None
    start_utc = ensure_utc(start)
    end_utc = ensure_utc(end)

    params: dict[str, Any] = {"count": 1000}
    if start_utc is not None and end_utc is not None:
        params["find[date][$gte]"] = int(start_utc.timestamp() * 1000)
        params["find[date][$lte]"] = int(end_utc.timestamp() * 1000)

    entries = _request_entries(base_url, token, params)
    points = normalize_entries(entries, start=start_utc, end=end_utc)
    if not points:
        raise NightscoutNoRecentDataError(
            "Connexion Nightscout établie, mais aucune donnée glycémique exploitable "
            "n'a été trouvée sur les dernières 24 heures."
        )
    return points


def fetch_glucose(user, start: dt.datetime, end: dt.datetime) -> list[dict[str, Any]]:
    return fetch_nightscout_glucose(user, start, end)


def test_connection(user) -> ProviderConnectionResult:
    cred = getattr(user, "nightscout_credentials", None)
    if cred is None or not cred.base_url:
        return ProviderConnectionResult(
            ok=False,
            status="not_configured",
            message="Aucune instance Nightscout configurée.",
            provider="nightscout",
        )

    try:
        points = fetch_nightscout_glucose(
            user,
            dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=24),
            dt.datetime.now(dt.timezone.utc),
        )
    except NightscoutNoRecentDataError as exc:
        return ProviderConnectionResult(
            ok=True,
            status="warn",
            message=str(exc),
            provider="nightscout",
        )
    except NightscoutError as exc:
        return ProviderConnectionResult(
            ok=False,
            status="error",
            message=str(exc),
            provider="nightscout",
        )

    latest = points[-1]
    latest_ts = latest["timestamp"].astimezone(dt.timezone.utc).strftime("%H:%M")
    return ProviderConnectionResult(
        ok=True,
        status="ok",
        message=(
            f"Connexion Nightscout réussie — dernière glycémie : "
            f"{int(round(latest['glucose']))} mg/dL à {latest_ts}"
        ),
        provider="nightscout",
        last_sync_at=dt.datetime.now(dt.timezone.utc),
    )
