"""Server-side Turnstile verification for the existing public Organizer form."""
from urllib.parse import urlsplit

import httpx

LOCAL_HOSTNAMES = frozenset({"localhost", "127.0.0.1", "::1"})
SITEVERIFY_URL = "https://challenges.cloudflare.com/turnstile/v0/siteverify"


class TurnstileUnavailable(Exception):
    pass


def expected_hostnames(config) -> frozenset[str]:
    """Use configured frontend hosts, never an incoming Host header as authority."""
    try:
        public_host = urlsplit((config.APP_BASE_URL or "").strip()).hostname
    except ValueError:
        return frozenset()
    configured = (getattr(config, "TURNSTILE_HOSTNAMES", None) or "").strip()
    if configured:
        hosts = {host.strip().lower() for host in configured.split(",") if host.strip()}
    else:
        hosts = {public_host} if public_host else set()
    for host in hosts:
        if host == "::1":
            continue
        try:
            parsed = urlsplit("https://" + host)
            if (parsed.hostname != host or parsed.netloc != host
                    or parsed.path or parsed.query or parsed.fragment
                    or any(char.isspace() for char in host)):
                return frozenset()
        except ValueError:
            return frozenset()
    # Production and loopback allowlists must never be combined.
    production = bool(public_host and public_host not in LOCAL_HOSTNAMES) or bool(hosts - LOCAL_HOSTNAMES)
    if production and hosts & LOCAL_HOSTNAMES:
        return frozenset()
    return frozenset(hosts)


def configured(config) -> bool:
    return bool(config.TURNSTILE_SITE_KEY and config.TURNSTILE_SECRET_KEY and expected_hostnames(config))


async def verify_token(token: str, *, secret: str, action: str, hostnames: frozenset[str]) -> bool:
    if not isinstance(token, str) or not token.strip() or len(token) > 2048 or not hostnames:
        return False
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(SITEVERIFY_URL, data={"secret": secret, "response": token})
            response.raise_for_status()
            result = response.json()
    except (httpx.HTTPError, ValueError):
        # Exceptions can contain request details; don't expose tokens or secrets.
        raise TurnstileUnavailable from None
    if not isinstance(result, dict):
        raise TurnstileUnavailable
    hostname = result.get("hostname")
    return (
        result.get("success") is True
        and result.get("action") == action
        and isinstance(hostname, str)
        and hostname in hostnames
    )
