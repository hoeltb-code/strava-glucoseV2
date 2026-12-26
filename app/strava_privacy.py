"""Remove OAuth query secrets and athlete path identifiers from access logs."""
import logging
import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit


class StravaPrivacyFilter(logging.Filter):
    def filter(self, record):
        message = record.getMessage()
        def clean(match):
            value = match.group(0)
            try:
                parts = urlsplit(value)
                path = re.sub(r"/athletes/\d+", "/athletes/[redacted]", parts.path)
                sensitive = path.startswith(("/auth/callback", "/auth/strava", "/oauth/token", "/oauth/revoke", "/oauth/deauthorize"))
                query = urlencode([(key, "[redacted]" if key.lower() in {
                    "access_token", "refresh_token", "client_secret", "code", "state", "athlete_id", "owner_id",
                } else value) for key,value in parse_qsl(parts.query, keep_blank_values=True)])
                return urlunsplit((parts.scheme, parts.netloc, path, "" if sensitive else query, ""))
            except ValueError:
                return "[redacted-url]"
        record.msg = re.sub(r'https?://[^\s"<>]+|/auth/(?:callback|strava)\?[^\s"<>]+', clean, message)
        record.args = ()
        return True


def install_strava_privacy_filters():
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    for name in ("httpx", "uvicorn.access"):
        logger = logging.getLogger(name)
        if not any(type(item).__name__ == "StravaPrivacyFilter" for item in logger.filters):
            logger.addFilter(StravaPrivacyFilter())
