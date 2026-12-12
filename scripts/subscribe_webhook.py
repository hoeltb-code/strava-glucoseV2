"""List or create the Strava push subscription without deleting existing subscriptions."""

import os
import sys

import httpx
from dotenv import load_dotenv


def main() -> int:
    load_dotenv()
    client_id = os.getenv("STRAVA_CLIENT_ID")
    client_secret = os.getenv("STRAVA_CLIENT_SECRET")
    verify_token = os.getenv("STRAVA_VERIFY_TOKEN")
    callback_url = os.getenv("CALLBACK_URL")
    api_base_url = os.getenv(
        "STRAVA_API_BASE_URL",
        "https://www.strava.com/api/v3",
    ).rstrip("/")
    subscriptions_url = f"{api_base_url}/push_subscriptions"

    if not all((client_id, client_secret, verify_token, callback_url)):
        print(
            "Missing environment variables: STRAVA_CLIENT_ID, STRAVA_CLIENT_SECRET, "
            "STRAVA_VERIFY_TOKEN, CALLBACK_URL",
            file=sys.stderr,
        )
        return 2
    if not callback_url.startswith("https://"):
        print("CALLBACK_URL must use HTTPS.", file=sys.stderr)
        return 2

    credentials = {"client_id": client_id, "client_secret": client_secret}
    try:
        with httpx.Client(timeout=20) as client:
            response = client.get(subscriptions_url, params=credentials)
            response.raise_for_status()
            subscriptions = response.json()
            if not isinstance(subscriptions, list):
                raise ValueError("Strava returned an invalid subscription list.")

            existing = next(
                (sub for sub in subscriptions if sub.get("callback_url") == callback_url),
                None,
            )
            if existing:
                print(f"Subscription already exists (id={existing.get('id')}).")
                return 0
            if subscriptions:
                ids = ", ".join(str(sub.get("id")) for sub in subscriptions)
                print(
                    "A different subscription already exists "
                    f"(ids={ids}); no subscription was changed.",
                    file=sys.stderr,
                )
                return 3

            created = client.post(
                subscriptions_url,
                data={
                    **credentials,
                    "callback_url": callback_url,
                    "verify_token": verify_token,
                },
            )
            if created.status_code in (200, 201):
                payload = created.json()
                print(f"Subscription created (id={payload.get('id')}).")
                return 0
            if created.status_code == 409:
                print(
                    "Strava reports an existing subscription; list it and configure "
                    "STRAVA_WEBHOOK_SUBSCRIPTION_ID manually.",
                    file=sys.stderr,
                )
                return 3
            print(
                f"Subscription creation failed with HTTP {created.status_code}.",
                file=sys.stderr,
            )
            return 1
    except (httpx.HTTPError, ValueError) as exc:
        print(f"Strava subscription operation failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
