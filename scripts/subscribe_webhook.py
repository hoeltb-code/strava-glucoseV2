"""List or create the Strava push subscription without deleting existing subscriptions."""

import argparse
import os
import sys

import httpx
from dotenv import load_dotenv


def main(*, list_only: bool = False) -> int:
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

    required = (client_id, client_secret) if list_only else (client_id, client_secret, verify_token, callback_url)
    if not all(required):
        print(
            "Missing environment variables: STRAVA_CLIENT_ID, STRAVA_CLIENT_SECRET"
            + ("" if list_only else ", STRAVA_VERIFY_TOKEN, CALLBACK_URL"),
            file=sys.stderr,
        )
        return 2
    if not list_only and not callback_url.startswith("https://"):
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

            if list_only:
                if not subscriptions:
                    print("No Strava subscription exists for this application.")
                for subscription in subscriptions:
                    print(f"STRAVA_WEBHOOK_SUBSCRIPTION_ID={subscription.get('id')}")
                    print(f"Registered webhook callback: {subscription.get('callback_url')}")
                return 0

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
        # HTTP exception URLs can contain client_secret in their query string.
        print(f"Strava subscription operation failed ({type(exc).__name__}); no credentials displayed.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="List existing subscriptions without creating or changing any subscription.")
    args = parser.parse_args()
    sys.exit(main(list_only=args.list))
