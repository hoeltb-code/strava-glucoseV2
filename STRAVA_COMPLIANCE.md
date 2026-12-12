# Strava data controls and operational limits

This document describes technical controls in the application. It is not a
statement that the product or its Strava/CGM use case complies with Strava's
policies. The activity-by-activity combination of Strava data with glucose
data, and derived or cross-athlete analysis, still requires written
confirmation from Strava.

## Webhook configuration

1. Configure a strong `STRAVA_VERIFY_TOKEN`, the HTTPS `CALLBACK_URL`, and the
   Strava client credentials.
2. Run `python scripts/subscribe_webhook.py`. It lists subscriptions and only
   creates one when none exists; it never deletes or replaces subscriptions.
3. Set `STRAVA_WEBHOOK_SUBSCRIPTION_ID` to the returned subscription ID and
   enable `STRAVA_WEBHOOKS_ENABLED=true`.
4. Keep `ENABLE_BACKGROUND_WORKERS=true` so the webhook event queue is drained.

The GET callback verifies `hub.mode`, `hub.verify_token` using a constant-time
comparison, and returns the challenge. The POST callback validates the
subscription ID, stores only the supported event fields, deduplicates events,
and returns before activity processing. Activity deletion and privacy changes
are processed by the worker. Events expire after 14 days; failed events use
bounded retries. Deauthorization removes local tokens immediately and records
a pending cleanup entry, but does not silently delete the remaining derived
data.

The OAuth state is signed, expires after ten minutes, is tied to the initiating
session nonce, and only allows same-origin relative return paths.

## API usage and retry behavior

The Strava client uses `STRAVA_API_BASE_URL`; retain the current API host until
the migration date announced by Strava. API requests are capped at four
concurrent requests per process. Metrics record method, normalized endpoint,
status, duration, and rate-limit headers without storing response bodies or
activity IDs. HTTP 429 responses are retried by the enrichment queue, honoring
`Retry-After` when supplied (up to 24 hours).

OAuth token refresh uses a database lease, so concurrent workers sharing the
database do not refresh the same athlete's token at once. Refresh failure
counters and the granted OAuth scopes are stored in the connection state.

## Cleanup dry-run and execution

Run a report-only scan:

```sh
python scripts/strava_cleanup.py
```

The report is persisted in `strava_cleanup_runs` and printed as JSON. It
examines disconnected, deauthorized, and reauthorization-required accounts and
counts app-stored activities and derived records. It does not delete data.

Execution requires all three safeguards: an operator must set
`STRAVA_CLEANUP_EXECUTE=true`, pass `--execute`, and pass the exact confirmation
phrase:

```sh
python scripts/strava_cleanup.py --execute --confirm DELETE_STRAVA_DERIVED_DATA
```

This removes app-stored Strava activities, activity-linked streams and
aggregates, archived per-activity contributions, enrichment jobs, and tokens
for those disconnected accounts. It leaves independent `glucose_points`
untouched. It does not delete activities from Strava itself. Do not enable this
until the dry-run report has been reviewed and the retention policy has been
confirmed.

## Known gaps requiring review

- The existing live-activity retention is 14 days. This is not changed here:
  changing it would make deployment automatically delete existing records.
  Confirm the applicable retention rule and approve a separate migration
  before changing it.
- The cleanup script targets disconnected accounts. It is not a general
  seven-day cache-retention job for connected accounts.
- A deauthorization webhook removes tokens and records a dry-run, but full
  derived-data cleanup still requires an explicitly authorized cleanup run.
- Technical deletion controls cannot resolve the policy question about joining
  Strava activity data with CGM data. Obtain written guidance from Strava
  before representing this use case as compliant.
