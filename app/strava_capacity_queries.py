"""Reviewed SELECT statements. Output contains aggregates only, never raw IDs."""

ACCOUNT_POPULATION = """
WITH no_credentials AS (
    SELECT u.id FROM users u
    WHERE NOT EXISTS (SELECT 1 FROM strava_tokens t WHERE t.user_id = u.id)
), prior_connection AS (
    SELECT user_id FROM strava_connection_states
    UNION SELECT user_id FROM strava_connection_events
        WHERE event_type IN ('connected', 'disconnected', 'webhook_deauthorized', 'local_authorization_lost')
    UNION SELECT user_id FROM activities WHERE strava_activity_id > 0
), failures AS (
    SELECT DISTINCT user_id FROM strava_connection_events WHERE event_type = 'oauth_failed'
)
SELECT COUNT(*) AS registered_without_strava,
    COALESCE(SUM(CASE WHEN EXISTS (SELECT 1 FROM prior_connection p WHERE p.user_id = n.id) THEN 1 ELSE 0 END), 0)
        AS previous_connection_evidence,
    COALESCE(SUM(CASE WHEN NOT EXISTS (SELECT 1 FROM prior_connection p WHERE p.user_id = n.id)
        AND EXISTS (SELECT 1 FROM failures f WHERE f.user_id = n.id) THEN 1 ELSE 0 END), 0)
        AS failure_without_connection_evidence,
    COALESCE(SUM(CASE WHEN NOT EXISTS (SELECT 1 FROM prior_connection p WHERE p.user_id = n.id)
        AND NOT EXISTS (SELECT 1 FROM failures f WHERE f.user_id = n.id) THEN 1 ELSE 0 END), 0)
        AS no_connection_or_failure_evidence
FROM no_credentials n
""".strip()

CANDIDATE_CAUSES = """
WITH bindings AS (
    SELECT athlete_id, user_id FROM strava_connection_states WHERE athlete_id IS NOT NULL
    UNION SELECT athlete_id, user_id FROM strava_connection_events
        WHERE athlete_id IS NOT NULL AND event_type IN
        ('connected', 'disconnected', 'webhook_deauthorized', 'local_authorization_lost', 'authorization_orphaned')
    UNION SELECT athlete_id, user_id FROM activities WHERE strava_activity_id > 0 AND athlete_id > 0
), known_closed AS (
    SELECT athlete_id FROM strava_connection_states WHERE connection_status IN ('disconnected', 'deauthorized')
    UNION SELECT e.athlete_id FROM strava_connection_events e
        WHERE e.athlete_id IS NOT NULL AND e.event_type IN ('disconnected', 'webhook_deauthorized')
        AND NOT EXISTS (SELECT 1 FROM strava_connection_events newer
            WHERE newer.athlete_id = e.athlete_id AND newer.event_type = 'connected'
            AND newer.occurred_at > e.occurred_at)
), candidates AS (
    SELECT DISTINCT b.athlete_id FROM bindings b
    WHERE NOT EXISTS (SELECT 1 FROM strava_tokens t WHERE t.athlete_id = b.athlete_id)
      AND NOT EXISTS (SELECT 1 FROM known_closed c WHERE c.athlete_id = b.athlete_id)
), assigned AS (
    SELECT c.athlete_id, CASE
        WHEN EXISTS (SELECT 1 FROM bindings b JOIN strava_connection_events e ON e.user_id = b.user_id
            WHERE b.athlete_id = c.athlete_id AND e.event_type = 'revocation_skipped'
            AND e.reason_code = 'no_local_token'
            AND NOT EXISTS (SELECT 1 FROM users u WHERE u.id = b.user_id)) THEN 'missing_token_at_deletion'
        WHEN EXISTS (SELECT 1 FROM strava_connection_states s WHERE s.athlete_id = c.athlete_id
            AND s.connection_status = 'reauth_required')
          OR EXISTS (SELECT 1 FROM strava_connection_events e WHERE e.athlete_id = c.athlete_id
            AND (e.event_type = 'local_authorization_lost' OR e.reason_code = 'unauthorized')) THEN 'local_401_evidence'
        WHEN EXISTS (SELECT 1 FROM bindings b JOIN strava_tokens t ON t.user_id = b.user_id
            WHERE b.athlete_id = c.athlete_id AND t.athlete_id <> c.athlete_id)
          OR EXISTS (SELECT 1 FROM strava_connection_events e WHERE e.athlete_id = c.athlete_id
            AND e.reason_code = 'athlete_replacement') THEN 'replacement_evidence'
        WHEN EXISTS (SELECT 1 FROM strava_connection_states s WHERE s.athlete_id = c.athlete_id
            AND s.connection_status = 'data_deleted')
          OR EXISTS (SELECT 1 FROM strava_cleanup_runs r WHERE r.athlete_id = c.athlete_id
            AND r.mode = 'execute') THEN 'cleanup_evidence'
        ELSE 'other_historical_trace' END AS cause
    FROM candidates c
)
SELECT cause, COUNT(*) AS athlete_count FROM assigned GROUP BY cause
UNION ALL SELECT 'candidate_union', COUNT(*) FROM candidates
""".strip()

QUERIES = {
    "inventory": """SELECT CURRENT_TIMESTAMP AS observed_at,
    (SELECT COUNT(*) FROM users) AS registered_users,
    COUNT(DISTINCT athlete_id) AS local_connected,
    COUNT(DISTINCT user_id) AS accounts_with_credentials,
    COALESCE(SUM(CASE WHEN athlete_id IS NULL THEN 1 ELSE 0 END), 0) AS credential_rows_without_identity
FROM strava_tokens""",
    "account_population": ACCOUNT_POPULATION,
    "state_candidates": """SELECT
    CASE WHEN connection_status IN ('connected','reauth_required','disconnected','deauthorized','data_deleted')
         THEN connection_status ELSE 'other' END AS connection_status,
    COUNT(DISTINCT s.athlete_id) AS known_athletes,
    COUNT(DISTINCT CASE WHEN NOT EXISTS (SELECT 1 FROM strava_tokens t WHERE t.athlete_id = s.athlete_id)
        THEN s.athlete_id END) AS athletes_without_credentials
FROM strava_connection_states s GROUP BY 1""",
    "webhook_pipeline": """SELECT
    CASE WHEN status IN ('pending','retry','processing','processed','failed') THEN status ELSE 'other' END AS status,
    COUNT(*) AS event_count, COUNT(DISTINCT owner_id) AS distinct_athletes,
    COUNT(DISTINCT CASE WHEN EXISTS (SELECT 1 FROM strava_tokens t WHERE t.athlete_id = e.owner_id)
        THEN owner_id END) AS credentials_still_present,
    MIN(received_at) AS earliest_received_at, MAX(received_at) AS latest_received_at
FROM strava_webhook_events e WHERE object_type = 'athlete' AND athlete_authorized = FALSE GROUP BY 1""",
    "candidate_causes": CANDIDATE_CAUSES,
    "duplicates_and_coverage": """SELECT
    (SELECT COUNT(*) FROM (SELECT user_id FROM strava_tokens WHERE athlete_id IS NOT NULL
        GROUP BY user_id HAVING COUNT(DISTINCT athlete_id) > 1) a) AS accounts_with_multiple_athletes,
    (SELECT COUNT(*) FROM (SELECT athlete_id FROM strava_tokens WHERE athlete_id IS NOT NULL
        GROUP BY athlete_id HAVING COUNT(DISTINCT user_id) > 1) b) AS athletes_on_multiple_accounts,
    (SELECT MIN(observed_at) FROM strava_capacity_checkpoints WHERE source = 'local_inventory') AS continuous_tracking_started_at,
    (SELECT COUNT(*) FROM strava_cleanup_runs WHERE mode = 'execute') AS cleanup_execution_records""",
}

CAUSE_KEYS = ("missing_token_at_deletion", "local_401_evidence", "replacement_evidence", "cleanup_evidence", "other_historical_trace")

CAUSE_LABELS = {
    "missing_token_at_deletion": "account deletion without local credentials",
    "local_401_evidence": "local credential loss following an authorization failure",
    "replacement_evidence": "replacement of the linked Strava account",
    "cleanup_evidence": "local cleanup without a known later revocation",
    "other_historical_trace": "other retained historical connection evidence",
}


def validate_audit(payload):
    from datetime import datetime, timezone
    keys = {"observed_at", "local_connected", "registered_without_strava", "previous_connection_evidence",
            "failure_without_connection_evidence", "no_connection_or_failure_evidence", "candidate_union", "cause_counts"}
    if not isinstance(payload, dict) or set(payload) != keys:
        raise ValueError("Only the reviewed aggregate audit fields are accepted")
    causes = payload["cause_counts"]
    if not isinstance(causes, dict) or set(causes) != set(CAUSE_KEYS):
        raise ValueError("Unsupported cause fields")
    values = [payload[key] for key in keys - {"observed_at", "cause_counts"}] + list(causes.values())
    if any(type(value) is not int or not 0 <= value <= 100_000_000 for value in values):
        raise ValueError("Audit counts must be nonnegative integers")
    if (payload["previous_connection_evidence"] + payload["failure_without_connection_evidence"] +
            payload["no_connection_or_failure_evidence"] != payload["registered_without_strava"]):
        raise ValueError("Account populations must be a partition")
    # This consistency check never turns candidate counts into explained athletes.
    if sum(causes.values()) != payload["candidate_union"]:
        raise ValueError("Candidate categories must match the independently counted union")
    observed_at = datetime.fromisoformat(payload["observed_at"].replace("Z", "+00:00"))
    if observed_at.tzinfo:
        observed_at = observed_at.astimezone(timezone.utc).replace(tzinfo=None)
    return observed_at, {key: payload[key] for key in sorted(keys - {"observed_at"})}


def aggregate_audit(results):
    """Build the exact import format from the SELECT results; no raw row dumps."""
    inventory = results["inventory"][0]
    population = results["account_population"][0]
    candidates = {row["cause"]: row["athlete_count"] for row in results["candidate_causes"]}
    observed_at = inventory["observed_at"]
    if hasattr(observed_at, "isoformat"):
        observed_at = observed_at.isoformat()
    return {
        "observed_at": str(observed_at), "local_connected": inventory["local_connected"],
        **population, "candidate_union": candidates.get("candidate_union", 0),
        "cause_counts": {key: candidates.get(key, 0) for key in CAUSE_KEYS},
    }
