"""Authorization accounting only: no credential values, profiles or health data.

Event time is UTC. A local inventory anchors the ledger at installation. Older
dates are estimates, never a complete measurement of athletes who have left.
"""
from __future__ import annotations

import csv
import io
import uuid
from collections import defaultdict
from datetime import datetime, time, timedelta, timezone

from sqlalchemy import func, text
from sqlalchemy.exc import IntegrityError

from app.models import (
    ConnectionDailySnapshot, StravaCapacityCheckpoint, StravaCleanupRun, StravaConnectionState,
    StravaConnectionEvent, StravaToken, StravaWebhookEvent, User,
    StravaCapacityAudit, StravaRevocationJob,
)
from app.strava_capacity_queries import ACCOUNT_POPULATION, CAUSE_LABELS, validate_audit

CAPACITY = 999
PERIODS = (30, 90, 180)
EVENT_TYPES = frozenset({
    "oauth_started", "connected", "disconnected", "webhook_deauthorized",
    "oauth_failed", "local_authorization_lost",
    "revocation_requested", "revocation_succeeded", "revocation_failed",
    "revocation_skipped", "authorization_orphaned", "revocation_cancelled", "account_deleted",
})
REASONS = frozenset({
    "capacity_reached", "access_denied", "invalid_client", "invalid_grant",
    "invalid_request", "rate_limited", "provider_error", "network_error",
    "account_conflict", "reauthorized", "missing_state", "expired_state",
    "invalid_state", "missing_session", "session_mismatch",
    "configuration_mismatch", "session_user_mismatch", "missing_code",
    "account_delete", "user_disconnect", "unauthorized", "athlete_replacement", "cleanup",
    "no_local_token", "provider_acknowledged", "network_error", "invalid_credential",
    "client_mismatch", "new_authorization", "identity_unresolved", "retry_exhausted",
    "revocation_deferred", "webhook_confirmed",
    "oauth_persistence_failure", "local_persistence_failure",
})
SOURCES = frozenset({"oauth", "user", "webhook", "api", "token_date", "state_date", "cleanup", "revocation"})


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def utc(value):
    return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value


def add_event(db, *, event_type, source, athlete_id=None, user_id=None,
              occurred_at=None, reason_code=None, provider_error_code=None,
              http_status=None, quality="measured", deduplication_key=None, _known_keys=None):
    if event_type not in EVENT_TYPES or source not in SOURCES:
        raise ValueError("Unsupported Strava accounting event")
    if quality not in {"measured", "reconstructed"}:
        raise ValueError("Unsupported event quality")
    key = deduplication_key or f"event:{uuid.uuid4().hex}"
    if _known_keys is not None:
        if key in _known_keys:
            return None
        _known_keys.add(key)
    else:
        existing = db.query(StravaConnectionEvent).filter_by(deduplication_key=key).first()
        if existing is not None:
            return existing
    # Only controlled codes may cross into the ledger, never raw provider input.
    event = StravaConnectionEvent(
        event_type=event_type, source=source, athlete_id=athlete_id, user_id=user_id,
        occurred_at=utc(occurred_at) if occurred_at else utcnow(), quality=quality,
        reason_code=reason_code if reason_code in REASONS else None,
        provider_error_code=provider_error_code if provider_error_code in REASONS else None,
        http_status=http_status, deduplication_key=key,
    )
    db.add(event)
    return event


def oauth_failure_reason(error="", payload=None, status=None):
    """Interpret provider errors but retain only a bounded, controlled code.

    A generic 403, access_denied, a network failure or HTTP 429 never establishes
    that athlete capacity was reached.
    """
    parts = [error] if isinstance(error, str) else []
    if isinstance(payload, dict):
        parts += [payload.get("message", ""), payload.get("error", ""),
                  payload.get("error_description", "")]
        errors = payload.get("errors", [])
        if isinstance(errors, list):
            for item in errors[:10]:
                if isinstance(item, dict):
                    parts += [item.get("resource", ""), item.get("field", ""), item.get("code", "")]
    words = " ".join(p[:2000] for p in parts if isinstance(p, str)).lower().replace("_", " ").replace("-", " ")
    capacity_context = any(p in words for p in ("athlete capacity", "athlete limit", "connected athletes", "athletes limit"))
    exceeded = any(p in words for p in ("exceed", "reached", "full", "maximum"))
    if capacity_context and exceeded:
        return "capacity_reached"
    if status == 429:
        return "rate_limited"
    for reason in ("access_denied", "invalid_client", "invalid_grant", "invalid_request"):
        if reason.replace("_", " ") in words:
            return reason
    return "provider_error"


def initialize_history(db, *, now=None):
    """Idempotent additive backfill, limited to evidence predating installation.

    Caller commits. Loading specific columns avoids reading credential values or
    any health fields from the existing snapshot table.
    """
    now = utc(now or utcnow())
    baseline = db.query(StravaCapacityCheckpoint).filter_by(deduplication_key="instrumentation-start").with_for_update().first()
    if baseline is None:
        count = db.query(func.count(func.distinct(StravaToken.athlete_id))).scalar()
        baseline = StravaCapacityCheckpoint(
            observed_at=now, count=count, capacity=CAPACITY, metric="connected_athletes",
            source="local_inventory", quality="measured", precision="instant",
            deduplication_key="instrumentation-start",
        )
        try:
            with db.begin_nested():
                db.add(baseline)
                db.flush()
        except IntegrityError:
            # Another worker may have initialized the marker during startup.
            baseline = db.query(StravaCapacityCheckpoint).filter_by(deduplication_key="instrumentation-start").with_for_update().one()
    cutoff = baseline.observed_at
    before = db.query(StravaConnectionEvent).count()
    known_keys = {key for key, in db.query(StravaConnectionEvent.deduplication_key)}
    checkpoint_keys = {key for key, in db.query(StravaCapacityCheckpoint.deduplication_key)}
    state_dates = {row.athlete_id: row.connected_at for row in db.query(
        StravaConnectionState.athlete_id, StravaConnectionState.connected_at,
    ).filter(StravaConnectionState.connection_status == "connected", StravaConnectionState.connected_at <= cutoff)}
    for token in db.query(StravaToken.id, StravaToken.user_id, StravaToken.athlete_id, StravaToken.created_at):
        dates = [(at, source) for at, source in ((token.created_at, "token_date"),
                 (state_dates.get(token.athlete_id), "state_date")) if at and at <= cutoff]
        if token.athlete_id is not None and dates:
            at, source = min(dates)
            add_event(db, event_type="connected", source=source, quality="reconstructed",
                      athlete_id=token.athlete_id, user_id=token.user_id, occurred_at=at,
                      deduplication_key=f"backfill-token:{token.id}", _known_keys=known_keys)
    for row in db.query(StravaWebhookEvent).filter(
        StravaWebhookEvent.object_type == "athlete", StravaWebhookEvent.athlete_authorized.is_(False),
        StravaWebhookEvent.received_at <= cutoff,
    ):
        add_event(db, event_type="webhook_deauthorized", source="webhook",
                  athlete_id=row.owner_id, occurred_at=datetime.fromtimestamp(row.event_time, timezone.utc),
                  deduplication_key=f"webhook:{row.event_key}", _known_keys=known_keys)
    db.flush()
    for row in db.query(StravaCleanupRun).filter(
        StravaCleanupRun.reason == "deauthorization", StravaCleanupRun.athlete_id.isnot(None),
        StravaCleanupRun.started_at <= cutoff,
    ):
        # A cleanup marker corroborates a webhook; it must not create another exit.
        nearby = db.query(StravaConnectionEvent.id).filter(
            StravaConnectionEvent.athlete_id == row.athlete_id,
            StravaConnectionEvent.event_type == "webhook_deauthorized",
            StravaConnectionEvent.occurred_at.between(row.started_at - timedelta(days=1), row.started_at + timedelta(days=1)),
        ).first()
        if nearby is None:
            add_event(db, event_type="webhook_deauthorized", source="cleanup", quality="reconstructed",
                      athlete_id=row.athlete_id, user_id=row.user_id, occurred_at=row.started_at,
                      deduplication_key=f"backfill-cleanup:{row.id}", _known_keys=known_keys)
    for row in db.query(ConnectionDailySnapshot.id, ConnectionDailySnapshot.strava_users, ConnectionDailySnapshot.recorded_at).filter(
        ConnectionDailySnapshot.recorded_at <= cutoff,
    ):
        key = f"daily-snapshot:{row.id}"
        if key not in checkpoint_keys:
            db.add(StravaCapacityCheckpoint(
                observed_at=row.recorded_at, count=row.strava_users, capacity=CAPACITY,
                metric="connected_athletes", source="daily_snapshot", quality="measured",
                precision="instant", deduplication_key=key,
            ))
    if "revocation-protections-v1" not in checkpoint_keys:
        db.add(StravaCapacityCheckpoint(
            observed_at=now, count=0, metric="revocation_protections", source="deployment",
            quality="measured", precision="instant", deduplication_key="revocation-protections-v1",
        ))
    db.flush()
    return db.query(StravaConnectionEvent).count() - before


def event_effects(events):
    """Replay by athlete, so retries and revoke + webhook count once.

    Reauthorization hints seed a pre-existing authorization when no earlier
    evidence survives. A local 401 is recorded without releasing remote capacity.
    """
    active = {}
    effects = []
    for event in sorted(events, key=lambda e: (e.occurred_at, e.id or 0)):
        delta = 0
        athlete = event.athlete_id
        if athlete is not None and event.event_type == "connected":
            previous = active.get(athlete, event.reason_code == "reauthorized")
            delta = 0 if previous else 1
            active[athlete] = True
        elif athlete is not None and event.event_type in {"disconnected", "webhook_deauthorized"}:
            delta = -1 if active.get(athlete, True) else 0
            active[athlete] = False
        effects.append((event, delta))
    return effects


def departure_causes(effects):
    """The provider webhook often predates the local revoke response by seconds."""
    causes, last_exit = {}, {}
    for event, delta in effects:
        athlete = event.athlete_id
        if delta == 1:
            last_exit.pop(athlete, None)
        elif delta == -1:
            causes[event.id] = event.event_type
            last_exit[athlete] = event
        elif event.event_type == "disconnected" and athlete in last_exit:
            original = last_exit[athlete]
            if event.occurred_at - original.occurred_at <= timedelta(minutes=5):
                causes[original.id] = "disconnected"
    return causes


def build_report(db, *, days=90, now=None, webhooks_available=True):
    if days not in PERIODS:
        raise ValueError("Period must be 30, 90 or 180 days")
    now = utc(now or utcnow())
    start_date = now.date() - timedelta(days=days - 1)
    start_at = datetime.combine(start_date, time.min)
    events = db.query(StravaConnectionEvent).filter(StravaConnectionEvent.occurred_at <= now).order_by(
        StravaConnectionEvent.occurred_at, StravaConnectionEvent.id,
    ).all()
    checkpoints = db.query(StravaCapacityCheckpoint).filter(StravaCapacityCheckpoint.observed_at <= now).order_by(
        StravaCapacityCheckpoint.observed_at, StravaCapacityCheckpoint.id,
    ).all()
    baseline = next((p for p in checkpoints if p.source == "local_inventory"), None)
    declared_counts = [p for p in checkpoints if p.source == "manual" and p.metric == "connected_athletes"]
    latest_declared = declared_counts[-1] if declared_counts else None
    effects = event_effects(events)
    exit_causes = departure_causes(effects)
    tokens = db.query(StravaToken.user_id, StravaToken.athlete_id).all()
    local_count = len({t.athlete_id for t in tokens if t.athlete_id is not None})
    token_users = {t.user_id for t in tokens}
    users = db.query(User.id, User.created_at).all()
    population = dict(db.execute(text(ACCOUNT_POPULATION)).mappings().one())
    jobs = db.query(StravaRevocationJob.status, StravaRevocationJob.requested_at,
                    StravaRevocationJob.succeeded_at, StravaRevocationJob.completed_at,
                    StravaRevocationJob.potentially_orphaned).all()
    measured = [(e, d) for e, d in effects if e.quality == "measured"]

    def stock_at(at, *, inclusive=False):
        if baseline is None:
            return None
        if at >= baseline.observed_at:
            return baseline.count + sum(d for e, d in effects if baseline.observed_at < e.occurred_at and
                                        (e.occurred_at <= at if inclusive else e.occurred_at < at))
        return baseline.count - sum(d for e, d in effects if at <= e.occurred_at <= baseline.observed_at)

    tracked = stock_at(now, inclusive=True)
    reconciled = tracked == local_count if tracked is not None else False
    warnings = []
    if baseline is None:
        warnings.append("Le suivi continu n’est pas initialisé. Utilisez la reconstruction ci-dessous ou redémarrez l’application.")
    if not webhooks_available:
        warnings.append("Les webhooks Strava ne sont pas configurés ou sont désactivés : les sorties externes peuvent manquer.")
    if baseline and start_at < baseline.observed_at:
        warnings.append("La période commence avant le journal continu. Les stocks antérieurs sont des estimations partielles ; les flux manquants restent inconnus.")
    if baseline and not reconciled:
        warnings.append("Le stock suivi diffère de l’inventaire local. Une perte de token locale ou une autorisation conservée chez Strava peut expliquer cet écart.")
    if tracked is not None and tracked < 0:
        warnings.append("Les traces disponibles produisent un stock négatif : une réconciliation est nécessaire.")
    complete_period = bool(baseline and baseline.observed_at <= start_at and webhooks_available and reconciled)
    daily = []
    for offset in range(days):
        date = start_date + timedelta(days=offset)
        begin = datetime.combine(date, time.min)
        end = min(begin + timedelta(days=1), now)
        def in_day(at):
            return begin <= at < end or at == end == now
        rows = [(e, d) for e, d in measured if in_day(e.occurred_at)]
        full = bool(baseline and baseline.observed_at <= begin and webhooks_available and reconciled)
        stock = stock_at(end, inclusive=end == now)
        # A point sample is evidence of a stock at that instant, not a daily close.
        samples = [p.count for p in checkpoints if p.metric == "connected_athletes" and p.quality == "measured"
                   and in_day(p.observed_at)]
        captured = list(samples)
        if baseline and (end > baseline.observed_at or end == now == baseline.observed_at):
            cursor = stock_at(max(begin, baseline.observed_at), inclusive=True)
            captured.append(cursor)
            for event, delta in effects:
                if max(begin, baseline.observed_at) < event.occurred_at and in_day(event.occurred_at):
                    cursor += delta
                    captured.append(cursor)
        peak = max(captured) if captured else None
        daily.append({
            "date": date.isoformat(), "stock_close": stock,
            "stock_quality": "measured_events" if full else "reconstructed" if stock is not None else "unknown",
            "coverage_complete": full, "day_in_progress": date == now.date(),
            "observed_peak": peak, "snapshot_count": len(samples),
            "connections": sum(d == 1 for _, d in rows),
            "disconnections": sum(d == -1 for _, d in rows),
            "user_disconnects": sum(d == -1 and exit_causes[e.id] == "disconnected" for e, d in rows),
            "webhook_deauthorizations": sum(d == -1 and exit_causes[e.id] == "webhook_deauthorized" for e, d in rows),
            "capacity_failure_attempts": sum(e.event_type == "oauth_failed" and e.reason_code == "capacity_reached" for e, _ in rows),
            "reconstructed_connections": sum(d == 1 for e, d in effects if e.quality == "reconstructed" and begin <= e.occurred_at < end),
            "reconstructed_disconnections": sum(d == -1 for e, d in effects if e.quality == "reconstructed" and begin <= e.occurred_at < end),
        })
    period_events = [e for e in events if start_at <= e.occurred_at <= now and e.quality == "measured"]
    failures = [e for e in period_events if e.event_type == "oauth_failed" and e.reason_code == "capacity_reached"]
    terminals = {e.deduplication_key.split(":", 1)[-1] for e in events
                 if e.event_type in {"oauth_failed", "connected"}}
    without_return = sum(e.event_type == "oauth_started" and e.occurred_at < now - timedelta(minutes=10)
                         and e.deduplication_key.split(":", 1)[-1] not in terminals for e in period_events)
    weeks = defaultdict(list)
    for row in daily:
        date = datetime.fromisoformat(row["date"]).date()
        weeks[(date - timedelta(days=date.weekday())).isoformat()].append(row)
    weekly = []
    flow_fields = ("connections", "disconnections", "user_disconnects", "webhook_deauthorizations", "capacity_failure_attempts")
    for monday, rows in weeks.items():
        weekly.append({"week_start": monday, "period_start": rows[0]["date"], "period_end": rows[-1]["date"],
                       "coverage_complete": all(r["coverage_complete"] for r in rows),
                       **{key: sum(r[key] for r in rows) for key in flow_fields}})
    opening = stock_at(start_at)
    peaks = [r["observed_peak"] for r in daily if r["observed_peak"] is not None]
    totals = {
        "current_connected": local_count, "tracked_connected": tracked, "capacity": CAPACITY,
        "usage_percent": round(local_count / CAPACITY * 100, 2),
        "latest_reported_connected": latest_declared.count if latest_declared else None,
        "latest_reported_usage_percent": round(latest_declared.count / latest_declared.capacity * 100, 2) if latest_declared else None,
        "reported_inventory_difference": latest_declared.count - local_count if latest_declared else None,
        "registered_users": len(users), "registered_without_strava": sum(u.id not in token_users for u in users),
        **population,
        "dashboard_inventory_gap": latest_declared.count - latest_declared.local_count
            if latest_declared and latest_declared.local_count is not None else None,
        "revocations_acknowledged": sum(j.status == "succeeded" and j.succeeded_at is not None and start_at <= j.succeeded_at <= now for j in jobs),
        "revocations_resolved_by_webhook": sum(j.status == "resolved_webhook" and j.succeeded_at is not None and start_at <= j.succeeded_at <= now for j in jobs),
        "revocation_failure_attempts": sum(e.event_type == "revocation_failed" for e in period_events),
        "revocations_failed": sum(j.status == "failed" and j.completed_at is not None and start_at <= j.completed_at <= now for j in jobs),
        "revocation_queue_current": sum(j.status in {"pending", "retry", "processing"} for j in jobs),
        "revocation_queue_created_in_period": sum(j.status in {"pending", "retry", "processing"} and start_at <= j.requested_at <= now for j in jobs),
        "potential_orphans_current": sum(j.potentially_orphaned and j.status not in {"succeeded", "resolved_webhook"} for j in jobs),
        "revocations_blocked_missing_token": sum(j.status in {"blocked_missing_token", "blocked_identity"} for j in jobs),
        "revocations_not_performed_no_token": sum(e.event_type == "revocation_skipped" and e.reason_code == "no_local_token" for e in period_events),
        "registrations": sum(bool(u.created_at and start_at <= u.created_at <= now) for u in users),
        "tokens_without_athlete_id": sum(t.athlete_id is None for t in tokens),
        **{key: sum(r[key] for r in daily) for key in flow_fields},
        "capacity_failure_users": len({e.user_id for e in failures if e.user_id is not None}),
        "capacity_failures_without_user": sum(e.user_id is None for e in failures),
        "oauth_attempts_without_return": without_return,
        "net_growth": tracked - opening if complete_period else None,
        "estimated_net_growth": tracked - opening if opening is not None and tracked is not None else None,
        "recorded_net_flow": sum(r["connections"] - r["disconnections"] for r in daily),
        "observed_peak": max(peaks) if peaks else None,
        "days_above_990": sum(p > 990 for p in peaks),
        "days_at_capacity": sum(p >= CAPACITY for p in peaks),
        "fully_covered_days": sum(r["coverage_complete"] for r in daily),
        "snapshot_days": sum(r["snapshot_count"] > 0 for r in daily),
        "reconstructed_connections": sum(r["reconstructed_connections"] for r in daily),
        "reconstructed_disconnections": sum(r["reconstructed_disconnections"] for r in daily),
    }
    # Explicit aggregate allowlist: never serialize ORM instances.
    observations = [{"observed_at": p.observed_at.isoformat() + "Z", "metric": p.metric,
                     "count": p.count, "capacity": p.capacity, "source": p.source,
                     "quality": p.quality, "precision": p.precision,
                     "local_count": p.local_count, "without_credentials_count": p.without_credentials_count}
                    for p in checkpoints if p.metric in {"connected_athletes", "registrations"}
                    and (p.source == "manual" or p.observed_at >= start_at)]
    corrections = [{"enabled_at": p.observed_at.isoformat() + "Z", "version": "revocation-protections-v1"}
                   for p in checkpoints if p.metric == "revocation_protections"]
    audit = db.query(StravaCapacityAudit).filter(StravaCapacityAudit.observed_at <= now).order_by(
        StravaCapacityAudit.observed_at.desc(), StravaCapacityAudit.id.desc()).first()
    safe_audit = None
    if audit:
        try:
            at, counts = validate_audit({"observed_at": audit.observed_at.isoformat(), **audit.aggregate_counts})
            safe_audit = {"observed_at": at.isoformat() + "Z", "quality": "imported_aggregates", **counts}
        except (ValueError, TypeError, AttributeError):
            warnings.append("Un rapport importé invalide a été ignoré ; seuls des compteurs agrégés contrôlés sont affichés.")
    report = {
        "schema_version": 2, "timezone": "UTC", "stock_basis": "local_authorizations", "period_days": days,
        "period_start": start_date.isoformat(), "period_end": now.date().isoformat(),
        "generated_at": now.isoformat() + "Z", "measurement_started_at": baseline.observed_at.isoformat() + "Z" if baseline else None,
        "coverage_complete": complete_period, "inventory_reconciled": reconciled,
        "webhooks_available": webhooks_available, "warnings": warnings,
        "totals": totals, "daily": daily, "weekly": weekly, "observations": observations,
        "corrections": corrections,
        "reconciliation_audit": safe_audit,
    }
    report["summary_text"] = summary_text(report)
    return report


def summary_text(report):
    t = report["totals"]
    lines = [
        f"Reporting period: {report['period_start']} to {report['period_end']} (UTC; final day in progress).",
        f"Current local inventory: {t['current_connected']:,} distinct connected athletes out of {t['capacity']:,} ({t['usage_percent']:.2f}%).",
        f"Recorded connections: {t['connections']}; recorded departures: {t['disconnections']} "
        f"({t['user_disconnects']} user revocations, {t['webhook_deauthorizations']} other webhook deauthorizations).",
    ]
    if t["net_growth"] is not None:
        lines.append(f"Net growth over the reporting period: {t['net_growth']:+d} athletes.")
    else:
        lines.append("Full-period net growth is unavailable because historical coverage is incomplete. Recorded flows are partial observations, not complete totals.")
    if t["observed_peak"] is not None:
        lines.append(f"Highest captured local/tracked stock: {t['observed_peak']}; recorded days above 990: {t['days_above_990']}; "
                     f"recorded days reaching capacity: {t['days_at_capacity']}. "
                     + ("" if report["coverage_complete"] else "Partial observations; unobserved events may change these figures."))
    lines += [
        f"Confirmed capacity-related OAuth failures recorded: {t['capacity_failure_attempts']} attempts involving {t['capacity_failure_users']} identified application users.",
        f"OAuth attempts without a terminal callback after 10 minutes: {t['oauth_attempts_without_return']}; their failure reason is unknown.",
        f"Currently registered accounts without local Strava credentials: {t['registered_without_strava']}. "
        f"Account creations in the selected period, among accounts still present: {t['registrations']}.",
        f"Among accounts without local credentials: {t['previous_connection_evidence']} have prior-connection evidence; "
        f"{t['failure_without_connection_evidence']} have an OAuth failure but no prior-connection evidence; "
        f"{t['no_connection_or_failure_evidence']} have neither trace. These populations are mutually exclusive; no trace does not prove never connected.",
        f"Revocations in the selected period: {t['revocations_acknowledged']} acknowledged by the provider, "
        f"{t['revocations_resolved_by_webhook']} resolved by webhook, {t['revocation_failure_attempts']} failed attempts "
        f"and {t['revocations_failed']} exhausted or blocked failures. Current automatic retry queue: {t['revocation_queue_current']}; "
        f"requests blocked without usable credentials or identity: {t['revocations_blocked_missing_token']}.",
        "A revocation acknowledgement does not prove the provider found the credential or that a capacity slot was released.",
    ]
    declared = [p for p in report["observations"] if p["source"] == "manual"]
    counts = [p for p in declared if p["metric"] == "connected_athletes"]
    for p in declared:
        label = p["observed_at"][:7] if p["precision"] == "month" else p["observed_at"][:10]
        description = "connected athletes" if p["metric"] == "connected_athletes" else "account registrations (whole month)"
        outside = " (outside the selected period)" if p["observed_at"][:10] < report["period_start"] else ""
        lines.append(f"Developer-reported observation, {label}: {p['count']:,} {description}{outside}; declared, not independently verified.")
        if p["metric"] == "connected_athletes" and p.get("local_count") is not None:
            lines.append(f"Paired developer-reported snapshot, {label}: Strava dashboard {p['count']:,}, local inventory {p['local_count']:,}; "
                         f"net discrepancy {p['count'] - p['local_count']:+d}. "
                         + (f"Accounts without local Strava credentials: {p['without_credentials_count']}." if p.get("without_credentials_count") is not None else ""))
    if len(counts) >= 2 and counts[0]["count"]:
        old, new = counts[0], counts[-1]
        growth = new["count"] - old["count"]
        lines.append(f"Growth between the developer-reported observations ({old['observed_at'][:7]} to {new['observed_at'][:10]}): "
                     f"{growth:+d} athletes ({growth / old['count'] * 100:+.1f}%). "
                     f"Latest reported capacity usage: {new['count']}/{new['capacity']} ({new['count'] / new['capacity'] * 100:.1f}%). "
                     "This comparison is separate from the selected-period measured growth.")
    for correction in report.get("corrections", []):
        lines.append(f"Revocation leakage protections enabled at {correction['enabled_at']} (deployment timestamp). Historical authorizations were not bulk-revoked.")
    audit = report.get("reconciliation_audit")
    if audit:
        lines.append(f"Read-only production audit imported for {audit['observed_at']}: {audit['candidate_union']} distinct candidates with historical evidence and no local credential or known later revocation.")
        for key, label in CAUSE_LABELS.items():
            lines.append(f"Primary candidate evidence — {label}: {audit['cause_counts'][key]}.")
        lines.append("Candidate populations are assigned once with a documented priority. Their union is counted independently; they are not added to explain the discrepancy. Current remote authorization is unverified, so no candidate count is subtracted from the net discrepancy.")
    else:
        lines.append("Historical cause counts have not yet been quantified from a reviewed production SELECT audit.")
    lines.append("Historical estimates, missing callbacks and accounts without Strava credentials do not establish capacity refusals. No athlete identifiers, credentials or health data are included.")
    return "\n".join(lines)


def export_csv(report):
    output = io.StringIO(newline="")
    fields = ["record_type", "date", "period_end", "metric", "value", "quality", "source", "coverage_complete",
              "stock_close", "observed_peak", "connections", "disconnections", "user_disconnects",
              "webhook_deauthorizations", "capacity_failure_attempts", "precision", "local_count", "without_credentials_count"]
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    writer.writerow({"record_type": "metadata", "metric": "timezone", "value": "UTC", "date": report["period_start"],
                     "period_end": report["period_end"], "coverage_complete": report["coverage_complete"]})
    for key in ("stock_basis", "period_days", "generated_at", "measurement_started_at", "inventory_reconciled", "webhooks_available"):
        writer.writerow({"record_type": "metadata", "metric": key, "value": report[key]})
    for key, value in report["totals"].items():
        writer.writerow({"record_type": "summary", "metric": key, "value": value,
                         "coverage_complete": report["coverage_complete"]})
    for row in report["daily"]:
        writer.writerow({"record_type": "daily", **row, "quality": row["stock_quality"]})
        for key in ("reconstructed_connections", "reconstructed_disconnections"):
            writer.writerow({"record_type": "daily_estimate", "date": row["date"], "metric": key,
                             "value": row[key], "quality": "reconstructed"})
    for row in report["weekly"]:
        writer.writerow({"record_type": "weekly", **row, "date": row["period_start"]})
    for row in report["observations"]:
        writer.writerow({"record_type": "observation", **row, "date": row["observed_at"], "value": row["count"]})
    for correction in report.get("corrections", []):
        writer.writerow({"record_type": "correction", "date": correction["enabled_at"], "metric": correction["version"], "quality": "measured"})
    audit = report.get("reconciliation_audit")
    if audit:
        for key, value in audit.items():
            if type(value) is int:
                writer.writerow({"record_type": "production_audit", "date": audit["observed_at"], "metric": key, "value": value, "quality": "imported_aggregates"})
        for key, value in audit["cause_counts"].items():
            writer.writerow({"record_type": "candidate_evidence", "date": audit["observed_at"], "metric": key, "value": value, "quality": "candidate_only"})
    return output.getvalue()
