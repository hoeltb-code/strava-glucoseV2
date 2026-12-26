"""Report or explicitly remove app-stored Strava-derived data for disconnected athletes."""

import argparse
import asyncio
import hashlib
import hmac
import json
import sys
import time
from datetime import datetime, timezone

from sqlalchemy import func, or_

from app.database import SessionLocal
from app.models import (
    Activity,
    ActivityEnrichmentJob,
    ActivityStreamPoint,
    ActivityVamPeak,
    ActivityZoneSlopeAgg,
    RunnerProfileActivityContribution,
    RunnerProfileActivityExclusion,
    StravaCleanupRun,
    StravaConnectionState,
    StravaToken,
    UserVamArchivedPeak,
    UserVamPR,
)
from app.settings import settings
from app.strava_revocations import protect_local_removal, revoke_snapshots, snapshots

CONFIRMATION_PHRASE = "DELETE_STRAVA_DERIVED_DATA"
CLEANUP_STATUSES = ("deauthorized", "disconnected", "reauth_required")


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _count(query) -> int:
    return int(query.with_entities(func.count()).scalar() or 0)


def _candidate_report(db, state: StravaConnectionState) -> dict:
    activities = (
        db.query(Activity)
        .filter(
            Activity.user_id == state.user_id,
            Activity.strava_activity_id.isnot(None),
        )
        .all()
    )
    activity_ids = [activity.id for activity in activities]
    archive_ids = {
        row[0]
        for row in db.query(RunnerProfileActivityContribution.strava_activity_id)
        .filter(RunnerProfileActivityContribution.user_id == state.user_id)
        .distinct()
        .all()
    }
    archive_ids.update(
        row[0]
        for row in db.query(UserVamArchivedPeak.source_activity_id)
        .filter(UserVamArchivedPeak.user_id == state.user_id)
        .distinct()
        .all()
    )
    archive_ids.update(
        row[0]
        for row in db.query(RunnerProfileActivityExclusion.strava_activity_id)
        .filter(RunnerProfileActivityExclusion.user_id == state.user_id)
        .distinct()
        .all()
    )
    token = (
        db.query(StravaToken)
        .filter(StravaToken.user_id == state.user_id)
        .order_by(StravaToken.id.desc())
        .first()
    )
    token_expired = bool(token and token.expires_at <= int(time.time()))

    derived_count = (
        _count(
            db.query(ActivityStreamPoint.id)
            .join(Activity, Activity.id == ActivityStreamPoint.activity_id)
            .filter(Activity.user_id == state.user_id)
        )
        + _count(
            db.query(ActivityVamPeak.id)
            .join(Activity, Activity.id == ActivityVamPeak.activity_id)
            .filter(Activity.user_id == state.user_id)
        )
        + _count(
            db.query(ActivityZoneSlopeAgg.id)
            .join(Activity, Activity.id == ActivityZoneSlopeAgg.activity_id)
            .filter(Activity.user_id == state.user_id)
        )
        + _count(
            db.query(RunnerProfileActivityContribution.id).filter(
                RunnerProfileActivityContribution.user_id == state.user_id
            )
        )
        + _count(
            db.query(RunnerProfileActivityExclusion.id).filter(
                RunnerProfileActivityExclusion.user_id == state.user_id
            )
        )
        + _count(
            db.query(UserVamArchivedPeak.id).filter(
                UserVamArchivedPeak.user_id == state.user_id
            )
        )
        + _count(
            db.query(UserVamPR.id).filter(
                UserVamPR.user_id == state.user_id,
                or_(
                    UserVamPR.source_strava_activity_id.isnot(None),
                    UserVamPR.activity_id.in_(activity_ids) if activity_ids else False,
                ),
            )
        )
        + _count(
            db.query(ActivityEnrichmentJob.id).filter(
                ActivityEnrichmentJob.user_id == state.user_id
            )
        )
    )
    return {
        "state": state,
        "activity_ids": [int(activity.strava_activity_id) for activity in activities],
        "archive_ids": {int(activity_id) for activity_id in archive_ids},
        "activity_count": len(activities),
        "derived_count": derived_count,
        "expired_access_tokens": int(token_expired),
    }


def _execute_cleanup(db, state: StravaConnectionState, report: dict) -> None:
    from app.logic import delete_activity_live_data, lock_runner_archive, remove_archived_activity_contributions

    protect_local_removal(db, db.query(StravaToken).filter_by(user_id=state.user_id).all(), purpose="cleanup")
    lock_runner_archive(db, state.user_id)
    live_activities = (
        db.query(Activity)
        .filter(
            Activity.user_id == state.user_id,
            Activity.strava_activity_id.isnot(None),
        )
        .all()
    )
    for activity in live_activities:
        delete_activity_live_data(db, activity=activity, rebuild_month_cache=True)
    for activity_id in report["archive_ids"]:
        remove_archived_activity_contributions(
            db,
            user_id=state.user_id,
            strava_activity_id=activity_id,
        )

    db.query(ActivityEnrichmentJob).filter(
        ActivityEnrichmentJob.user_id == state.user_id
    ).delete(synchronize_session=False)
    db.query(StravaToken).filter(
        StravaToken.user_id == state.user_id
    ).delete(synchronize_session=False)
    db.query(StravaCleanupRun).filter(
        StravaCleanupRun.user_id == state.user_id,
        StravaCleanupRun.mode == "pending",
    ).update(
        {
            StravaCleanupRun.mode: "execute",
            StravaCleanupRun.completed_at: _utcnow_naive(),
        },
        synchronize_session=False,
    )
    state.connection_status = "data_deleted"
    state.updated_at = _utcnow_naive()
    db.commit()


def run_cleanup(*, execute: bool = False, confirmation_phrase: str = "",
                approve_existing_authorizations: bool = False, expected_athletes: int | None = None,
                expected_requests: int | None = None, review_digest: str = "") -> int:
    if execute:
        if not settings.STRAVA_CLEANUP_EXECUTE:
            raise RuntimeError("Set STRAVA_CLEANUP_EXECUTE=true before authorizing cleanup execution.")
        if confirmation_phrase != CONFIRMATION_PHRASE:
            raise RuntimeError(f"Execution requires confirmation phrase {CONFIRMATION_PHRASE}.")

    db = SessionLocal()
    try:
        states = (
            db.query(StravaConnectionState)
            .filter(StravaConnectionState.connection_status.in_(CLEANUP_STATUSES))
            .order_by(StravaConnectionState.user_id.asc())
            .all()
        )
        reports = [_candidate_report(db, state) for state in states]
        preview = {
            "mode": "execute" if execute else "dry_run", "athletes_examined": len(states),
            "authorization_requests": sum(len(snapshots(db, state.user_id)) for state in states),
            "by_status": {status: sum(state.connection_status == status for state in states) for status in CLEANUP_STATUSES},
            "activities_examined": sum(report["activity_count"] for report in reports),
            "derived_records_examined": sum(report["derived_count"] for report in reports),
            "expired_access_tokens": sum(report["expired_access_tokens"] for report in reports),
        }
        selection = [(state.user_id, state.athlete_id, state.connection_status,
                      [(item.token_id, item.athlete_id, item.token_created_at, item.authorization_at)
                       for item in snapshots(db, state.user_id)]) for state in states]
        # Whole-selection approval proof, not an athlete identifier or credential.
        proof = hmac.new(settings.SECRET_KEY.encode(), json.dumps(selection, default=str).encode(), hashlib.sha256).hexdigest()
        preview["review_digest"] = proof
        print(json.dumps(preview, sort_keys=True))
        if not execute:
            # No schema initialization, audit inserts, commits, revocations or deletes.
            return 0
        if (not approve_existing_authorizations or expected_athletes != len(states)
                or expected_requests != preview["authorization_requests"] or not hmac.compare_digest(review_digest, proof)):
            raise RuntimeError("Execution requires separate approval, exact reviewed counts and the unchanged preview proof.")
        run = StravaCleanupRun(mode="execute", started_at=_utcnow_naive(), athletes_examined=len(states))
        db.add(run)
        db.commit()
        for state in states:
            report = _candidate_report(db, state)
            try:
                asyncio.run(revoke_snapshots(snapshots(db, state.user_id), purpose="cleanup",
                                             session_factory=SessionLocal, allow_orphan=True))
                _execute_cleanup(db, state, report)
                run.accounts_cleaned += 1
            except Exception as exc:
                db.rollback()
                run.errors += 1
                run.last_error = type(exc).__name__[:64]
                print("Cleanup failed; details withheld", file=sys.stderr)
            run.inactive_athletes += 1
            run.expired_access_tokens += report["expired_access_tokens"]
            run.activities_examined += report["activity_count"]
            run.derived_records_examined += report["derived_count"]
            db.commit()

        run.completed_at = _utcnow_naive()
        db.commit()
        print(
            json.dumps(
                {
                    "mode": run.mode,
                    "athletes_examined": run.athletes_examined,
                    "inactive_athletes": run.inactive_athletes,
                    "expired_access_tokens": run.expired_access_tokens,
                    "activities_examined": run.activities_examined,
                    "derived_records_examined": run.derived_records_examined,
                    "accounts_cleaned": run.accounts_cleaned,
                    "errors": run.errors,
                },
                sort_keys=True,
            )
        )
        return 1 if run.errors else 0
    finally:
        db.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", help="Delete Strava-derived data for disconnected athletes.")
    parser.add_argument("--confirm", default="", help=f"Must equal {CONFIRMATION_PHRASE} with --execute.")
    parser.add_argument("--approve-existing-authorizations", action="store_true", help="Separate explicit approval of the previewed existing authorizations.")
    parser.add_argument("--expected-athletes", type=int, help="Exact athlete count from the reviewed dry-run.")
    parser.add_argument("--expected-requests", type=int, help="Exact authorization request count from the reviewed dry-run.")
    parser.add_argument("--review-digest", default="", help="Whole-selection proof from the reviewed dry-run.")
    args = parser.parse_args()
    if args.execute and args.confirm != CONFIRMATION_PHRASE:
        parser.error(f"--execute requires --confirm {CONFIRMATION_PHRASE}")
    try:
        return run_cleanup(
            execute=args.execute,
            confirmation_phrase=args.confirm,
            approve_existing_authorizations=args.approve_existing_authorizations,
            expected_athletes=args.expected_athletes,
            expected_requests=args.expected_requests,
            review_digest=args.review_digest,
        )
    except Exception as exc:
        print(f"Strava cleanup stopped: {type(exc).__name__}; details withheld", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
