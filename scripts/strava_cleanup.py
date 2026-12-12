"""Report or explicitly remove app-stored Strava-derived data for disconnected athletes."""

import argparse
import json
import sys
import time
from datetime import datetime, timezone

from sqlalchemy import func, or_

from app.database import SessionLocal, init_db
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


def run_cleanup(*, execute: bool = False, confirmation_phrase: str = "") -> int:
    if execute:
        if not settings.STRAVA_CLEANUP_EXECUTE:
            raise RuntimeError("Set STRAVA_CLEANUP_EXECUTE=true before authorizing cleanup execution.")
        if confirmation_phrase != CONFIRMATION_PHRASE:
            raise RuntimeError(f"Execution requires confirmation phrase {CONFIRMATION_PHRASE}.")

    init_db()
    db = SessionLocal()
    run = StravaCleanupRun(
        mode="execute" if execute else "dry_run",
        started_at=_utcnow_naive(),
    )
    db.add(run)
    db.commit()
    db.refresh(run)

    try:
        states = (
            db.query(StravaConnectionState)
            .filter(StravaConnectionState.connection_status.in_(CLEANUP_STATUSES))
            .order_by(StravaConnectionState.user_id.asc())
            .all()
        )
        run.athletes_examined = len(states)
        for state in states:
            report = _candidate_report(db, state)
            if execute:
                try:
                    _execute_cleanup(db, state, report)
                    run.accounts_cleaned += 1
                except Exception as exc:
                    db.rollback()
                    run.errors += 1
                    run.last_error = type(exc).__name__[:64]
                    print(
                        f"Cleanup failed for user_id={state.user_id}: {type(exc).__name__}",
                        file=sys.stderr,
                    )
            else:
                print(
                    json.dumps(
                        {
                            "user_id": state.user_id,
                            "athlete_id": state.athlete_id,
                            "connection_status": state.connection_status,
                            "activities": report["activity_count"],
                            "derived_records": report["derived_count"],
                            "expired_access_tokens": report["expired_access_tokens"],
                        },
                        sort_keys=True,
                    )
                )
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
                    "run_id": run.id,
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
    args = parser.parse_args()
    if args.execute and args.confirm != CONFIRMATION_PHRASE:
        parser.error(f"--execute requires --confirm {CONFIRMATION_PHRASE}")
    try:
        return run_cleanup(
            execute=args.execute,
            confirmation_phrase=args.confirm,
        )
    except Exception as exc:
        print(f"Strava cleanup stopped: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
