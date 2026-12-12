"""Personal training landmarks and a voluntary, coarse collective comparison."""
import datetime as dt
import math

from sqlalchemy import func

from app import models
from app.logic import HR_ZONES, canonicalize_sport_label, sport_activity_included, sport_column_condition


MIN_COMPARISON_RUNNERS = 50
MIN_PACE_SECONDS = 20 * 60
MIN_PACE_ACTIVITIES = 2
ROLLING_SLOPES = ("Sneg0_5", "S0_5")


def _validated_pace(bucket):
    pace = bucket["weighted"] / bucket["seconds"] if bucket["seconds"] else None
    if (bucket["seconds"] < MIN_PACE_SECONDS or len(bucket["activities"]) < MIN_PACE_ACTIVITIES
            or pace is None or not math.isfinite(pace) or not 120 <= pace <= 7200):
        return None
    return pace


def training_map(db, user_id, sport, now):
    contribution = models.RunnerProfileActivityContribution
    start = now - dt.timedelta(days=56)
    midpoint = now - dt.timedelta(days=28)
    rows = (
        db.query(contribution.activity_start_date, contribution.hr_zone, contribution.total_duration_sec,
                 contribution.slope_band, contribution.pace_duration_sec, contribution.sum_pace_x_duration,
                 contribution.strava_activity_id)
        .filter(
            contribution.user_id == user_id,
            sport_column_condition(contribution.sport, canonicalize_sport_label(sport)),
            contribution.metric_scope == "slope_zone",
            sport_activity_included(contribution.user_id, contribution.strava_activity_id),
            contribution.activity_start_date >= start,
            contribution.activity_start_date < now,
            contribution.hr_zone.in_([name for name, _, _ in HR_ZONES]),
        )
        .all()
    )
    weeks = [{"total": 0.0, "z2": 0.0} for _ in range(4)]
    previous_total = previous_z2 = 0.0
    pace_periods = [{"seconds": 0.0, "weighted": 0.0, "activities": set()} for _ in range(2)]
    for when, zone, seconds, slope, pace_seconds, pace_weighted, activity_id in rows:
        seconds = float(seconds or 0)
        if zone == "Zone 2" and slope in ROLLING_SLOPES and pace_seconds and pace_weighted:
            bucket = pace_periods[0 if when < midpoint else 1]
            bucket["seconds"] += float(pace_seconds)
            bucket["weighted"] += float(pace_weighted)
            bucket["activities"].add(activity_id)
        if when < midpoint:
            previous_total += seconds
            if zone == "Zone 2":
                previous_z2 += seconds
        else:
            week = min(3, (when - midpoint).days // 7)
            weeks[week]["total"] += seconds
            if zone == "Zone 2":
                weeks[week]["z2"] += seconds
    total = sum(week["total"] for week in weeks)
    z2 = sum(week["z2"] for week in weeks)
    activities = (
        db.query(contribution.activity_start_date, contribution.total_duration_sec, contribution.extra,
                 contribution.total_distance_m, contribution.strava_activity_id)
        .filter(
            contribution.user_id == user_id,
            sport_column_condition(contribution.sport, canonicalize_sport_label(sport)),
            contribution.metric_scope == "activity_meta",
            sport_activity_included(contribution.user_id, contribution.strava_activity_id),
            contribution.activity_start_date >= start,
            contribution.activity_start_date < now,
        )
        .all()
    )
    recent_activities = [activity for activity in activities if activity.activity_start_date >= midpoint]
    active_weeks = len({min(3, (activity.activity_start_date - midpoint).days // 7) for activity in recent_activities})
    sport_totals = {}
    activity_sports = {}
    labels = {
        "run": "Course à pied", "running": "Course à pied", "trailrun": "Trail",
        "trail run": "Trail", "walk": "Marche", "walking": "Marche",
        "hike": "Randonnée", "hiking": "Randonnée", "ride": "Vélo",
        "cycling": "Vélo", "ebikeride": "Vélo électrique", "virtualride": "Home trainer",
    }
    for when, seconds, extra, distance, activity_id in activities:
        extra = extra if isinstance(extra, dict) else {}
        source = extra.get("activity_type_source")
        raw = str(extra.get("activity_type") or "").strip().lower()
        if source in {"sport_type", "fit"}:
            label = labels.get(raw, "Autre sport déclaré" if raw else "Sport non précisé")
        elif source == "type" and raw in {"trailrun", "trail run", "walk", "walking", "hike", "hiking", "ebikeride", "virtualride"}:
            label = labels[raw]
        else:
            label = "Sport non précisé"
        identity = (label, when)
        if activity_id not in activity_sports:
            activity_sports[activity_id] = identity
        elif activity_sports[activity_id] != identity:
            activity_sports[activity_id] = None
        if when < midpoint:
            continue
        bucket = sport_totals.setdefault(label, {"count": 0, "seconds": 0.0, "distance_m": 0.0,
                                                  "missing_seconds": False, "missing_distance": False,
                                                  "zone_seconds": 0.0, "zone2_seconds": 0.0})
        bucket["count"] += 1
        if seconds is None or seconds <= 0:
            bucket["missing_seconds"] = True
        else:
            bucket["seconds"] += float(seconds)
        if distance is None or distance <= 0:
            bucket["missing_distance"] = True
        else:
            bucket["distance_m"] += float(distance)
    sport_paces = {}
    for when, zone, seconds, slope, pace_seconds, pace_weighted, activity_id in rows:
        identity = activity_sports.get(activity_id)
        if identity is None or identity[1] != when:
            continue
        label = identity[0]
        if label in {"Sport non précisé", "Autre sport déclaré"}:
            continue
        if when >= midpoint and label in sport_totals:
            bucket = sport_totals[label]
            bucket["zone_seconds"] += float(seconds or 0)
            if zone == "Zone 2":
                bucket["zone2_seconds"] += float(seconds or 0)
        if zone == "Zone 2" and slope in ROLLING_SLOPES and pace_seconds and pace_weighted:
            periods = sport_paces.setdefault(label, [
                {"seconds": 0.0, "weighted": 0.0, "activities": set()},
                {"seconds": 0.0, "weighted": 0.0, "activities": set()},
            ])
            period = periods[0 if when < midpoint else 1]
            period["seconds"] += float(pace_seconds)
            period["weighted"] += float(pace_weighted)
            period["activities"].add(activity_id)

    paces = [_validated_pace(bucket) for bucket in pace_periods]
    for label, totals in sport_totals.items():
        periods = sport_paces.get(label)
        recent_pace = _validated_pace(periods[1]) if periods else None
        previous_pace = _validated_pace(periods[0]) if periods else None
        totals["recent_pace"] = round(recent_pace) if recent_pace is not None else None
        totals["pace_change_seconds"] = (
            round(recent_pace - previous_pace) if recent_pace is not None and previous_pace is not None else None
        )
    return {
        "weeks": weeks,
        "total": total,
        "z2": z2,
        "percent": round(z2 / total * 100) if total else None,
        "change_minutes": round((z2 - previous_z2) / 60) if total and previous_total else None,
        "activity_count": len(recent_activities),
        "active_weeks": active_weeks,
        "longest_seconds": max((float(activity.total_duration_sec or 0) for activity in recent_activities), default=0),
        "recent_pace": round(paces[1]) if paces[1] is not None else None,
        "pace_change_seconds": round(paces[1] - paces[0]) if None not in paces else None,
        "sport_counts": sorted((label, bucket["count"]) for label, bucket in sport_totals.items()),
        "sport_totals": sorted(sport_totals.items()),
    }


def community_pace(db, user, sport, now):
    """Compare eligible, consenting runners over the previous complete calendar month."""
    if not user.runner_comparison_opt_in:
        return {"status": "opt_out"}
    if not user.max_heartrate:
        return {"status": "missing_hr"}

    end = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    start = (end - dt.timedelta(days=1)).replace(day=1)
    contribution = models.RunnerProfileActivityContribution
    rows = (
        db.query(
            contribution.user_id,
            func.sum(contribution.sum_pace_x_duration),
            func.sum(contribution.pace_duration_sec),
            func.count(func.distinct(contribution.strava_activity_id)),
        )
        .join(models.User, models.User.id == contribution.user_id)
        .filter(
            models.User.runner_comparison_opt_in.is_(True),
            models.User.max_heartrate.isnot(None),
            sport_column_condition(contribution.sport, canonicalize_sport_label(sport)),
            contribution.metric_scope == "slope_zone",
            sport_activity_included(contribution.user_id, contribution.strava_activity_id),
            contribution.hr_zone == "Zone 2",
            contribution.slope_band.in_(ROLLING_SLOPES),
            contribution.activity_start_date >= start,
            contribution.activity_start_date < end,
        )
        .group_by(contribution.user_id)
        .all()
    )
    own = None
    peers = []
    for runner_id, weighted_pace, seconds, activities in rows:
        seconds = float(seconds or 0)
        pace = float(weighted_pace or 0) / seconds if seconds else 0
        if seconds < MIN_PACE_SECONDS or activities < MIN_PACE_ACTIVITIES or not math.isfinite(pace) or not 120 <= pace <= 7200:
            continue
        if runner_id == user.id:
            own = pace
        else:
            peers.append(pace)
    if own is None:
        return {"status": "insufficient_personal", "start": start, "end": end}
    if len(peers) < MIN_COMPARISON_RUNNERS:
        return {"status": "insufficient_group", "start": start, "end": end}
    rank = 100 * sum(pace > own for pace in peers) / len(peers)
    return {"status": "available", "percent": round(rank / 10) * 10, "pace": round(own), "start": start, "end": end}
