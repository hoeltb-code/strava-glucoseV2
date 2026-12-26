# app/logic.py
# -----------------------------------------------------------------------------
# Ce module gère la logique de traitement et d’analyse des données issues de Strava
# et des capteurs CGM (LibreLinkUp, Dexcom, etc.), transmises par `main.py`.
#
# Il ne récupère aucune donnée directement : il reçoit les activités Strava
# et les courbes de glycémie déjà chargées dans `main.py`, puis :
#
# 🔹 Filtre les points de glycémie dans la fenêtre temporelle d’une activité.
# 🔹 Calcule les statistiques glycémiques (moyenne, min, max, temps dans la cible, hypos/hypers)
#    et génère une barre visuelle (🟥🟩🟨).
# 🔹 Calcule les zones de fréquence cardiaque et associe la glycémie moyenne à chaque zone.
# 🔹 Fusionne ces informations dans la description Strava, sans dépasser la limite de texte.
# 🔹 Met à jour ou crée les enregistrements en base (`Activity`, `ActivityStreamPoint`).
# 🔹 Aligne les points de glycémie sur la timeline Strava pour les stocker
#    définitivement dans `activity_stream_points`.
#
# En résumé : `logic.py` reçoit les données préparées par `main.py`, effectue
# tous les calculs et met en forme les résultats avant leur enregistrement et
# leur publication sur Strava.
# -----------------------------------------------------------------------------
# app/logic.py
# -----------------------------------------------------------------------------
# Ce module gère la logique de traitement et d’analyse des données issues de Strava
# et des capteurs CGM (LibreLinkUp, Dexcom, etc.), transmises par `main.py`.
# -----------------------------------------------------------------------------
import datetime as dt
import hashlib
import math
import bisect
import statistics
import itertools
import logging
from typing import Optional, List

from sqlalchemy import and_, exists, func, or_
from sqlalchemy.orm import Session, aliased
from app import models
from .glucose_metrics import summarize as summarize_glucose

from collections import defaultdict

# --- helper pour timestamps naïfs -> UTC aware
def _safe_dt(ts):
    return ts if (ts is None or ts.tzinfo is not None) else ts.replace(tzinfo=dt.timezone.utc)


TARGET_MIN = 70
TARGET_MAX = 180

logger = logging.getLogger(__name__)


def _safe_avg(val_sum: float | None, duration: float | None) -> float | None:
    """
    Moyenne protégée contre les divisions par zéro ou valeurs None.
    Utilisée comme fallback global si un helper local manque.
    """
    if val_sum is None or duration is None:
        return None
    if duration <= 0:
        return None
    return val_sum / duration


def compute_terrain_adjusted_cardiac_drift(points, min_duration_sec: int = 2700) -> dict:
    """Mesure la perte de rendement cardio entre le début et la fin à terrain comparable.

    Sur le roulant, le rendement est la vitesse / FC. En montée, il s'agit de la
    VAM / FC. Les pentes sont comparées par classes afin qu'une fin plus raide ne
    soit pas interprétée comme une dérive cardiaque.
    """
    empty = {
        "available": False,
        "percent": None,
        "label": "Non calculable",
        "tone": "neutral",
        "reason": "Il faut au moins 45 minutes et des portions de terrain comparables.",
        "comparable_minutes": 0,
        "confidence": "insuffisante",
        "terrain_rows": [],
    }

    def value(point, name, default=None):
        if isinstance(point, dict):
            return point.get(name, default)
        return getattr(point, name, default)

    def number(raw):
        try:
            parsed = float(raw)
            return parsed if math.isfinite(parsed) else None
        except (TypeError, ValueError):
            return None

    usable = []
    for point in points or []:
        elapsed = number(value(point, "elapsed_time"))
        if elapsed is not None:
            usable.append((elapsed, point))
    usable.sort(key=lambda item: item[0])
    if len(usable) < 3:
        return empty

    start_t, end_t = usable[0][0], usable[-1][0]
    duration = end_t - start_t
    if duration < min_duration_sec:
        result = dict(empty)
        result["reason"] = f"Sortie trop courte ({int(duration // 60)} min) : minimum 45 minutes."
        return result

    # On écarte échauffement, pauses de départ et retour au calme.
    early_bounds = (start_t + duration * 0.15, start_t + duration * 0.48)
    late_bounds = (start_t + duration * 0.57, start_t + duration * 0.90)
    bins = [
        ("steep_descent", "Descente > 10 %", -999.0, -10.0),
        ("descent", "Descente 3–10 %", -10.0, -3.0),
        ("rolling", "Roulant ±3 %", -3.0, 3.0),
        ("climb", "Montée 3–10 %", 3.0, 10.0),
        ("steep_climb", "Montée > 10 %", 10.0, 999.0),
    ]
    samples = {key: {"early": [], "late": []} for key, *_ in bins}

    for (t0, previous), (t1, current) in zip(usable, usable[1:]):
        dt_sec = t1 - t0
        if dt_sec <= 0 or dt_sec > 30 or value(current, "moving", True) is False:
            continue
        d0, d1 = number(value(previous, "distance")), number(value(current, "distance"))
        h0, h1 = number(value(previous, "heartrate")), number(value(current, "heartrate"))
        if None in (d0, d1, h0, h1) or d1 <= d0:
            continue
        hr = (h0 + h1) / 2.0
        if not 50 <= hr <= 230:
            continue
        distance_delta = d1 - d0
        alt0, alt1 = number(value(previous, "altitude")), number(value(current, "altitude"))
        slope0 = number(value(previous, "slope_percent"))
        slope1 = number(value(current, "slope_percent"))
        if slope0 is None:
            slope0 = number(value(previous, "grade"))
        if slope1 is None:
            slope1 = number(value(current, "grade"))
        if slope0 is not None and slope1 is not None:
            slope = (slope0 + slope1) / 2.0
        elif alt0 is not None and alt1 is not None:
            slope = (alt1 - alt0) / distance_delta * 100.0
        else:
            continue
        slope = max(-60.0, min(60.0, slope))
        midpoint = (t0 + t1) / 2.0
        phase = "early" if early_bounds[0] <= midpoint <= early_bounds[1] else (
            "late" if late_bounds[0] <= midpoint <= late_bounds[1] else None
        )
        if phase is None:
            continue
        bin_key = next((key for key, _label, low, high in bins if low <= slope < high), None)
        if bin_key is None:
            continue
        if slope >= 3.0:
            vam = number(value(current, "vertical_speed_m_per_h"))
            if vam is None or vam <= 0:
                vam = ((alt1 - alt0) * 3600.0 / dt_sec) if alt0 is not None and alt1 is not None else None
            output = vam
        else:
            output = distance_delta * 3600.0 / dt_sec
        if output is None or output <= 0:
            continue
        samples[bin_key][phase].append((output, hr, dt_sec))

    rows = []
    weighted_drift = weighted_early_hr = weighted_late_hr = total_weight = 0.0
    labels = {key: label for key, label, _low, _high in bins}
    for key, phases in samples.items():
        early_duration = sum(row[2] for row in phases["early"])
        late_duration = sum(row[2] for row in phases["late"])
        if min(early_duration, late_duration) < 90:
            continue

        def weighted_average(index, rows_, duration_):
            return sum(row[index] * row[2] for row in rows_) / duration_

        early_output = weighted_average(0, phases["early"], early_duration)
        late_output = weighted_average(0, phases["late"], late_duration)
        # Un changement d'intensité trop important n'est pas une dérive comparable.
        output_ratio = late_output / early_output if early_output else 0
        if not 0.75 <= output_ratio <= 1.25:
            continue
        early_hr = weighted_average(1, phases["early"], early_duration)
        late_hr = weighted_average(1, phases["late"], late_duration)
        early_efficiency = early_output / early_hr
        late_efficiency = late_output / late_hr
        drift = (early_efficiency - late_efficiency) / early_efficiency * 100.0
        weight = min(early_duration, late_duration)
        total_weight += weight
        weighted_drift += drift * weight
        weighted_early_hr += early_hr * weight
        weighted_late_hr += late_hr * weight
        rows.append({"key": key, "label": labels[key], "percent": round(drift, 1), "minutes": round(weight / 60)})

    if total_weight < 300:
        result = dict(empty)
        result["comparable_minutes"] = round(total_weight / 60)
        result["reason"] = "Pas assez de temps à pente et intensité comparables entre le début et la fin."
        return result

    drift = weighted_drift / total_weight
    if drift < 0:
        label, tone = "Rendement en hausse", "positive"
    elif drift < 3:
        label, tone = "Très stable", "positive"
    elif drift < 5:
        label, tone = "Dérive modérée", "warning"
    elif drift < 8:
        label, tone = "Dérive marquée", "warning"
    else:
        label, tone = "Dérive importante", "danger"
    comparable_minutes = round(total_weight / 60)
    return {
        "available": True,
        "percent": round(drift, 1),
        "label": label,
        "tone": tone,
        "reason": "Rendement vitesse/FC sur le roulant et VAM/FC en montée, à pente comparable.",
        "comparable_minutes": comparable_minutes,
        "confidence": "bonne" if comparable_minutes >= 15 and len(rows) >= 2 else "indicative",
        "early_hr": round(weighted_early_hr / total_weight),
        "late_hr": round(weighted_late_hr / total_weight),
        "terrain_rows": rows,
    }

# Zones cardio en % de FC max
HR_ZONES = [
    ("Zone 1", 0.10, 0.60),
    ("Zone 2", 0.60, 0.70),
    ("Zone 3", 0.70, 0.80),
    ("Zone 4", 0.80, 0.90),
    ("Zone 5", 0.90, 1.00),
]

# FC max par défaut si on n'a aucune info utilisateur
DEFAULT_FC_MAX = 180

SERIES_DISTANCE_TARGETS_M = [
    200,
    400,
    800,
    1000,
    2000,
    3000,
    5000,
    10000,
    15000,
]

SERIES_DISTANCE_LABELS = {
    200: "200 m",
    400: "400 m",
    800: "800 m",
    1000: "1 km",
    2000: "2 km",
    3000: "3 km",
    5000: "5 km",
    10000: "10 km",
    15000: "15 km",
    21097: "Semi-marathon",
    42195: "Marathon",
}

SERIES_REPETITION_COUNTS = [2, 3, 4, 5, 6, 8, 10, 15, 20, 30, 40]
SERIES_REPETITION_COLUMNS = [1] + SERIES_REPETITION_COUNTS
SERIES_LONG_DISTANCE_MIN_M = 5000
SERIES_MAX_STABILITY_RATIO = 0.08  # 8 % max variance vs moyenne
SERIES_MIN_PACE_S = 150            # 2:30 / km
SERIES_MAX_PACE_S = 720            # 12:00 / km

DIRECT_EFFORT_TARGETS_M = [
    1000,
    5000,
    10000,
    15000,
    21097,
]

VOLUME_WINDOW_DAYS = 28
LONG_RUN_LOOKBACK_DAYS = 35
LONG_RUN_THRESHOLD_KM = 20.0
ACTIVITY_RETENTION_DAYS = 14
RUN_SPORT_ALIASES = {"run", "hike"}
RUN_VOLUME_SPORTS = set(RUN_SPORT_ALIASES)
SPORT_ALIAS_MAP = {
    "run": RUN_SPORT_ALIASES,
}


def canonicalize_sport_label(sport: Optional[str]) -> str:
    if not sport:
        return "other"
    normalized = sport.strip().lower()
    for canonical, aliases in SPORT_ALIAS_MAP.items():
        if normalized in aliases:
            return canonical
    return normalized


def sport_aliases(sport: str) -> set[str]:
    canonical = canonicalize_sport_label(sport)
    return set(SPORT_ALIAS_MAP.get(canonical, {canonical}))


def sport_column_condition(column, sport: str):
    aliases = sport_aliases(sport)
    if len(aliases) == 1:
        value = next(iter(aliases))
        return column == value
    return column.in_(tuple(aliases))


def sport_activity_included(user_column, activity_column):
    return ~exists().where(
        models.RunnerProfileActivityExclusion.user_id == user_column,
        models.RunnerProfileActivityExclusion.strava_activity_id == activity_column,
    )


def lock_runner_archive(db: Session, user_id: int) -> None:
    user = db.query(models.User.id).filter_by(id=user_id)
    if db.get_bind().dialect.name == "sqlite":
        # FOR UPDATE is ignored by SQLite; reserve its writer before checking archive state.
        db.query(models.User).filter_by(id=user_id).update({models.User.id: models.User.id}, synchronize_session=False)
    else:
        user.with_for_update().first()


def _archive_month_state(db: Session, user_id: int, sport: str, month: dt.date, *, new_activity_id: int | None = None):
    sport = canonicalize_sport_label(sport)
    db.query(models.User.id).filter(models.User.id == user_id).with_for_update().first()
    state = db.query(models.RunnerProfileArchiveMonth).filter_by(
        user_id=user_id, sport=sport, year_month=month,
    ).first()
    if state is not None:
        return state
    reconstructible = False
    if new_activity_id is not None:
        start, end = _month_bounds(month)
        cached = db.query(models.RunnerProfileMonthly.id).filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, sport),
            models.RunnerProfileMonthly.year_month == month,
        ).first()
        contributions = db.query(models.RunnerProfileActivityContribution.id).filter(
            models.RunnerProfileActivityContribution.user_id == user_id,
            sport_column_condition(models.RunnerProfileActivityContribution.sport, sport),
            models.RunnerProfileActivityContribution.activity_start_date >= start,
            models.RunnerProfileActivityContribution.activity_start_date < end,
            or_(
                models.RunnerProfileActivityContribution.strava_activity_id != new_activity_id,
                models.RunnerProfileActivityContribution.metric_scope != "archive_pending",
            ),
        ).first()
        other_activity = db.query(models.Activity.id).filter(
            models.Activity.user_id == user_id,
            sport_column_condition(models.Activity.sport, sport),
            models.Activity.start_date >= start,
            models.Activity.start_date < end,
            models.Activity.strava_activity_id != new_activity_id,
        ).first()
        reconstructible = not (cached or contributions or other_activity)
    state = models.RunnerProfileArchiveMonth(
        user_id=user_id, sport=sport, year_month=month,
        reconstructible=reconstructible, stale=False,
    )
    db.add(state)
    db.flush()
    return state


def _snapshot_legacy_vam_records(db: Session, user_id: int, skip_source: int | None = None) -> None:
    for pr in db.query(models.UserVamPR).filter_by(user_id=user_id).all():
        source_id = pr.source_strava_activity_id
        if source_id is None and pr.activity_id is not None:
            activity = db.get(models.Activity, pr.activity_id)
            if activity is not None:
                source_id = activity.strava_activity_id
                pr.source_strava_activity_id = source_id
        if source_id is not None and source_id == skip_source:
            continue
        source_id = source_id if source_id is not None else 0
        archived = db.query(models.UserVamArchivedPeak).filter_by(
            user_id=user_id, source_activity_id=source_id, sport=pr.sport, window_min=pr.window_min,
        ).first()
        if archived is None:
            db.add(models.UserVamArchivedPeak(
                user_id=user_id, source_activity_id=source_id, sport=pr.sport,
                window_min=pr.window_min, vam_m_per_h=pr.vam_m_per_h,
                start_ts=pr.start_ts, method="legacy_pr",
            ))
        elif source_id == 0 and pr.vam_m_per_h > archived.vam_m_per_h:
            archived.vam_m_per_h = pr.vam_m_per_h
            archived.start_ts = pr.start_ts
    db.flush()


def rebuild_user_vam_records(db: Session, user_id: int) -> None:
    """Rebuild from per-activity peaks, retaining unidentifiable legacy records."""
    db.flush()
    peaks = db.query(models.UserVamArchivedPeak).filter(
        models.UserVamArchivedPeak.user_id == user_id,
        sport_activity_included(models.UserVamArchivedPeak.user_id, models.UserVamArchivedPeak.source_activity_id),
    ).all()
    best = {}
    for peak in peaks:
        key = (peak.sport, peak.window_min)
        if key not in best or peak.vam_m_per_h > best[key].vam_m_per_h:
            best[key] = peak
    current = {(pr.sport, pr.window_min): pr for pr in db.query(models.UserVamPR).filter_by(user_id=user_id).all()}
    for key, pr in current.items():
        if key not in best:
            db.delete(pr)
    for (sport, window), peak in best.items():
        live = None
        if peak.source_activity_id:
            live = db.query(models.Activity).filter_by(user_id=user_id, strava_activity_id=peak.source_activity_id).first()
        pr = current.get((sport, window))
        if pr is None:
            pr = models.UserVamPR(user_id=user_id, sport=sport, window_min=window, vam_m_per_h=peak.vam_m_per_h)
            db.add(pr)
        pr.vam_m_per_h = peak.vam_m_per_h
        pr.source_strava_activity_id = peak.source_activity_id or None
        pr.activity_id = live.id if live is not None else None
        pr.start_ts = peak.start_ts
        pr.updated_at = dt.datetime.utcnow()
    db.flush()


def archive_activity_vam_peaks(db: Session, activity: models.Activity, *, replace: bool = False) -> None:
    """Persist compact peaks before detailed activities are removed."""
    source_id = int(activity.strava_activity_id)
    if not source_id:
        raise ValueError("Identifiant d'activité absent pour l'archivage VAM.")
    _snapshot_legacy_vam_records(db, activity.user_id, skip_source=source_id if replace else None)
    if replace:
        db.query(models.UserVamArchivedPeak).filter_by(
            user_id=activity.user_id, source_activity_id=source_id,
        ).delete(synchronize_session=False)
        db.flush()
    peaks = db.query(models.ActivityVamPeak).filter_by(activity_id=activity.id).all()
    for peak in peaks:
        existing = db.query(models.UserVamArchivedPeak).filter_by(
            user_id=activity.user_id, source_activity_id=source_id,
            sport=peak.sport, window_min=peak.window_min,
        ).first()
        if existing is None:
            db.add(models.UserVamArchivedPeak(
                user_id=activity.user_id, source_activity_id=source_id, sport=peak.sport,
                window_min=peak.window_min, vam_m_per_h=peak.max_vam_m_per_h,
                start_ts=peak.start_ts, method=peak.method or "legacy_peak",
            ))
    db.flush()


def normalize_activity_type(strava_type: Optional[str]) -> str:
    """
    Normalise le type d’activité Strava pour nos stats:
    - Regroupe TrailRun avec Run -> 'run'
    - Quelques regroupements utiles côté vélo/ski
    """
    if not strava_type:
        return "other"
    t = strava_type.strip().lower()

    # course à pied (trail inclus + marche/rando assimilées)
    if t in {"run", "running", "trailrun", "trail run", "hike", "hiking", "walk", "walking"}:
        return "run"

    # vélo
    if t in {"ride", "cycling", "ebikeride", "gravelride", "virtualride"}:
        return "ride"
    if t in {"mountainbike", "mtb"}:
        return "ride"  # ou 'mtb' si tu veux distinguer

    # ski (ordre important)
    if t in {"nordicski", "rollerski"}:
        return "ski_nordic"
    if t in {"alpineski"}:
        return "ski_alpine"
    if t in {"backcountryski", "skitouring", "skimo"}:
        return "ski_rando"
    if t == "ski":
        return "ski_rando"
    if "ski" in t:
        # heuristique : mots-clés rando
        if any(k in t for k in ["backcountry", "tour", "rando", "skimo", "mountain", "alpin"]):
            return "ski_rando"
        # sinon par défaut ski alpin
        return "ski_alpine"

    return t



def _month_floor_date(ts: dt.datetime | None) -> dt.date | None:
    if ts is None:
        return None
    if ts.tzinfo is not None:
        ts = ts.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return dt.date(ts.year, ts.month, 1)


def _next_month_date(month: dt.date) -> dt.date:
    if month.month == 12:
        return dt.date(month.year + 1, 1, 1)
    return dt.date(month.year, month.month + 1, 1)


def _parse_iso_datetime(ts_str: str | None) -> dt.datetime | None:
    if not ts_str:
        return None
    try:
        return dt.datetime.fromisoformat(ts_str)
    except ValueError:
        return None


def _isoformat(ts: dt.datetime | None) -> str | None:
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.timezone.utc)
    return ts.isoformat()


def _format_pace_label(pace_s: float | None) -> str | None:
    if not pace_s or pace_s <= 0:
        return None
    total = int(round(pace_s))
    minutes, seconds = divmod(total, 60)
    return f"{minutes}:{seconds:02d}"


def _format_time_label(seconds: float | None) -> str | None:
    if seconds is None or seconds <= 0:
        return None
    total = int(round(seconds))
    h = total // 3600
    m = (total % 3600) // 60
    s = total % 60
    if h > 0:
        return f"{h}h{m:02d}m{s:02d}s"
    return f"{m}:{s:02d}"


def _safe_float(value) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _month_bounds(month: dt.date) -> tuple[dt.datetime, dt.datetime]:
    month_start = dt.datetime(month.year, month.month, 1)
    month_end = dt.datetime.combine(_next_month_date(month), dt.time.min)
    return month_start, month_end


def classify_run_surface_profile(
    distance_m: float | None,
    elevation_m: float | None,
) -> str:
    distance_km = (distance_m or 0.0) / 1000.0
    elevation_gain = float(elevation_m or 0.0)
    if distance_km <= 0:
        return "run_flat"

    ratio = elevation_gain / distance_km
    if elevation_gain < 80 or ratio < 12:
        return "run_flat"
    if ratio < 30:
        return "run_rolling"
    if ratio < 60:
        return "run_hilly"
    return "run_mountain"


def _load_activity_glucose_edge_values(
    db: Session,
    activity_id: int,
) -> tuple[float | None, float | None]:
    start_row = (
        db.query(models.ActivityStreamPoint.glucose_mgdl)
        .filter(
            models.ActivityStreamPoint.activity_id == activity_id,
            models.ActivityStreamPoint.glucose_mgdl.isnot(None),
        )
        .order_by(models.ActivityStreamPoint.elapsed_time.asc())
        .first()
    )
    end_row = (
        db.query(models.ActivityStreamPoint.glucose_mgdl)
        .filter(
            models.ActivityStreamPoint.activity_id == activity_id,
            models.ActivityStreamPoint.glucose_mgdl.isnot(None),
        )
        .order_by(models.ActivityStreamPoint.elapsed_time.desc())
        .first()
    )

    start_val = float(start_row[0]) if start_row and start_row[0] is not None else None
    end_val = float(end_row[0]) if end_row and end_row[0] is not None else None
    return start_val, end_val


def build_glucose_stats_from_activity_record(
    db: Session,
    activity: models.Activity,
) -> dict | None:
    cached = (getattr(activity, "analytics_summary", None) or {}).get("glycemia") or {}
    if cached.get("available"):
        return cached
    if activity.avg_glucose is None:
        return None

    start_val, end_val = _load_activity_glucose_edge_values(db, activity.id)
    return {
        "avg": float(activity.avg_glucose),
        "min": float(activity.min_glucose) if activity.min_glucose is not None else None,
        "max": float(activity.max_glucose) if activity.max_glucose is not None else None,
        "pct_in_range": float(activity.time_in_range_percent) if activity.time_in_range_percent is not None else None,
        "nb_hypo": int(activity.hypo_count) if activity.hypo_count is not None else 0,
        "nb_hyper": int(activity.hyper_count) if activity.hyper_count is not None else 0,
        "start_mgdl": start_val,
        "end_mgdl": end_val,
    }


def _build_distance_time_stream_from_streams(
    time_stream: list,
    distance_stream: list,
) -> list[tuple[float, float]]:
    stream: list[tuple[float, float]] = []
    last_dist = None
    for t, d in zip(time_stream or [], distance_stream or []):
        t_f = _safe_float(t)
        d_f = _safe_float(d)
        if t_f is None or d_f is None:
            continue
        if last_dist is not None and d_f < last_dist - 1.0:
            continue
        stream.append((d_f, t_f))
        last_dist = d_f
    return stream


def _build_time_distance_alt_stream_from_streams(
    time_stream: list,
    distance_stream: list,
    altitude_stream: list,
) -> list[tuple[float, float, float]]:
    stream: list[tuple[float, float, float]] = []
    last_dist = None
    for t, d, alt in zip(time_stream or [], distance_stream or [], altitude_stream or []):
        t_f = _safe_float(t)
        d_f = _safe_float(d)
        alt_f = _safe_float(alt)
        if t_f is None or d_f is None or alt_f is None:
            continue
        if last_dist is not None and d_f < last_dist - 1.0:
            continue
        stream.append((d_f, t_f, alt_f))
        last_dist = d_f
    return stream


def _interpolate_value_at_distance(
    p0: tuple[float, float, float],
    p1: tuple[float, float, float],
    target_distance: float,
) -> tuple[float, float]:
    d0, t0, a0 = p0
    d1, t1, a1 = p1
    if d1 <= d0:
        return t1, a1
    ratio = (target_distance - d0) / (d1 - d0)
    t_val = t0 + ratio * (t1 - t0)
    a_val = a0 + ratio * (a1 - a0)
    return t_val, a_val


def compute_best_distance_efforts_from_stream(
    stream: list[tuple[float, float]],
    targets_m: list[int] | None = None,
) -> dict[int, dict]:
    if not stream or len(stream) < 2:
        return {}

    targets = sorted(set(int(t) for t in (targets_m or DIRECT_EFFORT_TARGETS_M) if t and t > 0))
    if not targets:
        return {}

    distances = [p[0] for p in stream]
    times = [p[1] for p in stream]
    results: dict[int, dict] = {}
    total_distance = distances[-1]

    for target in targets:
        if total_distance < target:
            continue
        best = None
        for i in range(len(stream) - 1):
            start_distance = distances[i]
            end_distance = start_distance + target
            j = bisect.bisect_left(distances, end_distance, i + 1)
            if j >= len(stream):
                break
            if j == i:
                continue

            end_time = times[j]
            if distances[j] > end_distance and j > 0:
                end_time = times[j]
                d0 = distances[j - 1]
                d1 = distances[j]
                t0 = times[j - 1]
                t1 = times[j]
                if d1 > d0:
                    ratio = (end_distance - d0) / (d1 - d0)
                    end_time = t0 + ratio * (t1 - t0)

            duration = end_time - times[i]
            if duration <= 0:
                continue

            pace_s = duration / (target / 1000.0)
            if pace_s <= 0 or pace_s < SERIES_MIN_PACE_S or pace_s > SERIES_MAX_PACE_S:
                continue

            if best is None or duration < best["duration_sec"]:
                best = {
                    "distance_m": target,
                    "duration_sec": duration,
                    "pace_s_per_km": pace_s,
                    "speed_kmh": (target / duration) * 3.6,
                    "start_offset_sec": times[i],
                    "end_offset_sec": end_time,
                }

        if best is not None:
            results[target] = best

    return results


def compute_km_highlights_from_streams(
    time_stream: list,
    distance_stream: list,
    altitude_stream: list,
) -> dict[str, dict] | None:
    stream = _build_time_distance_alt_stream_from_streams(time_stream, distance_stream, altitude_stream)
    if len(stream) < 2 or stream[-1][0] < 1000.0:
        return None

    km_segments: list[dict] = []
    boundary_idx = 1
    start_distance = 0.0
    start_time = 0.0
    start_alt = stream[0][2]
    segment_gain = 0.0
    segment_loss = 0.0

    for idx in range(1, len(stream)):
        prev = stream[idx - 1]
        curr = stream[idx]
        active_prev = prev

        while boundary_idx * 1000.0 <= curr[0]:
            target_distance = boundary_idx * 1000.0
            end_time, end_alt = _interpolate_value_at_distance(active_prev, curr, target_distance)
            delta_alt = end_alt - active_prev[2]
            if delta_alt > 0:
                segment_gain += delta_alt
            elif delta_alt < 0:
                segment_loss += -delta_alt
            duration = end_time - start_time
            distance_m = target_distance - start_distance
            net_gain = end_alt - start_alt
            grade_pct = ((net_gain / distance_m) * 100.0) if distance_m > 0 else None
            if duration > 0 and distance_m >= 995.0:
                loss_ratio = (segment_loss / segment_gain) if segment_gain > 0 else None
                km_segments.append(
                    {
                        "km_index": boundary_idx,
                        "distance_m": distance_m,
                        "duration_sec": duration,
                        "pace_s_per_km": duration / (distance_m / 1000.0),
                        "speed_kmh": (distance_m / duration) * 3.6,
                        "net_gain_m": net_gain,
                        "elevation_gain_m": segment_gain,
                        "elevation_loss_m": segment_loss,
                        "loss_ratio": loss_ratio,
                        "grade_pct": grade_pct,
                        "vam_m_per_h": (max(net_gain, 0.0) / duration) * 3600.0 if net_gain > 0 else 0.0,
                        "start_offset_sec": start_time,
                        "end_offset_sec": end_time,
                    }
                )
            boundary_idx += 1
            start_distance = target_distance
            start_time = end_time
            start_alt = end_alt
            segment_gain = 0.0
            segment_loss = 0.0
            active_prev = (target_distance, end_time, end_alt)

        delta_alt = curr[2] - active_prev[2]
        if delta_alt > 0:
            segment_gain += delta_alt
        elif delta_alt < 0:
            segment_loss += -delta_alt

    if not km_segments:
        return None

    fastest = min(km_segments, key=lambda seg: seg["pace_s_per_km"])
    uphill = [
        seg for seg in km_segments
        if (seg.get("grade_pct") or 0.0) > 0
    ]
    uphill_continuous = [
        seg for seg in uphill
        if (seg.get("elevation_gain_m") or 0.0) > 0
        and (seg.get("loss_ratio") is not None)
        and float(seg["loss_ratio"]) <= 0.05
    ]
    uphill_candidates = uphill_continuous or uphill
    steepest = max(uphill_candidates, key=lambda seg: seg["grade_pct"]) if uphill_candidates else None
    return {
        "fastest_km": fastest,
        "steepest_km": steepest,
    }


# ---------------------------------------------------------------------------
#- Calcul de la FC max à utiliser pour les zones cardio
#---------------------------------------------------------------------------
def compute_user_fc_max(user: Optional[models.User]) -> int:
    """
    Détermine la FC max à utiliser pour les calculs de zones :

    1) Si user.max_heartrate est renseigné -> on l'utilise.
    2) Sinon, si user.birthdate est connue -> FC max = âge - 20.
    3) Sinon -> 180 par défaut.
    """
    if user is None:
        return DEFAULT_FC_MAX

    if getattr(user, "max_heartrate", None):
        try:
            return int(user.max_heartrate)
        except (TypeError, ValueError):
            pass

    birthdate = getattr(user, "birthdate", None)
    if isinstance(birthdate, dt.date):
        today = dt.date.today()
        age = (
            today.year
            - birthdate.year
            - ((today.month, today.day) < (birthdate.month, birthdate.day))
        )
        if age > 0:
            # Formule Tanaka: FCmax = 208 - 0.7 * âge
            tanaka = round(208 - 0.7 * age)
            return max(150, tanaka)

    return DEFAULT_FC_MAX

# ---------------------------------------------------------------------------
# Difficulté & niveau d'une activité (distance + D+)
# ---------------------------------------------------------------------------

def compute_difficulty_and_level(
    distance_m: float | None,
    elevation_m: float | None,
    sport: str | None,
) -> tuple[float | None, int | None]:
    """
    Calcule un score de difficulté et un niveau 1-5 (Vert, Bleu, Rouge, Noir, Or)
    pour les activités de course à pied ("run").

    score = distance_km + D+ / 100

    Niveaux :
      1 (Vert)  : score < 20
      2 (Bleu)  : 20 ≤ score < 40
      3 (Rouge) : 40 ≤ score < 80
      4 (Noir)  : 80 ≤ score < 180
      5 (Or)    : score ≥ 180
    """
    if sport != "run":
        return None, None

    if not distance_m and not elevation_m:
        return None, None

    km = (distance_m or 0.0) / 1000.0
    dplus = (elevation_m or 0.0)

    score = km + dplus / 100.0

    if score < 20:
        level = 1
    elif score < 40:
        level = 2
    elif score < 80:
        level = 3
    elif score < 180:
        level = 4
    else:
        level = 5

    return score, level

#------------------------------------------------------------------------------
# Sélectionne les points dans une fenêtre temporelle avec buffer
#------------------------------------------------------------------------------

def select_window(points, start: dt.datetime, end: dt.datetime, buffer_min: int = 5):
    if start.tzinfo is None:
        start = start.replace(tzinfo=dt.timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=dt.timezone.utc)
    buf = dt.timedelta(minutes=buffer_min)
    lo, hi = start - buf, end + buf
    return [p for p in points if lo <= p["ts"] <= hi]

def _build_bar(pct_hypo: float, pct_in_range: float, pct_hyper: float) -> str:
    blocks_hypo = round(pct_hypo / 10)
    blocks_range = round(pct_in_range / 10)
    blocks_hyper = max(0, 10 - blocks_hypo - blocks_range)
    bar = "🟥" * blocks_hypo + "🟩" * blocks_range + "🟨" * blocks_hyper
    bar = bar[:10]
    if len(bar) < 10:
        bar = bar.ljust(10, "⬜")
    return bar

#----------------------------------------------------------------------------
# Calcul des stats glycémiques
#----------------------------------------------------------------------------
def compute_stats(
    samples,
    activity_start: dt.datetime | None = None,
    activity_end: dt.datetime | None = None,
    start_value_hint: float | None = None,
    end_value_hint: float | None = None,
):
    metrics = summarize_glucose(samples, activity_start, activity_end)
    if not metrics["available"]:
        return None
    metrics.pop("intervals", None)
    metrics["nb_hypo"] = sum(1 for s in samples if isinstance(s.get("mgdl"),(int,float)) and s["mgdl"] < TARGET_MIN)
    metrics["nb_hyper"] = sum(1 for s in samples if isinstance(s.get("mgdl"),(int,float)) and s["mgdl"] > TARGET_MAX)
    metrics["nb_in_range"] = max(0, metrics["n"] - metrics["nb_hypo"] - metrics["nb_hyper"])
    metrics["bar"] = _build_bar(metrics["pct_hypo"], metrics["pct_in_range"], metrics["pct_hyper"])
    return format_glucose_stats(metrics)


def format_glucose_stats(metrics):
    """Use the same canonical metrics for site and Strava presentation."""
    metrics = dict(metrics)
    metrics["bar"] = _build_bar(metrics["pct_hypo"],metrics["pct_in_range"],metrics["pct_hyper"])
    def fmt(value):
        return str(round(value)) if value is not None else "—"
    lines = [
        f"🔬 Glycémie · moyenne {fmt(metrics['avg'])} mg/dL",
        f"{metrics['bar']} {round(metrics['pct_in_range'])} % entre 70–180 mg/dL",
        f"Sous 70 : {round(metrics['low_seconds']/60)} min · Au-dessus de 180 : {round(metrics['high_seconds']/60)} min",
        f"Départ {fmt(metrics['start_mgdl'])} → arrivée {fmt(metrics['end_mgdl'])} mg/dL",
        f"Capteur : {round(metrics['coverage_percent'] or 0)} % couvert · {round(metrics['observed_seconds']/60)} min observées",
    ]
    metrics["block"] = "\n".join(lines)
    metrics["hash"] = hashlib.sha1(metrics["block"].encode()).hexdigest()
    return metrics

#---------------------------------------------------------------------------
# Calcul des zones cardio + stats glycémiques par zone
#---------------------------------------------------------------------------
def _format_duration(seconds: float) -> str:
    seconds = int(round(seconds))
    m, s = divmod(seconds, 60)
    h, m = divmod(m, 60)
    if h > 0:
        return f"{h:01d}:{m:02d}:{s:02d}"
    else:
        return f"{m:02d}:{s:02d}"

def compute_hr_zones(
    samples,
    activity_start: dt.datetime,
    time_stream: list[int],
    hr_stream: list[float],
    fc_max: int,
):
    if not time_stream or not hr_stream:
        return None

    n = min(len(time_stream), len(hr_stream))
    if n < 2:
        return None

    if fc_max is None or fc_max <= 0:
        fc_max = 180

    zones_data = []
    for name, lo_r, hi_r in HR_ZONES:
        lo = lo_r * fc_max
        hi = hi_r * fc_max
        zones_data.append(
            {
                "name": name,
                "lo": lo,
                "hi": hi,
                "duration_sec": 0.0,
                "gly_sum": 0.0,
                "gly_count": 0,
            }
        )

    samples_sorted = sorted(samples, key=lambda s: s["ts"])
    j = 0

    def get_zone_index(hr: float) -> int | None:
        for idx, z in enumerate(zones_data):
            if z["lo"] <= hr < z["hi"]:
                return idx
        if hr >= zones_data[-1]["lo"]:
            return len(zones_data) - 1
        return None

    for i in range(n - 1):
        t0_rel = time_stream[i]
        t1_rel = time_stream[i + 1]
        hr = hr_stream[i]
        if hr is None:
            continue

        dt_sec = t1_rel - t0_rel
        if dt_sec <= 0:
            continue

        zone_idx = get_zone_index(hr)
        if zone_idx is None:
            continue

        t0_abs = activity_start + dt.timedelta(seconds=int(t0_rel))

        while j + 1 < len(samples_sorted) and samples_sorted[j + 1]["ts"] <= t0_abs:
            j += 1

        mg = None
        if samples_sorted[j]["ts"] <= t0_abs:
            mg = samples_sorted[j]["mgdl"]

        z = zones_data[zone_idx]
        z["duration_sec"] += dt_sec
        if mg is not None:
            z["gly_sum"] += mg
            z["gly_count"] += 1

    for z in zones_data:
        if z["gly_count"] > 0:
            z["gly_avg"] = z["gly_sum"] / z["gly_count"]
        else:
            z["gly_avg"] = None

    return zones_data

#---------------------------------------------------------------------------
# Fusion de la description Strava avec le bloc glycémie
#---------------------------------------------------------------------------

STRAVA_REPORT_START = "━━ DATA REPORT ━━"
STRAVA_REPORT_END = "━━ FIN DATA REPORT ━━"
STRAVA_REPORT_START_MARKERS = (STRAVA_REPORT_START, "━━ RUNNING DATA REPORT ━━")


class StravaDescriptionError(ValueError):
    """A description cannot be safely changed."""


def merge_desc(existing: str, block: str) -> str:
    """Replace a delimited report, preserving text outside it."""
    existing = (existing or "").strip()

    end_marker = STRAVA_REPORT_END
    start_count = sum(existing.count(marker) for marker in STRAVA_REPORT_START_MARKERS)
    if start_count or end_marker in existing:
        if start_count != 1 or existing.count(end_marker) != 1:
            raise StravaDescriptionError("Marqueurs Data Report incomplets ou multiples ; description inchangée.")
        start_marker = next(marker for marker in STRAVA_REPORT_START_MARKERS if marker in existing)
        start = existing.index(start_marker)
        end = existing.index(end_marker)
        if end < start or (start and existing[start - 1] != "\n") or (
            start + len(start_marker) < len(existing) and existing[start + len(start_marker)] != "\n"
        ) or (end and existing[end - 1] != "\n") or (
            end + len(end_marker) < len(existing) and existing[end + len(end_marker)] != "\n"
        ):
            raise StravaDescriptionError("Marqueurs Data Report invalides ; description inchangée.")
        base = "\n\n".join(part.strip() for part in (existing[:start], existing[end + len(end_marker):]) if part.strip())
        merged = "\n\n".join(part for part in (base, block.strip()) if part)
        if len(merged) > 1800:
            raise StravaDescriptionError("Description Strava supérieure à 1800 caractères ; description inchangée.")
        return merged

    # Older unmarked descriptions cannot be identified without risking user text.
    base_clean = existing

    # Le contenu existant passe avant le bloc applicatif : l'API Strava ne permet
    # pas de distinguer une saisie manuelle du texte ajouté par un autre service.
    if base_clean:
        merged = f"{base_clean}\n\n{block}"
    else:
        merged = block

    if len(merged) <= 1800:
        return merged
    raise StravaDescriptionError("Description Strava supérieure à 1800 caractères ; description inchangée.")


def normalize_summary_block_layout(block: str) -> str:
    """
    Réordonne les lignes auto pour garder "Montée la plus longue"
    après les blocs de performance par fenêtres de temps.
    """
    if not block:
        return ""

    lines = block.splitlines()
    climb_lines = [line for line in lines if line.startswith("⛰️ Montée la plus longue :")]
    if not climb_lines:
        return block

    performance_prefixes = (
        "⛰️ D+ max :",
        "⛰️ VAM max :",
        "⚡ Allures max :",
        "⚡ Vitesse moy :",
    )

    lines_without_climb = [line for line in lines if not line.startswith("⛰️ Montée la plus longue :")]
    insert_after = -1
    for idx, line in enumerate(lines_without_climb):
        if line.startswith(performance_prefixes):
            insert_after = idx

    if insert_after < 0:
        return block

    insert_at = insert_after + 1
    reordered = lines_without_climb[:insert_at] + climb_lines + lines_without_climb[insert_at:]
    return "\n".join(reordered)

#---------------------------------------------------------------------------
# Enregistrement / mise à jour d’une activité Strava en base
#---------------------------------------------------------------------------

def upsert_activity_record(
    db: Session,
    *,
    user_id: int,
    athlete_id: int,
    strava_activity: dict,
    glucose_stats: dict | None,
    summary_block: str | None = None,
    mark_archive_pending: bool = False,
    archive_attempt: str | None = None,
):
    strava_activity_id = strava_activity["id"]
    activity_name = strava_activity.get("name")
    if mark_archive_pending:
        lock_runner_archive(db, user_id)

    raw_type = strava_activity.get("sport_type") or strava_activity.get("type")
    raw_type_source = strava_activity.get("sport_type_source") or (
        "sport_type" if strava_activity.get("sport_type") else "type"
    )
    sport = normalize_activity_type(strava_activity.get("type") or raw_type)

    start_date_raw = strava_activity.get("start_date")
    if start_date_raw:
        start_date = dt.datetime.fromisoformat(start_date_raw.replace("Z", "+00:00"))
    else:
        start_date = dt.datetime.now(dt.timezone.utc)

    if db.query(models.RunnerProfileActivityExclusion.id).filter_by(
        user_id=user_id, strava_activity_id=strava_activity_id,
    ).first():
        groups = _activity_contribution_months(db, user_id, strava_activity_id)
        incoming_group = (canonicalize_sport_label(sport), _month_floor_date(_safe_dt(start_date)))
        if groups != {incoming_group}:
            raise ValueError("Réintègre la sortie avant de modifier son sport ou son mois.")

    elapsed_time = strava_activity.get("elapsed_time")
    average_heartrate = strava_activity.get("average_heartrate")
    distance = strava_activity.get("distance")
    total_elevation_gain = strava_activity.get("total_elevation_gain")
    # Calcul difficulté & niveau (uniquement pour la course à pied)
    difficulty_score, level = compute_difficulty_and_level(
        distance_m=distance,
        elevation_m=total_elevation_gain,
        sport=sport,
    )

    activity = (
        db.query(models.Activity)
        .filter(
            models.Activity.user_id == user_id,
            models.Activity.strava_activity_id == strava_activity_id,
        )
        .one_or_none()
    )

    now_utc = dt.datetime.now(dt.timezone.utc)

    if activity is None:
        activity = models.Activity(
            user_id=user_id,
            athlete_id=athlete_id,
            strava_activity_id=strava_activity_id,
            name=activity_name,
            activity_type=raw_type,
            activity_type_source=raw_type_source,
            sport=sport,
            start_date=start_date,
            elapsed_time=elapsed_time,
            average_heartrate=average_heartrate,
            distance=distance,
            total_elevation_gain=total_elevation_gain,
            # 💡 nouveaux champs
            difficulty_score=difficulty_score,
            level=level,
            created_at=now_utc,
        )
        db.add(activity)
    else:
        activity.name = activity_name
        activity.activity_type = raw_type
        activity.activity_type_source = raw_type_source
        activity.sport = sport
        activity.start_date = start_date
        activity.elapsed_time = elapsed_time
        activity.average_heartrate = average_heartrate
        activity.distance = distance
        activity.total_elevation_gain = total_elevation_gain
        # 💡 mise à jour difficulté + niveau
        activity.difficulty_score = difficulty_score
        activity.level = level

    if glucose_stats:
        activity.avg_glucose = glucose_stats.get("avg")
        activity.min_glucose = glucose_stats.get("min")
        activity.max_glucose = glucose_stats.get("max")
        activity.time_in_range_percent = glucose_stats.get("pct_in_range")
        activity.hypo_count = glucose_stats.get("nb_hypo")
        activity.hyper_count = glucose_stats.get("nb_hyper")

    if summary_block:
        activity.glucose_summary_block = summary_block

    activity.last_synced_at = now_utc

    if mark_archive_pending:
        pending = db.query(models.RunnerProfileActivityContribution).filter_by(
            user_id=user_id, strava_activity_id=strava_activity_id, metric_scope="archive_pending",
        ).first()
        if pending is None:
            pending = models.RunnerProfileActivityContribution(
                user_id=user_id, sport=sport or "other", strava_activity_id=strava_activity_id,
                activity_start_date=start_date, activity_name=activity_name, metric_scope="archive_pending",
            )
            db.add(pending)
        pending.extra = {"attempt": archive_attempt}

    db.commit()
    db.refresh(activity)

    return activity

# ---------------------------------------------------------------------------
# Helper pente : calcul d'une pente lissée à partir distance / altitude
# ---------------------------------------------------------------------------

MAX_CONTINUOUS_STREAM_GAP_SEC = 30.0
MAX_RUNNING_STREAM_SPEED_M_S = 12.0
MAX_PLAUSIBLE_VERTICAL_SPEED_M_H = 3000.0


def is_valid_activity_stream_interval(previous, current, *, running: bool = True) -> bool:
    """Refuse les intervalles qui traversent une pause ou un transport motorisé.

    Strava peut relier le dernier point avant une pause au premier point après
    la reprise. Sans cette coupure, pente et VAM attribueraient le déplacement
    effectué en télésiège, voiture ou navette à l'activité sportive.
    """
    if getattr(previous, "moving", None) is False or getattr(current, "moving", None) is False:
        return False
    t0 = getattr(previous, "elapsed_time", None)
    t1 = getattr(current, "elapsed_time", None)
    if t0 is None or t1 is None:
        return False
    # NaN comparisons otherwise pass all bounds checks and poison aggregates.
    for point in (previous, current):
        for field in ("elapsed_time", "distance", "altitude", "velocity"):
            value = getattr(point, field, None)
            if value is not None:
                try:
                    if not math.isfinite(float(value)):
                        return False
                except (TypeError, ValueError, OverflowError):
                    return False
        velocity = getattr(point, "velocity", None)
        if running and velocity is not None and not 0 <= float(velocity) <= MAX_RUNNING_STREAM_SPEED_M_S:
            return False
    dt_sec = float(t1) - float(t0)
    if dt_sec <= 0 or dt_sec > MAX_CONTINUOUS_STREAM_GAP_SEC:
        return False
    d0 = getattr(previous, "distance", None)
    d1 = getattr(current, "distance", None)
    if running and d0 is not None and d1 is not None:
        delta_distance = float(d1) - float(d0)
        if delta_distance < 0 or delta_distance / dt_sec > MAX_RUNNING_STREAM_SPEED_M_S:
            return False
    a0 = getattr(previous, "altitude", None)
    a1 = getattr(current, "altitude", None)
    if a0 is not None and a1 is not None:
        vertical_speed = abs(float(a1) - float(a0)) / dt_sec * 3600.0
        if vertical_speed > MAX_PLAUSIBLE_VERTICAL_SPEED_M_H:
            return False
    return True

def compute_slope_series(
    dist_stream: list[Optional[float]],
    alt_stream: list[Optional[float]],
    window: int = 4,
    min_distance: float = 10.0,
) -> list[Optional[float]]:
    n = len(dist_stream)
    slopes: list[Optional[float]] = [None] * n
    if n == 0:
        return slopes

    for i in range(n):
        left = max(0, i - window)
        right = min(n - 1, i + window)

        dist_left = dist_stream[left]
        dist_right = dist_stream[right]
        alt_left = alt_stream[left]
        alt_right = alt_stream[right]

        if (
            dist_left is None or dist_right is None or
            alt_left is None or alt_right is None
        ):
            slopes[i] = None
            continue

        delta_dist = dist_right - dist_left
        delta_alt = alt_right - alt_left

        if delta_dist <= min_distance:
            slopes[i] = None
            continue

        slope_percent = (delta_alt / delta_dist) * 100.0

        if slope_percent < -60 or slope_percent > 60:
            slopes[i] = None
        else:
            slopes[i] = slope_percent

    return slopes

# ---------------------------------------------------------------------------
# Calcul de la vitesse ascentionnelle (VAM) sur une série de points
# ---------------------------------------------------------------------------

def compute_vertical_speed_series(
    elapsed_stream: List[Optional[float]],  # secondes depuis start
    alt_stream: List[Optional[float]],      # mètres
    window_pts: int = 4,                    # même logique que pour slope
    min_dt: float = 10.0,                   # sec min pour un ratio fiable
    only_ascent: bool = True,               # VAM uniquement en montée
    clamp_abs_mph: float = 4000.0           # coupe les valeurs absurdes
) -> List[Optional[float]]:
    n = len(elapsed_stream)
    out: List[Optional[float]] = [None] * n
    if n == 0:
        return out

    for i in range(n):
        left = max(0, i - window_pts)
        right = min(n - 1, i + window_pts)

        t0 = elapsed_stream[left]
        t1 = elapsed_stream[right]
        a0 = alt_stream[left]
        a1 = alt_stream[right]

        if t0 is None or t1 is None or a0 is None or a1 is None:
            out[i] = None
            continue

        dt_sec = float(t1 - t0)
        if dt_sec < min_dt:
            out[i] = None
            continue

        d_alt = float(a1 - a0)
        if only_ascent and d_alt <= 0:
            out[i] = None
            continue

        vam_m_per_h = (d_alt / dt_sec) * 3600.0

        if abs(vam_m_per_h) > clamp_abs_mph:
            out[i] = None
        else:
            out[i] = vam_m_per_h

    return out


def backfill_signed_vertical_speed_for_activity(
    db: Session,
    activity: models.Activity,
) -> int:
    """Reconstruit et persiste la vitesse verticale signée des anciens streams.

    Le calcul principal utilise une fenêtre glissante sur l'altitude. Pour les
    rares points où la fenêtre n'est pas exploitable, vitesse × pente fournit
    un repli signé cohérent. Les valeurs positives existantes sont conservées,
    sauf lorsqu'elles sont incompatibles avec une pente franchement négative.
    """
    points = (
        db.query(models.ActivityStreamPoint)
        .filter(models.ActivityStreamPoint.activity_id == activity.id)
        .order_by(models.ActivityStreamPoint.idx.asc())
        .all()
    )
    if len(points) < 3:
        return 0
    signed_series = compute_vertical_speed_series(
        [float(point.elapsed_time) if point.elapsed_time is not None else None for point in points],
        [float(point.altitude) if point.altitude is not None else None for point in points],
        window_pts=5,
        min_dt=10.0,
        only_ascent=False,
        clamp_abs_mph=4000.0,
    )
    updated = 0
    for index, point in enumerate(points):
        slope = float(point.slope_percent) if point.slope_percent is not None else None
        existing = point.vertical_speed_m_per_h
        needs_signed_descent = slope is not None and slope < -1.0 and (existing is None or existing >= 0)
        if existing is not None and not needs_signed_descent:
            continue
        signed = signed_series[index] if index < len(signed_series) else None
        if (signed is None or abs(signed) > 4000.0) and slope is not None and point.velocity is not None:
            signed = float(point.velocity) * slope * 36.0
        if signed is None:
            continue
        # La classe de pente reste l'arbitre du signe en cas de bruit d'altitude local.
        if slope is not None and slope < -1.0:
            signed = -abs(signed)
        elif slope is not None and slope > 1.0:
            signed = abs(signed)
        if abs(signed) <= 4000.0:
            point.vertical_speed_m_per_h = signed
            updated += 1
    if updated:
        db.flush()
    return updated


# Centre représentatif de chaque bande négative, utilisé uniquement quand les
# archives anciennes ne contiennent pas de vitesse verticale descendante.
_NEGATIVE_SLOPE_BAND_CENTERS = {
    "Sneg40p": -45.0,
    "Sneg30_40": -35.0,
    "Sneg25_30": -27.5,
    "Sneg20_25": -22.5,
    "Sneg15_20": -17.5,
    "Sneg10_15": -12.5,
    "Sneg5_10": -7.5,
    "Sneg0_5": -2.5,
}


def estimate_negative_vam_from_pace(
    slope_band: str | None,
    pace_s_per_km: float | None,
) -> float | None:
    """Estime la vitesse verticale négative depuis l'allure et la pente.

    Les anciennes importations ne sauvegardaient que la VAM positive. Avec une
    allure et la pente moyenne de la bande, la vitesse verticale vaut
    vitesse horizontale × pente. Cette valeur est explicitement marquée comme
    estimée dans le profil afin de ne pas la confondre avec une mesure native.
    """
    slope_percent = _NEGATIVE_SLOPE_BAND_CENTERS.get(str(slope_band))
    if slope_percent is None or pace_s_per_km is None or pace_s_per_km <= 0:
        return None
    horizontal_speed_m_per_h = 3_600_000.0 / float(pace_s_per_km)
    return horizontal_speed_m_per_h * (slope_percent / 100.0)

# ---------------------------------------------------------------------------
# Matching glycémie ↔ timeline Strava
# ---------------------------------------------------------------------------

def match_glucose_to_time_stream(
    graph: list,
    start: dt.datetime,
    time_stream: list,
    max_delta_sec: int = 900,
):
    if not graph or not time_stream:
        n = len(time_stream) if time_stream else 0
        return [None] * n, [None] * n, [None] * n

    valid = [
        p for p in graph
        if p.get("mgdl") is not None and p.get("ts") is not None
    ]
    if not valid:
        n = len(time_stream)
        return [None] * n, [None] * n, [None] * n

    valid.sort(key=lambda p: p["ts"])
    ts_list = [p["ts"] for p in valid]

    glucoses = []
    trends = []
    sources = []

    for t_sec in time_stream:
        t_abs = start + dt.timedelta(seconds=int(t_sec))
        pos = bisect.bisect_left(ts_list, t_abs)

    # candidates = immediate neighbors
        candidates = []
        if pos > 0:
            candidates.append(valid[pos - 1])
        if pos < len(valid):
            candidates.append(valid[pos])

        best = None
        best_delta = None
        for c in candidates:
            delta = abs((c["ts"] - t_abs).total_seconds())
            if best is None or delta < best_delta:
                best = c
                best_delta = delta

        if best is not None and best_delta <= max_delta_sec:
            glucoses.append(float(best["mgdl"]))
            trends.append(best.get("trend"))
            sources.append(best.get("source", "archive"))
        else:
            glucoses.append(None)
            trends.append(None)
            sources.append(None)

    return glucoses, trends, sources

def get_hr_zone_label(hr: Optional[float], fc_max: float) -> Optional[str]:
    if hr is None or fc_max <= 0:
        return None

    last_name = None
    last_lo = None
    for name, lo_r, hi_r in HR_ZONES:
        lo = lo_r * fc_max
        hi = hi_r * fc_max
        last_name = name
        last_lo = lo
        if lo <= hr < hi:
            return name

    if last_name is not None and last_lo is not None and hr >= last_lo:
        return last_name

    return None


#---------------------------------------------------------------------------
# Enregistrement des points de stream d’une activité
#---------------------------------------------------------------------------
def save_activity_stream_points(
    db: Session,
    *,
    activity: models.Activity,
    streams: dict,
    commit: bool = True,
) -> int:
    """
    Enregistre tous les points de stream Strava (temps, FC, altitude, etc.)
    pour une activité donnée dans la table ActivityStreamPoint.

    Ajoute aussi:
      - slope_percent (%)
      - vertical_speed_m_per_h (m/h)
      - hr_zone ("Zone 1"...)
    """
    user = db.query(models.User).get(activity.user_id)
    fc_max = compute_user_fc_max(user)

    def get_data(key: str):
        s = streams.get(key) or {}
        if isinstance(s, dict):
            return s.get("data") or []
        return []

    time_stream = get_data("time")
    if not time_stream:
        return 0

    dist_stream = get_data("distance")
    alt_stream = get_data("altitude")
    hr_stream = get_data("heartrate")
    cad_stream = get_data("cadence")
    vel_stream = get_data("velocity_smooth")
    watts_stream = get_data("watts")
    grade_stream = get_data("grade_smooth")
    temp_stream = get_data("temp")
    moving_stream = get_data("moving")
    latlng_stream = get_data("latlng")

    # glycémie (optionnel)
    glu_stream = get_data("glucose_mgdl")
    glu_trend_stream = get_data("glucose_trend")
    glu_source_stream = get_data("glucose_source")

    # Coupe la série autour des pauses et sauts GPS avant tout lissage. Marquer
    # aussi les voisins empêche une fenêtre glissante de ponter la coupure.
    invalid_motion_indices: set[int] = set()
    motion_count = min(len(time_stream), len(dist_stream), len(alt_stream))
    running_activity = canonicalize_sport_label(getattr(activity, "sport", "run")) == "run"
    for i in range(max(0, motion_count - 1)):
        class _StreamValue:
            pass
        previous, current = _StreamValue(), _StreamValue()
        for point, index in ((previous, i), (current, i + 1)):
            point.elapsed_time = time_stream[index]
            point.distance = dist_stream[index]
            point.altitude = alt_stream[index]
            point.moving = moving_stream[index] if index < len(moving_stream) else None
        if not is_valid_activity_stream_interval(previous, current, running=running_activity):
            invalid_motion_indices.update(range(max(0, i - 5), min(motion_count, i + 7)))

    # ✅ pente lissée
    slope_stream: list[Optional[float]] = []
    if dist_stream and alt_stream:
        m = min(len(time_stream), len(dist_stream), len(alt_stream))
        dist_for_slope = [float(d) if d is not None and i not in invalid_motion_indices else None for i, d in enumerate(dist_stream[:m])]
        alt_for_slope  = [float(a) if a is not None and i not in invalid_motion_indices else None for i, a in enumerate(alt_stream[:m])]
        slope_stream = compute_slope_series(
            dist_for_slope,
            alt_for_slope,
            window=4,
            min_distance=10.0,
        )
    else:
        slope_stream = []

    # ✅ VAM lissée (m/h)
    vertical_speed_stream: list[Optional[float]] = []
    if time_stream and alt_stream:
        m_vam = min(len(time_stream), len(alt_stream))
        elapsed_for_vam = [float(t) if t is not None and i not in invalid_motion_indices else None for i, t in enumerate(time_stream[:m_vam])]
        alt_for_vam     = [float(a) if a is not None and i not in invalid_motion_indices else None for i, a in enumerate(alt_stream[:m_vam])]
        vertical_speed_stream = compute_vertical_speed_series(
            elapsed_stream=elapsed_for_vam,
            alt_stream=alt_for_vam,
            window_pts=5,       # ≈ 10 s à 1 Hz
            min_dt=10.0,        # accepté (test "<" dans la fonction)
            only_ascent=False,  # conserve aussi la VAM négative en descente
            clamp_abs_mph=4000.0,
        )
    else:
        vertical_speed_stream = []

    # Longueur commune minimale
    candidates = [len(time_stream)]
    for arr in [
        dist_stream,
        alt_stream,
        hr_stream,
        cad_stream,
        vel_stream,
        watts_stream,
        grade_stream,
        temp_stream,
        moving_stream,
        latlng_stream,
        glu_stream,
        glu_trend_stream,
        glu_source_stream,
        slope_stream,
        vertical_speed_stream,
    ]:
        if arr:
            candidates.append(len(arr))

    n = min(candidates) if candidates else 0
    if n == 0:
        return 0

    # Purge des anciens points
    db.query(models.ActivityStreamPoint).filter(
        models.ActivityStreamPoint.activity_id == activity.id
    ).delete()
    db.flush()

    start_date = activity.start_date

    for i in range(n):
        t = time_stream[i]

        dist  = dist_stream[i] if i < len(dist_stream) else None
        alt   = alt_stream[i] if i < len(alt_stream) else None
        hr    = hr_stream[i] if i < len(hr_stream) else None
        cad   = cad_stream[i] if i < len(cad_stream) else None
        vel   = vel_stream[i] if i < len(vel_stream) else None
        watts = watts_stream[i] if i < len(watts_stream) else None
        grade = grade_stream[i] if i < len(grade_stream) else None
        temp  = temp_stream[i] if i < len(temp_stream) else None
        moving = moving_stream[i] if i < len(moving_stream) else None

        lat = lon = None
        if i < len(latlng_stream):
            point = latlng_stream[i]
            if isinstance(point, (list, tuple)) and len(point) >= 2:
                lat, lon = point[0], point[1]

        glu        = glu_stream[i] if i < len(glu_stream) else None
        glu_trend  = glu_trend_stream[i] if i < len(glu_trend_stream) else None
        glu_source = glu_source_stream[i] if i < len(glu_source_stream) else None

        slope = slope_stream[i] if i < len(slope_stream) else None
        vs_mh = vertical_speed_stream[i] if i < len(vertical_speed_stream) else None

        hr_zone_label = get_hr_zone_label(hr, fc_max)

        timestamp = None
        if start_date is not None and t is not None:
            try:
                timestamp = start_date + dt.timedelta(seconds=int(t))
            except Exception:
                timestamp = None

        p = models.ActivityStreamPoint(
            activity_id=activity.id,
            idx=i,
            elapsed_time=int(t) if t is not None else None,
            distance=dist,
            altitude=alt,
            heartrate=hr,
            cadence=cad,
            velocity=vel,
            watts=watts,
            grade=grade,
            temp=temp,
            moving=bool(moving) if moving is not None else None,
            lat=lat,
            lon=lon,
            timestamp=timestamp,
            # glucose
            glucose_mgdl=glu,
            glucose_trend=glu_trend,
            glucose_source=glu_source,
            # dérivés
            slope_percent=slope,
            hr_zone=hr_zone_label,
            vertical_speed_m_per_h=vs_mh,
        )
        db.add(p)

    if commit:
        db.commit()
    else:
        db.flush()
    return n


# ---------------------------------------------------------------------------
# VAM peaks 5/15/30 min + MAJ caches activity + PR utilisateur
# ---------------------------------------------------------------------------

def compute_and_store_vam_peaks(db: Session, activity: models.Activity, user_id: int) -> None:
    """
    Calcule les meilleurs segments VAM sur 5/15/30 minutes pour une activité,
    contrainte : perte <= 5% du gain sur le segment.
    - Met à jour Activity.max_vam_5m/15m/30m (+ *_start_ts)
    - Upsert une ligne par fenêtre dans ActivityVamPeak
    - Met à jour les PR utilisateur (UserVamPR) par sport
    """
    # 1) charger le stream altitude/temps (ordonné)
    rows = (
        db.query(models.ActivityStreamPoint.elapsed_time,
                 models.ActivityStreamPoint.altitude,
                 models.ActivityStreamPoint.timestamp)
        .filter(models.ActivityStreamPoint.activity_id == activity.id)
        .order_by(models.ActivityStreamPoint.idx.asc())
        .all()
    )
    if not rows or len(rows) < 2:
        return

    # séries propres
    t = []
    a = []
    ts = []
    for et, alt, ts_abs in rows:
        if et is None or alt is None:
            continue
        t.append(float(et))
        a.append(float(alt))
        ts.append(_safe_dt(ts_abs))

    n = len(t)
    if n < 2:
        return

    # fenêtre glissante par durée
    def best_vam_for_window(window_min: int):
        goal = window_min * 60.0
        i = 0
        gain_best = 0.0
        vam_best = None
        start_i_best = None
        end_j_best = None
        start_ts_best = None
        end_ts_best = None
        loss_best = 0.0

        j = 0
        while i < n - 1:
            # avancer j pour couvrir >= goal
            while j < n and (t[j] - t[i] < goal):
                j += 1
            if j >= n:
                break

            # gain/loss sur [i, j]
            gain = 0.0
            loss = 0.0
            for k in range(i, j):
                da = a[k + 1] - a[k]
                if da > 0:
                    gain += da
                elif da < 0:
                    loss += -da

            if gain > 0:
                if loss <= 0.05 * gain:
                    dur = t[j] - t[i]
                    vam = (gain / dur) * 3600.0  # m/h
                    if (vam_best is None) or (vam > vam_best):
                        vam_best = vam
                        gain_best = gain
                        loss_best = loss
                        start_i_best = i
                        end_j_best = j
                        start_ts_best = ts[i] if ts[i] is not None else (activity.start_date + dt.timedelta(seconds=int(t[i]))) if activity.start_date else None
                        end_ts_best = ts[j] if ts[j] is not None else (activity.start_date + dt.timedelta(seconds=int(t[j]))) if activity.start_date else None

            i += 1

        if vam_best is None:
            return None
        return {
            "vam": vam_best,
            "gain": gain_best,
            "loss": loss_best,
            "start_idx": start_i_best,
            "end_idx": end_j_best,
            "start_ts": start_ts_best,
            "end_ts": end_ts_best,
            "duration_sec": (t[end_j_best] - t[start_i_best]) if (start_i_best is not None and end_j_best is not None) else None,
            "distance_m": None,
        }

    sport = activity.sport or "other"
    user_id = int(user_id)

    windows = [5, 15, 30]
    bests = {w: best_vam_for_window(w) for w in windows}

    # 2) Upserts dans ActivityVamPeak + caches Activity
    field_map = {
        5: ("max_vam_5m", "max_vam_5m_start_ts"),
        15: ("max_vam_15m", "max_vam_15m_start_ts"),
        30: ("max_vam_30m", "max_vam_30m_start_ts"),
    }

    for w in windows:
        res = bests[w]
        if not res:
            continue

        # a) caches dans Activity
        vam_field, ts_field = field_map[w]
        setattr(activity, vam_field, float(res["vam"]))
        setattr(activity, ts_field, _safe_dt(res["start_ts"]))

        # b) upsert ActivityVamPeak (1 ligne/fenêtre)
        peak = (
            db.query(models.ActivityVamPeak)
            .filter(models.ActivityVamPeak.activity_id == activity.id,
                    models.ActivityVamPeak.window_min == w)
            .one_or_none()
        )
        if peak is None:
            peak = models.ActivityVamPeak(
                user_id=user_id,
                activity_id=activity.id,
                sport=sport,
                window_min=w,
                max_vam_m_per_h=res["vam"],
                start_idx=res["start_idx"],
                end_idx=res["end_idx"],
                start_ts=_safe_dt(res["start_ts"]),
                end_ts=_safe_dt(res["end_ts"]),
                gain_m=res["gain"],
                loss_m=res["loss"],
                loss_pct_vs_gain=(100.0 * res["loss"] / res["gain"]) if res["gain"] else 0.0,
                distance_m=res["distance_m"],
                method="window_by_duration_v1",
            )
            db.add(peak)
        else:
            peak.user_id = user_id
            peak.sport = sport
            peak.max_vam_m_per_h = res["vam"]
            peak.start_idx = res["start_idx"]
            peak.end_idx = res["end_idx"]
            peak.start_ts = _safe_dt(res["start_ts"])
            peak.end_ts = _safe_dt(res["end_ts"])
            peak.gain_m = res["gain"]
            peak.loss_m = res["loss"]
            peak.loss_pct_vs_gain = (100.0 * res["loss"] / res["gain"]) if res["gain"] else 0.0
            peak.distance_m = res["distance_m"]
            peak.method = "window_by_duration_v1"

        # c) Records utilisateur (PR) par sport
        _update_user_vam_pr(db, user_id=user_id, sport=sport, window_min=w,
                            vam_value=float(res["vam"]), activity_id=activity.id,
                            start_ts=_safe_dt(res["start_ts"]))

    db.add(activity)
    db.commit()

def compute_and_store_zone_slope_aggs(db: Session, activity: models.Activity, user_id: int, *, commit: bool = True) -> None:
    """
    Calcule et enregistre les agrégats par zone cardio × pente :
      - durée totale
      - distance
      - dénivelé positif
      - VAM moyenne
      - cadence moyenne
      - vitesse moyenne
      - allure moyenne (s/km)
    """
    sport = getattr(activity, "sport", "unknown")

    points = (
        db.query(models.ActivityStreamPoint)
        .filter(models.ActivityStreamPoint.activity_id == activity.id)
        .order_by(models.ActivityStreamPoint.idx.asc())
        .all()
    )
    if not points:
        return

    # Rend les archives compatibles avec la VAM signée avant l'agrégation.
    if any(
        point.slope_percent is not None
        and point.slope_percent < -1
        and (point.vertical_speed_m_per_h is None or point.vertical_speed_m_per_h >= 0)
        for point in points
    ):
        backfill_signed_vertical_speed_for_activity(db, activity)

    # 🎯 NOUVELLES BANDES : NEGATIVES + POSITIVES (symétriques)
    slope_bands = [
        (-999, -40, "Sneg40p"),
        (-40, -30, "Sneg30_40"),
        (-30, -25, "Sneg25_30"),
        (-25, -20, "Sneg20_25"),
        (-20, -15, "Sneg15_20"),
        (-15, -10, "Sneg10_15"),
        (-10, -5,  "Sneg5_10"),
        (-5, 0,    "Sneg0_5"),

        (0, 5, "S0_5"),
        (5, 10, "S5_10"),
        (10, 15, "S10_15"),
        (15, 20, "S15_20"),
        (20, 25, "S20_25"),
        (25, 30, "S25_30"),
        (30, 40, "S30_40"),
        (40, 999, "S40p"),
    ]

    aggs = {}  # (hr_zone, slope_band) → stats

    # Utilise le point courant pour la classification et le point suivant pour les deltas.
    for idx in range(len(points) - 1):
        p = points[idx]
        next_pt = points[idx + 1]
        if not is_valid_activity_stream_interval(
            p,
            next_pt,
            running=canonicalize_sport_label(sport) == "run",
        ):
            continue
        if not p.hr_zone or p.slope_percent is None:
            continue

        hr_zone = p.hr_zone
        slope = p.slope_percent  # GARDER SIGNÉ !

        # Trouver la bande correspondante
        slope_band = None
        for lo, hi, label in slope_bands:
            if lo <= slope < hi:
                slope_band = label
                break
        if slope_band is None:
            continue

        key = (hr_zone, slope_band)

        if key not in aggs:
            aggs[key] = {
                "duration_sec": 0,
                "num_points": 0,
                "distance_m": 0.0,
                "elevation_gain_m": 0.0,
                "sum_vam_x_dur": 0.0,
                "dur_for_vam": 0.0,
                "sum_cad_x_dur": 0.0,
                "dur_for_cad": 0.0,
                "sum_vel_x_dur": 0.0,
                "dur_for_vel": 0.0,
            }

        # Durée réelle basée sur l'intervalle temporel avec le point suivant (fallback=1s)
        dt_sec = 1.0
        if p.elapsed_time is not None and next_pt.elapsed_time is not None:
            delta = float(next_pt.elapsed_time) - float(p.elapsed_time)
            if delta > 0:
                dt_sec = delta
        aggs[key]["duration_sec"] += dt_sec
        aggs[key]["num_points"] += 1

        # Delta distance (mètres)
        delta_dist = 0.0
        if p.distance is not None and next_pt.distance is not None:
            delta_dist = float(next_pt.distance) - float(p.distance)
            if delta_dist < 0:
                delta_dist = 0.0
        aggs[key]["distance_m"] += delta_dist

        # D+ basé sur le delta d'altitude positif
        delta_alt = 0.0
        if p.altitude is not None and next_pt.altitude is not None:
            delta_alt = float(next_pt.altitude) - float(p.altitude)
        if delta_alt > 0:
            aggs[key]["elevation_gain_m"] += delta_alt

        if p.vertical_speed_m_per_h is not None and math.isfinite(float(p.vertical_speed_m_per_h)):
            aggs[key]["sum_vam_x_dur"] += float(p.vertical_speed_m_per_h) * dt_sec
            aggs[key]["dur_for_vam"] += dt_sec
        if p.cadence is not None and math.isfinite(float(p.cadence)) and p.cadence >= 0:
            aggs[key]["sum_cad_x_dur"] += float(p.cadence) * dt_sec
            aggs[key]["dur_for_cad"] += dt_sec
        if p.velocity is not None:
            aggs[key]["sum_vel_x_dur"] += float(p.velocity) * dt_sec
            aggs[key]["dur_for_vel"] += dt_sec

    # Purge anciens
    db.query(models.ActivityZoneSlopeAgg).filter(
        models.ActivityZoneSlopeAgg.activity_id == activity.id
    ).delete()
    db.flush()

    # Enregistrement
    for (hr_zone, slope_band), d in aggs.items():
        avg_vam = (
            d["sum_vam_x_dur"] / d["dur_for_vam"]
            if d["dur_for_vam"] > 0
            else None
        )
        avg_cad = (
            d["sum_cad_x_dur"] / d["dur_for_cad"]
            if d["dur_for_cad"] > 0
            else None
        )
        avg_vel = (
            d["sum_vel_x_dur"] / d["dur_for_vel"]
            if d["dur_for_vel"] > 0
            else None
        )
        avg_pace_s_per_km = (
            (1000.0 / avg_vel) if (avg_vel is not None and avg_vel > 0) else None
        )

        rec = models.ActivityZoneSlopeAgg(
            user_id=user_id,
            activity_id=activity.id,
            sport=sport,
            hr_zone=hr_zone,
            slope_band=slope_band,
            duration_sec=d["duration_sec"],
            num_points=d["num_points"],
            distance_m=d["distance_m"],
            elevation_gain_m=d["elevation_gain_m"],
            avg_vam_m_per_h=avg_vam,
            avg_cadence_spm=avg_cad,
            avg_velocity_m_s=avg_vel,
            avg_pace_s_per_km=avg_pace_s_per_km,
            vam_observed_seconds=d["dur_for_vam"],
            cadence_observed_seconds=d["dur_for_cad"],
            velocity_observed_seconds=d["dur_for_vel"],
        )
        db.add(rec)

    if commit:
        db.commit()
    else:
        db.flush()
    print(f"📊 Agrégats zone×pente calculés (pentes + et -) pour activité {activity.id}")


#----------------------------------------------------------------------------
#-------------- Construction du profil coureur ------------------------------------
#----------------------------------------------------------------------------   
def _update_user_vam_pr(
    db: Session,
    *,
    user_id: int,
    sport: str,
    window_min: int,
    vam_value: float,
    activity_id: int,
    start_ts: dt.datetime | None,
) -> None:
    sport = canonicalize_sport_label(sport)
    aliases = sport_aliases(sport)
    pr = (
        db.query(models.UserVamPR)
        .filter(
            models.UserVamPR.user_id == user_id,
            models.UserVamPR.window_min == window_min,
        )
    )
    if len(aliases) == 1:
        pr = pr.filter(models.UserVamPR.sport == sport)
    else:
        pr = pr.filter(models.UserVamPR.sport.in_(tuple(aliases)))
    pr = pr.one_or_none()
    if pr is None:
        pr = models.UserVamPR(
            user_id=user_id,
            sport=sport,
            window_min=window_min,
            vam_m_per_h=vam_value,
            activity_id=activity_id,
            start_ts=_safe_dt(start_ts),
            updated_at=dt.datetime.utcnow(),
        )
        db.add(pr)
    else:
        if vam_value > (pr.vam_m_per_h or 0.0):
            pr.vam_m_per_h = vam_value
            pr.activity_id = activity_id
            pr.start_ts = _safe_dt(start_ts)
            pr.updated_at = dt.datetime.utcnow()
        if pr.sport != sport:
            pr.sport = sport
    # pas de commit ici (l'appelant gère)

#---------------------------------------------------------------------------
# Construction du profil coureur de performance à partir des agrégats zone×pente
#---------------------------------------------------------------------------
def _observed_duration(value: float | None, legacy_duration: float) -> float:
    return float(value) if value is not None else legacy_duration


def build_runner_profile(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
) -> dict:
    """
    Construit un "profil coureur" à partir des agrégats ActivityZoneSlopeAgg.

    - Agrège toutes les lignes pour un user + sport donnés
    - Optionnellement filtré par période (date_from / date_to sur Activity.start_date)
    - Retourne un dict prêt à être utilisé dans une route ou un template.

    Structure de retour (exemple) :

    {
      "user_id": 1,
      "sport": "run",
      "period": {
        "from": datetime | None,
        "to": datetime | None,
      },
      "zones": {
        "Zone 1": {
          "S0_5": {
            "duration_sec": 1234,
            "distance_m": 5678.0,
            "elevation_gain_m": 321.0,
            "avg_vam_m_per_h": 900.0,
            "avg_cadence_spm": 160.0,
            "avg_velocity_m_s": 2.8,
            "avg_pace_s_per_km": 357,   # en secondes / km
            "num_points": 456,
          },
          "S5_10": { ... },
          ...
        },
        "Zone 2": {
          ...
        },
        ...
      }
    }
    """

    # 1) Charger toutes les lignes d'agrégats pour ce user + sport (+ filtre dates)
    sport = canonicalize_sport_label(sport)
    q = (
        db.query(models.ActivityZoneSlopeAgg, models.Activity.start_date)
        .join(models.Activity, models.ActivityZoneSlopeAgg.activity_id == models.Activity.id)
        .filter(
            models.ActivityZoneSlopeAgg.user_id == user_id,
            sport_column_condition(models.ActivityZoneSlopeAgg.sport, sport),
            sport_activity_included(models.Activity.user_id, models.Activity.strava_activity_id),
        )
    )

    if date_from is not None:
        # on force en UTC naïf pour être cohérent
        if date_from.tzinfo is not None:
            date_from = date_from.astimezone(dt.timezone.utc).replace(tzinfo=None)
        q = q.filter(models.Activity.start_date >= date_from)

    if date_to is not None:
        if date_to.tzinfo is not None:
            date_to = date_to.astimezone(dt.timezone.utc).replace(tzinfo=None)
        q = q.filter(models.Activity.start_date < date_to)

    rows = q.all()
    if not rows:
        return {
            "user_id": user_id,
            "sport": sport,
            "period": {"from": date_from, "to": date_to},
            "zones": {},
        }

    # 2) Agrégateurs en mémoire
    # key = (hr_zone, slope_band)
    agg = {}

    for row, start_date in rows:
        hr_zone = row.hr_zone
        slope_band = row.slope_band

        if hr_zone is None or slope_band is None:
            continue

        key = (hr_zone, slope_band)
        if key not in agg:
            agg[key] = {
                "duration_sec": 0,
                "num_points": 0,
                "distance_m": 0.0,
                "elevation_gain_m": 0.0,
                # sommes pondérées par la durée (pour moyennes globales)
                "sum_vam_x_dur": 0.0,
                "sum_cad_x_dur": 0.0,
                "sum_vel_x_dur": 0.0,
                "sum_pace_x_dur": 0.0,
                # compteurs pour chacune de ces moyennes
                "dur_for_vam": 0.0,
                "dur_for_cad": 0.0,
                "dur_for_vel": 0.0,
                "dur_for_pace": 0.0,
            }

        a = agg[key]

        dur = float(row.duration_sec or 0)
        a["duration_sec"] += dur
        a["num_points"] += int(row.num_points or 0)
        a["distance_m"] += float(row.distance_m or 0.0)
        a["elevation_gain_m"] += float(row.elevation_gain_m or 0.0)
        vam_dur = _observed_duration(row.vam_observed_seconds, dur)
        cad_dur = _observed_duration(row.cadence_observed_seconds, dur)
        vel_dur = _observed_duration(row.velocity_observed_seconds, dur)

        # Moyennes pondérées par la durée (si dispo)
        if row.avg_vam_m_per_h is not None:
            a["sum_vam_x_dur"] += float(row.avg_vam_m_per_h) * vam_dur
            a["dur_for_vam"] += vam_dur

        if row.avg_cadence_spm is not None:
            a["sum_cad_x_dur"] += float(row.avg_cadence_spm) * cad_dur
            a["dur_for_cad"] += cad_dur

        if row.avg_velocity_m_s is not None:
            a["sum_vel_x_dur"] += float(row.avg_velocity_m_s) * vel_dur
            a["dur_for_vel"] += vel_dur

        if row.avg_pace_s_per_km is not None:
            a["sum_pace_x_dur"] += float(row.avg_pace_s_per_km) * vel_dur
            a["dur_for_pace"] += vel_dur

    # 3) Conversion en structure finale imbriquée zones[hr_zone][slope_band]
    zones: dict[str, dict[str, dict]] = {}

    for (hr_zone, slope_band), a in agg.items():
        hr_dict = zones.setdefault(hr_zone, {})

        def _safe_avg(sum_x_dur: float, dur: float) -> float | None:
            if dur <= 0:
                return None
            return sum_x_dur / dur

        avg_pace = _safe_avg(a["sum_pace_x_dur"], a["dur_for_pace"])
        avg_vam = _safe_avg(a["sum_vam_x_dur"], a["dur_for_vam"])
        estimated_negative_vam = False
        # Une VAM native très courte en descente est trop instable pour la
        # courbe. On emploie le même seuil que l'allure affichée (60 s), puis
        # la reconstitue depuis l'allure moyenne de la bande.
        native_descent_vam_is_insufficient = (
            str(slope_band).startswith("Sneg") and a["dur_for_vam"] < 60
        )
        if avg_vam is None or native_descent_vam_is_insufficient:
            estimated_vam = estimate_negative_vam_from_pace(slope_band, avg_pace)
            if estimated_vam is not None:
                avg_vam = estimated_vam
                estimated_negative_vam = True

        hr_dict[slope_band] = {
            "duration_sec": int(a["duration_sec"]),
            "num_points": int(a["num_points"]),
            "distance_m": a["distance_m"],
            "elevation_gain_m": a["elevation_gain_m"],
            "avg_vam_m_per_h": avg_vam,
            "vam_is_estimated": estimated_negative_vam,
            "avg_cadence_spm": _safe_avg(a["sum_cad_x_dur"], a["dur_for_cad"]),
            "avg_velocity_m_s": _safe_avg(a["sum_vel_x_dur"], a["dur_for_vel"]),
            "avg_pace_s_per_km": avg_pace,
            "pace_duration_sec": int(a["dur_for_pace"]),
        }

    # 4 bis) Calcul de la "dégradation d'allure" par pente
    #    - pour chaque slope_band : meilleure allure (toutes zones confondues)
    #    - pour chaque zone : % plus lent que cette meilleure allure

    def _format_pace(sec: float | None) -> str | None:
        if sec is None or sec <= 0:
            return None
        total = int(round(sec))
        m, s = divmod(total, 60)
        return f"{m:02d}:{s:02d}"

    # a) meilleure allure (en s/km) par slope_band
    best_pace_by_slope: dict[str, float] = {}

    for hr_zone, slopes in zones.items():
        for slope_band, cell in slopes.items():
            pace = cell.get("avg_pace_s_per_km")
            if pace is None or pace <= 0:
                continue
            current_best = best_pace_by_slope.get(slope_band)
            if current_best is None or pace < current_best:
                best_pace_by_slope[slope_band] = pace

    # b) pour chaque zone×pente : calcul du % de dégradation + string d'allure
    for hr_zone, slopes in zones.items():
        for slope_band, cell in slopes.items():
            pace = cell.get("avg_pace_s_per_km")
            best = best_pace_by_slope.get(slope_band)

            rel_pct: float | None = None
            if pace is not None and pace > 0 and best is not None and best > 0:
                rel_pct = (pace - best) / best * 100.0

            cell["rel_pace_pct"] = rel_pct         # % plus lent que le meilleur de cette pente
            cell["pace_str"] = _format_pace(pace)  # allure formatée mm:ss


    # 4) On peut éventuellement trier les zones (Zone 1..5) et slopes si besoin plus tard dans le template
    profile = {
        "user_id": user_id,
        "sport": sport,
        "period": {"from": date_from, "to": date_to},
        "zones": zones,
    }

    return profile


#---------------------------------------------------------------------------
def get_cached_dplus_windows(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
) -> list[dict]:
    sport = canonicalize_sport_label(sport)
    q = (
        db.query(models.RunnerProfileMonthly)
        .filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, sport),
            models.RunnerProfileMonthly.metric_scope == "ascent_window",
        )
    )

    month_from = _month_floor_date(date_from)
    if month_from is not None:
        q = q.filter(models.RunnerProfileMonthly.year_month >= month_from)

    if date_to is not None:
        month_to = _month_floor_date(date_to)
        if month_to is not None:
            q = q.filter(models.RunnerProfileMonthly.year_month < _next_month_date(month_to))

    rows = q.all()
    if not rows:
        return []

    best_by_window: dict[str, models.RunnerProfileMonthly] = {}
    for row in rows:
        window_label = row.window_label
        if not window_label:
            continue
        current = best_by_window.get(window_label)
        current_gain = current.dplus_total_m if current else None
        if current is None or (row.dplus_total_m or 0.0) > (current_gain or 0.0):
            best_by_window[window_label] = row

    if not best_by_window:
        return []

    window_defs = [
        {"id": "1m", "label": "1 min"},
        {"id": "5m", "label": "5 min"},
        {"id": "15m", "label": "15 min"},
        {"id": "30m", "label": "30 min"},
        {"id": "1h", "label": "1 h"},
        {"id": "2h", "label": "2 h"},
        {"id": "5h", "label": "5 h"},
        {"id": "10h", "label": "10 h"},
        {"id": "24h", "label": "24 h"},
    ]

    formatted = []
    for win in window_defs:
        row = best_by_window.get(win["id"])
        if not row:
            formatted.append(
                {
                    "window_id": win["id"],
                    "label": win["label"],
                    "seconds": None,
                    "gain_m": 0.0,
                    "loss_m": 0.0,
                    "distance_km": 0.0,
                    "activity_id": None,
                    "activity_name": None,
                    "activity_date": None,
                    "start_datetime": None,
                    "end_datetime": None,
                    "duration_sec": None,
                    "gain_per_hour": None,
                }
            )
            continue

        extra = row.extra or {}
        start_dt = _parse_iso_datetime(extra.get("start_datetime") if isinstance(extra, dict) else None)
        end_dt = _parse_iso_datetime(extra.get("end_datetime") if isinstance(extra, dict) else None)

        formatted.append(
            {
                "window_id": row.window_label,
                "label": (extra.get("label") if isinstance(extra, dict) else None) or win["label"],
                "seconds": row.total_duration_sec,
                "gain_m": row.dplus_total_m or 0.0,
                "loss_m": row.dminus_total_m or 0.0,
                "distance_km": (row.total_distance_m or 0.0) / 1000.0,
                "activity_id": extra.get("activity_id") if isinstance(extra, dict) else None,
                "activity_name": extra.get("activity_name") if isinstance(extra, dict) else None,
                "activity_date": start_dt,
                "start_datetime": start_dt,
                "end_datetime": end_dt,
                "duration_sec": row.total_duration_sec,
                "gain_per_hour": row.avg_vam_m_per_h,
                "validated_window": isinstance(extra, dict) and extra.get("validation") == "continuous_window_v2",
            }
        )

    return formatted


def _declared_running_effort(row):
    meta = aliased(models.RunnerProfileActivityContribution)
    return exists().where(
        meta.user_id == row.user_id,
        meta.strava_activity_id == row.strava_activity_id,
        meta.activity_start_date == row.activity_start_date,
        meta.metric_scope == "activity_meta",
        meta.extra["activity_type_source"].as_string().in_(("sport_type", "fit")),
        func.lower(func.trim(meta.extra["activity_type"].as_string())).in_(("run", "running")),
    )


def get_series_splits_matrix(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
    exact_dates: bool = False,
    declared_running_only: bool = False,
) -> dict:
    if declared_running_only and not exact_dates:
        raise ValueError("Le sport déclaré est vérifiable uniquement dans les contributions par sortie.")
    sport = canonicalize_sport_label(sport)
    row_model = models.RunnerProfileActivityContribution if exact_dates else models.RunnerProfileMonthly
    q = (
        db.query(row_model)
        .filter(
            row_model.user_id == user_id,
            sport_column_condition(row_model.sport, sport),
            row_model.metric_scope == "series_splits",
        )
    )

    if exact_dates:
        q = q.filter(sport_activity_included(row_model.user_id, row_model.strava_activity_id))
        if declared_running_only:
            q = q.filter(_declared_running_effort(row_model))
        if date_from is not None:
            q = q.filter(row_model.activity_start_date >= _safe_dt(date_from))
        if date_to is not None:
            q = q.filter(row_model.activity_start_date < _safe_dt(date_to))
    else:
        month_from = _month_floor_date(date_from)
        if month_from is not None:
            q = q.filter(row_model.year_month >= month_from)
        if date_to is not None:
            month_to = _month_floor_date(date_to)
            if month_to is not None:
                q = q.filter(row_model.year_month < _next_month_date(month_to))

    rows = q.all()

    aggregates: dict[tuple[int, int], dict] = {}

    for row in rows:
        distance_m = None
        if row.slope_band and row.slope_band.startswith("D"):
            try:
                distance_m = int(row.slope_band[1:])
            except ValueError:
                distance_m = None
        if not distance_m:
            extra = row.extra if isinstance(row.extra, dict) else {}
            try:
                distance_m = int(extra.get("distance_m") or 0)
            except (TypeError, ValueError):
                distance_m = None

        reps = None
        if row.hr_zone and row.hr_zone.startswith("R"):
            try:
                reps = int(row.hr_zone[1:])
            except ValueError:
                reps = None
        if not reps:
            extra = row.extra if isinstance(row.extra, dict) else {}
            try:
                reps = int(extra.get("reps") or 0)
            except (TypeError, ValueError):
                reps = None

        if not distance_m or not reps:
            continue

        key = (distance_m, reps)
        cell = aggregates.setdefault(
            key,
            {
                "series_count": 0,
                "stability_sum": 0.0,
                "stability_count": 0,
                "best_entry": None,
            },
        )

        extra = row.extra if isinstance(row.extra, dict) else {}
        cell["series_count"] += int(extra.get("series_count") or row.total_points or 0)

        stability_samples = extra.get("stability_samples")
        if exact_dates and isinstance(extra.get("stability_ratio"), (int, float)):
            stability_samples = [extra["stability_ratio"]]
        if isinstance(stability_samples, list):
            numeric = [float(s) for s in stability_samples if isinstance(s, (int, float))]
            cell["stability_sum"] += sum(numeric)
            cell["stability_count"] += len(numeric)

        best_series = extra.get("sample") if exact_dates else extra.get("best_series")
        if isinstance(best_series, dict):
            best_pace = best_series.get("avg_pace_s_per_km")
            if best_pace and best_pace > 0:
                current = cell["best_entry"]
                if current is None or best_pace < current.get("avg_pace_s_per_km", float("inf")):
                    cell["best_entry"] = {
                        "avg_pace_s_per_km": best_pace,
                        "activity_id": best_series.get("activity_id"),
                        "date": _parse_iso_datetime(best_series.get("date")) or (row.activity_start_date if exact_dates else None),
                        "duration_sec": best_series.get("duration_sec"),
                    }

    rows_out = []
    has_data = False

    for distance in SERIES_DISTANCE_TARGETS_M:
        cells = []
        for reps in SERIES_REPETITION_COLUMNS:
            bucket = aggregates.get((distance, reps))
            best_entry = bucket.get("best_entry") if bucket else None
            if best_entry and (best_entry.get("avg_pace_s_per_km") or 0) > 0:
                pace_val = best_entry["avg_pace_s_per_km"]
                stability_pct = None
                if bucket["stability_count"] > 0:
                    stability_pct = (bucket["stability_sum"] / bucket["stability_count"]) * 100.0

                cells.append(
                    {
                        "distance_m": distance,
                        "reps": reps,
                        "avg_pace_s_per_km": pace_val,
                        "pace_str": _format_pace_label(pace_val),
                        "series_count": bucket["series_count"],
                        "stability_pct": stability_pct,
                        "best_activity_id": best_entry.get("activity_id"),
                        "best_activity_date": best_entry.get("date"),
                    }
                )
                has_data = True
            else:
                cells.append(None)

        rows_out.append(
            {
                "distance_m": distance,
                "distance_label": SERIES_DISTANCE_LABELS.get(distance, f"{distance} m"),
                "cells": cells,
            }
        )

    repetition_headers = []
    for reps in SERIES_REPETITION_COLUMNS:
        repetition_headers.append(
            {
                "value": reps,
                "label": "1×" if reps == 1 else f"{reps}×",
                "description": "1 répétition" if reps == 1 else f"{reps} répétitions",
            }
        )

    return {
        "rows": rows_out,
        "repetitions": repetition_headers,
        "has_data": has_data,
    }


def _build_series_lookup(series_matrix: dict | None) -> dict[int, dict[int, dict]]:
    lookup: dict[int, dict[int, dict]] = {}
    if not series_matrix:
        return lookup
    for row in series_matrix.get("rows", []):
        distance_m = row.get("distance_m")
        if not distance_m:
            continue
        dist_cells = lookup.setdefault(distance_m, {})
        for cell in row.get("cells", []):
            if not cell:
                continue
            reps = cell.get("reps")
            pace = cell.get("avg_pace_s_per_km")
            if not reps or not pace:
                continue
            existing = dist_cells.get(reps)
            if not existing or pace < existing.get("avg_pace_s_per_km", float("inf")):
                dist_cells[reps] = cell
    return lookup


def _format_series_source(distance_m: int, reps: int) -> str:
    base = SERIES_DISTANCE_LABELS.get(distance_m, f"{distance_m} m")
    return f"{reps}×{base}" if reps > 1 else base


def _apply_direct_projection(
    lookup: dict[int, dict[int, dict]],
    combos: list[tuple[int, int]],
    distance_km: float,
    multiplier: float,
) -> tuple[float, float, str, dt.datetime | None] | None:
    for distance_m, reps in combos:
        cell = lookup.get(distance_m, {}).get(reps)
        if not cell or not cell.get("avg_pace_s_per_km"):
            continue
        pace = cell["avg_pace_s_per_km"] * multiplier
        chrono = pace * distance_km
        return pace, chrono, _format_series_source(distance_m, reps), cell.get("best_activity_date")
    return None


def _ensure_projection_entry(
    results: dict, key: str, label: str, combo_labels: list[str] | None = None
) -> dict:
    entry = results.setdefault(
        key,
        {
            "target": key,
            "label": label,
            "available": False,
            "reason": "Données insuffisantes",
            "validation_keys": combo_labels or [],
        },
    )
    if combo_labels and not entry.get("validation_keys"):
        entry["validation_keys"] = combo_labels
    return entry


def _record_projection(
    results: dict,
    key: str,
    label: str,
    pace: float | None,
    chrono: float | None,
    source: str | None,
    mode: str,
    source_date: dt.datetime | None = None,
):
    if pace is None or chrono is None:
        return False
    entry = _ensure_projection_entry(results, key, label)
    entry.update(
        {
            "available": True,
            "pace_s_per_km": pace,
            "pace_str": _format_pace_label(pace),
            "chrono_seconds": chrono,
            "chrono_str": _format_time_label(chrono),
            "source": source,
            "mode": mode,
            "source_date": source_date,
        }
    )
    return True


def _projection_available(entry: dict | None) -> bool:
    return bool(entry and entry.get("available"))


def compute_distance_projections(
    series_matrix: dict | None,
    distance_efforts: dict[int, dict] | None = None,
) -> list[dict]:
    lookup = _build_series_lookup(series_matrix)
    target_cfg = {
        "10k": {
            "label": "10 km",
            "distance": 10.0,
            "combos": [(1000, 8), (2000, 3), (3000, 2)],
            "multiplier": 1.015,
        },
        "half": {
            "label": "Semi-marathon",
            "distance": 21.0975,
            "combos": [(3000, 3), (5000, 2), (10000, 1)],
            "multiplier": 1.005,
        },
        "5k": {
            "label": "5 km",
            "distance": 5.0,
            "combos": [(1000, 5), (800, 10), (400, 20)],
            "multiplier": 1.01,
        },
        "marathon": {
            "label": "Marathon",
            "distance": 42.195,
            "combos": [(15000, 1), (10000, 1), (5000, 2)],
            "multiplier": 1.10,
        },
    }
    direct_distance_map = {
        "5k": 5000,
        "10k": 10000,
        "half": 21097,
    }
    for cfg in target_cfg.values():
        cfg["combo_labels"] = [
            _format_series_source(distance_m, reps) for distance_m, reps in cfg["combos"]
        ]
    results: dict[str, dict] = {}

    order = ["10k", "half", "5k", "marathon"]
    for key in order:
        cfg = target_cfg[key]
        entry = _ensure_projection_entry(results, key, cfg["label"], cfg["combo_labels"])
        direct_distance = direct_distance_map.get(key)
        if direct_distance and distance_efforts:
            effort = distance_efforts.get(direct_distance)
            if effort and effort.get("pace_s_per_km") and effort.get("duration_sec"):
                _record_projection(
                    results,
                    key,
                    cfg["label"],
                    float(effort["pace_s_per_km"]),
                    float(effort["duration_sec"]),
                    f"Performance réelle {_format_series_source(direct_distance, 1)}",
                    "direct_effort",
                    effort.get("date"),
                )
                continue
        direct = _apply_direct_projection(lookup, cfg["combos"], cfg["distance"], cfg["multiplier"])
        if direct:
            pace, chrono, source, source_date = direct
            _record_projection(results, key, cfg["label"], pace, chrono, source, "direct", source_date)

    def get_time(key: str) -> float | None:
        entry = results.get(key)
        if entry and entry.get("available"):
            return entry.get("chrono_seconds")
        return None

    def oldest_source_date(*keys: str) -> dt.datetime | None:
        dates = [results[key].get("source_date") for key in keys if _projection_available(results.get(key))]
        if not dates or any(date is None for date in dates):
            return None
        return min(dates, key=_safe_dt)

    def fallback_10k() -> bool:
        entry = results.get("10k")
        if _projection_available(entry):
            return False
        time_5k = get_time("5k")
        time_half = get_time("half")
        target = target_cfg["10k"]
        chrono = pace = None
        source = None
        if time_5k and time_half:
            exponent = math.log(time_half / time_5k) / math.log(21.0975 / 5.0)
            chrono = time_5k * (target["distance"] / 5.0) ** exponent
            source = "Interpolation 5 km / semi"
        elif time_5k:
            chrono = time_5k * (target["distance"] / 5.0) ** 1.06
            source = "Projection depuis 5 km"
        elif time_half:
            chrono = time_half * (target["distance"] / 21.0975) ** 1.06
            source = "Projection depuis semi"
        if chrono:
            pace = chrono / target["distance"]
            return _record_projection(results, "10k", target["label"], pace, chrono, source, "fallback", oldest_source_date("5k", "half"))
        return False

    def fallback_half() -> bool:
        entry = results.get("half")
        if _projection_available(entry):
            return False
        time_10k = get_time("10k")
        time_marathon = get_time("marathon")
        target = target_cfg["half"]
        chrono = pace = None
        source = None
        if time_10k and time_marathon:
            exponent = math.log(time_marathon / time_10k) / math.log(42.195 / 10.0)
            chrono = time_10k * (target["distance"] / 10.0) ** exponent
            source = "Interpolation 10 km / marathon"
        elif time_10k:
            chrono = time_10k * (target["distance"] / 10.0) ** 1.06
            source = "Projection depuis 10 km"
        elif time_marathon:
            chrono = time_marathon * (target["distance"] / 42.195) ** 1.06
            source = "Projection depuis marathon"
        if chrono:
            pace = chrono / target["distance"]
            return _record_projection(results, "half", target["label"], pace, chrono, source, "fallback", oldest_source_date("10k", "marathon"))
        return False

    def fallback_5k() -> bool:
        entry = results.get("5k")
        if _projection_available(entry):
            return False
        time_10k = get_time("10k")
        if not time_10k:
            return False
        target = target_cfg["5k"]
        chrono = time_10k * (target["distance"] / 10.0) ** 1.06
        pace = chrono / target["distance"]
        return _record_projection(results, "5k", target["label"], pace, chrono, "Projection depuis 10 km", "fallback", oldest_source_date("10k"))

    def fallback_marathon() -> bool:
        entry = results.get("marathon")
        if _projection_available(entry):
            return False
        time_half = get_time("half")
        if not time_half:
            return False
        target = target_cfg["marathon"]
        chrono = time_half * (target["distance"] / 21.0975) ** 1.06
        pace = chrono / target["distance"]
        return _record_projection(results, "marathon", target["label"], pace, chrono, "Projection depuis semi", "fallback", oldest_source_date("half"))

    changed = True
    while changed:
        changed = False
        if fallback_10k():
            changed = True
        if fallback_half():
            changed = True
        if fallback_5k():
            changed = True
        if fallback_marathon():
            changed = True

    output = []
    for key in ["5k", "10k", "half", "marathon"]:
        if key in results:
            output.append(results[key])
        else:
            output.append(
                {
                    "target": key,
                    "label": target_cfg[key]["label"],
                    "available": False,
                    "reason": "Données insuffisantes",
                    "validation_keys": target_cfg[key]["combo_labels"],
                }
            )
    return output


def get_cached_runner_profile(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
) -> dict | None:
    sport = canonicalize_sport_label(sport)
    q = (
        db.query(models.RunnerProfileMonthly)
        .filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, sport),
            models.RunnerProfileMonthly.metric_scope == "slope_zone",
        )
    )

    month_from = _month_floor_date(date_from)
    if month_from is not None:
        q = q.filter(models.RunnerProfileMonthly.year_month >= month_from)

    if date_to is not None:
        month_to = _month_floor_date(date_to)
        if month_to is not None:
            q = q.filter(models.RunnerProfileMonthly.year_month < _next_month_date(month_to))

    rows = q.all()
    if not rows:
        return None

    agg: dict[tuple[str, str], dict[str, float]] = {}

    for row in rows:
        hr_zone = row.hr_zone
        slope_band = row.slope_band
        if not hr_zone or not slope_band:
            continue

        cell = agg.setdefault(
            (hr_zone, slope_band),
            {
                "duration_sec": 0.0,
                "num_points": 0.0,
                "distance_m": 0.0,
                "elevation_gain_m": 0.0,
                "sum_vam_x_dur": 0.0,
                "dur_for_vam": 0.0,
                "sum_cad_x_dur": 0.0,
                "dur_for_cad": 0.0,
                "sum_vel_x_dur": 0.0,
                "dur_for_vel": 0.0,
                "sum_pace_x_dur": 0.0,
                "dur_for_pace": 0.0,
            },
        )

        cell["duration_sec"] += float(row.total_duration_sec or 0.0)
        cell["num_points"] += float(row.total_points or 0.0)
        cell["distance_m"] += float(row.total_distance_m or 0.0)
        cell["elevation_gain_m"] += float(row.total_elevation_gain_m or 0.0)

        if row.sum_vam_x_duration is not None:
            cell["sum_vam_x_dur"] += float(row.sum_vam_x_duration)
            cell["dur_for_vam"] += float(row.vam_duration_sec or 0.0)

        if row.sum_cadence_x_duration is not None:
            cell["sum_cad_x_dur"] += float(row.sum_cadence_x_duration)
            cell["dur_for_cad"] += float(row.cadence_duration_sec or 0.0)

        if row.sum_velocity_x_duration is not None:
            cell["sum_vel_x_dur"] += float(row.sum_velocity_x_duration)
            cell["dur_for_vel"] += float(row.velocity_duration_sec or 0.0)

        if row.sum_pace_x_duration is not None:
            cell["sum_pace_x_dur"] += float(row.sum_pace_x_duration)
            cell["dur_for_pace"] += float(row.pace_duration_sec or 0.0)

    if not agg:
        return None

    zones: dict[str, dict[str, dict]] = {}

    def _safe_avg(sum_val: float, dur: float) -> float | None:
        if dur <= 0:
            return None
        return sum_val / dur

    for (hr_zone, slope_band), vals in agg.items():
        hr_dict = zones.setdefault(hr_zone, {})
        avg_pace = _safe_avg(vals["sum_pace_x_dur"], vals["dur_for_pace"])
        avg_vam = _safe_avg(vals["sum_vam_x_dur"], vals["dur_for_vam"])
        estimated_negative_vam = False
        # Même règle que pour le calcul à la volée : en descente, une VAM
        # native de moins d'une minute est remplacée par l'estimation basée
        # sur l'allure afin de garder une courbe exploitable.
        native_descent_vam_is_insufficient = (
            str(slope_band).startswith("Sneg") and vals["dur_for_vam"] < 60
        )
        if avg_vam is None or native_descent_vam_is_insufficient:
            estimated_vam = estimate_negative_vam_from_pace(slope_band, avg_pace)
            if estimated_vam is not None:
                avg_vam = estimated_vam
                estimated_negative_vam = True
        hr_dict[slope_band] = {
            "duration_sec": int(vals["duration_sec"]),
            "num_points": int(vals["num_points"]),
            "distance_m": vals["distance_m"],
            "elevation_gain_m": vals["elevation_gain_m"],
            "avg_vam_m_per_h": avg_vam,
            "vam_is_estimated": estimated_negative_vam,
            "avg_cadence_spm": _safe_avg(vals["sum_cad_x_dur"], vals["dur_for_cad"]),
            "avg_velocity_m_s": _safe_avg(vals["sum_vel_x_dur"], vals["dur_for_vel"]),
            "pace_duration_sec": int(vals["dur_for_pace"]),
            "avg_pace_s_per_km": avg_pace,
        }

    best_pace_by_slope: dict[str, float] = {}
    for hr_zone, slopes in zones.items():
        for slope_band, cell in slopes.items():
            pace = cell.get("avg_pace_s_per_km")
            if pace is None or pace <= 0:
                continue
            current_best = best_pace_by_slope.get(slope_band)
            if current_best is None or pace < current_best:
                best_pace_by_slope[slope_band] = pace

    def _format_pace(sec: float | None) -> str | None:
        if sec is None or sec <= 0:
            return None
        total = int(round(sec))
        m, s = divmod(total, 60)
        return f"{m:02d}:{s:02d}"

    for hr_zone, slopes in zones.items():
        for slope_band, cell in slopes.items():
            pace = cell.get("avg_pace_s_per_km")
            best = best_pace_by_slope.get(slope_band)
            rel_pct = None
            if pace is not None and pace > 0 and best is not None and best > 0:
                rel_pct = (pace - best) / best * 100.0
            cell["rel_pace_pct"] = rel_pct
            cell["pace_str"] = _format_pace(pace)

    return {
        "user_id": user_id,
        "sport": sport,
        "period": {"from": date_from, "to": date_to},
        "zones": zones,
    }


def get_cached_volume_weekly_summary(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
) -> dict | None:
    sport = canonicalize_sport_label(sport)
    q = (
        db.query(models.RunnerProfileMonthly)
        .filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, sport),
            models.RunnerProfileMonthly.metric_scope == "volume_weekly",
        )
    )

    month_from = _month_floor_date(date_from)
    if month_from is not None:
        q = q.filter(models.RunnerProfileMonthly.year_month >= month_from)

    if date_to is not None:
        month_to = _month_floor_date(date_to)
        if month_to is not None:
            q = q.filter(models.RunnerProfileMonthly.year_month < _next_month_date(month_to))

    rows = q.order_by(models.RunnerProfileMonthly.year_month.asc()).all()
    if not rows:
        return None

    history = []
    weekly_values: list[float] = []
    session_values: list[float] = []
    divisor = VOLUME_WINDOW_DAYS / 7.0 if VOLUME_WINDOW_DAYS else 4.0

    for row in rows:
        extra = row.extra if isinstance(row.extra, dict) else {}
        weekly_km = extra.get("weekly_volume_km")
        if weekly_km is None:
            weekly_km = (row.total_distance_m or 0.0) / 1000.0

        activities_count = extra.get("activities_count")
        if activities_count is None:
            activities_count = row.total_points or 0

        sessions_per_week = None
        if activities_count is not None:
            sessions_per_week = activities_count / divisor if divisor else activities_count

        long_run = extra.get("long_run") if isinstance(extra, dict) else None
        long_run_km = None
        long_run_date = None
        if isinstance(long_run, dict):
            long_run_km = long_run.get("distance_km")
            long_run_date = _parse_iso_datetime(long_run.get("date"))

        history.append(
            {
                "month": row.year_month,
                "weekly_km": weekly_km,
                "sessions_per_week": sessions_per_week,
                "activities_count": activities_count,
                "long_run_km": long_run_km,
                "long_run_date": long_run_date,
            }
        )

        if weekly_km is not None:
            weekly_values.append(float(weekly_km))
        if sessions_per_week is not None:
            session_values.append(float(sessions_per_week))

    def _avg(values: list[float]) -> float | None:
        return sum(values) / len(values) if values else None

    avg_weekly_km = _avg(weekly_values)
    avg_sessions = _avg(session_values)
    latest = history[-1]
    recent_long_run = next((item for item in reversed(history) if item["long_run_km"]), None)

    return {
        "history": history,
        "avg_weekly_km": avg_weekly_km,
        "avg_sessions_per_week": avg_sessions,
        "latest_weekly_km": latest.get("weekly_km"),
        "latest_sessions_per_week": latest.get("sessions_per_week"),
        "recent_long_run": recent_long_run,
        "window_days": VOLUME_WINDOW_DAYS,
    }


def _delete_activity_contributions(
    db: Session,
    *,
    user_id: int,
    strava_activity_id: int,
    preserve_pending: bool = False,
) -> None:
    query = db.query(models.RunnerProfileActivityContribution).filter(
        models.RunnerProfileActivityContribution.user_id == user_id,
        models.RunnerProfileActivityContribution.strava_activity_id == strava_activity_id,
    )
    if preserve_pending:
        query = query.filter(models.RunnerProfileActivityContribution.metric_scope != "archive_pending")
    query.delete(synchronize_session=False)
    db.flush()


def _redact_frozen_activity_details(
    db: Session, user_id: int, strava_activity_id: int, sport: str, month: dt.date,
    references: set[tuple[int, dt.datetime | None]],
) -> None:
    rows = db.query(models.RunnerProfileMonthly).filter(
        models.RunnerProfileMonthly.user_id == user_id,
        sport_column_condition(models.RunnerProfileMonthly.sport, sport),
        models.RunnerProfileMonthly.year_month == month,
        models.RunnerProfileMonthly.metric_scope.in_(("glucose_activity", "series_splits", "ascent_window")),
    ).all()

    def matches(entry: object, date_key: str | None = None) -> bool:
        if not isinstance(entry, dict):
            return False
        source_id = entry.get("strava_activity_id")
        if source_id is not None:
            return str(source_id) == str(strava_activity_id)
        day = _parse_iso_datetime(entry[date_key]) if date_key and isinstance(entry.get(date_key), str) else None
        return any(
            str(entry.get("activity_id")) == str(local_id)
            and (day is None or _safe_dt(day) == _safe_dt(start))
            for local_id, start in references
        )

    for row in rows:
        if not isinstance(row.extra, dict):
            continue
        extra = dict(row.extra)
        if row.metric_scope == "glucose_activity" and isinstance(extra.get("activities"), list):
            extra["activities"] = [entry for entry in extra["activities"] if not matches(entry, "start_ts")]
        elif row.metric_scope == "series_splits":
            if isinstance(extra.get("samples"), list):
                extra["samples"] = [entry for entry in extra["samples"] if not matches(entry, "date")]
            if matches(extra.get("best_series"), "date"):
                del extra["best_series"]
        elif row.metric_scope == "ascent_window" and matches(extra):
            extra = {key: extra[key] for key in ("label", "validation") if key in extra}
        if extra != row.extra:
            row.extra = extra


def remove_archived_activity_contributions(
    db: Session, *, user_id: int, strava_activity_id: int, live_activity: models.Activity | None = None,
) -> None:
    """Remove per-activity data and rebuild only the caches that can be reconstructed."""
    lock_runner_archive(db, user_id)
    references: dict[tuple[str, dt.date], set[tuple[int, dt.datetime | None]]] = {}
    rows = db.query(models.RunnerProfileActivityContribution).filter_by(
        user_id=user_id, strava_activity_id=strava_activity_id,
    ).all()
    for row in rows:
        month = _month_floor_date(_safe_dt(row.activity_start_date))
        if month is None:
            continue
        refs = references.setdefault((canonicalize_sport_label(row.sport), month), set())
        extra = row.extra if isinstance(row.extra, dict) else {}
        sample = extra.get("sample")
        local_id = extra.get("activity_id")
        if local_id is None and isinstance(sample, dict):
            local_id = sample.get("activity_id")
        if isinstance(local_id, int):
            refs.add((local_id, row.activity_start_date))
    if live_activity is not None:
        month = _month_floor_date(_safe_dt(live_activity.start_date))
        if month is not None:
            sport = canonicalize_sport_label(live_activity.sport or normalize_activity_type(live_activity.activity_type))
            references.setdefault((sport, month), set()).add((live_activity.id, live_activity.start_date))
    _snapshot_legacy_vam_records(db, user_id)
    db.query(models.UserVamArchivedPeak).filter_by(
        user_id=user_id, source_activity_id=strava_activity_id,
    ).delete(synchronize_session=False)
    db.query(models.RunnerProfileActivityExclusion).filter_by(
        user_id=user_id, strava_activity_id=strava_activity_id,
    ).delete(synchronize_session=False)
    _delete_activity_contributions(db, user_id=user_id, strava_activity_id=strava_activity_id)
    for (sport, month), refs in sorted(references.items()):
        _redact_frozen_activity_details(db, user_id, strava_activity_id, sport, month, refs)
        rebuild_runner_profile_month_from_contributions(db, user_id=user_id, sport=sport, month=month)
    _rebuild_following_volume_months(db, user_id, set(references))
    rebuild_user_vam_records(db, user_id)


def _activity_contribution_months(db: Session, user_id: int, strava_activity_id: int) -> set:
    rows = db.query(
        models.RunnerProfileActivityContribution.sport,
        models.RunnerProfileActivityContribution.activity_start_date,
    ).filter(
        models.RunnerProfileActivityContribution.user_id == user_id,
        models.RunnerProfileActivityContribution.strava_activity_id == strava_activity_id,
    ).distinct().all()
    return {
        (canonicalize_sport_label(sport), _month_floor_date(_safe_dt(start)))
        for sport, start in rows if start is not None
    }


def set_activity_sport_exclusion(db: Session, *, user_id: int, strava_activity_id: int, excluded: bool) -> None:
    lock_runner_archive(db, user_id)
    existing = db.query(models.RunnerProfileActivityExclusion).filter_by(
        user_id=user_id, strava_activity_id=strava_activity_id,
    ).first()
    meta = db.query(models.RunnerProfileActivityContribution).filter_by(
        user_id=user_id, strava_activity_id=strava_activity_id, metric_scope="activity_meta",
    ).all()
    groups = _activity_contribution_months(db, user_id, strava_activity_id)
    if len(meta) != 1 or meta[0].activity_start_date is None or not groups:
        raise ValueError("Archive de sortie insuffisante pour modifier les calculs sportifs.")
    if bool(existing) == excluded:
        return
    if db.query(models.RunnerProfileActivityContribution.id).filter_by(
        user_id=user_id, metric_scope="archive_pending",
    ).first():
        raise ValueError("Une archive est en cours de traitement ou nécessite un réimport.")
    if db.query(models.RunnerProfileArchiveMonth.id).filter_by(user_id=user_id, stale=True).first():
        raise ValueError("Un mois historique est périmé ; l'exclusion ne peut pas être vérifiée.")
    if db.query(models.UserVamArchivedPeak.id).filter_by(user_id=user_id, source_activity_id=0).first() or (
        db.query(models.UserVamPR.id).filter(
            models.UserVamPR.user_id == user_id,
            models.UserVamPR.source_strava_activity_id.is_(None),
            models.UserVamPR.activity_id.is_(None),
        ).first()
    ):
        raise ValueError("Un ancien record VAM n'a pas de sortie identifiable.")
    affected = set(groups)
    for sport, month in groups:
        if sport in RUN_VOLUME_SPORTS:
            following = _next_month_date(month)
            if db.query(models.RunnerProfileMonthly.id).filter(
                models.RunnerProfileMonthly.user_id == user_id,
                sport_column_condition(models.RunnerProfileMonthly.sport, "run"),
                models.RunnerProfileMonthly.year_month == following,
                models.RunnerProfileMonthly.metric_scope == "volume_weekly",
            ).first():
                affected.add(("run", following))
    for sport, month in affected:
        state = db.query(models.RunnerProfileArchiveMonth).filter_by(
            user_id=user_id, sport=sport, year_month=month,
        ).first()
        if state is None or not state.reconstructible or state.stale:
            raise ValueError("Un mois concerné ne peut pas être reconstruit avec certitude.")
        if sport in RUN_VOLUME_SPORTS:
            previous = (month - dt.timedelta(days=1)).replace(day=1)
            start, end = _month_bounds(previous)
            previous_data = db.query(models.RunnerProfileActivityContribution.id).filter(
                models.RunnerProfileActivityContribution.user_id == user_id,
                models.RunnerProfileActivityContribution.sport.in_(tuple(RUN_VOLUME_SPORTS)),
                models.RunnerProfileActivityContribution.activity_start_date >= start,
                models.RunnerProfileActivityContribution.activity_start_date < end,
            ).first() or db.query(models.RunnerProfileMonthly.id).filter(
                models.RunnerProfileMonthly.user_id == user_id,
                sport_column_condition(models.RunnerProfileMonthly.sport, "run"),
                models.RunnerProfileMonthly.year_month == previous,
            ).first()
            if previous_data:
                previous_state = db.query(models.RunnerProfileArchiveMonth).filter_by(
                    user_id=user_id, sport="run", year_month=previous,
                ).first()
                if previous_state is None or not previous_state.reconstructible or previous_state.stale:
                    raise ValueError("Le volume dépend d'un mois précédent non vérifiable.")
    _snapshot_legacy_vam_records(db, user_id)
    if excluded:
        db.add(models.RunnerProfileActivityExclusion(
            user_id=user_id, strava_activity_id=strava_activity_id,
        ))
    elif existing is not None:
        db.delete(existing)
    db.flush()
    for sport, month in sorted(affected, key=lambda group: (group[1], group[0])):
        rebuild_runner_profile_month_from_contributions(db, user_id=user_id, sport=sport, month=month)
    rebuild_user_vam_records(db, user_id)


def _rebuild_following_volume_months(db: Session, user_id: int, groups: set) -> None:
    for changed_sport, changed_month in groups:
        if changed_sport not in RUN_VOLUME_SPORTS:
            continue
        next_month = _next_month_date(changed_month)
        has_next_volume = db.query(models.RunnerProfileMonthly.id).filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, "run"),
            models.RunnerProfileMonthly.year_month == next_month,
            models.RunnerProfileMonthly.metric_scope == "volume_weekly",
        ).first()
        if has_next_volume:
            rebuild_runner_profile_month_from_contributions(db, user_id=user_id, sport="run", month=next_month)


def _add_activity_contribution(
    db: Session,
    *,
    user_id: int,
    sport: str,
    strava_activity_id: int,
    activity_start_date: dt.datetime | None,
    activity_name: str | None,
    metric_scope: str,
    slope_band: str | None = None,
    hr_zone: str | None = None,
    fatigue_bucket: str | None = None,
    window_label: str | None = None,
    total_duration_sec: float = 0.0,
    total_distance_m: float = 0.0,
    total_elevation_gain_m: float = 0.0,
    total_points: int = 0,
    sum_pace_x_duration: float = 0.0,
    pace_duration_sec: float = 0.0,
    sum_vam_x_duration: float = 0.0,
    vam_duration_sec: float = 0.0,
    sum_cadence_x_duration: float = 0.0,
    cadence_duration_sec: float = 0.0,
    sum_velocity_x_duration: float = 0.0,
    velocity_duration_sec: float = 0.0,
    avg_pace_s_per_km: float | None = None,
    avg_vam_m_per_h: float | None = None,
    avg_cadence_spm: float | None = None,
    avg_velocity_m_s: float | None = None,
    dplus_total_m: float | None = None,
    dminus_total_m: float | None = None,
    extra: dict | None = None,
) -> None:
    db.add(
        models.RunnerProfileActivityContribution(
            user_id=user_id,
            sport=sport,
            strava_activity_id=strava_activity_id,
            activity_start_date=_safe_dt(activity_start_date),
            activity_name=activity_name,
            metric_scope=metric_scope,
            slope_band=slope_band,
            hr_zone=hr_zone,
            fatigue_bucket=fatigue_bucket,
            window_label=window_label,
            total_duration_sec=float(total_duration_sec or 0.0),
            total_distance_m=float(total_distance_m or 0.0),
            total_elevation_gain_m=float(total_elevation_gain_m or 0.0),
            total_points=int(total_points or 0),
            sum_pace_x_duration=float(sum_pace_x_duration or 0.0),
            pace_duration_sec=float(pace_duration_sec or 0.0),
            sum_vam_x_duration=float(sum_vam_x_duration or 0.0),
            vam_duration_sec=float(vam_duration_sec or 0.0),
            sum_cadence_x_duration=float(sum_cadence_x_duration or 0.0),
            cadence_duration_sec=float(cadence_duration_sec or 0.0),
            sum_velocity_x_duration=float(sum_velocity_x_duration or 0.0),
            velocity_duration_sec=float(velocity_duration_sec or 0.0),
            avg_pace_s_per_km=avg_pace_s_per_km,
            avg_vam_m_per_h=avg_vam_m_per_h,
            avg_cadence_spm=avg_cadence_spm,
            avg_velocity_m_s=avg_velocity_m_s,
            dplus_total_m=dplus_total_m,
            dminus_total_m=dminus_total_m,
            extra=extra or {},
        )
    )


def rebuild_activity_contributions(
    db: Session,
    *,
    activity: models.Activity,
    stats: dict | None = None,
) -> None:
    if not activity or not activity.strava_activity_id:
        return

    sport = canonicalize_sport_label(activity.sport or normalize_activity_type(activity.activity_type))
    user_id = int(activity.user_id)
    strava_activity_id = int(activity.strava_activity_id)
    activity_start = _safe_dt(activity.start_date)

    _delete_activity_contributions(
        db,
        user_id=user_id,
        strava_activity_id=strava_activity_id,
        preserve_pending=True,
    )

    drift = None
    if (activity.elapsed_time or 0) >= 2700:
        points = (
            db.query(models.ActivityStreamPoint)
            .filter(models.ActivityStreamPoint.activity_id == activity.id)
            .order_by(models.ActivityStreamPoint.idx)
            .all()
        )
        drift = compute_terrain_adjusted_cardiac_drift(points)
    activity_extra = {
        "analytics_summary": {key:value for key,value in (activity.analytics_summary or {}).items() if key in {"version","generated_at","glycemia","energy"}},
        "activity_id": activity.id,
        "name": activity.name,
        "activity_type": activity.activity_type,
        "activity_type_source": activity.activity_type_source,
        "average_heartrate": activity.average_heartrate,
        "cardiac_drift": drift if drift and drift.get("available") else None,
        "profile": classify_run_surface_profile(activity.distance, activity.total_elevation_gain)
        if sport == "run"
        else None,
    }
    _add_activity_contribution(
        db,
        user_id=user_id,
        sport=sport,
        strava_activity_id=strava_activity_id,
        activity_start_date=activity_start,
        activity_name=activity.name,
        metric_scope="activity_meta",
        total_duration_sec=float(activity.elapsed_time or 0.0),
        total_distance_m=float(activity.distance or 0.0),
        total_elevation_gain_m=float(activity.total_elevation_gain or 0.0),
        total_points=1,
        extra=activity_extra,
    )

    zone_rows = (
        db.query(models.ActivityZoneSlopeAgg)
        .filter(models.ActivityZoneSlopeAgg.activity_id == activity.id)
        .all()
    )
    for row in zone_rows:
        dur = float(row.duration_sec or 0.0)
        avg_pace = float(row.avg_pace_s_per_km) if row.avg_pace_s_per_km is not None else None
        avg_vam = float(row.avg_vam_m_per_h) if row.avg_vam_m_per_h is not None else None
        avg_cad = float(row.avg_cadence_spm) if row.avg_cadence_spm is not None else None
        avg_vel = float(row.avg_velocity_m_s) if row.avg_velocity_m_s is not None else None
        vam_dur = _observed_duration(row.vam_observed_seconds, dur)
        cad_dur = _observed_duration(row.cadence_observed_seconds, dur)
        vel_dur = _observed_duration(row.velocity_observed_seconds, dur)
        _add_activity_contribution(
            db,
            user_id=user_id,
            sport=sport,
            strava_activity_id=strava_activity_id,
            activity_start_date=activity_start,
            activity_name=activity.name,
            metric_scope="slope_zone",
            slope_band=row.slope_band,
            hr_zone=row.hr_zone,
            total_duration_sec=dur,
            total_distance_m=float(row.distance_m or 0.0),
            total_elevation_gain_m=float(row.elevation_gain_m or 0.0),
            total_points=int(row.num_points or 0),
            sum_pace_x_duration=avg_pace * vel_dur if avg_pace is not None else 0.0,
            pace_duration_sec=vel_dur if avg_pace is not None else 0.0,
            sum_vam_x_duration=avg_vam * vam_dur if avg_vam is not None else 0.0,
            vam_duration_sec=vam_dur if avg_vam is not None else 0.0,
            sum_cadence_x_duration=avg_cad * cad_dur if avg_cad is not None else 0.0,
            cadence_duration_sec=cad_dur if avg_cad is not None else 0.0,
            sum_velocity_x_duration=avg_vel * vel_dur if avg_vel is not None else 0.0,
            velocity_duration_sec=vel_dur if avg_vel is not None else 0.0,
            avg_pace_s_per_km=avg_pace,
            avg_vam_m_per_h=avg_vam,
            avg_cadence_spm=avg_cad,
            avg_velocity_m_s=avg_vel,
        )

    ascent_windows = compute_best_dplus_windows(
        db,
        user_id=user_id,
        sport=sport,
        activity_ids=[activity.id],
    )
    for win in ascent_windows:
        if not win.get("window_id") or (win.get("gain_m") or 0.0) <= 0:
            continue
        _add_activity_contribution(
            db,
            user_id=user_id,
            sport=sport,
            strava_activity_id=strava_activity_id,
            activity_start_date=activity_start,
            activity_name=activity.name,
            metric_scope="ascent_window",
            window_label=win.get("window_id"),
            total_duration_sec=float(win.get("duration_sec") or 0.0),
            total_distance_m=float((win.get("distance_km") or 0.0) * 1000.0),
            dplus_total_m=float(win.get("gain_m") or 0.0),
            dminus_total_m=float(win.get("loss_m") or 0.0),
            avg_vam_m_per_h=float(win.get("gain_per_hour")) if win.get("gain_per_hour") is not None else None,
            extra={
                "label": win.get("label"),
                "activity_id": activity.id,
                "strava_activity_id": strava_activity_id,
                "activity_name": activity.name,
                "start_datetime": _isoformat(win.get("start_datetime")),
                "end_datetime": _isoformat(win.get("end_datetime")),
                "start_offset_sec": win.get("start_offset_sec"),
                "end_offset_sec": win.get("end_offset_sec"),
                "validation": "continuous_window_v2",
            },
        )

    if sport == "run":
        series_entries = _extract_activity_series_splits(db, activity)
        for entry in series_entries:
            distance_m = int(entry["distance_m"])
            reps = int(entry["reps"])
            avg_pace = float(entry.get("avg_pace_s_per_km") or 0.0)
            duration = float(entry.get("duration_sec") or 0.0)
            if avg_pace <= 0 or duration <= 0:
                continue
            _add_activity_contribution(
                db,
                user_id=user_id,
                sport=sport,
                strava_activity_id=strava_activity_id,
                activity_start_date=activity_start,
                activity_name=activity.name,
                metric_scope="series_splits",
                slope_band=f"D{distance_m}",
                hr_zone=f"R{reps}",
                total_duration_sec=duration,
                total_distance_m=float(distance_m * reps),
                total_points=reps,
                sum_pace_x_duration=avg_pace * duration,
                pace_duration_sec=duration,
                avg_pace_s_per_km=avg_pace,
                extra={
                    "distance_m": distance_m,
                    "reps": reps,
                    "series_count": 1,
                    "stability_ratio": entry.get("stability_ratio"),
                    "sample": {
                        "activity_id": activity.id,
                        "strava_activity_id": strava_activity_id,
                        "avg_pace_s_per_km": avg_pace,
                        "duration_sec": duration,
                        "start_offset_sec": entry.get("start_offset_sec"),
                        "stability_ratio": entry.get("stability_ratio"),
                        "date": _isoformat(activity_start),
                    },
                },
            )

        distance_efforts = _extract_activity_distance_efforts(db, activity)
        for distance_m, effort in distance_efforts.items():
            pace_val = float(effort.get("pace_s_per_km") or 0.0)
            duration = float(effort.get("duration_sec") or 0.0)
            if pace_val <= 0 or duration <= 0:
                continue
            _add_activity_contribution(
                db,
                user_id=user_id,
                sport=sport,
                strava_activity_id=strava_activity_id,
                activity_start_date=activity_start,
                activity_name=activity.name,
                metric_scope="distance_effort",
                window_label=f"D{distance_m}",
                total_duration_sec=duration,
                total_distance_m=float(distance_m),
                total_points=1,
                sum_pace_x_duration=pace_val * duration,
                pace_duration_sec=duration,
                avg_pace_s_per_km=pace_val,
                avg_velocity_m_s=(distance_m / duration) if duration > 0 else None,
                extra={
                    "distance_m": distance_m,
                    "duration_sec": duration,
                    "pace_s_per_km": pace_val,
                    "speed_kmh": effort.get("speed_kmh"),
                    "start_offset_sec": effort.get("start_offset_sec"),
                    "end_offset_sec": effort.get("end_offset_sec"),
                    "activity_id": activity.id,
                    "date": _isoformat(activity_start),
                },
            )

    glucose_stats = stats or build_glucose_stats_from_activity_record(db, activity)
    if glucose_stats and glucose_stats.get("avg") is not None:
        zone_mix = _get_activity_zone_mix(db, activity.id)
        profile_key = _classify_activity_profile_cache(zone_mix)
        entry = {
            "activity_id": activity.id,
            "strava_activity_id": strava_activity_id,
            "name": activity.name,
            "start_mgdl": glucose_stats.get("start_mgdl"),
            "end_mgdl": glucose_stats.get("end_mgdl"),
            "avg_mgdl": glucose_stats.get("avg"),
            "tir_percent": glucose_stats.get("pct_in_range"),
            "metrics_version": glucose_stats.get("version"),
            "observed_seconds": glucose_stats.get("observed_seconds"),
            "coverage_percent": glucose_stats.get("coverage_percent"),
            "low_seconds": glucose_stats.get("low_seconds"),
            "high_seconds": glucose_stats.get("high_seconds"),
            "variability_pct": glucose_stats.get("variability_pct"),
            "profile": profile_key,
            "start_ts": _isoformat(activity_start),
            "distance_km": (activity.distance or 0.0) / 1000.0 if activity.distance else None,
            "elevation_gain_m": float(activity.total_elevation_gain) if activity.total_elevation_gain is not None else None,
            "duration_sec": activity.elapsed_time,
        }
        _add_activity_contribution(
            db,
            user_id=user_id,
            sport=sport,
            strava_activity_id=strava_activity_id,
            activity_start_date=activity_start,
            activity_name=activity.name,
            metric_scope="glucose_activity",
            total_duration_sec=float(activity.elapsed_time or 0.0),
            total_points=1,
            extra=entry,
        )

    db.flush()


def ensure_activity_contributions(
    db: Session,
    *,
    activity: models.Activity,
    stats: dict | None = None,
) -> bool:
    scopes = {
        row[0] for row in (
        db.query(models.RunnerProfileActivityContribution.metric_scope)
        .filter(
            models.RunnerProfileActivityContribution.user_id == activity.user_id,
            models.RunnerProfileActivityContribution.strava_activity_id == activity.strava_activity_id,
        )
        .distinct().all()
    )}
    if "archive_pending" in scopes:
        logger.warning("[RETENTION] Archive en attente, activité conservée id=%s", activity.id)
        return False
    if not scopes:
        rebuild_activity_contributions(db, activity=activity, stats=stats)
        return bool(activity.strava_activity_id and activity.start_date)
    if "activity_meta" not in scopes:
        logger.warning("[RETENTION] Archive sans métadonnées, activité conservée id=%s", activity.id)
        return False
    return True


def ensure_activity_meta_contribution(db: Session, activity: models.Activity) -> bool:
    """Archive les totaux d'une activité sans recalculer ses analyses détaillées."""
    if not activity or not activity.strava_activity_id or not activity.start_date:
        return False
    exists = (
        db.query(models.RunnerProfileActivityContribution.id)
        .filter(
            models.RunnerProfileActivityContribution.user_id == activity.user_id,
            models.RunnerProfileActivityContribution.strava_activity_id == activity.strava_activity_id,
            models.RunnerProfileActivityContribution.metric_scope == "activity_meta",
        )
        .first()
    )
    if exists:
        return False
    sport = canonicalize_sport_label(activity.sport or normalize_activity_type(activity.activity_type))
    _add_activity_contribution(
        db,
        user_id=int(activity.user_id),
        sport=sport,
        strava_activity_id=int(activity.strava_activity_id),
        activity_start_date=_safe_dt(activity.start_date),
        activity_name=activity.name,
        metric_scope="activity_meta",
        total_duration_sec=float(activity.elapsed_time or 0.0),
        total_distance_m=float(activity.distance or 0.0),
        total_elevation_gain_m=float(activity.total_elevation_gain or 0.0),
        total_points=1,
        extra={"activity_id": activity.id, "name": activity.name},
    )
    return True


def get_archived_training_summary(
    db: Session,
    *,
    user_id: int,
    sport: str,
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
) -> dict:
    """Retourne les volumes sportifs archivés, indépendamment des streams conservés."""
    sport = canonicalize_sport_label(sport)
    query = db.query(
        func.sum(models.RunnerProfileActivityContribution.total_duration_sec),
        func.sum(models.RunnerProfileActivityContribution.total_distance_m),
        func.sum(models.RunnerProfileActivityContribution.total_elevation_gain_m),
        func.sum(models.RunnerProfileActivityContribution.total_points),
        func.min(models.RunnerProfileActivityContribution.activity_start_date),
        func.max(models.RunnerProfileActivityContribution.activity_start_date),
    ).filter(
        models.RunnerProfileActivityContribution.user_id == user_id,
        sport_column_condition(models.RunnerProfileActivityContribution.sport, sport),
        models.RunnerProfileActivityContribution.metric_scope == "activity_meta",
        sport_activity_included(models.RunnerProfileActivityContribution.user_id, models.RunnerProfileActivityContribution.strava_activity_id),
    )
    if date_from is not None:
        query = query.filter(models.RunnerProfileActivityContribution.activity_start_date >= _safe_dt(date_from))
    if date_to is not None:
        query = query.filter(models.RunnerProfileActivityContribution.activity_start_date < _safe_dt(date_to))
    duration, distance, elevation, count, first_date, last_date = query.one()
    return {
        "duration_hours": round(float(duration or 0.0) / 3600.0, 1),
        "distance_km": round(float(distance or 0.0) / 1000.0, 1),
        "elevation_gain_m": round(float(elevation or 0.0)),
        "activities_count": int(count or 0),
        "first_date": first_date,
        "last_date": last_date,
    }


def _compute_recent_volume_metrics_from_contributions(
    db: Session,
    *,
    user_id: int,
    reference_date: dt.datetime,
) -> dict:
    ref = _safe_dt(reference_date)
    if ref is None:
        return {
            "weekly_volume_km": 0.0,
            "activities_count": 0,
            "long_run": None,
            "window_days": VOLUME_WINDOW_DAYS,
        }

    window_start = ref - dt.timedelta(days=VOLUME_WINDOW_DAYS)
    rows = (
        db.query(models.RunnerProfileActivityContribution)
        .filter(
            models.RunnerProfileActivityContribution.user_id == user_id,
            models.RunnerProfileActivityContribution.metric_scope == "activity_meta",
            models.RunnerProfileActivityContribution.sport.in_(tuple(RUN_VOLUME_SPORTS)),
            sport_activity_included(models.RunnerProfileActivityContribution.user_id, models.RunnerProfileActivityContribution.strava_activity_id),
            models.RunnerProfileActivityContribution.activity_start_date >= window_start,
            models.RunnerProfileActivityContribution.activity_start_date <= ref,
        )
        .all()
    )

    if not rows:
        return {
            "weekly_volume_km": 0.0,
            "activities_count": 0,
            "long_run": None,
            "window_days": VOLUME_WINDOW_DAYS,
        }

    total_km = 0.0
    activities_count = 0
    best_long_run = None

    for row in rows:
        km = float(row.total_distance_m or 0.0) / 1000.0
        total_km += km
        activities_count += 1
        if best_long_run is None or km > best_long_run["distance_km"]:
            best_long_run = {
                "distance_km": km,
                "date": _isoformat(_safe_dt(row.activity_start_date)),
            }

    if best_long_run and best_long_run["distance_km"] < LONG_RUN_THRESHOLD_KM:
        best_long_run = None

    return {
        "weekly_volume_km": total_km / (VOLUME_WINDOW_DAYS / 7.0),
        "activities_count": activities_count,
        "long_run": best_long_run,
        "window_days": VOLUME_WINDOW_DAYS,
    }


def _volume_has_unverified_previous_month(db: Session, user_id: int, month: dt.date) -> bool:
    start, end = _month_bounds(month)
    latest = db.query(func.max(models.RunnerProfileActivityContribution.activity_start_date)).filter(
        models.RunnerProfileActivityContribution.user_id == user_id,
        models.RunnerProfileActivityContribution.metric_scope == "activity_meta",
        sport_column_condition(models.RunnerProfileActivityContribution.sport, "run"),
        sport_activity_included(models.RunnerProfileActivityContribution.user_id,
                                models.RunnerProfileActivityContribution.strava_activity_id),
        models.RunnerProfileActivityContribution.activity_start_date >= start,
        models.RunnerProfileActivityContribution.activity_start_date < end,
    ).scalar()
    if latest is None or (_safe_dt(latest) - dt.timedelta(days=VOLUME_WINDOW_DAYS)).date() >= month:
        return False
    previous = (month - dt.timedelta(days=1)).replace(day=1)
    state = db.query(models.RunnerProfileArchiveMonth).filter_by(
        user_id=user_id, sport="run", year_month=previous,
    ).first()
    if state is not None:
        return not state.reconstructible or state.stale
    previous_start, previous_end = _month_bounds(previous)
    return bool(
        db.query(models.RunnerProfileMonthly.id).filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, "run"),
            models.RunnerProfileMonthly.year_month == previous,
        ).first()
        or db.query(models.RunnerProfileActivityContribution.id).filter(
            models.RunnerProfileActivityContribution.user_id == user_id,
            sport_column_condition(models.RunnerProfileActivityContribution.sport, "run"),
            models.RunnerProfileActivityContribution.activity_start_date >= previous_start,
            models.RunnerProfileActivityContribution.activity_start_date < previous_end,
        ).first()
        or db.query(models.Activity.id).filter(
            models.Activity.user_id == user_id,
            sport_column_condition(models.Activity.sport, "run"),
            models.Activity.start_date >= previous_start,
            models.Activity.start_date < previous_end,
        ).first()
    )


def rebuild_runner_profile_month_from_contributions(
    db: Session,
    *,
    user_id: int,
    sport: str,
    month: dt.date,
) -> None:
    sport = canonicalize_sport_label(sport)
    month_start, month_end = _month_bounds(month)

    state = _archive_month_state(db, user_id, sport, month)
    existing = db.query(models.RunnerProfileMonthly.id).filter(
        models.RunnerProfileMonthly.user_id == user_id,
        sport_column_condition(models.RunnerProfileMonthly.sport, sport),
        models.RunnerProfileMonthly.year_month == month,
    ).first()
    if existing is not None and not state.reconstructible:
        state.stale = True
        logger.warning("[RPM] Mois historique conservé sans reconstruction user_id=%s sport=%s month=%s",
                       user_id, sport, month)
        db.flush()
        return

    volume_unverified = sport in RUN_VOLUME_SPORTS and _volume_has_unverified_previous_month(db, user_id, month)
    if volume_unverified:
        state.stale = True
        logger.warning("[RPM] Volume non recalculé : mois précédent non vérifiable user_id=%s month=%s",
                       user_id, month)
    to_delete = db.query(models.RunnerProfileMonthly).filter(
        models.RunnerProfileMonthly.user_id == user_id,
        sport_column_condition(models.RunnerProfileMonthly.sport, sport),
        models.RunnerProfileMonthly.year_month == month,
    )
    if volume_unverified:
        to_delete = to_delete.filter(models.RunnerProfileMonthly.metric_scope != "volume_weekly")
    to_delete.delete()
    db.flush()

    rows = (
        db.query(models.RunnerProfileActivityContribution)
        .filter(
            models.RunnerProfileActivityContribution.user_id == user_id,
            sport_column_condition(models.RunnerProfileActivityContribution.sport, sport),
            or_(
                models.RunnerProfileActivityContribution.metric_scope == "glucose_activity",
                sport_activity_included(models.RunnerProfileActivityContribution.user_id, models.RunnerProfileActivityContribution.strava_activity_id),
            ),
            models.RunnerProfileActivityContribution.activity_start_date >= month_start,
            models.RunnerProfileActivityContribution.activity_start_date < month_end,
        )
        .all()
    )
    if not rows:
        return

    def _safe_avg_local(sum_val: float, dur: float) -> float | None:
        if dur <= 0:
            return None
        return sum_val / dur

    slope_rows = [row for row in rows if row.metric_scope == "slope_zone"]
    slope_group: dict[tuple[str, str], dict] = {}
    for row in slope_rows:
        key = (row.hr_zone or "", row.slope_band or "")
        cell = slope_group.setdefault(
            key,
            {
                "dur": 0.0,
                "points": 0,
                "dist": 0.0,
                "gain": 0.0,
                "sum_pace": 0.0,
                "dur_pace": 0.0,
                "sum_vam": 0.0,
                "dur_vam": 0.0,
                "sum_cad": 0.0,
                "dur_cad": 0.0,
                "sum_vel": 0.0,
                "dur_vel": 0.0,
            },
        )
        cell["dur"] += float(row.total_duration_sec or 0.0)
        cell["points"] += int(row.total_points or 0)
        cell["dist"] += float(row.total_distance_m or 0.0)
        cell["gain"] += float(row.total_elevation_gain_m or 0.0)
        cell["sum_pace"] += float(row.sum_pace_x_duration or 0.0)
        cell["dur_pace"] += float(row.pace_duration_sec or 0.0)
        cell["sum_vam"] += float(row.sum_vam_x_duration or 0.0)
        cell["dur_vam"] += float(row.vam_duration_sec or 0.0)
        cell["sum_cad"] += float(row.sum_cadence_x_duration or 0.0)
        cell["dur_cad"] += float(row.cadence_duration_sec or 0.0)
        cell["sum_vel"] += float(row.sum_velocity_x_duration or 0.0)
        cell["dur_vel"] += float(row.velocity_duration_sec or 0.0)

    for (hr_zone, slope_band), data in slope_group.items():
        rpm = _get_or_create_runner_profile_row(
            db,
            user_id=user_id,
            sport=sport,
            month=month,
            metric_scope="slope_zone",
            hr_zone=hr_zone,
            slope_band=slope_band,
        )
        rpm.total_duration_sec = data["dur"]
        rpm.total_distance_m = data["dist"]
        rpm.total_elevation_gain_m = data["gain"]
        rpm.total_points = data["points"]
        rpm.sum_pace_x_duration = data["sum_pace"]
        rpm.pace_duration_sec = data["dur_pace"]
        rpm.sum_vam_x_duration = data["sum_vam"]
        rpm.vam_duration_sec = data["dur_vam"]
        rpm.sum_cadence_x_duration = data["sum_cad"]
        rpm.cadence_duration_sec = data["dur_cad"]
        rpm.sum_velocity_x_duration = data["sum_vel"]
        rpm.velocity_duration_sec = data["dur_vel"]
        rpm.avg_pace_s_per_km = _safe_avg_local(data["sum_pace"], data["dur_pace"])
        rpm.avg_vam_m_per_h = _safe_avg_local(data["sum_vam"], data["dur_vam"])
        rpm.avg_cadence_spm = _safe_avg_local(data["sum_cad"], data["dur_cad"])
        rpm.avg_velocity_m_s = _safe_avg_local(data["sum_vel"], data["dur_vel"])

    ascent_rows = [row for row in rows if row.metric_scope == "ascent_window"]
    best_ascent: dict[str, models.RunnerProfileActivityContribution] = {}
    for row in ascent_rows:
        if not row.window_label:
            continue
        current = best_ascent.get(row.window_label)
        if current is None or (row.dplus_total_m or 0.0) > (current.dplus_total_m or 0.0):
            best_ascent[row.window_label] = row

    for window_label, row in best_ascent.items():
        rpm = _get_or_create_runner_profile_row(
            db,
            user_id=user_id,
            sport=sport,
            month=month,
            metric_scope="ascent_window",
            window_label=window_label,
        )
        rpm.total_duration_sec = float(row.total_duration_sec or 0.0)
        rpm.total_distance_m = float(row.total_distance_m or 0.0)
        rpm.dplus_total_m = float(row.dplus_total_m or 0.0)
        rpm.dminus_total_m = float(row.dminus_total_m or 0.0)
        rpm.avg_vam_m_per_h = float(row.avg_vam_m_per_h) if row.avg_vam_m_per_h is not None else None
        rpm.extra = row.extra or {}

    series_rows = [row for row in rows if row.metric_scope == "series_splits"]
    series_group: dict[tuple[str, str], dict] = {}
    for row in series_rows:
        key = (row.slope_band or "", row.hr_zone or "")
        bucket = series_group.setdefault(
            key,
            {
                "dur": 0.0,
                "dist": 0.0,
                "points": 0,
                "sum_pace": 0.0,
                "dur_pace": 0.0,
                "series_count": 0,
                "stability_samples": [],
                "samples": [],
                "best_series": None,
            },
        )
        bucket["dur"] += float(row.total_duration_sec or 0.0)
        bucket["dist"] += float(row.total_distance_m or 0.0)
        bucket["points"] += int(row.total_points or 0)
        bucket["sum_pace"] += float(row.sum_pace_x_duration or 0.0)
        bucket["dur_pace"] += float(row.pace_duration_sec or 0.0)
        extra = row.extra if isinstance(row.extra, dict) else {}
        bucket["series_count"] += int(extra.get("series_count") or 1)
        stability = extra.get("stability_ratio")
        if isinstance(stability, (int, float)):
            bucket["stability_samples"].append(float(stability))
        sample = extra.get("sample")
        if isinstance(sample, dict):
            bucket["samples"].append(sample)
        pace_val = float(row.avg_pace_s_per_km or 0.0)
        if pace_val > 0:
            current_best = bucket["best_series"]
            if current_best is None or pace_val < current_best.get("avg_pace_s_per_km", float("inf")):
                bucket["best_series"] = sample or {
                    "activity_id": extra.get("activity_id"),
                    "avg_pace_s_per_km": pace_val,
                    "duration_sec": row.total_duration_sec,
                    "date": _isoformat(_safe_dt(row.activity_start_date)),
                }

    for (distance_key, reps_key), data in series_group.items():
        rpm = _get_or_create_runner_profile_row(
            db,
            user_id=user_id,
            sport=sport,
            month=month,
            metric_scope="series_splits",
            slope_band=distance_key,
            hr_zone=reps_key,
        )
        rpm.total_duration_sec = data["dur"]
        rpm.total_distance_m = data["dist"]
        rpm.total_points = data["points"]
        rpm.sum_pace_x_duration = data["sum_pace"]
        rpm.pace_duration_sec = data["dur_pace"]
        rpm.avg_pace_s_per_km = _safe_avg_local(data["sum_pace"], data["dur_pace"])
        extra = rpm.extra or {}
        extra["series_count"] = data["series_count"]
        extra["stability_samples"] = data["stability_samples"][-50:]
        samples_sorted = sorted(
            data["samples"],
            key=lambda item: item.get("date") or "",
        )
        extra["samples"] = samples_sorted[-20:]
        if data["best_series"]:
            extra["best_series"] = data["best_series"]
        if distance_key.startswith("D"):
            try:
                extra["distance_m"] = int(distance_key[1:])
            except ValueError:
                pass
        if reps_key.startswith("R"):
            try:
                extra["reps"] = int(reps_key[1:])
            except ValueError:
                pass
        rpm.extra = extra

    glucose_rows = [row for row in rows if row.metric_scope == "glucose_activity"]
    if glucose_rows:
        rpm = _get_or_create_runner_profile_row(
            db,
            user_id=user_id,
            sport=sport,
            month=month,
            metric_scope="glucose_activity",
        )
        activities = []
        profile_stats = {
            "endurance": {"sum_avg_mgdl": 0.0, "count": 0},
            "seuil": {"sum_avg_mgdl": 0.0, "count": 0},
            "fractionne": {"sum_avg_mgdl": 0.0, "count": 0},
        }
        total_duration = 0.0
        for row in glucose_rows:
            total_duration += float(row.total_duration_sec or 0.0)
            entry = row.extra if isinstance(row.extra, dict) else {}
            if entry:
                activities.append(entry)
                profile_key = entry.get("profile")
                avg_val = entry.get("avg_mgdl")
                if profile_key in profile_stats and isinstance(avg_val, (int, float)):
                    profile_stats[profile_key]["sum_avg_mgdl"] += float(avg_val)
                    profile_stats[profile_key]["count"] += 1
        activities.sort(key=lambda item: item.get("start_ts") or "")
        rpm.total_duration_sec = total_duration
        rpm.extra = {
            "activities": activities[-100:],
            "profile_stats": profile_stats,
        }

    if sport in RUN_VOLUME_SPORTS and not volume_unverified:
        activity_meta_rows = [row for row in rows if row.metric_scope == "activity_meta"]
        if activity_meta_rows:
            latest_row = max(
                activity_meta_rows,
                key=lambda row: row.activity_start_date or dt.datetime.min,
            )
            metrics = _compute_recent_volume_metrics_from_contributions(
                db,
                user_id=user_id,
                reference_date=latest_row.activity_start_date,
            )
            rpm = _get_or_create_runner_profile_row(
                db,
                user_id=user_id,
                sport="run",
                month=month,
                metric_scope="volume_weekly",
            )
            weekly_km = float(metrics.get("weekly_volume_km") or 0.0)
            rpm.total_distance_m = weekly_km * 1000.0
            rpm.total_points = int(metrics.get("activities_count") or 0)
            rpm.extra = metrics

    db.flush()


def rebuild_runner_profile_range_from_contributions(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
) -> int:
    sport = canonicalize_sport_label(sport)
    q = (
        db.query(models.RunnerProfileActivityContribution.activity_start_date)
        .filter(
            models.RunnerProfileActivityContribution.user_id == user_id,
            sport_column_condition(models.RunnerProfileActivityContribution.sport, sport),
            models.RunnerProfileActivityContribution.activity_start_date.isnot(None),
        )
    )
    if date_from is not None:
        date_from = _safe_dt(date_from)
        if date_from is not None:
            q = q.filter(models.RunnerProfileActivityContribution.activity_start_date >= date_from)
    if date_to is not None:
        date_to = _safe_dt(date_to)
        if date_to is not None:
            q = q.filter(models.RunnerProfileActivityContribution.activity_start_date < date_to)

    months = {
        _month_floor_date(_safe_dt(start_date))
        for (start_date,) in q.all()
        if start_date is not None
    }
    rebuilt = 0
    for month in sorted(m for m in months if m is not None):
        rebuild_runner_profile_month_from_contributions(
            db,
            user_id=user_id,
            sport=sport,
            month=month,
        )
        rebuilt += 1
    if rebuilt:
        db.commit()
    return rebuilt


def _get_or_create_runner_profile_row(
    db: Session,
    *,
    user_id: int,
    sport: str,
    month: dt.date,
    metric_scope: str,
    slope_band: str | None = None,
    hr_zone: str | None = None,
    window_label: str | None = None,
) -> models.RunnerProfileMonthly:
    sport = canonicalize_sport_label(sport)
    rows = (
        db.query(models.RunnerProfileMonthly)
        .filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, sport),
            models.RunnerProfileMonthly.year_month == month,
            models.RunnerProfileMonthly.metric_scope == metric_scope,
            models.RunnerProfileMonthly.slope_band == slope_band,
            models.RunnerProfileMonthly.hr_zone == hr_zone,
            models.RunnerProfileMonthly.window_label == window_label,
        )
        .order_by(models.RunnerProfileMonthly.updated_at.desc().nulls_last(), models.RunnerProfileMonthly.id.desc())
        .all()
    )

    row = rows[0] if rows else None

    # Si des doublons existent (absence de contrainte unique côté DB), on garde le plus récent et on purge les autres.
    if rows and len(rows) > 1:
        logger.warning(
            "[RPM] Purge doublons user_id=%s sport=%s month=%s scope=%s slope=%s hr_zone=%s window=%s (n=%s)",
            user_id, sport, month, metric_scope, slope_band, hr_zone, window_label, len(rows),
        )
        for dup in rows[1:]:
            db.delete(dup)

    if row is None:
        row = models.RunnerProfileMonthly(
            user_id=user_id,
            sport=sport,
            year_month=month,
            metric_scope=metric_scope,
            slope_band=slope_band,
            hr_zone=hr_zone,
            window_label=window_label,
            total_duration_sec=0.0,
            total_distance_m=0.0,
            total_elevation_gain_m=0.0,
            total_points=0,
            sum_pace_x_duration=0.0,
            pace_duration_sec=0.0,
            sum_vam_x_duration=0.0,
            vam_duration_sec=0.0,
            sum_cadence_x_duration=0.0,
            cadence_duration_sec=0.0,
            sum_velocity_x_duration=0.0,
            velocity_duration_sec=0.0,
            dplus_total_m=0.0,
            dminus_total_m=0.0,
            extra={},
        )
        db.add(row)
    return row


def _update_runner_profile_slope_zone(
    db: Session,
    *,
    activity: models.Activity,
    sport: str,
    month: dt.date,
):
    rows = (
        db.query(models.ActivityZoneSlopeAgg)
        .filter(models.ActivityZoneSlopeAgg.activity_id == activity.id)
        .all()
    )
    if not rows:
        return

    def _safe_avg(sum_val: float, dur: float) -> float | None:
        if dur <= 0:
            return None
        return sum_val / dur

    for agg in rows:
        hr_zone = agg.hr_zone
        slope_band = agg.slope_band
        if not hr_zone or not slope_band:
            continue

        rpm = _get_or_create_runner_profile_row(
            db,
            user_id=activity.user_id,
            sport=sport,
            month=month,
            metric_scope="slope_zone",
            hr_zone=hr_zone,
            slope_band=slope_band,
        )

        dur = float(agg.duration_sec or 0.0)
        rpm.total_duration_sec = (rpm.total_duration_sec or 0.0) + dur
        rpm.total_distance_m = (rpm.total_distance_m or 0.0) + float(agg.distance_m or 0.0)
        rpm.total_elevation_gain_m = (rpm.total_elevation_gain_m or 0.0) + float(agg.elevation_gain_m or 0.0)
        rpm.total_points = int((rpm.total_points or 0) + int(agg.num_points or 0))
        vam_dur = _observed_duration(agg.vam_observed_seconds, dur)
        cad_dur = _observed_duration(agg.cadence_observed_seconds, dur)
        vel_dur = _observed_duration(agg.velocity_observed_seconds, dur)

        if agg.avg_vam_m_per_h is not None:
            rpm.sum_vam_x_duration = (rpm.sum_vam_x_duration or 0.0) + float(agg.avg_vam_m_per_h) * vam_dur
            rpm.vam_duration_sec = (rpm.vam_duration_sec or 0.0) + vam_dur

        if agg.avg_cadence_spm is not None:
            rpm.sum_cadence_x_duration = (rpm.sum_cadence_x_duration or 0.0) + float(agg.avg_cadence_spm) * cad_dur
            rpm.cadence_duration_sec = (rpm.cadence_duration_sec or 0.0) + cad_dur

        if agg.avg_velocity_m_s is not None:
            rpm.sum_velocity_x_duration = (rpm.sum_velocity_x_duration or 0.0) + float(agg.avg_velocity_m_s) * vel_dur
            rpm.velocity_duration_sec = (rpm.velocity_duration_sec or 0.0) + vel_dur

        if agg.avg_pace_s_per_km is not None:
            rpm.sum_pace_x_duration = (rpm.sum_pace_x_duration or 0.0) + float(agg.avg_pace_s_per_km) * vel_dur
            rpm.pace_duration_sec = (rpm.pace_duration_sec or 0.0) + vel_dur

        rpm.avg_vam_m_per_h = _safe_avg(rpm.sum_vam_x_duration or 0.0, rpm.vam_duration_sec or 0.0)
        rpm.avg_cadence_spm = _safe_avg(rpm.sum_cadence_x_duration or 0.0, rpm.cadence_duration_sec or 0.0)
        rpm.avg_velocity_m_s = _safe_avg(rpm.sum_velocity_x_duration or 0.0, rpm.velocity_duration_sec or 0.0)
        rpm.avg_pace_s_per_km = _safe_avg(rpm.sum_pace_x_duration or 0.0, rpm.pace_duration_sec or 0.0)


def _load_distance_time_stream(db: Session, activity_id: int) -> list[tuple[float, float]]:
    rows = (
        db.query(
            models.ActivityStreamPoint.distance,
            models.ActivityStreamPoint.elapsed_time,
        )
        .filter(models.ActivityStreamPoint.activity_id == activity_id)
        .order_by(models.ActivityStreamPoint.idx.asc())
        .all()
    )

    stream: list[tuple[float, float]] = []
    last_dist = None
    for row in rows:
        if row.distance is None or row.elapsed_time is None:
            continue
        dist = float(row.distance)
        elapsed = float(row.elapsed_time)
        if last_dist is not None and dist < last_dist - 1.0:
            # Distance reset / GPS glitch -> on ignore ce point
            continue
        stream.append((dist, elapsed))
        last_dist = dist
    return stream


def _build_distance_segments(stream: list[tuple[float, float]], target_distance_m: float) -> list[dict]:
    if not stream or len(stream) < 2:
        return []

    total_distance = stream[-1][0]
    max_segments = int(total_distance // target_distance_m)
    if max_segments == 0:
        return []

    segments: list[dict] = []
    targets = [i * target_distance_m for i in range(max_segments + 1)]
    target_times = [None] * (max_segments + 1)
    target_times[0] = stream[0][1] if stream[0][0] <= 1e-3 else 0.0

    idx_target = 0
    prev_dist, prev_time = stream[0]

    for dist, time in stream[1:]:
        if dist < prev_dist:
            prev_dist, prev_time = dist, time
            continue

        while idx_target + 1 < len(targets) and targets[idx_target + 1] <= dist:
            target = targets[idx_target + 1]
            if dist == prev_dist:
                interpolated_time = time
            else:
                ratio = (target - prev_dist) / (dist - prev_dist)
                interpolated_time = prev_time + ratio * (time - prev_time)

            target_times[idx_target + 1] = interpolated_time
            start_time = target_times[idx_target]
            if start_time is not None:
                duration = interpolated_time - start_time
                if duration > 1.0:
                    pace = duration / (target_distance_m / 1000.0)
                    if SERIES_MIN_PACE_S <= pace <= SERIES_MAX_PACE_S:
                        segments.append(
                            {
                                "index": idx_target,
                                "start_time": start_time,
                                "end_time": interpolated_time,
                                "duration_sec": duration,
                                "pace_s_per_km": pace,
                            }
                        )
            idx_target += 1

        prev_dist = dist
        prev_time = time

        if idx_target + 1 >= len(targets):
            break

    return segments


def _select_best_segments_no_overlap(segments: list[dict], reps: int) -> list[dict] | None:
    if reps <= 0 or len(segments) < reps:
        return None

    segments_sorted = sorted(segments, key=lambda s: s["end_time"])
    end_times = [seg["end_time"] for seg in segments_sorted]
    prev_idx: list[int] = []

    for i, seg in enumerate(segments_sorted):
        start = seg["start_time"]
        j = bisect.bisect_right(end_times, start, hi=i) - 1
        prev_idx.append(j)

    n = len(segments_sorted)
    INF = float("inf")

    dp = [[INF] * (reps + 1) for _ in range(n + 1)]
    choice = [[False] * (reps + 1) for _ in range(n + 1)]
    jump = [[0] * (reps + 1) for _ in range(n + 1)]

    for i in range(n + 1):
        dp[i][0] = 0.0

    for i in range(1, n + 1):
        seg = segments_sorted[i - 1]
        for c in range(1, reps + 1):
            # Option 1 : hériter du meilleur coût précédent (ne pas prendre ce segment)
            dp[i][c] = dp[i - 1][c]
            choice[i][c] = False

            prev_row = prev_idx[i - 1] + 1
            prev_cost = dp[prev_row][c - 1]
            if prev_cost == INF:
                continue

            include_cost = seg["pace_s_per_km"] + prev_cost
            if include_cost < dp[i][c]:
                dp[i][c] = include_cost
                choice[i][c] = True
                jump[i][c] = prev_row

    if dp[n][reps] == INF:
        return None

    selected_indices: list[int] = []
    i, c = n, reps
    while i > 0 and c > 0:
        if choice[i][c]:
            selected_indices.append(i - 1)
            i = jump[i][c]
            c -= 1
        else:
            i -= 1

    if c != 0:
        return None

    selected_indices.sort()
    return [segments_sorted[idx] for idx in selected_indices]


def _series_selection_metrics(selection: list[dict]) -> dict | None:
    if not selection:
        return None
    reps = len(selection)
    pace_values = [s["pace_s_per_km"] for s in selection]
    avg_pace = sum(pace_values) / reps
    if avg_pace <= 0:
        return None
    if reps > 1:
        std_dev = statistics.pstdev(pace_values)
        stability = std_dev / avg_pace if avg_pace > 0 else None
    else:
        stability = 0.0
    duration = sum(s["duration_sec"] for s in selection)
    start_offset = min(s["start_time"] for s in selection)
    return {
        "reps": reps,
        "avg_pace_s_per_km": avg_pace,
        "stability_ratio": stability,
        "duration_sec": duration,
        "start_offset_sec": start_offset,
    }


def _best_stable_subset_from_selection(
    source_selection: list[dict],
    reps: int,
) -> list[dict] | None:
    if reps <= 0 or len(source_selection) < reps:
        return None

    if len(source_selection) == reps:
        metrics = _series_selection_metrics(source_selection)
        if metrics and (metrics["stability_ratio"] is None or metrics["stability_ratio"] <= SERIES_MAX_STABILITY_RATIO):
            return list(source_selection)
        return None

    best_subset = None
    best_pace = None
    source_len = len(source_selection)

    if source_len <= 12:
        candidate_indexes = itertools.combinations(range(source_len), reps)
        for index_tuple in candidate_indexes:
            subset = [source_selection[idx] for idx in index_tuple]
            metrics = _series_selection_metrics(subset)
            if not metrics:
                continue
            stability = metrics["stability_ratio"]
            if stability is not None and stability > SERIES_MAX_STABILITY_RATIO:
                continue
            avg_pace = metrics["avg_pace_s_per_km"]
            if best_subset is None or avg_pace < best_pace:
                best_subset = subset
                best_pace = avg_pace
        return best_subset

    # Fallback rapide: on retire les segments les plus lents d'un set déjà stable.
    subset = sorted(source_selection, key=lambda seg: seg["pace_s_per_km"])[:reps]
    metrics = _series_selection_metrics(subset)
    if metrics and (metrics["stability_ratio"] is None or metrics["stability_ratio"] <= SERIES_MAX_STABILITY_RATIO):
        return subset

    return None


def _extract_series_from_segments(
    segments: list[dict],
    distance_m: float,
) -> dict[int, dict]:
    if not segments:
        return {}

    best_by_reps: dict[int, dict] = {}
    valid_selections: dict[int, list[dict]] = {}

    reps_list = [1] + list(SERIES_REPETITION_COUNTS)

    for reps in reps_list:
        selection = _select_best_segments_no_overlap(segments, reps)
        if not selection:
            continue

        metrics = _series_selection_metrics(selection)
        if not metrics:
            continue

        avg_pace = metrics["avg_pace_s_per_km"]
        stability = metrics["stability_ratio"]
        if stability is not None and stability > SERIES_MAX_STABILITY_RATIO:
            continue

        entry = {
            "distance_m": distance_m,
            "reps": reps,
            "avg_pace_s_per_km": avg_pace,
            "stability_ratio": stability,
            "duration_sec": metrics["duration_sec"],
            "start_offset_sec": metrics["start_offset_sec"],
        }
        best_by_reps[reps] = entry
        valid_selections[reps] = selection

    for reps in reps_list:
        if reps in best_by_reps:
            continue
        for larger_reps in sorted(valid_selections.keys()):
            if larger_reps <= reps:
                continue
            subset = _best_stable_subset_from_selection(valid_selections[larger_reps], reps)
            if not subset:
                continue
            metrics = _series_selection_metrics(subset)
            if not metrics:
                continue
            best_by_reps[reps] = {
                "distance_m": distance_m,
                "reps": reps,
                "avg_pace_s_per_km": metrics["avg_pace_s_per_km"],
                "stability_ratio": metrics["stability_ratio"],
                "duration_sec": metrics["duration_sec"],
                "start_offset_sec": metrics["start_offset_sec"],
            }
            break

    return best_by_reps


def _extract_activity_series_splits(db: Session, activity: models.Activity) -> list[dict]:
    stream = _load_distance_time_stream(db, activity.id)
    if not stream:
        return []

    total_distance = stream[-1][0]
    if total_distance < min(SERIES_DISTANCE_TARGETS_M):
        return []

    series_entries: list[dict] = []

    for distance_m in SERIES_DISTANCE_TARGETS_M:
        segments = _build_distance_segments(stream, distance_m)
        if not segments:
            continue

        series_by_reps = _extract_series_from_segments(segments, distance_m)
        for reps, data in series_by_reps.items():
            entry = data.copy()
            entry["activity_id"] = activity.id
            series_entries.append(entry)

    return series_entries


def _extract_activity_distance_efforts(db: Session, activity: models.Activity) -> dict[int, dict]:
    stream = _load_distance_time_stream(db, activity.id)
    if not stream:
        return {}
    return compute_best_distance_efforts_from_stream(stream, DIRECT_EFFORT_TARGETS_M)


def _update_runner_profile_series_splits(
    db: Session,
    *,
    activity: models.Activity,
    sport: str,
    month: dt.date,
):
    if sport != "run":
        return

    series_entries = _extract_activity_series_splits(db, activity)
    if not series_entries:
        return

    activity_date_iso = _isoformat(_safe_dt(activity.start_date))

    def _safe_avg(sum_val: float, dur: float) -> float | None:
        if dur <= 0:
            return None
        return sum_val / dur

    for entry in series_entries:
        duration = float(entry.get("duration_sec") or 0.0)
        avg_pace = float(entry.get("avg_pace_s_per_km") or 0.0)
        if duration <= 0 or avg_pace <= 0:
            continue

        distance_m = int(entry["distance_m"])
        reps = int(entry["reps"])

        distance_key = f"D{distance_m}"
        reps_key = f"R{reps}"

        rpm = _get_or_create_runner_profile_row(
            db,
            user_id=activity.user_id,
            sport=sport,
            month=month,
            metric_scope="series_splits",
            slope_band=distance_key,
            hr_zone=reps_key,
        )

        rpm.total_duration_sec = (rpm.total_duration_sec or 0.0) + duration
        rpm.total_distance_m = (rpm.total_distance_m or 0.0) + (distance_m * reps)
        rpm.total_points = int((rpm.total_points or 0) + reps)
        rpm.sum_pace_x_duration = (rpm.sum_pace_x_duration or 0.0) + (avg_pace * duration)
        rpm.pace_duration_sec = (rpm.pace_duration_sec or 0.0) + duration
        rpm.avg_pace_s_per_km = _safe_avg(rpm.sum_pace_x_duration or 0.0, rpm.pace_duration_sec or 0.0)

        extra = rpm.extra or {}
        extra["distance_m"] = distance_m
        extra["reps"] = reps
        extra["series_count"] = int(extra.get("series_count", 0)) + 1

        stability_samples = extra.get("stability_samples") or []
        if entry.get("stability_ratio") is not None:
            stability_samples.append(entry["stability_ratio"])
            stability_samples = stability_samples[-50:]
        extra["stability_samples"] = stability_samples

        samples = extra.get("samples") or []
        samples.append(
            {
                "activity_id": entry["activity_id"],
                "avg_pace_s_per_km": avg_pace,
                "duration_sec": duration,
                "start_offset_sec": entry.get("start_offset_sec"),
                "stability_ratio": entry.get("stability_ratio"),
                "date": activity_date_iso,
            }
        )
        samples = samples[-20:]
        extra["samples"] = samples

        best_series = extra.get("best_series")
        old_best = None
        if isinstance(best_series, dict):
            old_best = best_series.get("avg_pace_s_per_km")

        if not best_series or avg_pace < best_series.get("avg_pace_s_per_km", float("inf")):
            extra["best_series"] = {
                "avg_pace_s_per_km": avg_pace,
                "activity_id": entry["activity_id"],
                "duration_sec": duration,
                "start_offset_sec": entry.get("start_offset_sec"),
                "stability_ratio": entry.get("stability_ratio"),
                "date": activity_date_iso,
            }
            logger.info(
                "[RPM][series] Nouveau PB user_id=%s month=%s dist=%sm reps=%s pace_old=%s pace_new=%s activity_id=%s",
                activity.user_id,
                month,
                distance_m,
                reps,
                old_best,
                avg_pace,
                entry["activity_id"],
            )

        rpm.extra = extra


def _compute_recent_volume_metrics(
    db: Session,
    *,
    user_id: int,
    reference_date: dt.datetime,
) -> dict:
    ref = _safe_dt(reference_date)
    window_start = ref - dt.timedelta(days=VOLUME_WINDOW_DAYS)

    activities = (
        db.query(models.Activity)
        .filter(models.Activity.user_id == user_id)
        .filter(models.Activity.sport.in_(RUN_VOLUME_SPORTS))
        .filter(models.Activity.start_date >= window_start)
        .filter(models.Activity.start_date <= ref)
        .all()
    )

    if not activities:
        return {
            "weekly_volume_km": 0.0,
            "activities_count": 0,
            "long_run_km": None,
            "long_run_date": None,
        }

    total_km = 0.0
    activities_count = 0
    best_long_run = None

    for act in activities:
        if act.distance is None:
            continue
        km = float(act.distance) / 1000.0
        total_km += km
        activities_count += 1

        if best_long_run is None or km > best_long_run["distance_km"]:
            best_long_run = {
                "distance_km": km,
                "date": _isoformat(_safe_dt(act.start_date)),
            }

    weekly_volume_km = total_km / (VOLUME_WINDOW_DAYS / 7.0)

    if best_long_run and best_long_run["distance_km"] < LONG_RUN_THRESHOLD_KM:
        best_long_run = None

    return {
        "weekly_volume_km": weekly_volume_km,
        "activities_count": activities_count,
        "long_run": best_long_run,
        "window_days": VOLUME_WINDOW_DAYS,
    }


def _update_runner_profile_volume_weekly(
    db: Session,
    *,
    activity: models.Activity,
    sport: str,
    month: dt.date,
):
    if sport not in RUN_VOLUME_SPORTS:
        return

    metrics = _compute_recent_volume_metrics(
        db,
        user_id=activity.user_id,
        reference_date=_safe_dt(activity.start_date),
    )

    target_sport = "run"
    rpm = _get_or_create_runner_profile_row(
        db,
        user_id=activity.user_id,
        sport=target_sport,
        month=month,
        metric_scope="volume_weekly",
    )

    weekly_km = metrics.get("weekly_volume_km") or 0.0
    rpm.total_distance_m = weekly_km * 1000.0
    rpm.total_points = metrics.get("activities_count") or 0

    extra = rpm.extra or {}
    extra.update(metrics)
    rpm.extra = extra


def _update_runner_profile_ascent_windows(
    db: Session,
    *,
    activity: models.Activity,
    sport: str,
    month: dt.date,
):
    windows = compute_best_dplus_windows(
        db,
        user_id=activity.user_id,
        sport=sport,
        activity_ids=[activity.id],
    )
    if not windows:
        return

    for win in windows:
        gain = win.get("gain_m") or 0.0
        window_id = win.get("window_id")
        if not window_id or gain <= 0:
            continue

        rpm = _get_or_create_runner_profile_row(
            db,
            user_id=activity.user_id,
            sport=sport,
            month=month,
            metric_scope="ascent_window",
            window_label=window_id,
        )

        current_gain = rpm.dplus_total_m or 0.0
        if gain <= current_gain:
            continue

        rpm.dplus_total_m = gain
        rpm.dminus_total_m = win.get("loss_m") or 0.0
        rpm.total_duration_sec = win.get("duration_sec") or 0.0
        rpm.total_distance_m = (win.get("distance_km") or 0.0) * 1000.0
        rpm.avg_vam_m_per_h = win.get("gain_per_hour")

        extra = rpm.extra or {}
        extra.update(
            {
                "label": win.get("label"),
                "activity_id": win.get("activity_id") or activity.id,
                "activity_name": win.get("activity_name") or activity.name,
                "start_datetime": _isoformat(win.get("start_datetime")),
                "end_datetime": _isoformat(win.get("end_datetime")),
                "start_offset_sec": win.get("start_offset_sec"),
                "end_offset_sec": win.get("end_offset_sec"),
            }
        )
        rpm.extra = extra


def _get_activity_zone_mix(db: Session, activity_id: int) -> dict[str, float]:
    rows = (
        db.query(
            models.ActivityZoneSlopeAgg.hr_zone,
            func.sum(models.ActivityZoneSlopeAgg.duration_sec),
        )
        .filter(models.ActivityZoneSlopeAgg.activity_id == activity_id)
        .group_by(models.ActivityZoneSlopeAgg.hr_zone)
        .all()
    )
    return {
        row[0]: float(row[1] or 0.0)
        for row in rows
        if row[0]
    }


def _classify_activity_profile_cache(zone_durations: dict[str, float]) -> str | None:
    total = sum(zone_durations.values())
    if total <= 0:
        return None

    z1 = zone_durations.get("Zone 1", 0.0)
    z2 = zone_durations.get("Zone 2", 0.0)
    z3 = zone_durations.get("Zone 3", 0.0)
    z4 = zone_durations.get("Zone 4", 0.0)
    z5 = zone_durations.get("Zone 5", 0.0)

    z5_ratio = z5 / total if total else 0.0
    if z5_ratio >= 0.12 or z5 >= 600:
        return "fractionne"

    threshold_ratio = (z3 + z4) / total if total else 0.0
    if threshold_ratio >= 0.5:
        return "seuil"

    endurance_ratio = (z1 + z2 + z3) / total if total else 0.0
    if endurance_ratio >= 0.45:
        return "endurance"

    return "seuil"


def _update_runner_profile_glucose_activity(
    db: Session,
    *,
    activity: models.Activity,
    sport: str,
    month: dt.date,
    stats: dict | None,
):
    if not stats:
        return

    avg = stats.get("avg")
    if avg is None:
        return

    rpm = _get_or_create_runner_profile_row(
        db,
        user_id=activity.user_id,
        sport=sport,
        month=month,
        metric_scope="glucose_activity",
    )

    zone_mix = _get_activity_zone_mix(db, activity.id)
    profile_key = _classify_activity_profile_cache(zone_mix)

    entry = {
        "activity_id": activity.id,
        "name": activity.name,
        "start_mgdl": stats.get("start_mgdl"),
        "end_mgdl": stats.get("end_mgdl"),
        "avg_mgdl": avg,
        "tir_percent": stats.get("pct_in_range"),
        "metrics_version": stats.get("version"), "observed_seconds": stats.get("observed_seconds"),
        "coverage_percent": stats.get("coverage_percent"), "low_seconds": stats.get("low_seconds"),
        "high_seconds": stats.get("high_seconds"), "variability_pct": stats.get("variability_pct"),
        "profile": profile_key,
        "start_ts": _isoformat(_safe_dt(activity.start_date)),
        "distance_km": (activity.distance or 0.0) / 1000.0 if activity.distance else None,
        "elevation_gain_m": float(activity.total_elevation_gain) if activity.total_elevation_gain is not None else None,
        "duration_sec": activity.elapsed_time,
    }

    extra = rpm.extra or {}
    activities = extra.get("activities") or []
    activities.append(entry)
    if len(activities) > 100:
        activities = activities[-100:]
    extra["activities"] = activities

    profile_stats = extra.get("profile_stats") or {
        "endurance": {"sum_avg_mgdl": 0.0, "count": 0},
        "seuil": {"sum_avg_mgdl": 0.0, "count": 0},
        "fractionne": {"sum_avg_mgdl": 0.0, "count": 0},
    }
    if profile_key in profile_stats and avg is not None:
        profile_stats[profile_key]["sum_avg_mgdl"] += float(avg)
        profile_stats[profile_key]["count"] += 1
    extra["profile_stats"] = profile_stats

    rpm.extra = extra
    rpm.total_duration_sec = (rpm.total_duration_sec or 0.0) + float(activity.elapsed_time or 0.0)


def update_runner_profile_monthly_from_activity(
    db: Session,
    *,
    activity: models.Activity,
    stats: dict | None = None,
    commit: bool = True,
) -> None:
    if not activity or not activity.start_date:
        return

    month = _month_floor_date(_safe_dt(activity.start_date))
    if month is None:
        return

    sport = activity.sport or normalize_activity_type(activity.activity_type)
    if not sport:
        sport = "run"
    sport = canonicalize_sport_label(sport)

    logger.info(
        "[RPM] Maj profils mensuels user_id=%s activity_id=%s sport=%s month=%s",
        activity.user_id, activity.id, sport, month,
    )

    previous_groups = _activity_contribution_months(db, activity.user_id, activity.strava_activity_id)
    if db.query(models.RunnerProfileActivityExclusion.id).filter_by(
        user_id=activity.user_id, strava_activity_id=activity.strava_activity_id,
    ).first() and previous_groups != {(sport, month)}:
        raise ValueError("Réintègre la sortie avant de modifier son sport ou son mois.")
    _archive_month_state(
        db, activity.user_id, sport, month, new_activity_id=activity.strava_activity_id,
    )
    rebuild_activity_contributions(
        db,
        activity=activity,
        stats=stats,
    )
    rebuild_runner_profile_month_from_contributions(
        db,
        user_id=activity.user_id,
        sport=sport,
        month=month,
    )
    # A corrected activity date or sport must also invalidate its previous cache.
    for previous_sport, previous_month in previous_groups - {(sport, month)}:
        rebuild_runner_profile_month_from_contributions(
            db, user_id=activity.user_id, sport=previous_sport, month=previous_month,
        )
    _rebuild_following_volume_months(db, activity.user_id, previous_groups | {(sport, month)})
    if commit:
        db.commit()
    logger.info(
        "[RPM] Maj profils mensuels OK user_id=%s activity_id=%s sport=%s month=%s",
        activity.user_id, activity.id, sport, month,
    )


def get_cached_glucose_activity_summary(
    db: Session, *, user_id: int, sport: str = "run", limit: int = 20,
    date_from: dt.datetime | None = None, date_to: dt.datetime | None = None,
) -> dict | None:
    sport = canonicalize_sport_label(sport)
    query = db.query(models.RunnerProfileActivityContribution).filter(
        models.RunnerProfileActivityContribution.user_id == user_id,
        sport_column_condition(models.RunnerProfileActivityContribution.sport, sport),
        models.RunnerProfileActivityContribution.metric_scope == "glucose_activity",
    )
    if date_from:
        query = query.filter(models.RunnerProfileActivityContribution.activity_start_date >= date_from)
    if date_to:
        query = query.filter(models.RunnerProfileActivityContribution.activity_start_date < date_to)
    activities = []
    for row in query.order_by(models.RunnerProfileActivityContribution.activity_start_date.desc()).all():
        entry = dict(row.extra or {})
        # Contributions wrap the original summary under activity in some archives.
        if isinstance(entry.get("activity"), dict):
            entry = dict(entry["activity"])
        if not entry.get("start_ts"):
            entry["start_ts"] = row.activity_start_date
        entry["start_ts"] = _parse_iso_datetime(entry["start_ts"]) if isinstance(entry["start_ts"], str) else entry["start_ts"]
        if entry.get("metrics_version") != "duration-v2":
            entry["tir_percent"] = None
            entry["observed_seconds"] = 0
        activities.append(entry)
    profile_stats = {key: {"sum_avg_mgdl": 0., "count": 0, "observed_seconds": 0., "weighted_sum": 0.} for key in ("endurance", "seuil", "fractionne")}
    for entry in activities:
        key = entry.get("profile")
        if key in profile_stats and entry.get("avg_mgdl") is not None and (entry.get("observed_seconds") or 0)>0:
            profile_stats[key]["sum_avg_mgdl"] += entry["avg_mgdl"]
            profile_stats[key]["count"] += 1
            observed=entry.get("observed_seconds") or 0
            profile_stats[key]["observed_seconds"] += observed
            profile_stats[key]["weighted_sum"] += entry["avg_mgdl"]*observed
    return {"activities": activities[:limit], "all_activities": activities, "profile_stats": profile_stats}


def get_cached_distance_efforts(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
    declared_running_only: bool = False,
) -> dict[int, dict]:
    sport = canonicalize_sport_label(sport)
    q = (
        db.query(models.RunnerProfileActivityContribution)
        .filter(
            models.RunnerProfileActivityContribution.user_id == user_id,
            sport_column_condition(models.RunnerProfileActivityContribution.sport, sport),
            models.RunnerProfileActivityContribution.metric_scope == "distance_effort",
            sport_activity_included(models.RunnerProfileActivityContribution.user_id, models.RunnerProfileActivityContribution.strava_activity_id),
        )
    )

    if declared_running_only:
        q = q.filter(_declared_running_effort(models.RunnerProfileActivityContribution))
    if date_from is not None:
        date_from = _safe_dt(date_from)
        if date_from is not None:
            q = q.filter(models.RunnerProfileActivityContribution.activity_start_date >= date_from)

    if date_to is not None:
        date_to = _safe_dt(date_to)
        if date_to is not None:
            q = q.filter(models.RunnerProfileActivityContribution.activity_start_date < date_to)

    best_by_distance: dict[int, dict] = {}
    for row in q.all():
        distance_m = None
        if row.window_label and row.window_label.startswith("D"):
            try:
                distance_m = int(row.window_label[1:])
            except ValueError:
                distance_m = None
        if distance_m is None:
            extra = row.extra if isinstance(row.extra, dict) else {}
            try:
                distance_m = int(extra.get("distance_m") or 0)
            except (TypeError, ValueError):
                distance_m = None
        if not distance_m:
            continue

        pace_val = float(row.avg_pace_s_per_km or 0.0)
        if pace_val <= 0:
            continue

        current = best_by_distance.get(distance_m)
        if current is None or pace_val < current.get("pace_s_per_km", float("inf")):
            extra = row.extra if isinstance(row.extra, dict) else {}
            best_by_distance[distance_m] = {
                "distance_m": distance_m,
                "pace_s_per_km": pace_val,
                "pace_str": _format_pace_label(pace_val),
                "duration_sec": float(row.total_duration_sec or 0.0),
                "speed_kmh": extra.get("speed_kmh"),
                "activity_id": extra.get("activity_id"),
                "date": _parse_iso_datetime(extra.get("date")) or row.activity_start_date,
            }

    return best_by_distance


def delete_activity_live_data(
    db: Session,
    *,
    activity: models.Activity,
    rebuild_month_cache: bool,
) -> None:
    if activity is None:
        return

    if rebuild_month_cache:
        lock_runner_archive(db, activity.user_id)
    month = _month_floor_date(_safe_dt(activity.start_date))
    sport = canonicalize_sport_label(activity.sport or normalize_activity_type(activity.activity_type))
    strava_activity_id = int(activity.strava_activity_id)

    archive_activity_vam_peaks(db, activity)
    db.query(models.UserVamPR).filter(
        models.UserVamPR.user_id == activity.user_id,
        models.UserVamPR.activity_id == activity.id,
    ).update({"activity_id": None, "source_strava_activity_id": strava_activity_id}, synchronize_session=False)

    db.query(models.ActivityStreamPoint).filter(
        models.ActivityStreamPoint.activity_id == activity.id
    ).delete()
    db.query(models.ActivityZoneSlopeAgg).filter(
        models.ActivityZoneSlopeAgg.activity_id == activity.id
    ).delete()
    db.query(models.ActivityVamPeak).filter(
        models.ActivityVamPeak.activity_id == activity.id
    ).delete()
    db.delete(activity)
    db.flush()

    if rebuild_month_cache:
        remove_archived_activity_contributions(
            db,
            user_id=activity.user_id,
            strava_activity_id=strava_activity_id,
            live_activity=activity,
        )
    if rebuild_month_cache and month is not None:
        month_start, month_end = _month_bounds(month)
        remaining_activities = (
            db.query(models.Activity)
            .filter(
                models.Activity.user_id == activity.user_id,
                sport_column_condition(models.Activity.sport, sport),
                models.Activity.start_date >= month_start,
                models.Activity.start_date < month_end,
            )
            .all()
        )
        for remaining in remaining_activities:
            ensure_activity_contributions(db, activity=remaining)
        rebuild_runner_profile_month_from_contributions(
            db,
            user_id=activity.user_id,
            sport=sport,
            month=month,
        )
        _rebuild_following_volume_months(db, activity.user_id, {(sport, month)})


def purge_old_user_activities(
    db: Session,
    *,
    user_id: int,
    now: dt.datetime | None = None,
    retention_days: int = ACTIVITY_RETENTION_DAYS,
) -> int:
    ref = _safe_dt(now) or dt.datetime.now(dt.timezone.utc)
    cutoff = ref - dt.timedelta(days=retention_days)
    eligible = (
        db.query(models.Activity)
        .filter(
            models.Activity.user_id == user_id,
            or_(
                # Activités synchronisées depuis Strava : rétention relative à
                # la date de l'activité, comme historiquement.
                and_(
                    models.Activity.strava_activity_id > 0,
                    models.Activity.start_date.isnot(None),
                    models.Activity.start_date < cutoff,
                ),
                # Imports GPX/FIT : assez longtemps pour alimenter les calculs
                # du profil, puis suppression 14 jours après leur import.
                and_(
                    models.Activity.strava_activity_id < 0,
                    models.Activity.created_at.isnot(None),
                    models.Activity.created_at < cutoff,
                ),
            ),
        )
        .order_by(models.Activity.start_date.asc())
    )
    if eligible.first() is None:
        return 0
    lock_runner_archive(db, user_id)
    old_activities = eligible.populate_existing().all()

    purged = 0
    new_cache_months: set[tuple[str, dt.date]] = set()
    for activity in old_activities:
        month = _month_floor_date(_safe_dt(activity.start_date))
        sport = canonicalize_sport_label(activity.sport or normalize_activity_type(activity.activity_type))
        if month is None or not activity.strava_activity_id:
            logger.warning("[RETENTION] Activité sans date ou identifiant, conservée id=%s", activity.id)
            continue
        has_cache = db.query(models.RunnerProfileMonthly.id).filter(
            models.RunnerProfileMonthly.user_id == user_id,
            sport_column_condition(models.RunnerProfileMonthly.sport, sport),
            models.RunnerProfileMonthly.year_month == month,
        ).first() is not None
        has_contributions = db.query(models.RunnerProfileActivityContribution.id).filter_by(
            user_id=user_id, strava_activity_id=activity.strava_activity_id,
        ).first() is not None
        if has_cache and not has_contributions:
            logger.warning(
                "[RETENTION] Archive absente dans un mois historique, activité conservée id=%s",
                activity.id,
            )
            continue
        if not ensure_activity_contributions(db, activity=activity):
            continue
        if not has_cache:
            new_cache_months.add((sport, month))
        delete_activity_live_data(
            db,
            activity=activity,
            rebuild_month_cache=False,
        )
        purged += 1

    for sport, month in sorted(new_cache_months, key=lambda item: (item[1], item[0])):
        month_start, month_end = _month_bounds(month)
        remaining_activities = db.query(models.Activity).filter(
            models.Activity.user_id == user_id,
            sport_column_condition(models.Activity.sport, sport),
            models.Activity.start_date >= month_start,
            models.Activity.start_date < month_end,
        ).all()
        for activity in remaining_activities:
            ensure_activity_contributions(db, activity=activity)
        rebuild_runner_profile_month_from_contributions(
            db,
            user_id=user_id,
            sport=sport,
            month=month,
        )

    db.commit()
    return purged


def purge_old_activities_for_all_users(
    db: Session,
    *,
    now: dt.datetime | None = None,
    retention_days: int = ACTIVITY_RETENTION_DAYS,
) -> dict[int, int]:
    user_ids = [
        int(row[0])
        for row in (
            db.query(models.Activity.user_id)
            .filter(models.Activity.user_id.isnot(None))
            .distinct()
            .all()
        )
        if row and row[0] is not None
    ]

    purged_by_user: dict[int, int] = {}
    for user_id in user_ids:
        purged = purge_old_user_activities(
            db,
            user_id=user_id,
            now=now,
            retention_days=retention_days,
        )
        if purged:
            purged_by_user[user_id] = purged

    return purged_by_user


#---------------------------------------------------------------------------
def compute_best_dplus_windows(
    db: Session,
    *,
    user_id: int,
    sport: str = "run",
    date_from: dt.datetime | None = None,
    date_to: dt.datetime | None = None,
    activity_ids: list[int] | None = None,
) -> list[dict]:
    """Retourne le meilleur D+ cumulé sur des fenêtres glissantes (1h,2h,5h,10h,24h)."""
    sport = canonicalize_sport_label(sport)

    window_defs = [
        {"id": "1m", "label": "1 min", "seconds": 60},
        {"id": "5m", "label": "5 min", "seconds": 5 * 60},
        {"id": "15m", "label": "15 min", "seconds": 15 * 60},
        {"id": "30m", "label": "30 min", "seconds": 30 * 60},
        {"id": "1h", "label": "1 h", "seconds": 3600},
        {"id": "2h", "label": "2 h", "seconds": 7200},
        {"id": "5h", "label": "5 h", "seconds": 5 * 3600},
        {"id": "10h", "label": "10 h", "seconds": 10 * 3600},
        {"id": "24h", "label": "24 h", "seconds": 24 * 3600},
    ]

    # Prépare les placeholders de résultat
    results = {
        w["id"]: {
            "window_id": w["id"],
            "label": w["label"],
            "seconds": w["seconds"],
            "gain_m": 0.0,
            "activity": None,
            "start_offset_sec": None,
            "end_offset_sec": None,
            "duration_sec": None,
            "loss_m": 0.0,
            "distance_m": 0.0,
        }
        for w in window_defs
    }

    activities_q = db.query(models.Activity).filter(
        models.Activity.user_id == user_id,
        sport_column_condition(models.Activity.sport, sport),
    )

    if activity_ids:
        activities_q = activities_q.filter(models.Activity.id.in_(activity_ids))
    else:
        activities_q = activities_q.filter(sport_activity_included(models.Activity.user_id, models.Activity.strava_activity_id))
        if date_from is not None:
            if date_from.tzinfo is not None:
                date_from = date_from.astimezone(dt.timezone.utc).replace(tzinfo=None)
            activities_q = activities_q.filter(models.Activity.start_date >= date_from)

        if date_to is not None:
            if date_to.tzinfo is not None:
                date_to = date_to.astimezone(dt.timezone.utc).replace(tzinfo=None)
            activities_q = activities_q.filter(models.Activity.start_date < date_to)

    activities = activities_q.order_by(models.Activity.start_date.desc()).all()
    if not activities:
        return list(results.values())

    for activity in activities:
        points = (
            db.query(models.ActivityStreamPoint)
            .filter(models.ActivityStreamPoint.activity_id == activity.id)
            .order_by(models.ActivityStreamPoint.idx.asc())
            .all()
        )

        if not points or len(points) < 2:
            continue

        segments = []
        segment = []
        for point in points:
            has_values = point.elapsed_time is not None and point.altitude is not None and point.distance is not None
            if not has_values:
                if segment:
                    segments.append(segment)
                    segment = []
                continue
            if segment and not is_valid_activity_stream_interval(segment[-1], point, running=sport == "run"):
                segments.append(segment)
                segment = []
            segment.append(point)
        if segment:
            segments.append(segment)

        for segment in segments:
            if len(segment) < 2:
                continue
            times = [float(p.elapsed_time) for p in segment]
            gains, losses, distances = [0.0], [0.0], [0.0]
            for previous, point in zip(segment, segment[1:]):
                delta = float(point.altitude) - float(previous.altitude)
                gains.append(gains[-1] + max(delta, 0.0))
                losses.append(losses[-1] + max(-delta, 0.0))
                distances.append(distances[-1] + max(float(point.distance) - float(previous.distance), 0.0))

            for win in window_defs:
                win_res = results[win["id"]]
                win_sec = win["seconds"]
                for idx, end_time in enumerate(times):
                    start_time = end_time - win_sec
                    if start_time < times[0]:
                        continue
                    left = bisect.bisect_right(times, start_time, 0, idx + 1) - 1
                    if left == idx:
                        continue
                    ratio = (start_time - times[left]) / (times[left + 1] - times[left])
                    def interpolate(values):
                        return values[left] + ratio * (values[left + 1] - values[left])
                    gain = gains[idx] - interpolate(gains)
                    if gain > win_res["gain_m"]:
                        win_res.update({
                            "gain_m": gain,
                            "loss_m": losses[idx] - interpolate(losses),
                            "distance_m": distances[idx] - interpolate(distances),
                            "activity": activity,
                            "start_offset_sec": start_time,
                            "end_offset_sec": end_time,
                            "duration_sec": win_sec,
                        })

    formatted = []
    for win in window_defs:
        res = results[win["id"]]
        activity = res["activity"]
        if activity and res["duration_sec"]:
            start_dt = activity.start_date
            if start_dt is not None:
                start_dt = _safe_dt(start_dt)
            start_point = start_dt + dt.timedelta(seconds=res["start_offset_sec"]) if (start_dt and res["start_offset_sec"] is not None) else None
            end_point = start_dt + dt.timedelta(seconds=res["end_offset_sec"]) if (start_dt and res["end_offset_sec"] is not None) else None
            gain_per_hour = res["gain_m"] * 3600.0 / max(res["duration_sec"], 1.0)
            formatted.append(
                {
                    "window_id": res["window_id"],
                    "label": res["label"],
                    "seconds": res["seconds"],
                    "gain_m": res["gain_m"],
                    "loss_m": res.get("loss_m") or 0.0,
                    "distance_km": (res.get("distance_m") or 0.0) / 1000.0,
                    "activity_id": activity.id,
                    "activity_name": activity.name,
                    "activity_date": activity.start_date,
                    "start_datetime": start_point,
                    "end_datetime": end_point,
                    "duration_sec": res["duration_sec"],
                    "gain_per_hour": gain_per_hour,
                }
            )
        else:
            formatted.append(
                {
                    "window_id": res["window_id"],
                    "label": res["label"],
                    "seconds": res["seconds"],
                    "gain_m": 0.0,
                    "loss_m": 0.0,
                    "distance_km": 0.0,
                    "activity_id": None,
                    "activity_name": None,
                    "activity_date": None,
                    "start_datetime": None,
                    "end_datetime": None,
                    "duration_sec": None,
                    "gain_per_hour": None,
                }
            )

    return formatted


#---------------------------------------------------------------------------
