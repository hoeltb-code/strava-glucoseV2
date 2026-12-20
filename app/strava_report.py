"""Formatting and time-aligned observations for Strava descriptions."""
import math

from .glucose_metrics import reconstructed_summary
from .logic import _build_bar

REPORT_START = "━━ RUNNING DATA REPORT ━━"
REPORT_END = "━━ FIN DATA REPORT ━━"


def glucose_report_omission_reason(metrics):
    """Share publication requirements with collection/retry decisions."""
    if metrics["duration_seconds"] < 300:
        return "glucose_activity_too_short"
    if not metrics["available"]:
        return "glucose_no_observations"
    if metrics["observed_seconds"] < 300:
        return "glucose_insufficient_observations"
    if (metrics["coverage_percent"] or 0) < 50:
        return "glucose_insufficient_coverage"
    return None


def glucose_report(samples, start, end, times, heart_rates, grades, max_hr, *, metrics=None):
    metrics = metrics if metrics is not None else reconstructed_summary(samples, start, end)
    if glucose_report_omission_reason(metrics):
        return ""
    lines = [
        f"🔬 Glycémie{' estimée' if metrics.get('estimated') else ''} · moyenne {round(metrics['avg'])} mg/dL",
        f"{_build_bar(metrics['pct_hypo'], metrics['pct_in_range'], metrics['pct_hyper'])} "
        f"{round(metrics['pct_in_range'])} % entre 70–180 mg/dL "
        f"({'courbe reconstituée' if metrics.get('estimated') else 'temps observé'})",
    ]
    if metrics.get("estimated"):
        lines.append("Valeurs intermédiaires estimées entre les mesures du capteur.")
    if (metrics["coverage_percent"] or 0) < 90:
        lines.append("Données glycémiques partielles.")

    buckets = {}
    origin = start.timestamp()
    intervals = metrics["intervals"]
    j = 0
    for i in range(len(times) - 1):
        try:
            a, b = float(times[i]), float(times[i + 1])
        except (TypeError, ValueError):
            continue
        if not math.isfinite(a) or not math.isfinite(b) or not 0 < b - a <= 30:
            continue
        a += origin
        b += origin
        while j < len(intervals) and intervals[j]["end"] <= a:
            j += 1
        labels = []
        if max_hr and i < len(heart_rates):
            try:
                ratio = float(heart_rates[i]) / float(max_hr)
                if math.isfinite(ratio) and 0.1 <= ratio <= 1.2:
                    zone = 1 + sum(ratio >= threshold for threshold in (.6, .7, .8, .9))
                    labels.append(("cardio", f"Z{zone}"))
            except (TypeError, ValueError, ZeroDivisionError):
                pass
        if i < len(grades):
            try:
                grade = float(grades[i])
                if math.isfinite(grade) and -45 <= grade <= 45:
                    labels.append(("terrain", "montée" if grade >= 5 else "descente" if grade <= -5 else "roulant"))
            except (TypeError, ValueError):
                pass
        k = j
        while k < len(intervals) and intervals[k]["start"] < b:
            overlap = max(0, min(b, intervals[k]["end"]) - max(a, intervals[k]["start"]))
            for label in labels:
                total, duration = buckets.get(label, (0.0, 0.0))
                buckets[label] = (total + intervals[k]["mgdl"] * overlap, duration + overlap)
            k += 1
    for category, title in (("cardio", "Cardio"), ("terrain", "Terrain")):
        parts = [
            f"{name} {round(total / duration)} mg/dL"
            for (kind, name), (total, duration) in buckets.items()
            if kind == category and duration >= 300
        ]
        if parts:
            lines.append(f"↔ {title} × glycémie : " + " · ".join(parts))
    return "\n".join(lines)
