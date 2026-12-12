"""Formatting and time-aligned observations for Strava descriptions."""
import math

from .glucose_metrics import summarize
from .logic import _build_bar

REPORT_START = "━━ RUNNING DATA REPORT ━━"
REPORT_END = "━━ FIN DATA REPORT ━━"


def glucose_report(samples, start, end, times, heart_rates, grades, max_hr):
    metrics = summarize(samples, start, end)
    if not metrics["available"] or metrics["observed_seconds"] < 300:
        return ""
    if (metrics["coverage_percent"] or 0) < 50:
        return ""
    lines = [
        f"🔬 Glycémie · moyenne {round(metrics['avg'])} mg/dL",
        f"{_build_bar(metrics['pct_hypo'], metrics['pct_in_range'], metrics['pct_hyper'])} "
        f"{round(metrics['pct_in_range'])} % entre 70–180 mg/dL (temps observé)",
    ]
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
