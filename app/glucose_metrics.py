"""Native CGM metrics and explicitly estimated continuous reconstructions."""
import datetime as dt
import bisect
import math
import statistics

LOW, HIGH = 70., 180.
VERSION = "duration-v2"
# Permit ordinary timestamp jitter at a 15-minute native cadence, while
# rejecting a missing 15-minute measurement (a gap of 30 minutes).
MAX_SAMPLE_GAP_SECONDS = 22.5 * 60


def timestamp(value):
    if isinstance(value, dt.datetime):
        return (value if value.tzinfo else value.replace(tzinfo=dt.timezone.utc)).timestamp()
    if isinstance(value, str):
        try:
            return timestamp(dt.datetime.fromisoformat(value.replace("Z", "+00:00")))
        except ValueError:
            return None
    if isinstance(value, (float, int)) and math.isfinite(value):
        return float(value)
    return None


def zone_index(value):
    return 0 if value < LOW else 1 if value < 100 else 2 if value < 140 else 3 if value <= HIGH else 4


def summarize(samples, start=None, end=None, max_gap_seconds=None):
    unique = {}
    for sample in samples or []:
        t = timestamp(sample.get("ts"))
        value = sample.get("mgdl")
        if t is not None and isinstance(value, (int, float)) and math.isfinite(value) and value > 0:
            unique[t] = float(value)
    points = sorted(unique.items())
    lower, upper = timestamp(start), timestamp(end)
    if lower is None and points:
        lower = points[0][0]
    if upper is None and points:
        upper = points[-1][0]
    window = max(0., upper - lower) if lower is not None and upper is not None else 0.
    gaps = [b[0]-a[0] for a,b in zip(points, points[1:]) if b[0] > a[0]]
    # Policy, not a medical threshold: 1.5 × typical sampling period, bounded.
    max_gap = max_gap_seconds if max_gap_seconds is not None else max(90., min(MAX_SAMPLE_GAP_SECONDS, statistics.median(gaps)*1.5 if gaps else 90.))
    intervals = []
    seconds = [0.] * 5
    weighted = squared = covered = 0.
    for (t0, value), (t1, _) in zip(points, points[1:]):
        if t1-t0 > max_gap:
            continue
        a, b = max(t0, lower), min(t1, upper)
        if b <= a:
            continue
        duration = b-a
        seconds[zone_index(value)] += duration
        weighted += value * duration
        squared += value**2 * duration
        covered += duration
        intervals.append({"start": a, "end": b, "mgdl": value, "zone": zone_index(value)})
    values = [(t,v) for t,v in points if lower <= t <= upper] if points and lower is not None and upper is not None else []
    average = weighted / covered if covered else None
    variance = max(0., squared/covered-average**2) if covered else None
    return {"available": covered > 0, "avg": average,
            "min": min((v for _,v in values), default=None), "max": max((v for _,v in values), default=None),
            "start_mgdl": values[0][1] if values else None, "end_mgdl": values[-1][1] if values else None,
            "observed_seconds": covered, "missing_seconds": max(0., window-covered), "duration_seconds": window,
            "coverage_percent": covered/window*100 if window else None,
            "pct_in_range": sum(seconds[1:4])/covered*100 if covered else None,
            "pct_hypo": seconds[0]/covered*100 if covered else None,
            "pct_hyper": seconds[4]/covered*100 if covered else None,
            "low_seconds": seconds[0], "high_seconds": seconds[4], "zone_seconds": seconds,
            "variability_pct": math.sqrt(variance)/average*100 if average else None,
            "n": len(values), "max_gap_seconds": max_gap, "intervals": intervals, "version": VERSION}


def reconstructed_curve(samples, start=None, end=None, *, step_seconds=30, max_points=10000):
    """Continuous estimated curve; original measurements remain unchanged.

    Monotone cubic Hermite slopes follow the neighboring measurements without
    overshooting them. With only two measurements, smoothstep supplies an
    explicitly assumed curved transition. Never extrapolate beyond the data.
    """
    if not math.isfinite(step_seconds) or step_seconds <= 0 or max_points < 2:
        raise ValueError("A positive sampling step and at least two points are required")
    unique = {}
    estimated_inputs = {}
    for sample in samples or []:
        t, value = timestamp(sample.get("ts")), sample.get("mgdl")
        if t is not None and isinstance(value, (int, float)) and math.isfinite(value) and value > 0:
            unique[t] = float(value)
            estimated_inputs[t] = bool(sample.get("estimated", False))
    points = sorted(unique.items())
    if not points:
        return []
    lower, upper = timestamp(start), timestamp(end)
    lower = max(points[0][0], lower) if lower is not None else points[0][0]
    upper = min(points[-1][0], upper) if upper is not None else points[-1][0]
    if upper < lower:
        return []
    xs, ys = [p[0] for p in points], [p[1] for p in points]
    if len(points) == 1:
        return [{"x": xs[0], "y": ys[0], "estimated": estimated_inputs[xs[0]], "gap_filled": False}]
    widths = [b - a for a, b in zip(xs, xs[1:])]
    slopes = [(b - a) / h for a, b, h in zip(ys, ys[1:], widths)]
    derivatives = [0.] * len(points)
    for i in range(1, len(points) - 1):
        left, right = slopes[i - 1], slopes[i]
        if left * right > 0:
            w1, w2 = 2 * widths[i] + widths[i - 1], widths[i] + 2 * widths[i - 1]
            derivatives[i] = (w1 + w2) / (w1 / left + w2 / right)

    def endpoint(h0, h1, d0, d1):
        value = ((2 * h0 + h1) * d0 - h0 * d1) / (h0 + h1)
        if value * d0 <= 0:
            return 0.
        if d0 * d1 <= 0 and abs(value) > 3 * abs(d0):
            return 3 * d0
        return value

    if len(points) > 2:
        derivatives[0] = endpoint(widths[0], widths[1], slopes[0], slopes[1])
        derivatives[-1] = endpoint(widths[-1], widths[-2], slopes[-1], slopes[-2])
    # Retain exact recorded timestamps alongside a bounded regular grid.
    step = max(step_seconds, (upper - lower) / (max_points - 1))
    targets = {lower, upper}
    targets.update(t for t in xs if lower <= t <= upper)
    targets.update(lower + i * step for i in range(1, math.ceil((upper - lower) / step)))
    native_gap_limit = max(90., min(MAX_SAMPLE_GAP_SECONDS, statistics.median(widths) * 1.5))
    result = []
    for t in sorted(targets):
        pos = bisect.bisect_left(xs, t)
        if pos < len(xs) and xs[pos] == t:
            result.append({"x": t, "y": ys[pos], "estimated": estimated_inputs[t], "gap_filled": False})
            continue
        i = pos - 1
        u, h = (t - xs[i]) / widths[i], widths[i]
        value = ((2 * u**3 - 3 * u**2 + 1) * ys[i]
                 + (u**3 - 2 * u**2 + u) * h * derivatives[i]
                 + (-2 * u**3 + 3 * u**2) * ys[i + 1]
                 + (u**3 - u**2) * h * derivatives[i + 1])
        value = min(max(value, min(ys[i], ys[i + 1])), max(ys[i], ys[i + 1]))
        result.append({"x": t, "y": value, "estimated": True,
                       "gap_filled": h > native_gap_limit})
    return result


def reconstructed_summary(samples, start=None, end=None):
    """Estimated metrics are separate from the sensor's measured coverage."""
    samples = list(samples or [])
    measured = summarize(samples, start, end)
    curve = reconstructed_curve(samples, start, end)
    # Integrate the reconstructed polyline with trapezoids, splitting at zone
    # boundaries. A rising curve is not treated as a series of left-value steps.
    model_samples = []
    squared_integral = 0.
    for a, b in zip(curve, curve[1:]):
        cuts = [0., 1.]
        if b["y"] != a["y"]:
            cuts.extend((threshold - a["y"]) / (b["y"] - a["y"])
                        for threshold in (70., 100., 140., 180.)
                        if min(a["y"], b["y"]) < threshold < max(a["y"], b["y"]))
        cuts.sort()
        for lo, hi in zip(cuts, cuts[1:]):
            left, right = a["y"] + lo * (b["y"] - a["y"]), a["y"] + hi * (b["y"] - a["y"])
            model_samples.append({"ts": a["x"] + lo * (b["x"] - a["x"]), "mgdl": (left + right) / 2})
            duration = (hi - lo) * (b["x"] - a["x"])
            squared_integral += duration * (left * left + left * right + right * right) / 3
    if curve:
        model_samples.append({"ts": curve[-1]["x"], "mgdl": curve[-1]["y"]})
    metrics = summarize(model_samples, start, end, max_gap_seconds=math.inf)
    if curve:
        metrics.update(min=min(p["y"] for p in curve), max=max(p["y"] for p in curve),
                       start_mgdl=curve[0]["y"], end_mgdl=curve[-1]["y"])
    if metrics["available"]:
        variance = max(0., squared_integral / metrics["observed_seconds"] - metrics["avg"]**2)
        metrics["variability_pct"] = math.sqrt(variance) / metrics["avg"] * 100
    metrics["estimated"] = any(p["estimated"] for p in curve)
    metrics["measured_coverage_percent"] = measured["coverage_percent"]
    metrics["reconstructed_seconds"] = max(0., metrics["observed_seconds"] - measured["observed_seconds"])
    metrics["version"] = "reconstructed-cubic-v1"
    return metrics


def chart_series(samples, start=None, end=None, *, reconstruct=True):
    if reconstruct:
        return reconstructed_curve(samples, start, end)
    metrics = summarize(samples, start, end)
    points = sorted((timestamp(p.get("ts")), p.get("mgdl")) for p in samples
                    if timestamp(p.get("ts")) is not None and isinstance(p.get("mgdl"), (int,float)) and math.isfinite(p["mgdl"]))
    result = []
    previous = None
    lower, upper = timestamp(start), timestamp(end)
    for t,v in points:
        if (lower is not None and t < lower) or (upper is not None and t > upper):
            continue
        if previous is not None and t-previous > metrics["max_gap_seconds"]:
            result.append({"x": (previous+t)/2, "y": None})
        result.append({"x": t, "y": v})
        previous=t
    return result
