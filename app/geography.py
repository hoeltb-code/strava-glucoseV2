"""Shared distance and distance-window elevation smoothing."""

import math


def haversine_m(lat1, lon1, lat2, lon2):
    radius = 6371000
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2
    return 2 * radius * math.asin(math.sqrt(min(1, a)))


def smooth_altitudes_by_distance(
    points: list[tuple[float, float, float]], *, radius_m: float = 25.0,
) -> list[float]:
    if not points:
        return []
    if radius_m <= 0:
        return [float(p[2]) for p in points]
    distances = [float(p[1]) for p in points]
    altitudes = [float(p[2]) for p in points]
    prefix_alt = [0.0]
    for altitude in altitudes:
        prefix_alt.append(prefix_alt[-1] + altitude)
    smoothed: list[float] = []
    left, right, n = 0, -1, len(points)
    for i in range(n):
        center_distance = distances[i]
        while left < n and distances[left] < center_distance - radius_m:
            left += 1
        while right + 1 < n and distances[right + 1] <= center_distance + radius_m:
            right += 1
        if right < left:
            smoothed.append(altitudes[i])
            continue
        total_alt = prefix_alt[right + 1] - prefix_alt[left]
        count = right - left + 1
        smoothed.append(total_alt / count if count > 0 else altitudes[i])
    return smoothed
