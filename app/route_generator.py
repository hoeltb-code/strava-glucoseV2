"""Bounded, transient pedestrian route generation on official IGN geometry."""

import asyncio
import json
import math
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.geography import haversine_m, smooth_altitudes_by_distance
from app.train_rando import FeedError, stations_by_codes

URLS = {
    "route": "https://data.geopf.fr/navigation/itineraire",
    "elevation": "https://data.geopf.fr/altimetrie/1.0/calcul/alti/rest/elevation.json",
    "geocode": "https://data.geopf.fr/geocodage/search",
    "poi": "https://overpass.kumi.systems/api/interpreter",
}
POI_TAGS = {
    "peak": ('natural', 'peak'), "saddle": ('natural', 'saddle'),
    "cliff": ('natural', 'cliff'), "spring": ('natural', 'spring'),
    "cave": ('natural', 'cave_entrance'), "water": ('natural', 'water'),
    "lake": ('water', 'lake'), "waterfall": ('waterway', 'waterfall'),
    "viewpoint": ('tourism', 'viewpoint'), "hut": ('tourism', 'alpine_hut'),
    "shelter": ('tourism', 'wilderness_hut'), "pass": ('mountain_pass', 'yes'),
    "castle": ('historic', 'castle'), "ruins": ('historic', 'ruins'),
    "drinking_water": ('amenity', 'drinking_water'),
}
SCORE_WEIGHTS = {
    "paths": 20, "distance": 10, "gain": 10, "pois": 15, "asphalt": 10,
    "marked": 10, "diversity": 10, "repetition": 10, "major_roads": 5,
}
SOURCE = "IGN BD TOPO (Licence Ouverte 2.0), RGE ALTI (Licence Ouverte 2.0), POI © contributeurs OpenStreetMap (ODbL)"
SAFETY = "Parcours calculé, non reconnu sur le terrain. Vérifiez accès, fermetures, météo, équipement et praticabilité. Difficulté alpine, balisage, revêtement et restrictions saisonnières peuvent être inconnus."


class RouteError(Exception):
    def __init__(self, message, *, stop=False, retry_after=None):
        super().__init__(message)
        self.stop = stop
        self.retry_after = retry_after


class Point(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    lat: float = Field(ge=-85, le=85)
    lon: float = Field(ge=-180, le=180)
    name: str = Field(default="Point sur la carte", max_length=160)
    kind: Literal["manual", "station", "poi"] = "manual"
    codes: list[str] = Field(default_factory=list, max_length=10)


class SearchPoint(Point):
    """Internal heuristic point, not a user-imposed passage."""


class Configuration(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    mode: Literal["loop", "crossing", "stations"] = "loop"
    activity: Literal["hike", "trail"] = "hike"
    start: Point
    end: Point | None = None
    via: list[Point] = Field(default_factory=list, max_length=15)
    distance_km: float = Field(default=15, ge=1, le=80)
    distance_min: float = Field(default=0, ge=0, le=100)
    distance_max: float = Field(default=18, ge=1, le=100)
    gain_target: float | None = Field(default=600, ge=0, le=10000)
    gain_min: float = Field(default=0, ge=0, le=10000)
    gain_max: float = Field(default=10000, ge=0, le=10000)
    loss_max: float = Field(default=10000, ge=0, le=10000)
    altitude_max: float = Field(default=9000, ge=0, le=9000)
    paths_min: float = Field(default=0, ge=0, le=100)
    asphalt_max: float = Field(default=100, ge=0, le=100)
    repetition_max: float = Field(default=100, ge=0, le=100)
    slope_max: float = Field(default=200, ge=0, le=200)
    difficulty_max: int = Field(default=6, ge=1, le=6)
    require_known_difficulty: bool = False
    count: Literal[1, 3, 5, 10] = 5
    categories: list[Literal[
        "peak", "saddle", "cliff", "spring", "cave", "water", "lake", "waterfall",
        "viewpoint", "hut", "shelter", "pass", "castle", "ruins", "drinking_water",
    ]] = Field(default_factory=lambda: ["peak", "viewpoint", "hut"])
    excluded_pois: list[str] = Field(default_factory=list, max_length=100)
    preferred_pois: list[str] = Field(default_factory=list, max_length=100)
    prefer_marked: bool = False
    avoid_major_roads: bool = True
    avoid_urban: bool = False
    flat_kmh: float = Field(default=4.5, ge=1, le=20)
    ascent_mph: float = Field(default=400, ge=100, le=2500)
    descent_kmh: float = Field(default=4.5, ge=1, le=25)
    pause_minutes: float = Field(default=0, ge=0, le=1440)
    duration_target: float | None = Field(default=None, gt=0, le=5000)
    duration_max: float | None = Field(default=None, gt=0, le=5000)
    departure_time: datetime | None = None
    recalculate: bool = False
    return_only: bool = False

    @model_validator(mode="after")
    def compatible(self):
        if self.distance_min > self.distance_max or not self.distance_min <= self.distance_km <= self.distance_max:
            raise ValueError("Distance cible incompatible avec les bornes.")
        if self.gain_min > self.gain_max or (
            self.gain_target is not None and not self.gain_min <= self.gain_target <= self.gain_max
        ):
            raise ValueError("D+ cible incompatible avec les bornes.")
        if self.mode != "loop" and self.end is None:
            raise ValueError("Choisissez une arrivée.")
        if self.mode == "loop" and self.return_only:
            raise ValueError("Le retour simple ne peut pas générer une boucle. Choisissez une distance.")
        if self.departure_time and self.departure_time.tzinfo is None:
            raise ValueError("L’heure de départ doit inclure un fuseau horaire.")
        if self.mode == "stations" and any(p.kind != "station" or not p.codes for p in (self.start, self.end) if p):
            raise ValueError("Sélectionnez deux gares voyageurs dans le référentiel.")
        if self.mode != "loop" and self.end and point_distance(self.start, self.end) < 10:
            raise ValueError("Départ et arrivée identiques : choisissez le mode boucle.")
        if sum(point_distance(a, b) for a, b in zip(self.mandatory(), self.mandatory()[1:])) > self.distance_max * 1000:
            raise ValueError("Les points obligatoires dépassent déjà la distance maximale à vol d’oiseau.")
        return self

    def mandatory(self):
        return [self.start, *self.via, self.start if self.mode == "loop" else self.end]


def point_distance(a, b):
    return haversine_m(a.lat, a.lon, b.lat, b.lon)


def coordinate_distance(a, b):
    return haversine_m(a[1], a[0], b[1], b[0])


def retry_seconds(value):
    if not value:
        return None
    try:
        return max(0, math.ceil(float(value)))
    except ValueError:
        try:
            return max(0, math.ceil((parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds()))
        except (ValueError, TypeError, OverflowError):
            return None


_source_locks = {key: asyncio.Lock() for key in URLS}
_source_ready = defaultdict(float)


async def source_json(source, params=None, *, body=None):
    async with _source_locks[source]:
        await asyncio.sleep(max(0, _source_ready[source] - time.monotonic()))
        try:
            return await _source_json(source, params, body=body)
        except RouteError as exc:
            if exc.retry_after is not None:
                _source_ready[source] = time.monotonic() + exc.retry_after
            raise
        finally:
            _source_ready[source] = max(_source_ready[source], time.monotonic() + (.25 if source == "elevation" else 1))


async def _source_json(source, params=None, *, body=None):
    """Fixed origins, bounded bodies, no URL logging of user coordinates."""
    request = httpx.Request(
        "POST" if body else "GET", URLS[source], params=params, data=body,
        headers={"Cache-Control": "no-store", "Accept": "application/json", "User-Agent": "RunningDataTech/1.0"},
        extensions={"timeout": httpx.Timeout(25).as_dict()},
    )
    try:
        async with httpx.AsyncHTTPTransport() as transport:
            response = await transport.handle_async_request(request)
            try:
                if response.status_code == 429:
                    delay = retry_seconds(response.headers.get("Retry-After"))
                    raise RouteError(f"Quota {source} atteint. Réessayez après {delay if delay is not None else 'le délai du fournisseur'} secondes.", stop=True, retry_after=delay)
                if response.status_code >= 500:
                    raise RouteError(f"Source {source} indisponible (HTTP {response.status_code}). Aucun nouvel essai automatique.", stop=True)
                if response.status_code != 200:
                    raise RouteError(f"La source {source} a refusé cette demande (HTTP {response.status_code}).", stop=True)
                chunks, size = [], 0
                async for chunk in response.aiter_bytes():
                    size += len(chunk)
                    if size > 12_000_000:
                        raise RouteError(f"Réponse {source} trop volumineuse.", stop=True)
                    chunks.append(chunk)
                result = json.loads(b"".join(chunks))
                if not isinstance(result, dict):
                    raise ValueError("Expected object")
                return result
            finally:
                await response.aclose()
    except (httpx.HTTPError, ValueError) as exc:
        raise RouteError(f"Source {source} inaccessible ou réponse invalide.", stop=True) from exc


async def geocode(query):
    payload = await source_json("geocode", {"q": query, "limit": 8})
    features = payload.get("features")
    if not isinstance(features, list):
        raise RouteError("Réponse du géocodage invalide.")
    points = []
    for feature in features:
        coords = feature.get("geometry", {}).get("coordinates", [])
        properties = feature.get("properties", {})
        if len(coords) >= 2:
            points.append(Point(lon=coords[0], lat=coords[1], name=properties.get("label", "Lieu")).model_dump())
    return points


def destination(point, distance, bearing):
    lat, lon, angle = map(math.radians, (point.lat, point.lon, bearing))
    arc = distance / 6371000
    end_lat = math.asin(math.sin(lat) * math.cos(arc) + math.cos(lat) * math.sin(arc) * math.cos(angle))
    end_lon = lon + math.atan2(math.sin(angle) * math.sin(arc) * math.cos(lat), math.cos(arc) - math.sin(lat) * math.sin(end_lat))
    return SearchPoint(lat=math.degrees(end_lat), lon=(math.degrees(end_lon) + 180) % 360 - 180, name="Point de recherche")


def in_zone(config, point):
    if config.mode == "loop":
        return point_distance(config.start, point) <= config.distance_max * 500
    return point_distance(config.start, point) + point_distance(point, config.end) <= config.distance_max * 1000


async def find_pois(config):
    if not config.categories:
        return []
    # A contains the ellipse/loop; the bounding query is bounded to 50 km radius.
    search_km = min(config.distance_max, max(
        config.distance_km * 1.5, point_distance(config.start, config.end) / 1000 * 1.5 if config.end else 0,
    ))
    radius = search_km * 500
    if config.mode != "loop":
        center = Point(lat=(config.start.lat + config.end.lat) / 2, lon=(config.start.lon + config.end.lon) / 2)
    else:
        center = config.start
    selectors = "".join(
        f'nwr["{POI_TAGS[k][0]}"="{POI_TAGS[k][1]}"](around:{radius:.0f},{center.lat:.6f},{center.lon:.6f});'
        for k in dict.fromkeys(config.categories)
    )
    payload = await source_json("poi", body={"data": f"[out:json][timeout:20];({selectors});out body center 200;"})
    if payload.get("remark"):
        raise RouteError("La recherche OSM est incomplète : " + str(payload["remark"])[:180])
    if not isinstance(payload.get("elements"), list):
        raise RouteError("Réponse POI invalide.")
    if len(payload["elements"]) >= 200:
        raise RouteError("Recherche POI limitée à 200 éléments : réduisez la zone ou les catégories pour une sélection vérifiable.")
    pois = []
    for item in payload["elements"]:
        tags = item.get("tags", {})
        coords = item if "lat" in item else item.get("center", {})
        if "lat" not in coords or "lon" not in coords:
            continue
        category = next((k for k in config.categories if tags.get(POI_TAGS[k][0]) == POI_TAGS[k][1]), None)
        identity = f"{item.get('type')}/{item.get('id')}"
        if not category:
            continue
        point = Point(lat=coords["lat"], lon=coords["lon"], name=tags.get("name") or category, kind="poi")
        if not in_zone(config, point):
            continue
        allowed = tags.get("foot") not in {"no", "private"} and (
            tags.get("access") not in {"no", "private"} or tags.get("foot") in {"yes", "designated", "permissive"}
        )
        # Centers of areas are display-only: no invented access point.
        routable = item.get("type") == "node" and category not in {"water", "lake", "cliff", "waterfall"} and allowed
        pois.append({
            "id": identity, "category": category, **point.model_dump(),
            "altitude": tags.get("ele"), "access": tags.get("access"), "foot": tags.get("foot"),
            "description": tags.get("description"), "wikidata": tags.get("wikidata"),
            "wikipedia": tags.get("wikipedia"), "routable": routable,
            "excluded": identity in config.excluded_pois,
            "warning": None if routable else "Point d’accès piéton non vérifié : affichage seulement.",
        })
    pois.sort(key=lambda p: (p["id"] not in config.preferred_pois, point_distance(config.start, Point(**{k: p[k] for k in ("lat", "lon")}))))
    return pois


def sequence_length(points):
    return sum(point_distance(a, b) for a, b in zip(points, points[1:]))


def candidate_sequences(config, pois, budget):
    base = config.mandatory()
    sequences = [base] if config.mode != "loop" or config.via else []
    if config.recalculate or config.return_only:
        return [base] if len(base) > 2 or config.mode != "loop" else []
    available = [p for p in pois if p["routable"] and not p.get("excluded")]
    eligible = [p for p in available if p["id"] in config.preferred_pois]
    for category in dict.fromkeys(config.categories):
        eligible.extend([p for p in available if p["category"] == category and p not in eligible][:4])
        if len(eligible) >= 16:
            break
    eligible.extend(p for p in available if p not in eligible)
    eligible = eligible[:16]
    # Beam expansion preserves all manually imposed passages in their order.
    beam = [([], base)]
    for _ in range(3):
        expanded = []
        for chosen, sequence in beam:
            for poi in eligible:
                if poi["id"] in chosen or len(sequence) >= 17:
                    continue
                point = Point(lat=poi["lat"], lon=poi["lon"], name=poi["name"], kind="poi")
                insertions = [sequence[:i] + [point] + sequence[i:] for i in range(1, len(sequence))]
                best = min(insertions, key=sequence_length)
                if sequence_length(best) <= config.distance_max * 1000:
                    expanded.append((chosen + [poi["id"]], best))
        expanded.sort(key=lambda item: (
            -sum(identity in config.preferred_pois for identity in item[0]),
            abs(sequence_length(item[1]) - config.distance_km * 700),
        ))
        beam = expanded[:6]
        sequences.extend(sequence for _, sequence in beam)
    if config.mode == "loop":
        for angle in (0, 90, 180, 270):
            for factor in (0.16, 0.22, 0.12):
                ring = [destination(config.start, config.distance_km * 1000 * factor, angle + offset) for offset in (0, 120, 240)]
                sequence = [config.start, *config.via, *ring, config.start]
                if len(sequence) <= 17 and sequence_length(sequence) <= config.distance_max * 1000:
                    sequences.append(sequence)
    unique, seen = [], set()
    for sequence in sequences:
        identity = tuple((round(p.lat, 5), round(p.lon, 5)) for p in sequence)
        if identity not in seen:
            seen.add(identity)
            unique.append(sequence)
    # Reserve half the budget for spatially diverse circular routes.
    if config.mode == "loop" and not config.via:
        ring_sequences = [s for s in unique if any(isinstance(p, SearchPoint) for p in s)]
        poi_sequences = [s for s in unique if s not in ring_sequences]
        unique = ring_sequences[:1] + poi_sequences[:budget // 2] + ring_sequences[1:] + poi_sequences[budget // 2:]
    return unique[:budget]


_routing_lock = asyncio.Lock()
_next_route_at = 0.0


async def route_geometry(points, config, interval):
    global _next_route_at
    # A process-wide gate also limits aggregate traffic from simultaneous users.
    async with _routing_lock:
        await asyncio.sleep(max(0, _next_route_at - time.monotonic()))
        _next_route_at = time.monotonic() + interval
        constraints = [{"constraintType": "banned", "key": "nature", "operator": "=", "value": "type_autoroutier"}]
        if config.avoid_major_roads:
            constraints.append({"constraintType": "avoid", "key": "importance", "operator": "<=", "value": 2})
        payload = await source_json("route", {
            "resource": "bdtopo-pgr", "start": f"{points[0].lon},{points[0].lat}",
            "end": f"{points[-1].lon},{points[-1].lat}",
            "intermediates": "|".join(f"{p.lon},{p.lat}" for p in points[1:-1]),
            "profile": "pedestrian", "optimization": "shortest", "geometryFormat": "geojson",
            "getSteps": "true", "waysAttributes": "nature|acces_pieton|cleabs|urbain|importance",
            "distanceUnit": "meter", "timeUnit": "second",
            "constraints": "|".join(json.dumps(c, separators=(",", ":")) for c in constraints),
        })
    geometry = payload.get("geometry", {})
    coordinates = geometry.get("coordinates")
    if geometry.get("type") != "LineString" or not isinstance(coordinates, list) or not 2 <= len(coordinates) <= 50000:
        raise RouteError("Aucun itinéraire piéton continu retourné.")
    for coord in coordinates:
        if not isinstance(coord, list) or len(coord) < 2 or any(not isinstance(v, (float, int)) or not math.isfinite(v) for v in coord[:2]) or abs(coord[0]) > 180 or abs(coord[1]) > 85:
            raise RouteError("Géométrie IGN invalide.")
    if any(coordinate_distance(a, b) > 500 for a, b in zip(coordinates, coordinates[1:])):
        raise RouteError("Rupture de continuité potentielle (> 500 m entre sommets) : parcours exclu.")
    for point in points:
        if min(haversine_m(point.lat, point.lon, c[1], c[0]) for c in coordinates) > (1000 if isinstance(point, SearchPoint) else 150):
            raise RouteError(f"Passage non respecté ou raccord piéton non vérifié : {point.name}.")
    if config.mode == "loop" and coordinate_distance(coordinates[0], coordinates[-1]) > 20:
        raise RouteError("La boucle n’est pas fermée sur le réseau piéton.")
    return payload


def cumulative_distances(coordinates):
    distances = [0.0]
    for a, b in zip(coordinates, coordinates[1:]):
        distances.append(distances[-1] + coordinate_distance(a, b))
    return distances


def resample(coordinates, distances, step=50):
    if distances[-1] <= 0:
        raise RouteError("Parcours de distance nulle.")
    targets = list(range(0, math.ceil(distances[-1]), step)) + [distances[-1]]
    result, index = [], 1
    for target in targets:
        while index < len(distances) - 1 and distances[index] < target:
            index += 1
        span = distances[index] - distances[index - 1]
        fraction = (target - distances[index - 1]) / span if span else 0
        a, b = coordinates[index - 1], coordinates[index]
        result.append([a[0] + fraction * (b[0] - a[0]), a[1] + fraction * (b[1] - a[1]), target])
    return result


async def elevation_profile(samples):
    altitudes = []
    for i in range(0, len(samples), 200):
        group = samples[i:i + 200]
        result = await source_json("elevation", {
            "lon": "|".join(f"{p[0]:.7f}" for p in group),
            "lat": "|".join(f"{p[1]:.7f}" for p in group),
            "resource": "ign_rge_alti_wld", "zonly": "true",
        })
        values = result.get("elevations")
        if not isinstance(values, list) or len(values) != len(group):
            raise RouteError("Profil altimétrique IGN incomplet.")
        altitudes.extend(v if isinstance(v, (float, int)) and math.isfinite(v) and -500 <= v <= 9000 else None for v in values)
    if any(v is None for v in altitudes):
        raise RouteError("Altitudes manquantes : D+ et contraintes de relief non vérifiables.")
    smoothed = smooth_altitudes_by_distance([(0, p[2], v) for p, v in zip(samples, altitudes)], radius_m=50)
    return [{"lon": p[0], "lat": p[1], "distance_m": p[2], "altitude": altitude} for p, altitude in zip(samples, smoothed)]


def terrain_analysis(payload):
    lengths = Counter()
    way_lengths = defaultdict(float)
    total, known, major_known, major, urban = 0.0, 0.0, 0.0, 0.0, 0.0
    for portion in payload.get("portions", []):
        for step in portion.get("steps", []):
            length = float(step.get("distance") or 0)
            if not math.isfinite(length) or length < 0:
                raise RouteError("Distances de tronçons invalides.")
            total += length
            attrs = step.get("attributes") or {}
            access = str(attrs.get("acces_pieton") or "").strip().casefold()
            if access in {"non", "interdit", "interdite", "privé", "prive", "no", "private", "f", "0"}:
                raise RouteError("Interdiction piétonne connue : parcours exclu.")
            nature = str(attrs.get("nature") or "").casefold()
            if nature in {"type autoroutier", "autoroute", "bac ou liaison maritime"}:
                raise RouteError("Autoroute ou liaison non pédestre : parcours exclu.")
            kind = {"sentier": "trails", "chemin": "tracks", "route empierrée": "tracks", "piste cyclable": "greenways", "escalier": "steps"}.get(nature)
            if kind is None and nature.startswith(("route à", "bretelle", "rond-point")):
                kind = "roads"
            lengths[kind or "unknown"] += length
            if kind:
                known += length
            importance = attrs.get("importance")
            if str(importance).isdigit():
                major_known += length
                if int(importance) <= 2:
                    major += length
            if attrs.get("urbain") in {"t", "true", True}:
                urban += length
            if attrs.get("cleabs"):
                way_lengths[str(attrs["cleabs"])] += length
    percentage = lambda length: min(100, 100 * length / total) if total else None
    return {
        "trails_percent": percentage(lengths["trails"]), "tracks_percent": percentage(lengths["tracks"]),
        "paths_percent": percentage(lengths["trails"] + lengths["tracks"] + lengths["greenways"] + lengths["steps"]),
        "roads_percent": percentage(lengths["roads"]), "unknown_percent": percentage(lengths["unknown"]),
        "way_coverage": percentage(known), "asphalt_percent": None, "surface_unknown_percent": 100,
        "natural_surface_percent": None, "marked_percent": None, "difficulty": None,
        "major_roads_percent": percentage(major) if major_known >= total * .99 and total else None,
        "urban_percent": percentage(urban), "way_ids": dict(way_lengths),
    }


def profile_metrics(profile, config):
    gain = loss = uphill = downhill = flat = moving = uphill_gain = downhill_loss = 0.0
    max_slope = 0.0
    for a, b in zip(profile, profile[1:]):
        length = b["distance_m"] - a["distance_m"]
        if length <= 0:
            continue
        rise = b["altitude"] - a["altitude"]
        gain += max(0, rise)
        loss += max(0, -rise)
        slope = 100 * rise / length
        if slope > 2:
            uphill += length
            uphill_gain += rise
            moving += max(length / (config.flat_kmh * 1000), rise / config.ascent_mph) * 60
        elif slope < -2:
            downhill += length
            downhill_loss -= rise
            moving += length / (config.descent_kmh * 1000) * 60
        else:
            flat += length
            moving += length / (config.flat_kmh * 1000) * 60
    for a, b in zip(profile, profile[2:]):
        length = b["distance_m"] - a["distance_m"]
        if length >= 99:
            max_slope = max(max_slope, abs(100 * (b["altitude"] - a["altitude"]) / length))
    return {
        "gain_m": gain, "loss_m": loss, "altitude_min": min(p["altitude"] for p in profile),
        "altitude_max": max(p["altitude"] for p in profile),
        "uphill_km": round(uphill / 1000, 2), "downhill_km": round(downhill / 1000, 2), "flat_km": round(flat / 1000, 2),
        "uphill_slope_mean": uphill_gain / uphill * 100 if uphill else None,
        "downhill_slope_mean": -downhill_loss / downhill * 100 if downhill else None,
        "slope_max_100m": max_slope, "effort_km": profile[-1]["distance_m"] / 1000 + gain / 100,
        "moving_minutes": moving, "pause_minutes": config.pause_minutes,
        "duration_minutes": moving + config.pause_minutes,
        "arrival_time": (config.departure_time + timedelta(minutes=moving + config.pause_minutes)).isoformat() if config.departure_time else None,
    }


def spatial_segments(coordinates, step=50, tolerance=25):
    samples = resample(coordinates, cumulative_distances(coordinates), step)
    segments = []
    for a, b in zip(samples, samples[1:]):
        lon, lat = (a[0] + b[0]) / 2, (a[1] + b[1]) / 2
        # Fixed projected cells; direction is immaterial.
        x = math.radians(lon) * 6371000 * math.cos(math.radians(lat))
        y = math.radians(lat) * 6371000
        dx = math.radians(b[0] - a[0]) * math.cos(math.radians(lat))
        dy = math.radians(b[1] - a[1])
        angle = math.atan2(dy, dx) % math.pi
        segments.append((int(x // tolerance), int(y // tolerance), x, y, b[2] - a[2], angle))
    return segments


def matching_length(first, second, tolerance=25):
    grid = defaultdict(list)
    for entry in second:
        grid[entry[:2]].append(entry)
    matched = 0.0
    for xcell, ycell, x, y, length, angle in first:
        nearby = (item for dx in (-1, 0, 1) for dy in (-1, 0, 1) for item in grid[(xcell + dx, ycell + dy)])
        if any(math.hypot(x - item[2], y - item[3]) <= tolerance and min(abs(angle - item[5]), math.pi - abs(angle - item[5])) < .5 for item in nearby):
            matched += length
    return matched


def route_similarity(first, second, tolerance=25):
    a, b = spatial_segments(first, tolerance=tolerance), spatial_segments(second, tolerance=tolerance)
    return min(matching_length(a, b, tolerance) / sum(p[4] for p in a), matching_length(b, a, tolerance) / sum(p[4] for p in b))


def repetition_percent(coordinates):
    segments = spatial_segments(coordinates)
    grid, repeated, length = defaultdict(list), 0.0, 0.0
    for index, entry in enumerate(segments):
        # Exclude adjacent samples from repeated-portion detection.
        if index >= 3:
            previous = segments[index - 3]
            grid[previous[:2]].append(previous)
        xcell, ycell, x, y, _, angle = entry
        nearby = (item for dx in (-1, 0, 1) for dy in (-1, 0, 1) for item in grid[(xcell + dx, ycell + dy)])
        if any(math.hypot(x - item[2], y - item[3]) <= 25 and min(abs(angle - item[5]), math.pi - abs(angle - item[5])) < .5 for item in nearby):
            repeated += entry[4]
        length += entry[4]
    return 100 * repeated / length if length else 0


def constraint_failures(metrics, terrain, config):
    failures = []
    for value, low, high, label in (
        (metrics["distance_km"], config.distance_min, config.distance_max, "Distance"),
        (metrics["gain_m"], config.gain_min, config.gain_max, "D+"),
        (metrics["loss_m"], 0, config.loss_max, "D−"), (metrics["altitude_max"], -500, config.altitude_max, "Altitude"),
        (metrics["slope_max_100m"], 0, config.slope_max, "Pente sur 100 m"),
        (metrics["repetition_percent"], 0, config.repetition_max, "Portions répétées"),
        (metrics["duration_minutes"], 0, config.duration_max or math.inf, "Durée"),
    ):
        if not low <= value <= high:
            failures.append(f"{label} hors limites ({value:g}).")
    if config.paths_min and (terrain["paths_percent"] is None or terrain["paths_percent"] < config.paths_min):
        failures.append("Proportion minimale de chemins non atteinte ou non vérifiable.")
    if config.asphalt_max < 100 and terrain["asphalt_percent"] is None:
        failures.append("Revêtement inconnu : maximum de bitume non vérifiable.")
    if config.require_known_difficulty and terrain["difficulty"] is None:
        failures.append(f"Difficulté inconnue : maximum T{config.difficulty_max} non vérifiable.")
    return failures


def score_route(metrics, terrain, pois, config, weights, *, pois_known=True):
    closeness = lambda actual, target: max(0, 1 - abs(actual - target) / max(target, 1))
    values = {
        "paths": terrain["paths_percent"] / 100 if terrain["paths_percent"] is not None else None,
        "distance": None if config.return_only else closeness(metrics["distance_km"], config.distance_km),
        "gain": closeness(metrics["gain_m"], config.gain_target) if config.gain_target is not None and not config.return_only else None,
        "pois": min(1, len(pois) / 3) if pois_known else None,
        "asphalt": 1 - terrain["asphalt_percent"] / 100 if terrain["asphalt_percent"] is not None else None,
        "marked": terrain["marked_percent"] / 100 if terrain["marked_percent"] is not None else None,
        "diversity": min(1, len({p["category"] for p in pois}) / 3) if pois_known else None,
        "repetition": 1 - metrics["repetition_percent"] / 100,
        "major_roads": 1 - terrain["major_roads_percent"] / 100 if terrain["major_roads_percent"] is not None else None,
    }
    details = {key: {"points": round((values[key] or 0) * weight, 1), "maximum": weight, "known": values[key] is not None} for key, weight in weights.items()}
    return {
        "score": round(sum(d["points"] for d in details.values()), 1),
        "score_details": details, "score_coverage": sum(d["maximum"] for d in details.values() if d["known"]),
    }


def ranking_key(route, config):
    target_error = 0 if config.return_only else abs(route["metrics"]["distance_km"] - config.distance_km) / config.distance_km
    if config.gain_target is not None and not config.return_only:
        target_error += abs(route["metrics"]["gain_m"] - config.gain_target) / max(config.gain_target, 100)
    if config.duration_target:
        target_error += abs(route["metrics"]["duration_minutes"] - config.duration_target) / config.duration_target
    urban = route["terrain"]["urban_percent"] or 0
    return (route["score"], -urban if config.avoid_urban else 0, -target_error)


async def generate(config, *, budget=20, interval=1, similarity=.85, tolerance=25, weights=None):
    progress = {"requests": 0, "calculated": 0, "excluded": 0, "retained": 0, "pois": 0, "combinations": 0}
    rejected = Counter()
    results = []
    yield {"type": "progress", "phase": "Analyse des contraintes", **progress}
    if config.mode == "stations":
        for point in (config.start, config.end):
            try:
                records = await stations_by_codes(point.codes)
            except FeedError as exc:
                raise RouteError(str(exc)) from exc
            if not any(set(point.codes) & set(s["codes"]) and haversine_m(point.lat, point.lon, s["lat"], s["lon"]) < 100 for s in records):
                raise RouteError("Gare voyageur non confirmée : sélectionnez-la dans les suggestions SNCF.")
    yield {"type": "progress", "phase": "Recherche des points d’intérêt", **progress}
    warnings = [SAFETY]
    if config.prefer_marked:
        warnings.append("Préférence de balisage non appliquée : donnée non fournie par IGN.")
    pois_known = bool(config.categories)
    try:
        pois = await find_pois(config)
    except RouteError as exc:
        pois = []
        pois_known = False
        warnings.append(str(exc))
        yield {"type": "warning", "message": str(exc), "retry_after": exc.retry_after}
    progress["pois"] = len(pois)
    yield {"type": "pois", "pois": pois}
    sequences = candidate_sequences(config, pois, budget)
    progress["combinations"] = len(sequences)
    yield {"type": "progress", "phase": "Construction des variantes", **progress}
    for sequence_index, sequence in enumerate(sequences):
        progress["requests"] += 1
        yield {"type": "progress", "phase": "Calcul des itinéraires", **progress}
        try:
            payload = await route_geometry(sequence, config, interval)
            progress["calculated"] += 1
            coordinates = payload["geometry"]["coordinates"]
            distances = cumulative_distances(coordinates)
            distance_km = distances[-1] / 1000
            if config.mode == "loop" and sequence_index + 1 < len(sequences) and distance_km > 0:
                ratio = max(.5, min(1.5, config.distance_km / distance_km))
                next_sequence = sequences[sequence_index + 1]
                sequences[sequence_index + 1] = [
                    SearchPoint(lat=config.start.lat + (p.lat - config.start.lat) * ratio,
                          lon=config.start.lon + (p.lon - config.start.lon) * ratio, name=p.name)
                    if isinstance(p, SearchPoint) and point_distance(config.start, p) * ratio <= config.distance_max * 500 else p
                    for p in next_sequence
                ]
            if not config.distance_min <= distance_km <= config.distance_max:
                raise RouteError(f"Distance hors limites ({distance_km:.1f} km).")
            yield {"type": "progress", "phase": "Analyse des chemins et contrôle des accès", **progress}
            terrain = await asyncio.to_thread(terrain_analysis, payload)
            yield {"type": "progress", "phase": "Analyse altimétrique", **progress}
            samples = resample(coordinates, distances)
            profile = await elevation_profile(samples)
            metrics = profile_metrics(profile, config)
            metrics.update(distance_km=distance_km, repetition_percent=await asyncio.to_thread(repetition_percent, coordinates))
            failures = constraint_failures(metrics, terrain, config)
            if failures:
                raise RouteError(" ".join(failures))
            encountered = [p for p in pois if min(haversine_m(p["lat"], p["lon"], s[1], s[0]) for s in samples) <= 100]
            if any(p.get("excluded") for p in encountered):
                raise RouteError("Le parcours approche un point d’intérêt explicitement exclu (< 100 m).")
            scoring = score_route(metrics, terrain, encountered, config, weights or SCORE_WEIGHTS, pois_known=pois_known)
            route = {
                "id": f"route-{progress['requests']}", "mode": config.mode,
                "name": " → ".join([config.start.name, *(p["name"] for p in encountered[:2]), config.start.name if config.mode == "loop" else config.end.name]),
                "geometry": {"type": "LineString", "coordinates": coordinates},
                "distances_m": distances,
                "profile": profile, "metrics": metrics, "terrain": terrain, "pois": encountered,
                "via": [
                    Point(lat=(nearest := min(coordinates, key=lambda c: haversine_m(p.lat, p.lon, c[1], c[0])))[1],
                          lon=nearest[0], name="Passage routé").model_dump()
                    if isinstance(p, SearchPoint) else p.model_dump()
                    for p in sequence[1:-1]
                ], "start": config.start.model_dump(),
                "end": (config.start if config.mode == "loop" else config.end).model_dump(),
                **scoring, "warnings": warnings, "source": SOURCE,
            }
            yield {"type": "progress", "phase": "Détection des doublons et classement", **progress}
            duplicates = []
            for existing in results:
                if await asyncio.to_thread(route_similarity, coordinates, existing["geometry"]["coordinates"], tolerance) > similarity:
                    duplicates.append(existing)
            if duplicates and max(r["score"] for r in duplicates) >= route["score"]:
                raise RouteError("Variante trop similaire à un meilleur parcours (> 85 %).")
            if duplicates:
                progress["excluded"] += len(duplicates)
                rejected["Variantes similaires remplacées par un meilleur parcours."] += len(duplicates)
            results = [r for r in results if r not in duplicates] + [route]
            results.sort(key=lambda r: ranking_key(r, config), reverse=True)
            results = results[:config.count]
            progress["retained"] = len(results)
            yield {"type": "results", "routes": results, **progress}
        except RouteError as exc:
            progress["excluded"] += 1
            rejected[str(exc)] += 1
            yield {"type": "warning", "message": str(exc), "retry_after": exc.retry_after}
            if exc.stop:
                break
    yield {
        "type": "done", "routes": results, **progress, "reasons": dict(rejected),
        "message": f"{len(results)} parcours retenu(s)." if results else "Aucun parcours vérifié ne respecte toutes les contraintes. Consultez les exclusions et assouplissez uniquement les paramètres de votre choix.",
    }
