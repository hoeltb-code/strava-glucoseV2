"""Horaires prévisionnels SNCF GTFS : seul le référentiel public est gardé en mémoire."""

import asyncio
import csv
import io
import math
import re
import time
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from app.train_rando import FeedError, combine_reachable_legs, fetch_bytes

GTFS_URL = "https://eu.ftp.opendatasoft.com/sncf/plandata/Export_OpenData_SNCF_GTFS_NewTripId.zip"
PARIS = ZoneInfo("Europe/Paris")
CACHE_SECONDS = 3600
MAX_UNCOMPRESSED_BYTES = 200_000_000
MAX_ROWS = 1_000_000
_cache = None
_cached_at = 0.0
_lock = asyncio.Lock()


class ScheduleDateError(ValueError):
    """Date hors du calendrier publié."""


def departure_in_paris(value: datetime) -> datetime:
    if value.tzinfo is not None:
        return value.astimezone(PARIS)
    first, second = (value.replace(tzinfo=PARIS, fold=fold) for fold in (0, 1))
    valid = [candidate for candidate in (first, second)
             if candidate.astimezone(timezone.utc).astimezone(PARIS).replace(tzinfo=None) == value]
    if not valid:
        raise ValueError("Cette heure n’existe pas en France lors du changement d’heure.")
    if len(valid) == 2 and first.utcoffset() != second.utcoffset():
        raise ValueError("Cette heure est ambiguë lors du changement d’heure. Choisissez une autre heure ou précisez son décalage UTC.")
    return valid[0]


@dataclass(frozen=True, slots=True)
class Station:
    code: str | None
    name: str
    lat: float | None
    lon: float | None


@dataclass(frozen=True, slots=True)
class Call:
    station: Station
    arrival: int | None
    departure: int | None
    sequence: int
    pickup: bool
    dropoff: bool


@dataclass(frozen=True, slots=True)
class Trip:
    identity: str
    service: str
    number: str | None
    calls: tuple[Call, ...]


@dataclass
class Schedule:
    start: date
    end: date
    version: str | None
    calendar: list[tuple[str, date, date, tuple[bool, ...]]]
    exceptions: dict[date, dict[str, bool]]
    by_stop: dict[str, list[Trip]]
    stations: dict[str, Station]
    max_seconds: int

    def services(self, day: date) -> set[str]:
        active = {service for service, start, end, weekdays in self.calendar
                  if start <= day <= end and weekdays[day.weekday()]}
        for service, added in self.exceptions.get(day, {}).items():
            if added:
                active.add(service)
            else:
                active.discard(service)
        return active


def rows(archive: zipfile.ZipFile, name: str, required=True):
    if name not in archive.namelist():
        if required:
            raise FeedError(f"Le fichier SNCF {name} est absent.")
        return
    with archive.open(name) as stream:
        reader = csv.DictReader(io.TextIOWrapper(stream, encoding="utf-8-sig"))
        for index, row in enumerate(reader):
            if index >= MAX_ROWS:
                raise FeedError("Le fichier SNCF dépasse le nombre de lignes autorisé.")
            yield row


def gtfs_seconds(value: str) -> int | None:
    if not value:
        return None
    if not re.fullmatch(r"\d{1,3}:[0-5]\d:[0-5]\d", value):
        raise ValueError("Invalid GTFS time")
    hours, minutes, seconds = map(int, value.split(":"))
    return hours * 3600 + minutes * 60 + seconds


def parse_schedule(data: bytes) -> Schedule:
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            if sum(entry.file_size for entry in archive.infolist()) > MAX_UNCOMPRESSED_BYTES:
                raise FeedError("Le GTFS SNCF décompressé dépasse la taille autorisée.")
            calendar, exceptions, bounds = [], {}, []
            for row in rows(archive, "calendar.txt", False):
                start, end = (datetime.strptime(row[key], "%Y%m%d").date() for key in ("start_date", "end_date"))
                flags = [row[key] for key in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")]
                if start > end or any(flag not in ("0", "1") for flag in flags):
                    raise ValueError("Invalid calendar")
                calendar.append((row["service_id"], start, end, tuple(flag == "1" for flag in flags)))
                bounds.extend((start, end))
            for row in rows(archive, "calendar_dates.txt", False):
                day = datetime.strptime(row["date"], "%Y%m%d").date()
                if row["exception_type"] not in ("1", "2"):
                    raise ValueError("Invalid calendar exception")
                exceptions.setdefault(day, {})[row["service_id"]] = row["exception_type"] == "1"
                bounds.append(day)
            if not bounds:
                raise FeedError("Le calendrier SNCF est absent ou vide.")
            info = next(rows(archive, "feed_info.txt", False), {})
            start = datetime.strptime(info["feed_start_date"], "%Y%m%d").date() if info.get("feed_start_date") else min(bounds)
            end = datetime.strptime(info["feed_end_date"], "%Y%m%d").date() if info.get("feed_end_date") else max(bounds)
            if start > end:
                raise ValueError("Invalid coverage")
            stops, stations = {}, {}
            stop_rows = list(rows(archive, "stops.txt"))
            for row in stop_rows:
                match = re.search(r"(?<!\d)(\d{8})(?!\d)", row["stop_id"])
                lat, lon = None, None
                if row.get("stop_lat") and row.get("stop_lon"):
                    latitude, longitude = float(row["stop_lat"]), float(row["stop_lon"])
                    if math.isfinite(latitude) and math.isfinite(longitude) and abs(latitude) <= 90 and abs(longitude) <= 180:
                        lat, lon = latitude, longitude
                station = Station(match.group(1) if match else None, row["stop_name"], lat, lon)
                stops[row["stop_id"]] = station
                if station.code and (station.code not in stations or row.get("location_type") == "1"):
                    stations[station.code] = station
            for row in stop_rows:
                parent = stops.get(row.get("parent_station"))
                if parent and parent.code:
                    stops[row["stop_id"]] = parent
            rail = {row["route_id"] for row in rows(archive, "routes.txt")
                    if row["route_type"] == "2" or 100 <= int(row["route_type"]) < 200}
            trips = {row["trip_id"]: row for row in rows(archive, "trips.txt") if row["route_id"] in rail}
            calls, max_seconds = {}, 0
            for row in rows(archive, "stop_times.txt"):
                if row["trip_id"] not in trips:
                    continue
                arrival, departure = gtfs_seconds(row["arrival_time"]), gtfs_seconds(row["departure_time"])
                max_seconds = max(max_seconds, arrival or 0, departure or 0)
                call = Call(stops[row["stop_id"]], arrival, departure, int(row["stop_sequence"]),
                            row.get("pickup_type", "") in ("", "0"), row.get("drop_off_type", "") in ("", "0"))
                calls.setdefault(row["trip_id"], []).append(call)
            by_stop = {}
            for identity, items in calls.items():
                ordered = tuple(sorted(items, key=lambda call: call.sequence))
                if len({call.sequence for call in ordered}) != len(ordered):
                    raise ValueError("Duplicate stop sequence")
                row = trips[identity]
                trip = Trip(identity, row["service_id"], row.get("trip_short_name") or row.get("trip_headsign") or None, ordered)
                for code in {call.station.code for call in ordered if call.station.code}:
                    by_stop.setdefault(code, []).append(trip)
            return Schedule(start, end, info.get("feed_version") or None, calendar, exceptions, by_stop, stations, max_seconds)
    except (zipfile.BadZipFile, UnicodeError, csv.Error, KeyError, ValueError, RuntimeError) as exc:
        raise FeedError("Le fichier d’horaires prévisionnels SNCF est invalide.") from exc


async def get_schedule() -> Schedule:
    global _cache, _cached_at
    async with _lock:
        if _cache is None or time.monotonic() - _cached_at >= CACHE_SECONDS:
            data = await fetch_bytes(GTFS_URL)
            schedule = await asyncio.to_thread(parse_schedule, data)
            _cache, _cached_at = schedule, time.monotonic()
        return _cache


def check_day(schedule: Schedule, day: date):
    if not schedule.start <= day <= schedule.end:
        raise ScheduleDateError(f"Date non couverte : les horaires SNCF vont du {schedule.start:%d/%m/%Y} au {schedule.end:%d/%m/%Y}.")


def schedule_legs(schedule: Schedule, origins: set[str], max_minutes: int, day: date,
                  earliest: datetime, window_end: datetime):
    latest = window_end + timedelta(minutes=max_minutes + 60)
    days = {}
    day = day - timedelta(days=schedule.max_seconds // 86400 + 1)
    while day <= latest.astimezone(PARIS).date():
        # GTFS time is measured from local noon minus twelve elapsed hours.
        anchor = datetime.combine(day, datetime.min.time().replace(hour=12), PARIS).astimezone(timezone.utc) - timedelta(hours=12)
        days[day] = (schedule.services(day), anchor)
        day += timedelta(days=1)

    def legs(codes, first=False):
        candidates = {trip.identity: trip for code in codes for trip in schedule.by_stop.get(code, [])}
        for trip in candidates.values():
            for active, anchor in days.values():
                if trip.service not in active:
                    continue
                for index, call in enumerate(trip.calls):
                    if call.station.code not in codes or call.departure is None or not call.pickup:
                        continue
                    dep = anchor + timedelta(seconds=call.departure)
                    if dep < earliest or dep > latest or first and dep >= window_end:
                        continue
                    for arrival in trip.calls[index + 1:]:
                        if not arrival.station.code or arrival.station.code in origins or arrival.arrival is None or not arrival.dropoff:
                            continue
                        end = anchor + timedelta(seconds=arrival.arrival)
                        if not 0 < (end - dep).total_seconds() <= max_minutes * 60:
                            continue
                        yield {"start": dep, "end": end, "basis": "scheduled",
                               "train": {"number": trip.number, "calls": trip.identity, "departure": {"code": call.station.code}},
                               "arrival": {"code": arrival.station.code, "name": arrival.station.name}}

    return legs


def scheduled_journeys(schedule: Schedule, origins: set[str], max_minutes: int,
                       direct_only: bool, departure_at: datetime):
    start = departure_in_paris(departure_at)
    check_day(schedule, start.date())
    earliest = start.astimezone(timezone.utc)
    midnight = datetime.combine(start.date() + timedelta(days=1), datetime.min.time(), PARIS).astimezone(timezone.utc)
    window_end = min(earliest + timedelta(hours=2), midnight)
    legs = schedule_legs(schedule, origins, max_minutes, start.date(), earliest, window_end)
    first_legs = sorted(legs(origins, True), key=lambda leg: (leg["start"], leg["end"], leg["arrival"]["code"]))
    result = combine_reachable_legs(first_legs, legs, max_minutes, direct_only, schedule.version)
    located = []
    for trip in result["journeys"]:
        station = schedule.stations[trip["destination_code"]]
        if station.lat is not None and station.lon is not None:
            located.append({**trip, "station": {"name": station.name, "codes": [station.code],
                                               "lat": station.lat, "lon": station.lon, "kind": "station"}})
    result.update(unlocated_count=len(result["journeys"]) - len(located), journeys=located,
                  mode="scheduled", coverage_start=schedule.start.isoformat(), coverage_end=schedule.end.isoformat(),
                  departure_at=start.isoformat(), window_end=window_end.astimezone(PARIS).isoformat(),
                  notice="Horaires prévisionnels SNCF (GTFS), pas du temps réel. Départs sur la date choisie dans les deux heures suivant l’heure demandée. "
                         "Trains uniquement, sans cars de substitution. Une correspondance dans la même gare nécessite 5 à 60 minutes. "
                         "Vérifiez les billets, travaux et perturbations avant de partir.")
    return result


async def find_reachable_scheduled(origins: set[str], max_minutes: int, direct_only: bool, departure_at: datetime):
    schedule = await get_schedule()
    return await asyncio.to_thread(scheduled_journeys, schedule, origins, max_minutes, direct_only, departure_at)


def daily_journeys(schedule: Schedule, origins: set[str], destinations: set[str],
                   max_minutes: int, direct_only: bool, day: date):
    check_day(schedule, day)
    earliest = datetime.combine(day, datetime.min.time(), PARIS).astimezone(timezone.utc)
    midnight = datetime.combine(day + timedelta(days=1), datetime.min.time(), PARIS).astimezone(timezone.utc)
    legs = schedule_legs(schedule, origins, max_minutes, day, earliest, midnight)
    first = sorted(legs(origins, True), key=lambda leg: (leg["start"], leg["end"]))

    def onward(codes):
        return (leg for leg in legs(codes) if leg["arrival"]["code"] in destinations)

    result = combine_reachable_legs(first, onward, max_minutes, direct_only, schedule.version,
                                   all_departures=True, destination_codes=destinations)
    result.update(mode="scheduled", date=day.isoformat(),
                  notice="Horaires prévisionnels SNCF de toute la journée, selon la durée et le choix de correspondance. "
                         "Les horaires passés ne confirment pas qu’un train est parti. Vérifiez les billets et perturbations.")
    return result


async def find_daily_journeys(origins: set[str], destinations: set[str], max_minutes: int,
                              direct_only: bool, day: date):
    schedule = await get_schedule()
    return await asyncio.to_thread(daily_journeys, schedule, origins, destinations, max_minutes, direct_only, day)
