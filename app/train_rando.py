"""Adaptateurs en mémoire des flux publics SNCF pour Train & Rando."""

import asyncio
import json
import math
import re
import unicodedata
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import httpx

STATIONS_URL = "https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/gares-de-voyageurs/records"
TIMETABLE_URL = "https://proxy.transport.data.gouv.fr/resource/sncf-siri-lite-estimated-timetable"
ALERTS_URL = "https://proxy.transport.data.gouv.fr/resource/sncf-siri-lite-situation-exchange"
NS = {"s": "http://www.siri.org.uk/siri"}
MAX_FEED_BYTES = 30_000_000


class FeedError(Exception):
    """Source distante indisponible ou réponse inexploitable."""


async def fetch_bytes(url, params=None):
    try:
        request = httpx.Request("GET", url, params=params, headers={"Cache-Control": "no-store"},
                                extensions={"timeout": httpx.Timeout(30).as_dict()})
        # AsyncClient logs full URLs at INFO, including station names or coordinates.
        async with httpx.AsyncHTTPTransport() as transport:
            response = await transport.handle_async_request(request)
            response.request = request
            try:
                response.raise_for_status()
                chunks, size = [], 0
                async for chunk in response.aiter_bytes():
                    size += len(chunk)
                    if size > MAX_FEED_BYTES:
                        raise FeedError("La réponse de la source dépasse la taille autorisée.")
                    chunks.append(chunk)
                return b"".join(chunks)
            finally:
                await response.aclose()
    except httpx.HTTPError as exc:
        raise FeedError("La source SNCF est momentanément indisponible.") from exc


def station_records(data):
    try:
        payload = json.loads(data)
        records = payload["results"]
        if not isinstance(records, list):
            raise ValueError("results is not a list")
    except (ValueError, KeyError, TypeError) as exc:
        raise FeedError("Réponse du référentiel des gares invalide.") from exc
    stations = []
    for row in records:
        if not isinstance(row, dict):
            continue
        codes = re.findall(r"(?<!\d)\d{8}(?!\d)", str(row.get("codes_uic") or ""))
        point = row.get("position_geographique")
        if not row.get("nom") or not codes or not isinstance(point, dict):
            continue
        try:
            lat, lon = float(point["lat"]), float(point["lon"])
        except (KeyError, ValueError, TypeError):
            continue
        if not math.isfinite(lat) or not math.isfinite(lon) or abs(lat) > 90 or abs(lon) > 180:
            continue
        stations.append({"name": str(row["nom"]), "codes": codes, "lat": lat, "lon": lon})
    return stations


async def stations_by_codes(codes):
    return station_records(await fetch_bytes(STATIONS_URL, {
        "where": " OR ".join(f"search(codes_uic,{json.dumps(code)})" for code in codes), "limit": 100,
    }))


async def search_stations(query=None, lat=None, lon=None):
    if query is not None:
        where = f"search(nom,{json.dumps(query, ensure_ascii=False)})"
        limit = 20
        params = {"where": where, "limit": limit}
    else:
        where = f"within_distance(position_geographique,geom'POINT({lon:.6f} {lat:.6f})',50km)"
        limit = 100
        params = {"where": where, "limit": limit,
                  "order_by": f"distance(position_geographique,geom'POINT({lon:.6f} {lat:.6f})')"}
    records = station_records(await fetch_bytes(STATIONS_URL, params))
    if query is not None:
        def normalized(value):
            decomposed = unicodedata.normalize("NFKD", value.casefold())
            return " ".join(re.sub(r"[^\w]+", " ", "".join(c for c in decomposed if not unicodedata.combining(c))).split())
        term = normalized(query)
        records.sort(key=lambda station: (normalized(station["name"]) != term, not normalized(station["name"]).startswith(term)))
    else:
        def distance(station):
            lat1, lat2 = math.radians(lat), math.radians(station["lat"])
            dlat, dlon = lat2 - lat1, math.radians(station["lon"] - lon)
            a = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
            return 6371 * 2 * math.asin(min(1, math.sqrt(a)))
        for station in records:
            station["distance_km"] = round(distance(station), 1)
        records.sort(key=lambda station: station["distance_km"])
        records = records[:10]
    return records


def text(element, path):
    found = element.find(path, NS)
    return found.text.strip() if found is not None and found.text else None


def xml_root(data):
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        raise FeedError("Le flux SNCF reçu est invalide.") from exc
    if root.tag != f"{{{NS['s']}}}Siri":
        raise FeedError("Le format du flux SNCF est inattendu.")
    return root


def instant(value):
    if not value:
        return None
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return result if result.tzinfo else None
    except ValueError:
        return None


def stop_call(element):
    ref = text(element, "s:StopPointRef") or ""
    match = re.search(r"(?<!\d)(\d{8})(?!\d)", ref)
    return {
        "code": match.group(1) if match else None,
        "name": text(element, "s:StopPointName"),
        "order": text(element, "s:Order"),
        "aimed_departure": text(element, "s:AimedDepartureTime"),
        "expected_departure": text(element, "s:ExpectedDepartureTime"),
        "aimed_arrival": text(element, "s:AimedArrivalTime"),
        "expected_arrival": text(element, "s:ExpectedArrivalTime"),
        "platform": text(element, "s:DeparturePlatformName"),
        "cancelled": text(element, "s:Cancellation") == "true",
        "inaccurate": text(element, "s:PredictionInaccurate") == "true",
    }


def travel_times(departure, arrival):
    estimated_start = instant(departure["expected_departure"])
    estimated_end = instant(arrival["expected_arrival"])
    if estimated_start and estimated_end and not departure["inaccurate"] and not arrival["inaccurate"]:
        return estimated_start, estimated_end, "estimated"
    return instant(departure["aimed_departure"]), instant(arrival["aimed_arrival"]), "scheduled"


def parse_timetable(data, origins, destinations, now=None):
    root = xml_root(data)
    delivery = root.find(".//s:EstimatedTimetableDelivery", NS)
    if delivery is None:
        raise FeedError("Le flux ne contient pas de tableau de circulations.")
    if text(delivery, "s:Status") == "false":
        raise FeedError("Le fournisseur signale une erreur sur les circulations.")
    now = now or datetime.now(timezone.utc)
    trains = []
    for journey in delivery.findall(".//s:EstimatedVehicleJourney", NS):
        if text(journey, "s:VehicleMode") not in (None, "rail"):
            continue
        elements = journey.findall("s:RecordedCalls/s:RecordedCall", NS) + journey.findall("s:EstimatedCalls/s:EstimatedCall", NS)
        calls = [stop_call(item) for item in elements]
        if all((call["order"] or "").isdigit() for call in calls):
            calls.sort(key=lambda call: int(call["order"]))
        for index, departure in enumerate(calls):
            if departure["code"] not in origins:
                continue
            dep = instant(departure["expected_departure"]) or instant(departure["aimed_departure"])
            if dep is None or dep < now:
                continue
            target_index = next((i for i in range(index + 1, len(calls)) if calls[i]["code"] in destinations), None) if destinations else None
            if destinations and target_index is None:
                continue
            arrival = calls[target_index] if target_index is not None else None
            aimed = instant(departure["aimed_departure"])
            estimated = instant(departure["expected_departure"])
            delay = round((estimated - aimed).total_seconds() / 60) if aimed and estimated and not departure["inaccurate"] else None
            cancelled = text(journey, "s:Cancellation") == "true" or departure["cancelled"] or bool(arrival and arrival["cancelled"])
            category_ref = text(journey, "s:ProductCategoryRef") or ""
            category = next((label for key, label in (("regionalRail", "Régional"), ("highSpeedRail", "Grande vitesse"), ("longDistance", "Longue distance"), ("interregionalRail", "Interrégional")) if f"::{key}::" in category_ref), None)
            duration, duration_basis = None, None
            if arrival:
                duration_start, duration_end, duration_basis = travel_times(departure, arrival)
                if duration_start and duration_end and duration_end >= duration_start:
                    duration = round((duration_end - duration_start).total_seconds() / 60)
                else:
                    duration_basis = None
            trains.append({
                "number": text(journey, "s:TrainNumbers/s:TrainNumberRef"),
                "category": category, "line": text(journey, "s:PublishedLineName"),
                "destination": text(journey, "s:DestinationName"),
                "departure": departure, "arrival": arrival,
                "duration_minutes": duration, "duration_basis": duration_basis,
                "delay_minutes": delay,
                "status": "cancelled" if cancelled else "unknown" if delay is None else "delayed" if delay > 0 else "on_time",
                "intermediate_stops": target_index - index - 1 if target_index is not None else None,
                "departure_index": index, "arrival_index": target_index,
                "complete_stops": text(journey, "s:IsCompleteStopSequence") == "true",
                "calls": calls,
            })
    trains.sort(key=lambda train: instant(train["departure"]["expected_departure"]) or instant(train["departure"]["aimed_departure"]))
    departures = [instant(t["departure"]["expected_departure"]) or instant(t["departure"]["aimed_departure"]) for t in trains]
    return {"trains": trains, "source_time": text(delivery, "s:ResponseTimestamp"),
            "coverage_start": min(departures).isoformat() if departures else None,
            "coverage_end": max(departures).isoformat() if departures else None}


def reachable_journeys(data, origins, max_minutes, direct_only=True, now=None):
    now = now or datetime.now(timezone.utc)
    board = parse_timetable(data, origins, set(), now)

    def legs(trains):
        for train in trains:
            if train["status"] == "cancelled":
                continue
            departure = train["departure"]
            for arrival in train["calls"][train["departure_index"] + 1:]:
                if not arrival["code"] or arrival["code"] in origins or arrival["cancelled"]:
                    continue
                start, end, basis = travel_times(departure, arrival)
                if start is None or end is None or start < now or not 0 < (end - start).total_seconds() <= max_minutes * 60:
                    continue
                yield {"start": start, "end": end, "basis": basis, "train": train, "arrival": arrival}

    def onward_legs(codes):
        onward = parse_timetable(data, codes, set(), now)
        return legs(onward["trains"])

    return combine_reachable_legs(list(legs(board["trains"])), onward_legs, max_minutes, direct_only, board["source_time"])


def combine_reachable_legs(first_legs, onward_legs, max_minutes, direct_only, source_time,
                           *, all_departures=False, destination_codes=None):
    """Combine des tronçons documentés, au plus une correspondance dans la même gare."""
    trips = []

    def add(first, last, transfers=0):
        if destination_codes is not None and last["arrival"]["code"] not in destination_codes:
            return
        trips.append({
            "destination_code": last["arrival"]["code"], "destination_name": last["arrival"]["name"],
            "departure": first["start"].isoformat(), "arrival": last["end"].isoformat(),
            "duration_minutes": (last["end"] - first["start"]).total_seconds() / 60,
            "duration_basis": first["basis"], "transfers": transfers,
            "transfer_name": first["arrival"]["name"] if transfers else None,
            "trains": [leg["train"]["number"] for leg in ([first, last] if transfers else [first])],
        })

    for leg in first_legs:
        add(leg, leg)
    if not direct_only:
        # Discovery is bounded; a selected station's day summary must include later departures.
        candidates = first_legs if all_departures else first_legs[:100]
        transfers = {leg["arrival"]["code"] for leg in candidates}
        indexed = {}
        for leg in onward_legs(transfers) if transfers else []:
            indexed.setdefault(leg["train"]["departure"]["code"], []).append(leg)
        for first in candidates:
            for last in indexed.get(first["arrival"]["code"], []):
                if first["train"]["calls"] == last["train"]["calls"] or (
                    first["train"]["number"] and first["train"]["number"] == last["train"]["number"]
                ):
                    continue
                wait = (last["start"] - first["end"]).total_seconds()
                if first["basis"] != last["basis"] or not 5 * 60 <= wait <= 60 * 60:
                    continue
                if (last["end"] - first["start"]).total_seconds() <= max_minutes * 60:
                    add(first, last, 1)
    if all_departures:
        trips.sort(key=lambda trip: (trip["departure"], trip["transfers"], trip["arrival"]))
    else:
        trips.sort(key=lambda trip: (trip["transfers"], -trip["duration_minutes"], trip["departure"]))
    unique = {}
    for trip in trips:
        key = (trip["destination_code"], trip["departure"], trip["arrival"], tuple(trip["trains"])) if all_departures else trip["destination_code"]
        unique.setdefault(key, trip)
    journeys = list(unique.values())
    return {"journeys": journeys if all_departures else journeys[:20], "source_time": source_time}


async def find_reachable_stations(origins, max_minutes, direct_only=True):
    data = await fetch_bytes(TIMETABLE_URL)
    result = await asyncio.to_thread(reachable_journeys, data, origins, max_minutes, direct_only)
    journeys = result["journeys"]
    if journeys:
        codes = [trip["destination_code"] for trip in journeys]
        records = await stations_by_codes(codes)
        located = {code: station for station in records for code in station["codes"]}
        result["journeys"] = [
            {**trip, "station": {**located[trip["destination_code"]], "kind": "station"}}
            for trip in journeys if trip["destination_code"] in located
        ]
    result["unlocated_count"] = len(journeys) - len(result["journeys"])
    result["notice"] = (
        "Flux temps réel partiel : départs généralement dans les 60 prochaines minutes, pas un horaire futur exhaustif. "
        "Une correspondance éventuelle est vérifiée dans le même flux, avec au moins 5 minutes, sans garantie de faisabilité."
    )
    return result


def french_text(element, name):
    choices = element.findall(f"s:{name}", NS)
    for item in choices:
        if (item.get("{http://www.w3.org/XML/1998/namespace}lang") or "").lower() == "fr" and item.text:
            return item.text.strip()
    return None


def parse_alerts(data, trains):
    root = xml_root(data)
    delivery = root.find(".//s:SituationExchangeDelivery", NS)
    if delivery is None:
        raise FeedError("Le flux ne contient pas de données de perturbation.")
    if text(delivery, "s:Status") == "false":
        raise FeedError("Le fournisseur signale une erreur sur les perturbations.")
    alerts = []
    for situation in delivery.findall(".//s:PtSituationElement", NS):
        refs = {item.text.strip() for item in situation.findall(".//s:AffectedVehicleJourney/s:VehicleJourneyRef", NS) if item.text}
        start = instant(text(situation, "s:ValidityPeriod/s:StartTime"))
        end = instant(text(situation, "s:ValidityPeriod/s:EndTime"))
        matched = sorted({train["number"] for train in trains
                          if train["number"] in refs
                          and (departure := instant(train["departure"]["expected_departure"]) or instant(train["departure"]["aimed_departure"]))
                          and start and start <= departure
                          and (end is None or departure <= end)})
        if not matched:
            continue
        alerts.append({
            "summary": french_text(situation, "Summary"),
            "description": french_text(situation, "Description"),
            "severity": text(situation, "s:Severity"),
            "start": text(situation, "s:ValidityPeriod/s:StartTime"),
            "end": text(situation, "s:ValidityPeriod/s:EndTime"),
            "trains": matched,
        })
    return alerts


async def find_trains(origins, destinations):
    timetable = await fetch_bytes(TIMETABLE_URL)
    result = await asyncio.to_thread(parse_timetable, timetable, origins, destinations)
    try:
        alerts_data = await fetch_bytes(ALERTS_URL)
        result["alerts"] = await asyncio.to_thread(parse_alerts, alerts_data, result["trains"])
        result["alerts_error"] = None
    except FeedError as exc:
        result["alerts"] = []
        result["alerts_error"] = str(exc)
    return result
