"""API de consultation sans stockage des données ferroviaires."""

import math
import re
from datetime import date, datetime, timezone

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from app import train_rando, train_schedule

router = APIRouter(prefix="/ui/train-rando/api")


def error(message, status):
    return JSONResponse({"detail": message}, status_code=status, headers={"Cache-Control": "no-store"})


class StationQuery(BaseModel):
    q: str | None = Field(default=None, max_length=80)
    lat: float | None = None
    lon: float | None = None


class DepartureQuery(BaseModel):
    origin: str = Field(max_length=100)
    destination: str = Field(default="", max_length=100)


class ReachableQuery(BaseModel):
    origin: str = Field(pattern=r"^\d{8}(?:,\d{8}){0,9}$")
    max_minutes: int = Field(ge=5, le=180)
    direct_only: bool = True
    departure_at: datetime | None = None

    @field_validator("departure_at")
    @classmethod
    def valid_departure(cls, value):
        if value is None:
            return None
        departure = train_schedule.departure_in_paris(value)
        if departure.astimezone(timezone.utc) < datetime.now(timezone.utc):
            raise ValueError("La date et l’heure de départ sont déjà passées.")
        return departure


class DailyQuery(BaseModel):
    origin: str = Field(pattern=r"^\d{8}(?:,\d{8}){0,9}$")
    destination: str = Field(pattern=r"^\d{8}(?:,\d{8}){0,9}$")
    date: date
    max_minutes: int = Field(ge=5, le=180)
    direct_only: bool = True


@router.post("/day-journeys")
async def day_journeys(request: Request, query: DailyQuery):
    if not request.session.get("user_id"):
        return error("Connectez-vous pour consulter votre journée.", 401)
    origins, destinations = set(query.origin.split(",")), set(query.destination.split(","))
    if origins & destinations or query.date < datetime.now(train_schedule.PARIS).date():
        return error("Choisissez deux gares différentes et une date à partir d’aujourd’hui.", 422)
    try:
        result = await train_schedule.find_daily_journeys(origins, destinations, query.max_minutes, query.direct_only, query.date)
    except train_schedule.ScheduleDateError as exc:
        return error(str(exc), 422)
    except train_rando.FeedError as exc:
        return error(str(exc), 503)
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@router.post("/reachable")
async def reachable(request: Request, query: ReachableQuery):
    if not request.session.get("user_id"):
        return error("Connectez-vous pour préparer votre sortie.", 401)
    try:
        origins = set(query.origin.split(","))
        if query.departure_at is not None:
            result = await train_schedule.find_reachable_scheduled(origins, query.max_minutes, query.direct_only, query.departure_at)
        else:
            result = await train_rando.find_reachable_stations(origins, query.max_minutes, query.direct_only)
    except train_schedule.ScheduleDateError as exc:
        return error(str(exc), 422)
    except train_rando.FeedError as exc:
        return error(str(exc), 503)
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@router.post("/stations")
async def stations(request: Request, query: StationQuery):
    if not request.session.get("user_id"):
        return error("Connectez-vous pour consulter les gares.", 401)
    q, lat, lon = query.q, query.lat, query.lon
    if q is not None:
        q = q.strip()
        if len(q) < 2:
            return error("Saisissez au moins deux caractères.", 422)
    elif lat is None or lon is None or not math.isfinite(lat) or not math.isfinite(lon) or abs(lat) > 90 or abs(lon) > 180:
        return error("Coordonnées géographiques invalides.", 422)
    try:
        result = await train_rando.search_stations(query=q, lat=lat, lon=lon)
    except train_rando.FeedError as exc:
        return error(str(exc), 503)
    return JSONResponse({"stations": result}, headers={"Cache-Control": "no-store"})


@router.post("/departures")
async def departures(request: Request, query: DepartureQuery):
    if not request.session.get("user_id"):
        return error("Connectez-vous pour consulter les trains.", 401)
    def codes(value):
        if not value:
            return set()
        if not re.fullmatch(r"\d{8}(?:,\d{8}){0,9}", value):
            raise ValueError("Identifiant de gare invalide.")
        return set(value.split(","))
    try:
        origins, destinations = codes(query.origin), codes(query.destination)
        if not origins or origins & destinations:
            raise ValueError("Choisissez des gares de départ et d’arrivée différentes.")
    except ValueError as exc:
        return error(str(exc), 422)
    try:
        result = await train_rando.find_trains(origins, destinations)
    except train_rando.FeedError as exc:
        return error(str(exc), 503)
    return JSONResponse(result, headers={"Cache-Control": "no-store"})
