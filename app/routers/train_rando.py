"""API de consultation sans stockage des données ferroviaires."""

import math
import re

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app import train_rando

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
