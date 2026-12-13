"""Authenticated transient route generation; no arbitrary remote URLs."""

import json
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from app import route_generator as engine
from app.settings import settings
from app.train_rando import FeedError, search_stations

router = APIRouter(prefix="/ui/route-generator/api")


def authenticated(request: Request):
    if not request.session.get("user_id"):
        raise HTTPException(401, "Connectez-vous pour générer un parcours.")


class PlaceQuery(BaseModel):
    q: str = Field(min_length=2, max_length=80)
    kind: Literal["place", "station"] = "place"


@router.post("/places", dependencies=[Depends(authenticated)])
async def places(query: PlaceQuery):
    try:
        if query.kind == "station":
            stations = await search_stations(query=query.q.strip())
            points = [{**s, "lon": s["lon"], "kind": "station"} for s in stations]
        else:
            points = await engine.geocode(query.q.strip())
    except (engine.RouteError, FeedError) as exc:
        return JSONResponse({"detail": str(exc)}, status_code=503, headers={"Cache-Control": "no-store"})
    return JSONResponse({"points": points}, headers={"Cache-Control": "no-store"})


@router.post("/generate", dependencies=[Depends(authenticated)])
async def generate(request: Request, config: engine.Configuration):
    async def stream():
        try:
            async for event in engine.generate(
                config, budget=settings.ROUTE_GENERATOR_REQUEST_BUDGET,
                interval=settings.ROUTE_GENERATOR_REQUEST_INTERVAL,
                similarity=settings.ROUTE_GENERATOR_SIMILARITY,
                tolerance=settings.ROUTE_GENERATOR_SIMILARITY_METERS,
            ):
                if await request.is_disconnected():
                    return
                yield json.dumps(event, ensure_ascii=False, allow_nan=False) + "\n"
        except engine.RouteError as exc:
            yield json.dumps({"type": "error", "message": str(exc), "retry_after": exc.retry_after}, ensure_ascii=False) + "\n"
    return StreamingResponse(
        stream(), media_type="application/x-ndjson",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )
