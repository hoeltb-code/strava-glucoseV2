import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app import route_generator as routes
from app.routers.route_generator import router


def configuration(**changes):
    return routes.Configuration(**{
        "mode": "crossing", "start": {"lat": 45.9, "lon": 6.12, "name": "A"},
        "end": {"lat": 45.9, "lon": 6.14, "name": "B"},
        "distance_km": 2, "distance_max": 3, "gain_target": 0, "categories": [], **changes,
    })


def payload():
    return {
        "geometry": {"type": "LineString", "coordinates": [[6.12 + i * .0005, 45.9] for i in range(41)]},
        "portions": [{"steps": [
            {"distance": 1000, "attributes": {"nature": "Sentier", "cleabs": "trail", "importance": "5"}},
            {"distance": 500, "attributes": {"nature": "Route à 1 chaussée", "cleabs": "road", "importance": "3"}},
        ]}],
    }


class RouteGeneratorTests(unittest.TestCase):
    def test_station_confirmation_uses_uic_not_display_name(self):
        async def check():
            start = {"lat": 45.803471, "lon": 5.84691, "name": "Chindrieux",
                     "kind": "station", "codes": ["87741116"]}
            end = {"lat": 45.688161, "lon": 5.909371, "name": "Aix-les-Bains le Revard",
                   "kind": "station", "codes": ["87741132"]}
            config = configuration(mode="stations", start=start, end=end, distance_max=100)
            records = [[start], [{**end, "name": "Aix-les-Bains-Le-Revard"}]]
            with patch.object(routes, "stations_by_codes", new=AsyncMock(side_effect=records)) as lookup:
                generator = routes.generate(config)
                try:
                    await anext(generator)
                    event = await anext(generator)
                    self.assertEqual(event["phase"], "Recherche des points d’intérêt")
                    self.assertEqual([call.args[0] for call in lookup.await_args_list],
                                     [["87741116"], ["87741132"]])
                finally:
                    await generator.aclose()
        asyncio.run(check())

    def test_station_confirmation_still_rejects_wrong_uic_or_position(self):
        async def check():
            start = {"lat": 45.9, "lon": 6.12, "name": "A",
                     "kind": "station", "codes": ["87741116"]}
            end = {**start, "lon": 6.14, "codes": ["87741132"]}
            config = configuration(mode="stations", start=start, end=end)
            for record in ({**start, "codes": ["87741132"]}, {**start, "lat": 45.902}):
                with self.subTest(record=record), \
                     patch.object(routes, "stations_by_codes", new=AsyncMock(return_value=[record])):
                    generator = routes.generate(config)
                    try:
                        await anext(generator)
                        with self.assertRaisesRegex(routes.RouteError, "Gare voyageur non confirmée"):
                            await anext(generator)
                    finally:
                        await generator.aclose()
        asyncio.run(check())

    def test_impossible_mandatory_points_and_invalid_bounds(self):
        for changes in ({"distance_km": 1, "distance_max": 1}, {"distance_min": 3},
                        {"gain_min": 100}, {"start": {"lat": float("nan"), "lon": 6}},
                        {"mode": "loop", "end": None, "return_only": True}):
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                configuration(**changes)

    def test_candidates_keep_mandatory_order_and_budget(self):
        config = configuration(via=[{"lat": 45.901, "lon": 6.13, "name": "Passage"}])
        pois = [{"lat": 45.902, "lon": 6.131, "name": "Panorama", "id": "node/1", "routable": True}]
        sequences = routes.candidate_sequences(config, pois, 3)
        self.assertLessEqual(len(sequences), 3)
        self.assertGreater(len(sequences), 1)
        for sequence in sequences:
            self.assertEqual(sequence[0], config.start)
            self.assertEqual(sequence[-1], config.end)
            self.assertIn(config.via[0], sequence)

    def test_optional_gain_and_simple_return_do_not_create_hidden_targets(self):
        config = configuration(gain_target=None, return_only=True, distance_max=100)
        sequences = routes.candidate_sequences(config, [{"id": "node/1", "routable": True, "lat": 45.9, "lon": 6.13, "name": "Sommet"}], 10)
        self.assertEqual(sequences, [[config.start, config.end]])
        metrics = {"distance_km": 8, "gain_m": 1400, "loss_m": 1000, "altitude_max": 2000,
                   "slope_max_100m": 40, "duration_minutes": 180, "repetition_percent": 0}
        terrain = routes.terrain_analysis(payload())
        self.assertEqual(routes.constraint_failures(metrics, terrain, config), [])
        score = routes.score_route(metrics, terrain, [], config, routes.SCORE_WEIGHTS)
        self.assertFalse(score["score_details"]["distance"]["known"])
        self.assertFalse(score["score_details"]["gain"]["known"])
        ordinary = configuration(gain_target=None, distance_max=100)
        score = routes.score_route(metrics, terrain, [], ordinary, routes.SCORE_WEIGHTS)
        self.assertFalse(score["score_details"]["gain"]["known"])
        self.assertTrue(score["score_details"]["distance"]["known"])
        routes.ranking_key({**score, "metrics": metrics, "terrain": terrain}, ordinary)

    def test_terrain_is_distance_weighted_and_unknown_surface_is_not_natural(self):
        terrain = routes.terrain_analysis(payload())
        self.assertAlmostEqual(terrain["paths_percent"], 1000 / 1500 * 100)
        self.assertIsNone(terrain["asphalt_percent"])
        self.assertIsNone(terrain["natural_surface_percent"])
        self.assertIsNone(terrain["difficulty"])
        forbidden = payload()
        forbidden["portions"][0]["steps"][0]["attributes"]["acces_pieton"] = "interdit"
        with self.assertRaises(routes.RouteError):
            routes.terrain_analysis(forbidden)

    def test_altitude_sampling_preserves_distance_and_duration_without_double_penalty(self):
        coordinates = payload()["geometry"]["coordinates"]
        distances = routes.cumulative_distances(coordinates)
        samples = routes.resample(coordinates, distances)
        self.assertEqual(samples[0][2], 0)
        self.assertEqual(samples[-1][2], distances[-1])
        profile = [{"lat": 45.9, "lon": 6.12, "distance_m": i * 50, "altitude": 400 + i * 5} for i in range(21)]
        metrics = routes.profile_metrics(profile, configuration(flat_kmh=4, ascent_mph=400, pause_minutes=5))
        self.assertEqual(metrics["gain_m"], 100)
        self.assertEqual(metrics["moving_minutes"], 15)
        self.assertEqual(metrics["duration_minutes"], 20)
        self.assertEqual(metrics["slope_max_100m"], 10)

    def test_similarity_detects_reverse_and_separates_distinct_routes(self):
        coordinates = payload()["geometry"]["coordinates"]
        self.assertGreater(routes.route_similarity(coordinates, list(reversed(coordinates))), .85)
        shifted = [[lon, lat + .002] for lon, lat in coordinates]
        self.assertLess(routes.route_similarity(coordinates, shifted), .1)

    def test_unknown_constraints_are_not_silently_accepted_or_rewarded(self):
        config = configuration(asphalt_max=20, require_known_difficulty=True)
        terrain = routes.terrain_analysis(payload())
        metrics = {"distance_km": 2, "gain_m": 0, "loss_m": 0, "altitude_max": 450,
                   "slope_max_100m": 0, "repetition_percent": 0, "duration_minutes": 30}
        failures = routes.constraint_failures(metrics, terrain, config)
        self.assertTrue(any("bitume" in item for item in failures))
        self.assertTrue(any("Difficulté" in item for item in failures))
        score = routes.score_route(metrics, terrain, [], config, routes.SCORE_WEIGHTS)
        self.assertEqual(score["score_details"]["asphalt"]["points"], 0)
        self.assertFalse(score["score_details"]["marked"]["known"])
        self.assertLess(score["score_coverage"], 100)

    def test_unavailable_pois_are_not_marked_as_known_zero(self):
        async def check():
            profile = [{"lat": 45.9, "lon": 6.12, "distance_m": 0, "altitude": 400},
                       {"lat": 45.9, "lon": 6.14, "distance_m": 1500, "altitude": 500}]
            with patch.object(routes, "find_pois", new=AsyncMock(side_effect=routes.RouteError("Source indisponible"))), \
                 patch.object(routes, "route_geometry", new=AsyncMock(return_value=payload())), \
                 patch.object(routes, "elevation_profile", new=AsyncMock(return_value=profile)):
                events = [event async for event in routes.generate(configuration(categories=["peak"]), budget=1, interval=0)]
            details = events[-1]["routes"][0]["score_details"]
            self.assertFalse(details["pois"]["known"])
            self.assertFalse(details["diversity"]["known"])
        asyncio.run(check())

    def test_thresholds_are_checked_before_rounding(self):
        config = configuration(gain_target=100, gain_max=100)
        profile = [{"lat": 45.9, "lon": 6.12, "distance_m": 0, "altitude": 400},
                   {"lat": 45.9, "lon": 6.14, "distance_m": 1500, "altitude": 500.4}]
        metrics = routes.profile_metrics(profile, config)
        metrics.update(distance_km=1.5, repetition_percent=0)
        failures = routes.constraint_failures(metrics, routes.terrain_analysis(payload()), config)
        self.assertTrue(any("D+" in item for item in failures))

    def test_poi_area_centers_are_display_only_and_outside_ellipse_is_removed(self):
        result = {"elements": [
            {"type": "way", "id": 1, "center": {"lat": 45.9, "lon": 6.13}, "tags": {"water": "lake", "name": "Lac"}},
            {"type": "node", "id": 2, "lat": 45.9, "lon": 6.13, "tags": {"natural": "peak", "name": "Sommet"}},
            {"type": "node", "id": 3, "lat": 46, "lon": 6.13, "tags": {"natural": "peak", "name": "Loin"}},
        ]}
        with patch.object(routes, "source_json", new=AsyncMock(return_value=result)):
            pois = asyncio.run(routes.find_pois(configuration(categories=["lake", "peak"])))
        self.assertEqual({p["name"] for p in pois}, {"Lac", "Sommet"})
        self.assertFalse(next(p for p in pois if p["name"] == "Lac")["routable"])
        self.assertTrue(next(p for p in pois if p["name"] == "Sommet")["routable"])

    def test_provider_quota_and_http500_never_retry(self):
        async def check(status, headers):
            transport = httpx.MockTransport(lambda request: httpx.Response(status, headers=headers, json={}))
            with patch.object(routes.httpx, "AsyncHTTPTransport", return_value=transport):
                with self.assertRaises(routes.RouteError) as caught:
                    await routes.source_json("route", {"start": "6,45"})
            self.assertTrue(caught.exception.stop)
            if status == 429:
                self.assertEqual(caught.exception.retry_after, 12)
        asyncio.run(check(429, {"Retry-After": "12"}))
        asyncio.run(check(500, {}))

    def test_streamed_results_and_cancellation_stop_before_next_request(self):
        async def elevation(samples):
            return [{"lon": p[0], "lat": p[1], "distance_m": p[2], "altitude": 450} for p in samples]
        async def check():
            poi = {"id": "node/1", "category": "peak", "lat": 45.9, "lon": 6.13, "name": "Sommet", "routable": True}
            with patch.object(routes, "route_geometry", new=AsyncMock(return_value=payload())) as routing, \
                 patch.object(routes, "find_pois", new=AsyncMock(return_value=[poi])), \
                 patch.object(routes, "elevation_profile", new=elevation):
                config = configuration(categories=["peak"])
                self.assertEqual(len(routes.candidate_sequences(config, [poi], 2)), 2)
                stream = routes.generate(config, budget=2, interval=0)
                events = []
                async for event in stream:
                    events.append(event)
                    if event["type"] == "results":
                        await stream.aclose()
                        break
                self.assertEqual(routing.await_count, 1)
                route = next(e for e in events if e["type"] == "results")["routes"][0]
                self.assertEqual(len(route["geometry"]["coordinates"]), len(route["distances_m"]))
                self.assertEqual(route["metrics"]["gain_m"], 0)
                self.assertEqual(route["terrain"]["surface_unknown_percent"], 100)
        asyncio.run(check())

    def test_no_invented_route_after_provider_failure(self):
        async def check():
            with patch.object(routes, "route_geometry", new=AsyncMock(side_effect=routes.RouteError("indisponible", stop=True))) as routing:
                events = [event async for event in routes.generate(configuration(), budget=20)]
            self.assertEqual(routing.await_count, 1)
            self.assertEqual(events[-1]["routes"], [])
            self.assertEqual(events[-1]["excluded"], 1)
        asyncio.run(check())


class RouteApiTests(unittest.TestCase):
    def client(self, user_id):
        app = FastAPI()
        app.include_router(router)
        @app.middleware("http")
        async def session(request, call_next):
            request.scope["session"] = {"user_id": user_id} if user_id else {}
            response = await call_next(request)
            response.headers["Cache-Control"] = "no-store"
            return response
        return TestClient(app)

    def test_authentication_and_validation(self):
        with self.client(None) as client:
            response = client.post("/ui/route-generator/api/places", json={"q": "Annecy"})
            self.assertEqual(response.status_code, 401)
        with self.client(10) as client:
            response = client.post("/ui/route-generator/api/generate", json={"url": "https://example.test"})
            self.assertEqual(response.status_code, 422)
            self.assertEqual(response.headers["cache-control"], "no-store")

    def test_result_stream_shape(self):
        async def fake(*args, **kwargs):
            yield {"type": "progress", "phase": "Test"}
            yield {"type": "done", "routes": [], "message": "Aucun parcours"}
        with self.client(10) as client, patch.object(routes, "generate", new=fake):
            response = client.post("/ui/route-generator/api/generate", json=configuration().model_dump(mode="json"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual([json.loads(line)["type"] for line in response.text.splitlines()], ["progress", "done"])
        self.assertEqual(response.headers["cache-control"], "no-store")


if __name__ == "__main__":
    unittest.main()
