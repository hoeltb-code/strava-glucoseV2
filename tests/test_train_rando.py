import asyncio
import json
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import train_rando as train
from app.routers.train_rando import router


def feed(journeys):
    return f"""<Siri xmlns="http://www.siri.org.uk/siri"><ServiceDelivery>
    <EstimatedTimetableDelivery><ResponseTimestamp>2026-03-29T00:00:00Z</ResponseTimestamp>
    <EstimatedJourneyVersionFrame>{journeys}</EstimatedJourneyVersionFrame>
    </EstimatedTimetableDelivery></ServiceDelivery></Siri>""".encode()


def journey(number="42", cancellation="", expected="2026-03-29T03:10:00+02:00", inaccurate="false"):
    return f"""<EstimatedVehicleJourney><VehicleMode>rail</VehicleMode>
    <TrainNumbers><TrainNumberRef>{number}</TrainNumberRef></TrainNumbers>
    <ProductCategoryRef>FR:TypeOfProductCategory::regionalRail::</ProductCategoryRef>
    <DestinationName>Destination</DestinationName>{cancellation}
    <EstimatedCalls>
    <EstimatedCall><StopPointRef>FR:ScheduledStopPoint::87746008</StopPointRef><StopPointName>Annecy</StopPointName>
    <AimedDepartureTime>2026-03-29T01:55:00+01:00</AimedDepartureTime>
    {f'<ExpectedDepartureTime>{expected}</ExpectedDepartureTime>' if expected else ''}
    <PredictionInaccurate>{inaccurate}</PredictionInaccurate></EstimatedCall>
    <EstimatedCall><StopPointRef>FR:ScheduledStopPoint::87746149</StopPointRef><StopPointName>Rumilly</StopPointName>
    <AimedArrivalTime>2026-03-29T03:30:00+02:00</AimedArrivalTime>
    <ExpectedArrivalTime>2026-03-29T03:40:00+02:00</ExpectedArrivalTime></EstimatedCall>
    </EstimatedCalls><IsCompleteStopSequence>true</IsCompleteStopSequence></EstimatedVehicleJourney>"""


class TrainFeedTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 3, 29, 0, 0, tzinfo=timezone.utc)

    def test_direct_order_delay_and_dst(self):
        result = train.parse_timetable(feed(journey()), {"87746008"}, {"87746149"}, self.now)
        self.assertEqual(len(result["trains"]), 1)
        item = result["trains"][0]
        self.assertEqual((item["delay_minutes"], item["status"], item["duration_minutes"]), (15, "delayed", 30))
        self.assertEqual((item["departure_index"], item["arrival_index"], item["intermediate_stops"]), (0, 1, 0))
        self.assertEqual(train.parse_timetable(feed(journey()), {"87746149"}, {"87746008"}, self.now)["trains"], [])

    def test_missing_and_inaccurate_predictions_are_not_on_time(self):
        for expected, inaccurate in [("", "false"), ("2026-03-29T01:55:00+01:00", "true")]:
            item = train.parse_timetable(feed(journey(expected=expected, inaccurate=inaccurate)), {"87746008"}, set(), self.now)["trains"][0]
            self.assertIsNone(item["delay_minutes"])
            self.assertEqual(item["status"], "unknown")

    def test_duration_uses_consistent_schedule_or_predictions(self):
        xml = feed(journey(expected=""))
        item = train.parse_timetable(xml, {"87746008"}, {"87746149"}, self.now)["trains"][0]
        self.assertEqual((item["duration_minutes"], item["duration_basis"]), (35, "scheduled"))
        item = train.parse_timetable(feed(journey()), {"87746008"}, {"87746149"}, self.now)["trains"][0]
        self.assertEqual((item["duration_minutes"], item["duration_basis"]), (30, "estimated"))

    def test_cancelled_and_missing_routes(self):
        xml = feed(journey(cancellation="<Cancellation>true</Cancellation>"))
        item = train.parse_timetable(xml, {"87746008"}, {"87746149"}, self.now)["trains"][0]
        self.assertEqual(item["status"], "cancelled")
        self.assertEqual(train.parse_timetable(xml, {"99999999"}, set(), self.now)["trains"], [])
        xml = feed(journey().replace("<AimedArrivalTime>", "<Cancellation>true</Cancellation><AimedArrivalTime>", 1))
        item = train.parse_timetable(xml, {"87746008"}, {"87746149"}, self.now)["trains"][0]
        self.assertEqual(item["status"], "cancelled")
        unknown = feed(journey().replace("regionalRail", "unknownCategory"))
        self.assertIsNone(train.parse_timetable(unknown, {"87746008"}, set(), self.now)["trains"][0]["category"])

    def test_alert_matches_train_and_validity_not_just_number(self):
        alerts = b"""<Siri xmlns="http://www.siri.org.uk/siri"><ServiceDelivery><SituationExchangeDelivery>
        <Situations><PtSituationElement><ValidityPeriod><StartTime>2026-03-29T00:00:00Z</StartTime>
        <EndTime>2026-03-29T03:00:00Z</EndTime></ValidityPeriod><Summary xml:lang="FR">Incident</Summary>
        <Affects><AffectedVehicleJourney><VehicleJourneyRef>42</VehicleJourneyRef></AffectedVehicleJourney></Affects>
        </PtSituationElement></Situations></SituationExchangeDelivery></ServiceDelivery></Siri>"""
        trains = train.parse_timetable(feed(journey()), {"87746008"}, set(), self.now)["trains"]
        self.assertEqual(train.parse_alerts(alerts, trains)[0]["summary"], "Incident")
        self.assertEqual(train.parse_alerts(alerts.replace(b"2026-03-29T03:00:00Z", b"2026-03-29T00:30:00Z"), trains), [])
        self.assertEqual(train.parse_alerts(alerts.replace(b"<VehicleJourneyRef>42</VehicleJourneyRef>", b"<VehicleJourneyRef>99</VehicleJourneyRef>"), trains), [])

    def test_invalid_source_and_partial_alert_failure(self):
        with self.assertRaises(train.FeedError):
            train.parse_timetable(b"<bad>", set(), set(), self.now)
        with self.assertRaises(train.FeedError):
            train.parse_timetable(feed("").replace(b"<ResponseTimestamp>", b"<Status>false</Status><ResponseTimestamp>"), set(), set(), self.now)
        with patch.object(train, "fetch_bytes", new=AsyncMock(side_effect=[feed(journey()), train.FeedError("alerte indisponible")])):
            result = asyncio.run(train.find_trains({"87746008"}, set()))
        self.assertEqual(result["alerts_error"], "alerte indisponible")
        self.assertEqual(result["alerts"], [])

    def test_geographic_search_requests_source_distance_order(self):
        payload = json.dumps({"results": [
            {"nom": "Loin", "codes_uic": "87746008", "position_geographique": {"lat": 45.92, "lon": 6.12}},
            {"nom": "Proche", "codes_uic": "87746149", "position_geographique": {"lat": 45.90, "lon": 6.12}},
        ]}).encode()
        with patch.object(train, "fetch_bytes", new=AsyncMock(return_value=payload)) as fetch:
            stations = asyncio.run(train.search_stations(lat=45.9, lon=6.12))
        self.assertEqual(stations[0]["name"], "Proche")
        self.assertEqual(fetch.await_args.args[1]["order_by"], "distance(position_geographique,geom'POINT(6.120000 45.900000)')")

    def test_source_response_size_is_limited(self):
        transport = httpx.MockTransport(lambda request: httpx.Response(200, content=b"12345"))
        with patch.object(train, "MAX_FEED_BYTES", 4), patch.object(train.httpx, "AsyncHTTPTransport", return_value=transport):
            with self.assertRaises(train.FeedError):
                asyncio.run(train.fetch_bytes(train.TIMETABLE_URL))


class TrainApiTests(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        app.include_router(router)
        @app.middleware("http")
        async def session(request, call_next):
            request.scope["session"] = {"user_id": 1}
            return await call_next(request)
        self.client = TestClient(app)
        self.addCleanup(self.client.close)

    def test_invalid_codes_cannot_form_proxy_requests(self):
        with patch.object(train, "find_trains", new=AsyncMock()) as fetch:
            response = self.client.post("/ui/train-rando/api/departures", json={"origin": "http://example.test"})
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.headers["cache-control"], "no-store")
        fetch.assert_not_awaited()

    def test_station_search_and_source_failure(self):
        with patch.object(train, "search_stations", new=AsyncMock(return_value=[])):
            response = self.client.post("/ui/train-rando/api/stations", json={"q": "Gare inexistante"})
        self.assertEqual(response.json(), {"stations": []})
        self.assertEqual(response.headers["cache-control"], "no-store")
        with patch.object(train, "find_trains", new=AsyncMock(side_effect=train.FeedError("indisponible"))):
            response = self.client.post("/ui/train-rando/api/departures", json={"origin": "87746008"})
        self.assertEqual(response.status_code, 503)
        self.assertIn("indisponible", response.json()["detail"])

    def test_unauthenticated_requests_are_rejected(self):
        app = FastAPI()
        app.include_router(router)
        @app.middleware("http")
        async def session(request, call_next):
            request.scope["session"] = {}
            return await call_next(request)
        with TestClient(app) as client:
            response = client.post("/ui/train-rando/api/stations", json={"q": "Annecy"})
            self.assertEqual(response.status_code, 401)
            self.assertEqual(response.headers["cache-control"], "no-store")


if __name__ == "__main__":
    unittest.main()
