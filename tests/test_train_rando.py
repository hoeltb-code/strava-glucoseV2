import asyncio
import io
import json
import unittest
import zipfile
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import train_rando as train
from app import train_schedule as schedule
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


def scheduled_feed(changes=None):
    files = {
        "feed_info.txt": "feed_version,feed_start_date,feed_end_date\nfixture,20260101,20261231\n",
        "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nS,1,1,1,1,1,0,0,20260101,20261231\n",
        "calendar_dates.txt": "service_id,date,exception_type\nS,20261213,1\nS,20261215,2\n",
        "stops.txt": "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\nA87746008,Annecy,45.9,6.1,1,\na87746008,Annecy quai,45.9,6.1,0,A87746008\nB87746149,Rumilly,45.8,5.9,1,\nb87746149,Rumilly quai,45.8,5.9,0,B87746149\nC87741132,Aix,45.7,5.9,1,\nD87741256,Autre,45.6,5.9,1,\n",
        "routes.txt": "route_id,route_type\nRAIL,2\nBUS,3\n",
        "trips.txt": "route_id,service_id,trip_id,trip_headsign\nRAIL,S,T1,42\nRAIL,S,T2,84\nBUS,S,CAR,999\n",
        "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence,pickup_type,drop_off_type\nT1,08:30:00,08:30:00,b87746149,2,0,0\nT1,08:10:00,08:10:00,a87746008,1,0,0\nT2,08:36:00,08:36:00,B87746149,1,0,0\nT2,08:50:00,08:50:00,C87741132,2,0,0\nCAR,08:15:00,08:15:00,A87746008,1,0,0\nCAR,08:30:00,08:30:00,D87741256,2,0,0\n",
    }
    files.update(changes or {})
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


class ScheduledTrainTests(unittest.TestCase):
    def lookup(self, data=None, departure=None, minutes=45, direct=True):
        parsed = schedule.parse_schedule(data if data is not None else scheduled_feed())
        return schedule.scheduled_journeys(parsed, {"87746008"}, minutes, direct, departure or datetime(2026, 12, 13, 8))

    def test_calendar_exceptions_dates_and_departure_window(self):
        result = self.lookup()
        self.assertEqual([(trip["station"]["name"], trip["duration_minutes"]) for trip in result["journeys"]], [("Rumilly", 20)])
        self.assertEqual((result["mode"], result["coverage_end"]), ("scheduled", "2026-12-31"))
        for departure in (datetime(2026, 12, 12, 8), datetime(2026, 12, 15, 8), datetime(2026, 12, 13, 9)):
            self.assertEqual(self.lookup(departure=departure)["journeys"], [])
        files = {"stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,10:00:00,10:00:00,A87746008,1\nT1,10:20:00,10:20:00,B87746149,2\n"}
        self.assertEqual(self.lookup(scheduled_feed(files))["journeys"], [])

    def test_verified_connection_duration_and_same_station(self):
        trips = self.lookup(direct=False)["journeys"]
        indirect = next(trip for trip in trips if trip["station"]["name"] == "Aix")
        self.assertEqual((indirect["duration_minutes"], indirect["transfers"], indirect["trains"]), (40, 1, ["42", "84"]))
        original = zipfile.ZipFile(io.BytesIO(scheduled_feed())).read("stop_times.txt").decode()
        for changed, minutes in [
            (original, 39), (original.replace("08:36", "08:34"), 45),
            (original.replace("08:36", "09:31").replace("08:50", "09:50"), 180),
            (original.replace("08:36:00,B87746149", "08:36:00,D87741256"), 45),
        ]:
            trips = self.lookup(scheduled_feed({"stop_times.txt": changed}), minutes=minutes, direct=False)["journeys"]
            self.assertFalse(any(trip["destination_code"] == "87741132" for trip in trips))

    def test_previous_service_day_and_times_after_midnight(self):
        files = {
            "calendar_dates.txt": "service_id,date,exception_type\nS,20261212,1\n",
            "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,24:10:00,24:10:00,A87746008,1\nT1,24:30:00,24:30:00,B87746149,2\n",
        }
        result = self.lookup(scheduled_feed(files), datetime(2026, 12, 13, 0, 5))
        self.assertEqual(result["journeys"][0]["departure"], "2026-12-12T23:10:00+00:00")
        self.assertEqual(result["journeys"][0]["duration_minutes"], 20)
        self.assertEqual(self.lookup(scheduled_feed(files), datetime(2026, 12, 13, 0, 40))["journeys"], [])

    def test_no_boarding_or_alighting_and_bus_are_not_proposed(self):
        original = zipfile.ZipFile(io.BytesIO(scheduled_feed())).read("stop_times.txt").decode()
        for changed in (original.replace("a87746008,1,0,0", "a87746008,1,1,0"),
                        original.replace("b87746149,2,0,0", "b87746149,2,0,1")):
            self.assertEqual(self.lookup(scheduled_feed({"stop_times.txt": changed}))["journeys"], [])

    def test_dst_uses_gtfs_elapsed_time_and_rejects_ambiguous_input(self):
        files = {
            "calendar_dates.txt": "service_id,date,exception_type\nS,20260329,1\nS,20261025,1\n",
            "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,03:10:00,03:10:00,A87746008,1\nT1,03:30:00,03:30:00,B87746149,2\n",
        }
        for departure in ("2026-03-29T01:00:00+01:00", "2026-10-25T02:20:00+02:00"):
            trip = self.lookup(scheduled_feed(files), datetime.fromisoformat(departure))["journeys"][0]
            self.assertEqual(trip["duration_minutes"], 20)
            self.assertEqual(datetime.fromisoformat(trip["departure"]).astimezone(schedule.PARIS).hour, 3)
        for value in (datetime(2026, 3, 29, 2, 30), datetime(2026, 10, 25, 2, 30)):
            with self.assertRaises(ValueError):
                schedule.departure_in_paris(value)

    def test_invalid_and_out_of_coverage_are_explicit(self):
        with self.assertRaises(schedule.ScheduleDateError):
            self.lookup(departure=datetime(2027, 1, 1, 8))
        for data in (b"not a zip", scheduled_feed({"calendar_dates.txt": "service_id,date,exception_type\nS,20261213,3\n"})):
            with self.assertRaises(train.FeedError):
                schedule.parse_schedule(data)
        with patch.object(schedule, "MAX_UNCOMPRESSED_BYTES", 10):
            with self.assertRaises(train.FeedError):
                schedule.parse_schedule(scheduled_feed())

    def test_daily_journeys_keep_morning_afternoon_and_late_trains(self):
        with zipfile.ZipFile(io.BytesIO(scheduled_feed())) as archive:
            trips = archive.read("trips.txt").decode() + "RAIL,S,T3,43\nRAIL,S,T4,44\n"
            calls = archive.read("stop_times.txt").decode() + (
                "T3,14:10:00,14:10:00,A87746008,1,0,0\nT3,14:30:00,14:30:00,B87746149,2,0,0\n"
                "T4,23:50:00,23:50:00,A87746008,1,0,0\nT4,24:10:00,24:10:00,B87746149,2,0,0\n"
            )
        parsed = schedule.parse_schedule(scheduled_feed({"trips.txt": trips, "stop_times.txt": calls}))
        day = datetime(2026, 12, 13).date()
        result = schedule.daily_journeys(parsed, {"87746008"}, {"87746149"}, 45, True, day)
        self.assertEqual([trip["trains"] for trip in result["journeys"]], [["42"], ["43"], ["44"]])
        self.assertEqual([datetime.fromisoformat(trip["departure"]).astimezone(schedule.PARIS).hour for trip in result["journeys"]], [8, 14, 23])
        self.assertEqual(datetime.fromisoformat(result["journeys"][-1]["arrival"]).astimezone(schedule.PARIS).day, 14)
        self.assertEqual(len(schedule.scheduled_journeys(parsed, {"87746008"}, 45, True, datetime(2026, 12, 13, 8))["journeys"]), 1)
        self.assertEqual(schedule.daily_journeys(parsed, {"87746008"}, {"87741132"}, 45, True, day)["journeys"], [])
        self.assertEqual(schedule.daily_journeys(parsed, {"87746008"}, {"87746149"}, 19, True, day)["journeys"], [])

    def test_daily_connection_can_arrive_after_midnight(self):
        calls = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,23:40:00,23:40:00,A87746008,1\nT1,24:00:00,24:00:00,B87746149,2\nT2,24:06:00,24:06:00,B87746149,1\nT2,24:20:00,24:20:00,C87741132,2\n"
        parsed = schedule.parse_schedule(scheduled_feed({"stop_times.txt": calls}))
        day = datetime(2026, 12, 13).date()
        result = schedule.daily_journeys(parsed, {"87746008"}, {"87741132"}, 45, False, day)
        self.assertEqual(len(result["journeys"]), 1)
        self.assertEqual((result["journeys"][0]["transfers"], result["journeys"][0]["duration_minutes"]), (1, 40))
        self.assertEqual(datetime.fromisoformat(result["journeys"][0]["arrival"]).astimezone(schedule.PARIS).day, 14)
        self.assertEqual(schedule.daily_journeys(parsed, {"87746008"}, {"87741132"}, 39, False, day)["journeys"], [])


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

    def test_reachable_stations_validate_duration_and_cancelled_calls(self):
        result = train.reachable_journeys(feed(journey()), {"87746008"}, 30, now=self.now)
        self.assertEqual([(p["destination_code"], p["duration_minutes"], p["transfers"]) for p in result["journeys"]],
                         [("87746149", 30, 0)])
        self.assertEqual(train.reachable_journeys(feed(journey()), {"87746008"}, 29, now=self.now)["journeys"], [])
        slightly_longer = feed(journey().replace("03:40:00", "03:40:30"))
        self.assertEqual(train.reachable_journeys(slightly_longer, {"87746008"}, 30, now=self.now)["journeys"], [])
        cancelled = feed(journey(cancellation="<Cancellation>true</Cancellation>"))
        self.assertEqual(train.reachable_journeys(cancelled, {"87746008"}, 60, now=self.now)["journeys"], [])
        scheduled = train.reachable_journeys(feed(journey(expected="")), {"87746008"}, 35, now=self.now)["journeys"][0]
        self.assertEqual((scheduled["duration_minutes"], scheduled["duration_basis"]), (35, "scheduled"))

    def test_reachable_connection_requires_same_station_time_basis_and_transfer_margin(self):
        onward = """<EstimatedVehicleJourney><VehicleMode>rail</VehicleMode>
        <TrainNumbers><TrainNumberRef>84</TrainNumberRef></TrainNumbers><EstimatedCalls>
        <EstimatedCall><StopPointRef>FR:ScheduledStopPoint::87746149</StopPointRef><StopPointName>Rumilly</StopPointName>
        <AimedDepartureTime>2026-03-29T03:44:00+02:00</AimedDepartureTime>
        <ExpectedDepartureTime>2026-03-29T03:46:00+02:00</ExpectedDepartureTime></EstimatedCall>
        <EstimatedCall><StopPointRef>FR:ScheduledStopPoint::87741132</StopPointRef><StopPointName>Aix-les-Bains</StopPointName>
        <AimedArrivalTime>2026-03-29T03:58:00+02:00</AimedArrivalTime>
        <ExpectedArrivalTime>2026-03-29T04:00:00+02:00</ExpectedArrivalTime></EstimatedCall>
        </EstimatedCalls></EstimatedVehicleJourney>"""
        xml = feed(journey() + onward)
        trips = train.reachable_journeys(xml, {"87746008"}, 60, False, self.now)["journeys"]
        indirect = next(p for p in trips if p["destination_code"] == "87741132")
        self.assertEqual((indirect["duration_minutes"], indirect["transfers"], indirect["trains"]), (50, 1, ["42", "84"]))
        for direct, minutes, changed in [
            (True, 60, xml), (False, 45, xml),
            (False, 60, feed(journey() + onward.replace("03:46:00", "03:44:00"))),
            (False, 60, feed(journey() + onward.replace("<ExpectedDepartureTime>2026-03-29T03:46:00+02:00</ExpectedDepartureTime>", ""))),
            (False, 60, feed(journey() + onward.replace("87746149", "87741256"))),
        ]:
            result = train.reachable_journeys(changed, {"87746008"}, minutes, direct, self.now)
            self.assertFalse(any(p["destination_code"] == "87741132" for p in result["journeys"]))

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

    def test_reachable_api_validates_and_surfaces_source_errors(self):
        with patch.object(train, "find_reachable_stations", new=AsyncMock(return_value={"journeys": []})) as lookup:
            invalid = self.client.post("/ui/train-rando/api/reachable", json={"origin": "https://example.test", "max_minutes": 30})
            self.assertEqual(invalid.status_code, 422)
            lookup.assert_not_awaited()
            response = self.client.post("/ui/train-rando/api/reachable", json={"origin": "87746008", "max_minutes": 45, "direct_only": False})
            self.assertEqual(response.json(), {"journeys": []})
            self.assertEqual(response.headers["cache-control"], "no-store")
            lookup.assert_awaited_once_with({"87746008"}, 45, False)
        with patch.object(train, "find_reachable_stations", new=AsyncMock(side_effect=train.FeedError("indisponible"))):
            response = self.client.post("/ui/train-rando/api/reachable", json={"origin": "87746008", "max_minutes": 30})
        self.assertEqual((response.status_code, response.json()["detail"]), (503, "indisponible"))

    def test_future_query_uses_scheduled_provider_never_realtime(self):
        departure = (datetime.now(schedule.PARIS) + timedelta(days=1)).replace(hour=8, minute=0, second=0, microsecond=0)
        body = {"origin": "87746008", "max_minutes": 45, "departure_at": departure.replace(tzinfo=None).isoformat()}
        with patch.object(schedule, "find_reachable_scheduled", new=AsyncMock(return_value={"journeys": [], "mode": "scheduled"})) as planned, \
             patch.object(train, "find_reachable_stations", new=AsyncMock()) as realtime:
            response = self.client.post("/ui/train-rando/api/reachable", json=body)
            self.assertEqual((response.status_code, response.json()["mode"]), (200, "scheduled"))
            planned.assert_awaited_once_with({"87746008"}, 45, True, departure)
            realtime.assert_not_awaited()
        with patch.object(schedule, "find_reachable_scheduled", new=AsyncMock(side_effect=schedule.ScheduleDateError("Date non couverte"))):
            response = self.client.post("/ui/train-rando/api/reachable", json=body)
            self.assertEqual((response.status_code, response.json()["detail"], response.headers["cache-control"]), (422, "Date non couverte", "no-store"))
        with patch.object(schedule, "find_reachable_scheduled", new=AsyncMock(side_effect=train.FeedError("GTFS indisponible"))):
            self.assertEqual(self.client.post("/ui/train-rando/api/reachable", json=body).status_code, 503)
        with patch.object(schedule, "find_reachable_scheduled", new=AsyncMock()) as planned:
            body["departure_at"] = "2000-01-01T08:00:00"
            self.assertEqual(self.client.post("/ui/train-rando/api/reachable", json=body).status_code, 422)
            planned.assert_not_awaited()

    def test_daily_api_validates_and_surfaces_source_errors(self):
        day = (datetime.now(schedule.PARIS) + timedelta(days=1)).date()
        body = {"origin": "87746008", "destination": "87746149", "date": day.isoformat(), "max_minutes": 60, "direct_only": False}
        with patch.object(schedule, "find_daily_journeys", new=AsyncMock(return_value={"journeys": [], "mode": "scheduled"})) as planned:
            response = self.client.post("/ui/train-rando/api/day-journeys", json=body)
            self.assertEqual((response.status_code, response.headers["cache-control"]), (200, "no-store"))
            planned.assert_awaited_once_with({"87746008"}, {"87746149"}, 60, False, day)
        with patch.object(schedule, "find_daily_journeys", new=AsyncMock()) as planned:
            for changed in ({**body, "destination": body["origin"]}, {**body, "date": "2000-01-01"}, {**body, "origin": "https://example.test"}):
                self.assertEqual(self.client.post("/ui/train-rando/api/day-journeys", json=changed).status_code, 422)
            planned.assert_not_awaited()
        for exc, status in ((schedule.ScheduleDateError("Date non couverte"), 422), (train.FeedError("Source indisponible"), 503)):
            with patch.object(schedule, "find_daily_journeys", new=AsyncMock(side_effect=exc)):
                response = self.client.post("/ui/train-rando/api/day-journeys", json=body)
                self.assertEqual((response.status_code, response.headers["cache-control"]), (status, "no-store"))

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
            with patch.object(schedule, "find_reachable_scheduled", new=AsyncMock()) as planned:
                departure = (datetime.now(schedule.PARIS) + timedelta(days=1)).isoformat()
                response = client.post("/ui/train-rando/api/reachable", json={
                    "origin": "87746008", "max_minutes": 30, "departure_at": departure,
                })
                self.assertEqual((response.status_code, response.headers["cache-control"]), (401, "no-store"))
                planned.assert_not_awaited()
            with patch.object(schedule, "find_daily_journeys", new=AsyncMock()) as planned:
                response = client.post("/ui/train-rando/api/day-journeys", json={
                    "origin": "87746008", "destination": "87746149", "max_minutes": 30,
                    "date": (datetime.now(schedule.PARIS) + timedelta(days=1)).date().isoformat(),
                })
                self.assertEqual(response.status_code, 401)
                planned.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
