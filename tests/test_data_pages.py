"""Integration against an isolated in-memory DB. No application startup or external sync."""
import datetime as dt
import unittest
from unittest.mock import AsyncMock, patch
from contextlib import ExitStack
from sqlalchemy import create_engine,event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from fastapi import FastAPI
from fastapi.testclient import TestClient
from app import main
from app.database import Base,get_db
from app.models import User,Activity,ActivityStreamPoint,GlucosePoint,RunnerProfileMonthly
from app.analytics_service import refresh_activity_summary


def make_fixture(database_url=None):
    engine = create_engine(database_url) if database_url else create_engine(
        'sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    with factory() as db:
        user=User(id=10,email='demo@example.test',password_hash='unused',first_name='Camille',weight_kg=70,max_heartrate=190,sex='female',birthdate=dt.date(1992,1,1))
        db.add(user)
        start=dt.datetime.utcnow().replace(microsecond=0)-dt.timedelta(days=1)
        activity=Activity(id=100,user_id=10,athlete_id=10,strava_activity_id=9900100,name='Les crêtes · sortie de démonstration',sport='run',activity_type='Run',start_date=start,elapsed_time=3600,distance=10000,total_elevation_gain=430,average_heartrate=148)
        db.add(activity);db.flush()
        import math
        for i in range(721):
            grade=10 if i<250 else -8 if i<500 else 0
            p=ActivityStreamPoint(activity_id=100,idx=i,elapsed_time=i*5,distance=i*10000/720,altitude=500+100*math.sin(i/150),heartrate=145+15*math.sin(i/35),velocity=2.78,grade=grade,slope_percent=grade,moving=True,glucose_mgdl=120+45*math.sin(i/70),hr_zone='Zone 3',cadence=80)
            db.add(p)
        for i in range(-6,97):
            if 25<i<32:continue
            db.add(GlucosePoint(user_id=10,ts=start+dt.timedelta(minutes=i*5),mgdl=120+55*math.sin(i/7),source='demo'))
        db.flush();refresh_activity_summary(db,activity,user)
        # Fifty consenting peers: no source identity appears in any UI or API payload.
        for uid in range(20,70):
            db.add(User(id=uid,email=f'demo{uid}@example.test',password_hash='unused',runner_comparison_opt_in=True))
            for slope,_ in main.SLOPE_ORDER:
                for zone,*_ in main.HR_ZONES:
                    grade=main.SLOPE_BAND_CENTER[slope]
                    pace=350+max(grade,0)*25+max(-grade-8,0)*12+(uid-20)*2
                    db.add(RunnerProfileMonthly(user_id=uid,sport='run',year_month=start.date().replace(day=1),metric_scope='slope_zone',slope_band=slope,hr_zone=zone,total_duration_sec=600,pace_duration_sec=600,total_points=120,sum_pace_x_duration=pace*600))
        db.commit()
    app=FastAPI()
    app.include_router(main.app.router)
    app.mount('/static',main.StaticFiles(directory='static'),name='static')
    @app.middleware('http')
    async def session(request,call_next):
        request.scope['session']={'user_id':10,'runner_comparison_csrf':'test-token','strava_report_csrf':'report-token','admin_email_csrf':'admin-test-token'}
        return await call_next(request)
    def db_dependency():
        with factory() as db:yield db
    app.dependency_overrides[get_db]=db_dependency
    return app,engine,factory


class DataPagesTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app,cls.engine,cls.factory=make_fixture()
        cls.stack=ExitStack()
        for name,value in [('SessionLocal',cls.factory),('_guard_user_route',lambda *a:None),('_maybe_refresh_glucose_for_page_view',lambda *a,**kw:None),('_payment_pilot_allowed',lambda *a:False)]:
            cls.stack.enter_context(patch.object(main,name,value))
        cls.client=TestClient(cls.app)
        cls.statements=[]
        event.listen(cls.engine,'before_cursor_execute',lambda conn,cursor,statement,parameters,context,executemany:cls.statements.append(statement))

    @classmethod
    def tearDownClass(cls):cls.client.close();cls.stack.close();cls.engine.dispose()

    def test_course_preview_preserves_geometry_without_inventing_altitude(self):
        endpoint = '/ui/user/10/runner-profile/pace-projection'
        for elevations, complete in [(('', ''), False), (('<ele>300</ele>', ''), False),
                                     (('<ele>300</ele>', '<ele>325</ele>'), True)]:
            with self.subTest(elevations=elevations):
                gpx = (
                    '<gpx xmlns="http://www.topografix.com/GPX/1/1"><trk><trkseg>'
                    f'<trkpt lat="45" lon="2">{elevations[0]}</trkpt>'
                    f'<trkpt lat="45.005" lon="2.005">{elevations[1]}</trkpt>'
                    '</trkseg></trk></gpx>'
                )
                files = {'gpx_file': ('demo.gpx', gpx, 'application/gpx+xml')}
                response = self.client.post(endpoint, data={'allow_incomplete_elevation': 'true'}, files=files)
                self.assertEqual(response.status_code, 200)
                data = response.json()
                self.assertGreater(data['total_distance_km'], 0.6)
                self.assertEqual(len(data['route_profile']), 2)
                self.assertEqual(data['has_complete_elevation'], complete)
                self.assertEqual(data['route_profile'][-1]['elevation_m'], 325 if complete else None)
                self.assertEqual(data['km_splits'][0]['elevation_gain_m'], 25 if complete else 0)
                self.assertEqual(bool(data['slope_distribution']), complete)
                if not complete:
                    self.assertEqual(self.client.post(endpoint, files=files).status_code, 400)

    def test_stale_archive_warning_appears_in_profile_and_dashboard(self):
        from app.models import RunnerProfileArchiveMonth
        with self.factory() as db:
            db.add(RunnerProfileArchiveMonth(
                user_id=10, sport="run", year_month=dt.date(2020, 1, 1),
                reconstructible=False, stale=True,
            ))
            db.commit()
        try:
            profile = self.client.get('/ui/user/10/runner-profile')
            self.assertEqual(profile.status_code, 200)
            self.assertIn("Historique préservé, mais certains calculs peuvent être anciens", profile.text)
            self.assertTrue(self.client.get('/ui/user/10/runner-profile?format=json').json()["archive_stale"])
            dashboard = self.client.get('/ui/user/10')
            self.assertEqual(dashboard.status_code, 200)
            self.assertIn("Certaines archives ne peuvent pas être vérifiées", dashboard.text)
        finally:
            with self.factory() as db:
                db.query(RunnerProfileArchiveMonth).filter_by(
                    user_id=10, sport="run", year_month=dt.date(2020, 1, 1)
                ).delete()
                db.commit()

    def test_exclusion_is_opt_in_owner_only_and_reversible(self):
        from app import logic, models
        url = "/ui/user/10/runner-profile"
        data = {"strava_activity_id": "901234", "choice": "exclude", "csrf_token": "test-token"}
        start = dt.datetime(2001, 1, 10)
        with patch.dict("os.environ", {"RUNNER_PROFILE_EXCLUSION_ENABLED": "0"}):
            self.assertEqual(self.client.post(f"{url}/activity-exclusion", data=data).status_code, 404)
        with self.factory() as db:
            activity = models.Activity(
                user_id=10, athlete_id=10, strava_activity_id=901234, sport="ride",
                name="Sortie de test", start_date=start, elapsed_time=1200, distance=3000,
            )
            db.add(activity)
            db.flush()
            logic.update_runner_profile_monthly_from_activity(db, activity=activity)
        try:
            with patch.dict("os.environ", {"RUNNER_PROFILE_EXCLUSION_ENABLED": "1"}):
                self.assertIn("Sortie de test", self.client.get(f"{url}?sport=ride").text)
                self.assertEqual(self.client.post("/ui/user/20/runner-profile/activity-exclusion", data=data).status_code, 403)
                self.assertEqual(self.client.post(f"{url}/activity-exclusion", data={
                    **data, "csrf_token": "incorrect",
                }).status_code, 403)
                self.assertEqual(self.client.post(f"{url}/activity-exclusion", data=data, follow_redirects=False).status_code, 303)
                with self.factory() as db:
                    self.assertEqual(logic.get_archived_training_summary(db, user_id=10, sport="ride")["activities_count"], 0)
                self.assertIn("Réintégrer", self.client.get(f"{url}?sport=ride").text)
                self.assertEqual(self.client.post(f"{url}/activity-exclusion", data={
                    **data, "choice": "restore",
                }, follow_redirects=False).status_code, 303)
                with self.factory() as db:
                    self.assertEqual(logic.get_archived_training_summary(db, user_id=10, sport="ride")["activities_count"], 1)
        finally:
            with self.factory() as db:
                activity = db.query(models.Activity).filter_by(user_id=10, strava_activity_id=901234).one()
                logic.delete_activity_live_data(db, activity=activity, rebuild_month_cache=True)
                db.query(models.RunnerProfileArchiveMonth).filter_by(
                    user_id=10, sport="ride", year_month=start.date().replace(day=1),
                ).delete()
                db.commit()

    def test_exclusion_list_can_reach_older_archived_activities(self):
        from app.models import RunnerProfileActivityContribution

        with self.factory() as db:
            db.add_all([
                RunnerProfileActivityContribution(
                    user_id=10, sport="ride", strava_activity_id=902000 + index,
                    activity_start_date=dt.datetime(2001, 2, 1) + dt.timedelta(days=index),
                    activity_name=f"Vélo paginé {index:02}", metric_scope="activity_meta",
                )
                for index in range(31)
            ])
            db.commit()
        try:
            with patch.dict("os.environ", {"RUNNER_PROFILE_EXCLUSION_ENABLED": "1"}):
                url = "/ui/user/10/runner-profile?sport=ride"
                first = self.client.get(url)
                self.assertEqual(first.status_code, 200)
                self.assertIn("Page suivante", first.text)
                self.assertNotIn('name="strava_activity_id" value="902000"', first.text)
                second = self.client.get(f"{url}&exclusion_page=2")
                self.assertEqual(second.status_code, 200)
                self.assertIn("Page précédente", second.text)
                self.assertIn('name="strava_activity_id" value="902000"', second.text)
        finally:
            with self.factory() as db:
                db.query(RunnerProfileActivityContribution).filter(
                    RunnerProfileActivityContribution.user_id == 10,
                    RunnerProfileActivityContribution.strava_activity_id.between(902000, 902030),
                ).delete(synchronize_session=False)
                db.commit()

    def test_runner_profile_shows_separate_sport_volumes(self):
        from app.models import RunnerProfileActivityContribution
        when = dt.datetime.utcnow() - dt.timedelta(days=1)
        with self.factory() as db:
            db.add(RunnerProfileActivityContribution(
                user_id=10, sport="run", strava_activity_id=900055,
                activity_start_date=when,
                metric_scope="activity_meta", total_duration_sec=3600, total_distance_m=12300,
                extra={"activity_type": "TrailRun", "activity_type_source": "sport_type"},
            ))
            db.add(RunnerProfileActivityContribution(
                user_id=10, sport="run", strava_activity_id=900055,
                activity_start_date=when,
                metric_scope="slope_zone", hr_zone="Zone 2", slope_band="S0_5",
                total_duration_sec=1200, pace_duration_sec=1200, sum_pace_x_duration=480000,
            ))
            db.commit()
        try:
            response = self.client.get('/ui/user/10/runner-profile')
            self.assertEqual(response.status_code, 200)
            self.assertIn("Trail : 1 sortie · 12.3 km · 1 h 00", response.text)
            self.assertIn("Trail · cardio et terrain :", response.text)
            self.assertIn("0 h 20 en zone 2 sur 0 h 20 exploitables", response.text)
            self.assertIn("données insuffisantes", response.text)
            self.assertIn("autres analyses restent regroupées par famille", response.text)
        finally:
            with self.factory() as db:
                db.query(RunnerProfileActivityContribution).filter_by(
                    user_id=10, strava_activity_id=900055
                ).delete()
                db.commit()

    def test_read_only_pages_render_with_data(self):
        for url,text in [('/ui/user/10','Dernières activités'),('/ui/user/10/activities','Dernières activités'),('/ui/user/10/runner-profile?tab=pace','Ton profil de course'),('/ui/user/10/activity/100','Détail de la sortie'),('/ui/user/10/activity/100?tab=glycemia','glucose-distribution')]:
            with self.subTest(url=url):
                self.statements.clear();r=self.client.get(url)
                self.assertEqual(r.status_code,200,r.text[:1000]);self.assertIn(text,r.text)
                self.assertFalse(any(q.lstrip().upper().startswith(('INSERT','UPDATE','DELETE')) for q in self.statements))
                if url.endswith('/activities'):
                    self.assertFalse(any('activity_stream_points' in q for q in self.statements))
                    self.assertLessEqual(len(self.statements),4)

    def test_activity_glucose_curve_preserves_estimation_metadata(self):
        import json

        response = self.client.get('/ui/user/10/activity/100')
        self.assertEqual(response.status_code, 200)
        payload = response.text.split('id="activity-glucose-series">', 1)[1].split('</script>', 1)[0]
        points = json.loads(payload)
        self.assertTrue(any(point['estimated'] for point in points))
        self.assertTrue(any(not point['estimated'] for point in points))
        self.assertTrue(all(point['y'] is not None for point in points))
        self.assertIn('Courbe reconstituée · points intermédiaires estimés', response.text)

    def test_cardiac_drift_respects_selected_period(self):
        with self.factory() as db:
            db.add(Activity(id=101,user_id=10,athlete_id=10,strava_activity_id=9900101,name='Ancienne sortie',sport='run',activity_type='Run',start_date=dt.datetime.utcnow()-dt.timedelta(days=400),elapsed_time=3600,distance=10000))
            db.add(ActivityStreamPoint(activity_id=101,idx=0,elapsed_time=0))
            db.commit()
        try:
            with patch.object(main, 'compute_terrain_adjusted_cardiac_drift', return_value={'available': False}) as drift:
                self.assertEqual(self.client.get('/ui/user/10/runner-profile?period=last_1_month').status_code, 200)
                self.assertEqual([call.args[0][0].activity_id for call in drift.call_args_list], [100])
                drift.reset_mock()
                self.assertEqual(self.client.get('/ui/user/10/runner-profile?period=all').status_code, 200)
                self.assertEqual({call.args[0][0].activity_id for call in drift.call_args_list}, {100, 101})
        finally:
            with self.factory() as db:
                db.query(ActivityStreamPoint).filter_by(activity_id=101).delete()
                db.query(Activity).filter_by(id=101).delete()
                db.commit()

    def test_profile_separates_recent_projections_and_archived_drift(self):
        from app.models import RunnerProfileActivityContribution
        now = dt.datetime.utcnow()
        with self.factory() as db:
            for activity_id, days, pace, kind, source in (
                (900001, 10, 300, "Run", "sport_type"),
                (900002, 120, 240, "Run", "sport_type"),
                (900004, 5, 250, "TrailRun", "sport_type"),
                (900005, 4, 260, "Run", "gpx_default"),
            ):
                when = now - dt.timedelta(days=days)
                db.add(RunnerProfileActivityContribution(
                    user_id=10, sport="run", strava_activity_id=activity_id,
                    activity_start_date=when, metric_scope="distance_effort",
                    window_label="D10000", avg_pace_s_per_km=pace,
                    total_duration_sec=pace*10, extra={},
                ))
                db.add(RunnerProfileActivityContribution(
                    user_id=10, sport="run", strava_activity_id=activity_id,
                    activity_start_date=when, metric_scope="activity_meta",
                    extra={"activity_type": kind, "activity_type_source": source},
                ))
            db.add(RunnerProfileActivityContribution(
                user_id=10, sport="run", strava_activity_id=900003,
                activity_start_date=now-dt.timedelta(days=35), metric_scope="activity_meta",
                activity_name="Sortie archivée", total_duration_sec=3600, total_points=1,
                extra={"cardiac_drift": {"available": True, "percent": 4.2}},
            ))
            db.commit()
        try:
            result = self.client.get('/ui/user/10/runner-profile')
            self.assertEqual(result.status_code, 200)
            self.assertIn("Repères chrono route · 90 derniers jours", result.text)
            recent, historical = result.text.split("Voir les repères de la période sélectionnée", 1)
            self.assertIn("50:00", recent)
            self.assertNotIn("41:40", recent)
            self.assertNotIn("43:20", recent)
            self.assertIn("40:00", historical)
            self.assertIn("Sortie archivée", result.text)
            self.assertNotIn('/activity/900003', result.text)
        finally:
            with self.factory() as db:
                db.query(RunnerProfileActivityContribution).filter(
                    RunnerProfileActivityContribution.strava_activity_id.in_([900001, 900002, 900003, 900004, 900005])
                ).delete(synchronize_session=False)
                db.commit()

    def test_original_navigation_and_activity_structure(self):
        import re
        from html import unescape
        activity = self.client.get('/ui/user/10/activity/100').text
        def labels(css_class):
            nav = re.search(r'<nav class="' + css_class + r'".*?</nav>', activity, re.S).group()
            return [unescape(re.sub(r'<[^>]+>', '', link)).strip() for link in re.findall(r'<a .*?</a>', nav, re.S)]
        self.assertEqual(labels('primary-nav'), ['Accueil', 'Activités', 'Compte', 'Mes données'])
        self.assertEqual(labels('mobile-bottom-nav'), ['Accueil', 'Sorties', 'Compte', 'Données'])
        self.assertNotIn('data-advanced', activity)
        self.assertNotIn('class="activity-tab-link', activity)
        sections = ['overview', 'climbs', 'vam', 'cardio', 'glycemia', 'splits', 'segments', 'cards']
        positions = [activity.index(f'id="activity-{section}"') for section in sections]
        self.assertEqual(positions, sorted(positions))
        self.assertIn('Meilleur D+ glissant', activity)
        self.assertIn('action="/ui/user/10/activity/100#activity-splits"', activity)
        self.assertIn('action="/ui/user/10/activity/100#activity-segments"', activity)
        self.assertIn('Énergie estimée', activity)
        self.assertEqual(activity.count('class="terrain-energy"'), 3)
        plan = self.client.get('/ui/user/10').text
        self.assertNotIn('data-home-view-button', plan)
        self.assertNotIn('class="runner-studio"', plan)
        self.assertIn('Meilleur D+ glissant', plan)
        self.assertNotIn('home-target-pacing-curve', plan)
        self.assertNotIn('Mes plans de course', plan)
        self.assertNotIn('plan-energy', plan)
        self.assertNotIn('EnergyModel', plan)
        self.assertNotIn('/10/energy', plan)
        self.assertEqual(self.client.get('/ui/user/10/energy').status_code, 404)
        self.assertEqual(self.client.get('/ui/user/10/course-simulator').status_code, 200)
        self.assertIn('/ui/user/10?view=plan', plan)
        self.assertEqual(self.client.post('/ui/user/10/course-plans', json={'course_name':'Mon trail'}).status_code, 200)
        self.assertEqual(self.client.post('/ui/user/10/course-plan/checkout', json={}).status_code, 404)

    def test_activity_elevation_windows(self):
        from types import SimpleNamespace
        point = lambda t, altitude: SimpleNamespace(elapsed_time=t, altitude=altitude)
        loss, windows, available = main._activity_elevation_windows([
            point(0, 100), point(300, 120), point(600, 110), point(900, 140), point(1200, 150)
        ])
        self.assertTrue(available)
        self.assertEqual(loss, 10)
        self.assertEqual(windows['15m']['gain'], 50)
        self.assertEqual(windows['1h']['gain'], 60)
        _, _, available = main._activity_elevation_windows([point(0, None), point(60, None)])
        self.assertFalse(available)
        _, _, available = main._activity_elevation_windows([point(0, 100), point(0, 110)])
        self.assertFalse(available)

    def test_activity_detailed_analysis_uses_sport_specific_units(self):
        import json
        import re

        with self.factory() as db:
            db.add_all([
                Activity(id=203, user_id=10, athlete_id=10, strava_activity_id=9900203,
                         name='Vélo test', sport='ride', activity_type='Ride',
                         start_date=dt.datetime.utcnow(), elapsed_time=120, distance=1000),
                Activity(id=204, user_id=10, athlete_id=10, strava_activity_id=9900204,
                         name='Ski test', sport='ski_alpine', activity_type='AlpineSki',
                         start_date=dt.datetime.utcnow(), elapsed_time=120, distance=1000),
            ])
            for activity_id in (203, 204):
                for i in range(13):
                    db.add(ActivityStreamPoint(
                        activity_id=activity_id, idx=i, elapsed_time=i * 10,
                        distance=i * 1000 / 12, altitude=100 + i, slope_percent=2,
                        heartrate=140, cadence=80, velocity=1000 / 120, moving=True, glucose_mgdl=110,
                    ))
            db.commit()
        try:
            for activity_id, sport in ((203, 'ride'), (204, 'ski_alpine')):
                response = self.client.get(f'/ui/user/10/activity/{activity_id}')
                self.assertEqual(response.status_code, 200)
                match = re.search(r'<script type="application/json" id="activity-analysis-data">(.*?)</script>', response.text, re.S)
                payload = json.loads(match.group(1))
                self.assertEqual(payload['sport'], sport)
                self.assertEqual(payload['name'], 'Vélo test' if sport == 'ride' else 'Ski test')
                self.assertEqual(payload['distance'], 1000)
                self.assertEqual(payload['duration'], 120)
                self.assertIn('glucose_summary', payload)
                self.assertIn('climbs', payload)
                self.assertEqual(payload['points'][0]['cadence'], 80)
                self.assertNotIn('lat', payload['points'][0])
                self.assertIn('>Vitesse</th>', response.text)
                self.assertIn('Vitesse × glycémie', response.text)
                if sport == 'ride':
                    self.assertIn('80 rpm', response.text)
                else:
                    self.assertNotIn('Cadence par % de pente par tronçons', response.text)
        finally:
            with self.factory() as db:
                db.query(ActivityStreamPoint).filter(ActivityStreamPoint.activity_id.in_([203, 204])).delete(synchronize_session=False)
                db.query(Activity).filter(Activity.id.in_([203, 204])).delete(synchronize_session=False)
                db.commit()

    def test_activity_without_streams_shows_empty_states(self):
        with self.factory() as db:
            db.add(Activity(id=202,user_id=20,athlete_id=20,strava_activity_id=9900202,name='Sortie sans données',sport='run',activity_type='Run',start_date=dt.datetime.utcnow(),elapsed_time=600,distance=1000))
            db.commit()
        try:
            response = self.client.get('/ui/user/20/activity/202')
            self.assertEqual(response.status_code, 200)
            self.assertIn('Pas de GPS.', response.text)
            self.assertIn('Aucune mesure de glycémie disponible', response.text)
            self.assertIn('Vitesse ascensionnelle indisponible', response.text)
            self.assertIn('Aucune donnée de fréquence cardiaque exploitable', response.text)
            self.assertRegex(response.text, r'15 min</span><strong>—</strong>')
        finally:
            with self.factory() as db:
                db.query(Activity).filter_by(id=202).delete()
                db.commit()

    def test_median_reference_api_and_empty_states(self):
        r=self.client.get('/ui/user/10/runner-profile?format=json')
        self.assertEqual(r.status_code,200)
        payload=r.json()
        self.assertGreater(payload['pace_reference']['counts']['median'],0)
        self.assertNotIn('demo20',r.text)
        from app.pace_trend import evaluate
        for zone, model in payload['pace_reference']['curves'].items():
            for slope, zones in payload['modeled_pace_lookup_by_slope'].items():
                if zone in zones:
                    self.assertAlmostEqual(zones[zone], evaluate(model, max(-45, min(45, main.SLOPE_BAND_CENTER[slope]))))
        self.assertTrue(payload['pace_reference']['curves'])
        for url in ['/ui/user/20','/ui/user/20/activities','/ui/user/20/runner-profile']:
            r=self.client.get(url);self.assertEqual(r.status_code,200,r.text[:200])

    def test_filtered_listing_has_no_stream_queries(self):
        self.statements.clear()
        r=self.client.get('/ui/user/10/activities?period=all&sport=ride&data=glucose')
        self.assertEqual(r.status_code,200)
        self.assertIn('Aucune activité disponible',r.text)
        self.assertFalse(any('activity_stream_points' in q for q in self.statements))

    def test_admin_cockpit_separates_views_and_counts_distinct_logins(self):
        from app.models import UserLoginEvent

        with self.factory() as db:
            now = dt.datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
            events = [UserLoginEvent(user_id=10, logged_at=now - dt.timedelta(days=days)) for days in (1, 2)]
            db.add_all(events)
            db.commit()
            ids = [row.id for row in events]
        try:
            self.assertEqual(self.client.get('/ui', follow_redirects=False).status_code, 302)
            with patch.object(main, '_get_session_user_id', return_value=1):
                self.statements.clear()
                overview = self.client.get('/ui?days=7&metric=login')
                self.assertEqual(overview.status_code, 200)
                self.assertRegex(overview.text, r'<strong>1</strong>Utilisateurs authentifiés distincts')
                self.assertNotIn('action="/admin/users/send-email"', overview.text)
                self.assertFalse(any(q.lstrip().upper().startswith(('INSERT', 'UPDATE', 'DELETE')) for q in self.statements))
                users = self.client.get('/ui?view=users&q=%2310')
                self.assertEqual(users.status_code, 200)
                self.assertIn('Email ciblé · 1 destinataire(s)', users.text)
                self.assertNotIn('demo20@example.test', users.text)
                self.assertIn('Filtrer la file', self.client.get('/ui?view=sync').text)
                self.assertIn('/admin/course-plan-downloads', self.client.get('/ui?view=plans').text)
                with patch.object(main, '_send_plain_email') as send:
                    response = self.client.post('/admin/users/send-email', data={'expected_count': 1})
                    self.assertEqual(response.status_code, 403)
                    send.assert_not_called()
                    payload = {'q': '#10', 'cgm_filter': 'disconnected', 'expected_count': 2,
                               'subject': 'Test', 'body': 'Message fictif', 'csrf_token': 'admin-test-token'}
                    response = self.client.post('/admin/users/send-email', data=payload, follow_redirects=False)
                    self.assertIn('admin_status=warn', response.headers['location'])
                    send.assert_not_called()
                    send.return_value = 1
                    response = self.client.post('/admin/users/send-email', data={**payload, 'expected_count': 1}, follow_redirects=False)
                    self.assertIn('admin_status=ok', response.headers['location'])
                    send.assert_called_once_with(recipients=['demo@example.test'], subject='Test', body='Message fictif')
        finally:
            with self.factory() as db:
                db.query(UserLoginEvent).filter(UserLoginEvent.id.in_(ids)).delete(synchronize_session=False)
                db.commit()

    def test_admin_cockpit_filters_jobs_and_plans_and_records_one_daily_snapshot(self):
        from app.models import ActivityEnrichmentJob, ConnectionDailySnapshot, CoursePlanDownload

        with self.factory() as db:
            now = dt.datetime.utcnow()
            rows = [
                ActivityEnrichmentJob(user_id=10, strava_activity_id=111010, status='failed', updated_at=now),
                ActivityEnrichmentJob(user_id=10, strava_activity_id=111020, status='succeeded', updated_at=now),
                CoursePlanDownload(user_id=10, user_email='demo@example.test', course_name='Course fictive récente', downloaded_at=now),
                CoursePlanDownload(user_id=10, user_email='demo@example.test', course_name='Course fictive ancienne', downloaded_at=now - dt.timedelta(days=45)),
            ]
            db.add_all(rows)
            db.commit()
        try:
            main._record_admin_connections()
            main._record_admin_connections()
            with self.factory() as db:
                self.assertEqual(db.query(ConnectionDailySnapshot).count(), 1)
            with patch.object(main, '_get_session_user_id', return_value=1):
                overview = self.client.get('/ui?days=90')
                self.assertIn('1 sur 90', overview.text)
                queue = self.client.get('/ui?view=sync&job_status=failed&job_days=7&job_user_id=10')
                self.assertIn('111010', queue.text)
                self.assertNotIn('111020', queue.text)
                plans = self.client.get('/ui?view=plans&days=7')
                self.assertIn('Course fictive récente', plans.text)
                self.assertNotIn('Course fictive ancienne', plans.text)
                archive = self.client.get('/admin/course-plan-downloads', params={'user': '#10', 'course': 'ancienne'})
                self.assertIn('Course fictive ancienne', archive.text)
                self.assertNotIn('Course fictive récente', archive.text)
        finally:
            with self.factory() as db:
                for row in rows:
                    db.delete(db.get(type(row), row.id))
                db.query(ConnectionDailySnapshot).delete()
                db.commit()

    def test_activity_listing_restores_missing_previews_from_streams_without_writing(self):
        with self.factory() as db:
            activity = db.get(Activity, 100)
            original = activity.analytics_summary
        try:
            for summary in (None, {**original, 'glucose_chart': [], 'elevation_loss_m': None}):
                with self.subTest(has_cached_relief=summary is not None):
                    with self.factory() as db:
                        db.get(Activity, 100).analytics_summary = summary
                        db.commit()
                    self.statements.clear()
                    response = self.client.get('/ui/user/10/activities')
                    self.assertEqual(response.status_code, 200)
                    self.assertIn('aria-label="Profil altimétrique simplifié"', response.text)
                    self.assertIn('aria-label="Courbe glycémique simplifiée"', response.text)
                    self.assertRegex(response.text, r'Dénivelé −</span><strong>−[1-9]\d* m')
                    self.assertEqual(sum('activity_stream_points' in q for q in self.statements), 1)
                    self.assertFalse(any(q.lstrip().upper().startswith(('INSERT', 'UPDATE', 'DELETE')) for q in self.statements))
        finally:
            with self.factory() as db:
                db.get(Activity, 100).analytics_summary = original
                db.commit()

    def test_activity_listing_out_of_range_page_keeps_matching_activities_visible(self):
        response = self.client.get('/ui/user/10/activities?sport=run&page=999')
        self.assertEqual(response.status_code, 200)
        self.assertIn('1–1 sur 1', response.text)
        self.assertIn('/ui/user/10/activity/100', response.text)

    def test_maintenance_archives_are_idempotent_and_survive_live_retention(self):
        from app import analytics_service
        from app.models import RunnerProfileActivityContribution
        from app.athlete_summary import load_summary
        with self.factory() as db:
            db.get(Activity,100).analytics_summary=None
            db.commit()
        with patch.object(analytics_service,'SessionLocal',self.factory):
            self.assertEqual(analytics_service.maintain_batch(1),1)
            self.assertEqual(analytics_service.maintain_batch(1),0)
        with self.factory() as db:
            entry=db.query(RunnerProfileActivityContribution).filter_by(user_id=10,metric_scope='activity_meta').one()
            self.assertTrue(entry.extra['analytics_summary']['glycemia']['available'])
            summary=load_summary(db,10)
            self.assertEqual(summary['count'],1)  # live + archive must not double count
            # Simulate missing live record without deleting fixture used by other tests.
            entry.strava_activity_id=123456789
            entry.activity_start_date=dt.datetime.utcnow()-dt.timedelta(days=31)
            db.flush()
            archived=load_summary(db,10,start=dt.datetime.utcnow()-dt.timedelta(days=60),end=dt.datetime.utcnow()-dt.timedelta(days=20))
            self.assertEqual(archived['count'],1)
            self.assertGreater(archived['observed_seconds'],0)
            self.assertIsNone(archived['latest'])
            db.rollback()

    def test_schema_upgrade_is_idempotent(self):
        from app import database
        from sqlalchemy import text,inspect
        isolated=create_engine('sqlite://')
        Base.metadata.create_all(isolated)
        with isolated.begin() as conn:
            conn.execute(text('ALTER TABLE organizer_accounts DROP COLUMN phone'))
            conn.execute(text('ALTER TABLE activities DROP COLUMN analytics_summary'))
            conn.execute(text('ALTER TABLE user_settings DROP COLUMN desc_include_energy'))
            conn.execute(text('ALTER TABLE users DROP COLUMN runner_comparison_opt_in'))
            conn.execute(text('ALTER TABLE users DROP COLUMN runner_comparison_consent_at'))
            conn.execute(text('DROP INDEX ix_activity_user_start'))
            conn.execute(text('DROP INDEX ix_stream_activity_idx'))
        with patch.object(database,'engine',isolated):
            database.init_db();database.init_db()
        inspector=inspect(isolated)
        self.assertIn('phone',{c['name'] for c in inspector.get_columns('organizer_accounts')})
        self.assertIn('analytics_summary',{c['name'] for c in inspector.get_columns('activities')})
        self.assertIn('desc_include_energy',{c['name'] for c in inspector.get_columns('user_settings')})
        self.assertIn('runner_comparison_opt_in',{c['name'] for c in inspector.get_columns('users')})
        self.assertIn('runner_comparison_consent_at',{c['name'] for c in inspector.get_columns('users')})
        self.assertIn('ix_activity_user_start',{c['name'] for c in inspector.get_indexes('activities')})
        self.assertIn('ix_stream_activity_idx',{c['name'] for c in inspector.get_indexes('activity_stream_points')})
        isolated.dispose()

    def test_settings_energy_is_opt_in_and_other_forms_preserve_it(self):
        from app.models import UserSettings
        common={'first_name':'Camille','weight_kg':'70','max_heartrate':'190','birthdate':'1992-01-01','sex':'female','desc_enable_auto_block':'1'}
        r=self.client.post('/ui/user/10/profile',data={**common,'desc_settings_present':'1','desc_include_energy':'1','desc_format':'terrain'},follow_redirects=False)
        self.assertEqual(r.status_code,302)
        self.client.post('/ui/user/10/profile',data=common,follow_redirects=False)
        with self.factory() as db:
            options=db.query(UserSettings).filter_by(user_id=10).one()
            self.assertTrue(options.desc_include_energy)
            self.assertEqual(options.desc_format,'terrain')
        self.client.post('/ui/user/10/profile',data={**common,'desc_settings_present':'1','desc_format':'compact'},follow_redirects=False)
        with self.factory() as db:self.assertFalse(db.query(UserSettings).filter_by(user_id=10).one().desc_include_energy)

    def test_runner_profile_and_strava_settings_render(self):
        for url,text in [('/ui/user/10?view=plan','home-target-pacing-curve'),('/ui/user/10/profile','desc_include_energy')]:
            r=self.client.get(url);self.assertEqual(r.status_code,200,r.text[:1000]);self.assertIn(text,r.text)

    def test_account_sections_save_only_their_own_fields(self):
        from app.models import UserSettings
        url = '/ui/user/20/profile'
        with self.factory() as db:
            user = db.get(User, 20)
            user.first_name, user.max_heartrate, user.is_pro = 'Initial', 180, True
            db.add(UserSettings(user_id=20, desc_enable_auto_block=True, share_show_club_logo=True))
            db.commit()
        try:
            page = self.client.get(url).text
            self.assertNotIn('data-settings-link=', page)
            self.assertNotIn('name="is_pro"', page)
            for section in ('general', 'club', 'enrich', 'strava', 'cgm'):
                self.assertIn(f'id="settings-{section}"', page)

            response = self.client.post(url, data={'profile_section':'club', 'first_name':'Ancien', 'is_pro':'0'}, follow_redirects=False)
            self.assertEqual(response.headers['location'], '/ui/user/20/profile?saved=club#settings-club')
            self.assertIn('Modifications enregistrées.', self.client.get(response.headers['location']).text)
            with self.factory() as db:
                user = db.get(User, 20)
                self.assertEqual((user.first_name, user.max_heartrate, user.is_pro), ('Initial', 180, True))
                self.assertTrue(db.query(UserSettings).filter_by(user_id=20).one().desc_enable_auto_block)
            response = self.client.post(url, data={'profile_section':'general', 'first_name':'Nouveau', 'max_heartrate':'190', 'is_pro':'0'}, follow_redirects=False)
            self.assertEqual(response.status_code, 302)
            response = self.client.post(url, data={'profile_section':'enrich', 'first_name':'Ancien', 'desc_settings_present':'1', 'desc_format':'terrain'}, follow_redirects=False)
            self.assertEqual(response.headers['location'], '/ui/user/20/profile?saved=enrich#settings-enrich')
            with self.factory() as db:
                user = db.get(User, 20)
                self.assertEqual((user.first_name, user.max_heartrate, user.is_pro), ('Nouveau', 190, True))
                self.assertEqual(db.query(UserSettings).filter_by(user_id=20).one().desc_format, 'terrain')
            self.assertEqual(self.client.post(url, data={'profile_section':'general', 'max_heartrate':'999'}).status_code, 400)
            self.assertEqual(self.client.post(url, data={'profile_section':'invalid'}).status_code, 400)
            with self.factory() as db:
                self.assertEqual(db.get(User, 20).first_name, 'Nouveau')
        finally:
            with self.factory() as db:
                user = db.get(User, 20)
                user.first_name, user.max_heartrate, user.is_pro = None, None, False
                db.query(UserSettings).filter_by(user_id=20).delete()
                db.commit()

    def test_activity_import_requires_authorized_session(self):
        import os
        upload = {'file': ('activity.gpx', b'<gpx/>', 'application/gpx+xml')}
        with patch.object(main, '_get_session_user_id', return_value=None):
            self.assertEqual(self.client.post('/api/users/10/import-activity', files=upload).status_code, 401)
        with patch.object(main, '_get_session_user_id', return_value=20):
            self.assertEqual(self.client.post('/api/users/10/import-activity', files=upload).status_code, 403)
        with patch.object(main, '_process_imported_activity_in_background', side_effect=lambda path, *_: os.unlink(path)) as process:
            response = self.client.post('/api/users/10/import-activity', files=upload)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()['status'], 'queued')
            self.assertEqual(process.call_count, 1)

    def test_profile_displays_global_strava_block_without_changing_user_consent(self):
        from app.models import UserSettings
        with self.factory() as db:
            setting = db.query(UserSettings).filter_by(user_id=10).first()
            if setting is None:
                setting = UserSettings(user_id=10)
                db.add(setting)
            setting.desc_enable_auto_block = True
            setting.report_include_glucose = True
            setting.glucose_report_consent_at = dt.datetime(2026, 1, 1)
            db.commit()
        try:
            with patch.object(main.settings, 'ENABLE_BACKGROUND_WORKERS', True), patch.object(main.settings, 'STRAVA_WEBHOOKS_ENABLED', False), patch.object(main.settings, 'STRAVA_WEBHOOK_SUBSCRIPTION_ID', 7):
                blocked = self.client.get('/ui/user/10/profile')
            self.assertEqual(blocked.status_code, 200)
            self.assertIn('L’envoi automatique vers Strava est actuellement indisponible', blocked.text)
            # Operational configuration names are shown only to the administrator.
            self.assertNotIn('STRAVA_WEBHOOKS_ENABLED', blocked.text)
            with patch.object(main.settings, 'ENABLE_BACKGROUND_WORKERS', True), patch.object(main.settings, 'STRAVA_WEBHOOKS_ENABLED', True), patch.object(main.settings, 'STRAVA_WEBHOOK_SUBSCRIPTION_ID', 7):
                configured = self.client.get('/ui/user/10/profile')
            self.assertNotIn('L’envoi automatique vers Strava est actuellement indisponible', configured.text)
            with self.factory() as db:
                setting = db.query(UserSettings).filter_by(user_id=10).one()
                self.assertTrue(setting.report_include_glucose)
                self.assertTrue(setting.desc_enable_auto_block)
                self.assertIsNotNone(setting.glucose_report_consent_at)
        finally:
            with self.factory() as db:
                db.query(UserSettings).filter_by(user_id=10).delete()
                db.commit()

    def test_strava_report_settings_and_safe_removal(self):
        from app.models import ActivityEnrichmentJob, UserSettings
        url = '/ui/user/10/profile'
        response = self.client.post(url, data={
            'profile_section': 'enrich', 'desc_settings_present': '1',
            'desc_enable_auto_block': '1', 'report_settings_present': '1',
            'report_include_terrain': '1', 'report_include_pace': '1',
        }, follow_redirects=False)
        self.assertEqual(response.status_code, 302)
        profile = self.client.get(url)
        self.assertIn('━━ DATA REPORT ━━', profile.text)
        self.assertIn('🔬 Glycémie · moyenne 128 mg/dL', profile.text)
        self.assertNotIn('Glycémie estimée', profile.text)
        self.assertNotIn('━━ RUNNING DATA REPORT ━━', profile.text)
        self.assertNotIn('(courbe reconstituée)', profile.text)
        self.assertNotIn('Valeurs intermédiaires estimées entre les mesures du capteur.', profile.text)
        with self.factory() as db:
            settings = db.query(UserSettings).filter_by(user_id=10).one()
            self.assertFalse(settings.report_include_glucose)
            self.assertTrue(settings.report_include_terrain)
            self.assertFalse(settings.report_include_cadence)
            activity = db.get(Activity, 100)
            activity.glucose_summary_block = "━━ RUNNING DATA REPORT ━━\n🔬 test\n━━ FIN DATA REPORT ━━"
            db.commit()
        client = AsyncMock()
        client.get_activity.return_value = {'description': 'Avant\n\n━━ RUNNING DATA REPORT ━━\n🔬 test\n━━ FIN DATA REPORT ━━\n\nAprès'}
        endpoint = '/ui/user/10/activity/100/remove-strava-report'
        try:
            with patch.object(main, 'StravaClient', return_value=client):
                self.assertEqual(self.client.post(endpoint).status_code, 403)
                client.get_activity.return_value = {'description': 'Avant\n━━ RUNNING DATA REPORT ━━'}
                self.assertEqual(self.client.post(endpoint, data={'csrf_token': 'report-token'}).status_code, 409)
                client.update_activity_description.assert_not_awaited()
                client.get_activity.return_value = {'description': 'Avant\n\n━━ RUNNING DATA REPORT ━━\n🔬 test\n━━ FIN DATA REPORT ━━\n\nAprès'}
                client.update_activity_description.side_effect = RuntimeError('simulated failure')
                self.assertEqual(self.client.post(endpoint, data={'csrf_token': 'report-token'}).status_code, 502)
                with self.factory() as db:
                    self.assertFalse(db.query(ActivityEnrichmentJob).filter_by(user_id=10, strava_activity_id=9900100).one().strava_report_suppressed)
                client.update_activity_description.side_effect = None
                client.update_activity_description.reset_mock()
                response = self.client.post(endpoint, data={'csrf_token': 'report-token'}, follow_redirects=False)
                self.assertEqual(response.status_code, 303)
                client.update_activity_description.assert_awaited_once_with(9900100, 'Avant\n\nAprès')
            with self.factory() as db:
                activity = db.get(Activity, 100)
                self.assertIsNone(activity.glucose_summary_block)
                self.assertTrue(db.query(ActivityEnrichmentJob).filter_by(user_id=10, strava_activity_id=9900100).one().strava_report_suppressed)
        finally:
            with self.factory() as db:
                activity = db.get(Activity, 100)
                activity.glucose_summary_block = None
                db.query(UserSettings).filter_by(user_id=10).delete()
                db.query(ActivityEnrichmentJob).filter_by(user_id=10, strava_activity_id=9900100).delete()
                db.commit()

    def test_runner_comparison_is_explicit_and_reversible(self):
        url = '/ui/user/10/runner-profile/comparison'
        self.assertEqual(self.client.post(url, data={'choice':'enable','csrf_token':'bad'}).status_code, 403)
        self.assertEqual(self.client.post(url, data={'choice':'invalid','csrf_token':'test-token'}).status_code, 400)
        try:
            response = self.client.post(url, data={'choice':'enable','csrf_token':'test-token'}, follow_redirects=False)
            self.assertEqual(response.status_code, 303)
            with self.factory() as db:
                self.assertTrue(db.get(User,10).runner_comparison_opt_in)
                self.assertIsNotNone(db.get(User,10).runner_comparison_consent_at)
            self.assertIn('Arrêter ma participation', self.client.get('/ui/user/10/runner-profile').text)
            self.assertEqual(self.client.post(url, data={'choice':'disable','csrf_token':'test-token'}, follow_redirects=False).status_code, 303)
            with self.factory() as db:
                self.assertFalse(db.get(User,10).runner_comparison_opt_in)
                self.assertIsNone(db.get(User,10).runner_comparison_consent_at)
        finally:
            with self.factory() as db:
                db.get(User,10).runner_comparison_opt_in = False
                db.get(User,10).runner_comparison_consent_at = None
                db.commit()

    def test_plan_draft_roundtrip_and_ownership(self):
        response = self.client.post('/ui/user/10/course-plans', json={
            'course_name':'Trail test', 'settings':{'plan_basis':'target', 'target_hours':5},
        })
        self.assertEqual(response.status_code, 200)
        plan = response.json()['plan']
        self.assertEqual(plan['status'], 'draft')
        self.assertEqual(self.client.get('/ui/user/10/course-plans/' + plan['id']).status_code, 200)
        self.assertEqual(self.client.get('/ui/user/20/course-plans/' + plan['id']).status_code, 404)
        self.assertEqual(self.client.post('/ui/user/20/course-plans', json={'plan_id':plan['id']}).status_code, 404)

    def test_closed_sales_never_deliver_a_free_plan(self):
        with patch.object(main, '_send_course_plan_email') as send:
            self.statements.clear()
            response = self.client.post('/ui/user/10/course-plan/email', json={'roadbook':[{'km':1}]})
            self.assertEqual(response.status_code, 503)
            send.assert_not_called()
            self.assertFalse(any(q.lstrip().upper().startswith(('INSERT','UPDATE','DELETE')) for q in self.statements))

    def test_builder_can_be_disabled_without_hiding_activities(self):
        with patch.object(main, 'PLAN_BUILDER_ENABLED', False):
            response = self.client.get('/ui/user/10?view=plan')
            self.assertEqual(response.status_code, 200)
            self.assertIn('Dernières activités', response.text)
            self.assertNotIn('home-projection-form', response.text)
            self.assertEqual(self.client.post('/ui/user/10/course-plans', json={}).status_code, 404)

    def test_dashboard_glucose_discovery_and_activity_profiles(self):
        from app.models import LibreCredentials
        start = dt.datetime.utcnow().replace(microsecond=0) - dt.timedelta(days=2)
        with self.factory() as db:
            for activity_id in (200, 201):
                db.add(Activity(id=activity_id,user_id=20,athlete_id=20,strava_activity_id=9900000+activity_id,name='Sortie test',sport='run',activity_type='Run',start_date=start,elapsed_time=600,distance=1000,total_elevation_gain=30))
                for i in range(2):
                    db.add(ActivityStreamPoint(activity_id=activity_id,idx=i,elapsed_time=i*300,distance=i*500,altitude=100+i*10,heartrate=140,hr_zone='Zone 3'))
            db.commit()
        try:
            response = self.client.get('/ui/user/20')
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.text.count('class="home-glucose-discovery"'), 1)
            self.assertEqual(response.text.count('Profil glycémique indisponible pour cette sortie'), 2)
            self.assertEqual(response.text.count('aria-label="Profil altimétrique coloré selon les zones cardio"'), 2)
            self.assertEqual(response.text.count('class="home-activity-windows"'), 2)
            self.assertNotIn('class="home-activity-details"', response.text)
            self.assertIn('/capteurs/dexcom-one-plus', response.text)
            self.assertIn('/suivi-glycemie-sport', response.text)

            with self.factory() as db:
                db.query(ActivityStreamPoint).filter_by(activity_id=200).update({'glucose_mgdl':120})
                db.commit()
            response = self.client.get('/ui/user/20')
            self.assertIn('aria-label="Profil altimétrique coloré selon la glycémie"', response.text)
            self.assertEqual(response.text.count('Profil glycémique indisponible pour cette sortie'), 1)
            self.assertEqual(response.text.count('class="home-glucose-discovery"'), 1)

            with self.factory() as db:
                db.query(ActivityStreamPoint).filter_by(activity_id=201).update({'glucose_mgdl':120})
                db.commit()
            response = self.client.get('/ui/user/20')
            self.assertEqual(response.text.count('aria-label="Profil altimétrique coloré selon la glycémie"'), 2)
            self.assertNotIn('class="home-glucose-discovery"', response.text)

            with self.factory() as db:
                db.query(ActivityStreamPoint).filter(ActivityStreamPoint.activity_id.in_([200,201])).update({'glucose_mgdl':None},synchronize_session=False)
                db.add(LibreCredentials(user_id=20,email='demo@example.test',password_encrypted='not-a-real-secret'))
                db.commit()
            response = self.client.get('/ui/user/20')
            self.assertEqual(response.text.count('Profil glycémique indisponible pour cette sortie'), 2)
            self.assertNotIn('class="home-glucose-discovery"', response.text)
        finally:
            with self.factory() as db:
                db.query(LibreCredentials).filter_by(user_id=20).delete()
                db.query(ActivityStreamPoint).filter(ActivityStreamPoint.activity_id.in_([200,201])).delete(synchronize_session=False)
                db.query(Activity).filter(Activity.id.in_([200,201])).delete(synchronize_session=False)
                db.commit()

    def test_optional_daily_glucose_uses_observed_time(self):
        from app.models import LibreCredentials
        with self.factory() as db:
            db.add(LibreCredentials(user_id=10,email='demo@example.test',password_encrypted='not-a-real-secret'))
            start=dt.datetime.now().astimezone().replace(hour=0,minute=0,second=0,microsecond=0).astimezone(dt.timezone.utc).replace(tzinfo=None)
            db.add_all([GlucosePoint(user_id=10,ts=start+dt.timedelta(minutes=i*5),mgdl=120,source='test-today') for i in range(4)])
            db.commit()
        try:
            response=self.client.get('/ui/user/10')
            self.assertEqual(response.status_code,200)
            self.assertIn('dashboard-glucose-title',response.text)
            self.assertIn('Moyenne observée',response.text)
            self.assertIn('De données aujourd’hui',response.text)
        finally:
            with self.factory() as db:
                db.query(LibreCredentials).filter_by(user_id=10).delete()
                db.query(GlucosePoint).filter_by(source='test-today').delete()
                db.commit()

if __name__=='__main__':unittest.main()
