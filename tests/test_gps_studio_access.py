"""Studio authorization, including direct rendering helpers; no real jobs run."""
import unittest
import json
import os
import tempfile
import asyncio
import httpx
from types import SimpleNamespace
from unittest.mock import patch, AsyncMock
from fastapi import FastAPI
from fastapi.testclient import TestClient
import tests.test_env
from app import main


class GpsStudioAccessTests(unittest.TestCase):
    def client_for(self, user_id):
        app=FastAPI()
        app.include_router(main.app.router)
        @app.middleware('http')
        async def session(request,call_next):
            request.scope['session']={} if user_id is None else {'user_id':user_id}
            return await call_next(request)
        return TestClient(app)

    def test_every_studio_endpoint_requires_user_one(self):
        routes=[route for route in main.app.routes if getattr(route,'path','').startswith('/ui/gps-3d-studio')]
        self.assertGreaterEqual(len(routes),15)
        for user_id in (None,2,10):
            client=self.client_for(user_id)
            try:
                for route in routes:
                    if route.path in (
                        '/ui/gps-3d-studio-organizer',
                        '/ui/gps-3d-studio-organizer/cartographie',  # Dedicated Organizer session.
                        '/ui/gps-3d-studio-organizer/cartographie/envoyer',  # Dedicated Organizer session.
                        '/ui/gps-3d-studio-organizer/atelier-assets/{filename}',  # Dedicated Organizer session.
                        '/ui/gps-3d-studio-organizer/quote',
                        '/ui/gps-3d-studio-organizer/compte/{action}',  # Dedicated account journey.
                    ):
                        continue
                    url=route.path.replace('{job_id}','known-job').replace('{filename}', 'gps-3d-organizer.js')
                    for method in route.methods:
                        if method=='HEAD':continue
                        with self.subTest(user_id=user_id,url=url,method=method):
                            response=client.request(method,url,follow_redirects=False)
                            self.assertEqual(response.status_code,403,response.text[:200])
            finally:client.close()

    def test_organizer_presentation_is_public_but_workshop_is_private(self):
        for user_id in (None, 2):
            with self.subTest(user_id=user_id):
                client=self.client_for(user_id)
                try:
                    response=client.get('/ui/gps-3d-studio-organizer')
                    self.assertEqual(response.status_code,200)
                    self.assertEqual(response.headers['cache-control'],'private, no-store')
                    self.assertIn('Page publique',response.text)
                    self.assertIn('class="organizer-video-button"',response.text)
                    self.assertIn('aria-label="Lire sur YouTube :',response.text)
                    self.assertIn('Aucun compte nécessaire',response.text)
                    self.assertNotIn('id="organizer-import-controls"',response.text)
                    self.assertIn('id="organizer-quote-form"',response.text)
                    start=response.text.split('id="organizer-start"',1)[1].split('</section>',1)[0]
                    self.assertIn('id="organizer-quote-form"',start)
                    self.assertEqual(response.text.count('id="organizer-quote-form"'),1)
                    self.assertIn('gps-3d-organizer-quote.js',response.text)
                    self.assertNotIn('/organizer-assets/gps-3d-organizer.js',response.text)
                    self.assertNotIn('maps.googleapis.com/maps/api/js',response.text)
                    self.assertNotIn('href="/ui/gps-3d-studio"',response.text)
                finally:client.close()

    def test_owner_can_read_render_project_but_other_user_cannot(self):
        job={'project':{'route':{'name':'Private route'}},'width':1920,'height':1080,'quality_mode':'fast','total_frames':30}
        with patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS,{'known-job':job},clear=True):
            for user_id,status in [(1,200),(2,403),(None,403)]:
                client=self.client_for(user_id)
                try:
                    response=client.get('/ui/gps-3d-studio/browser-render/known-job/project')
                    self.assertEqual(response.status_code,status)
                    if status==200:self.assertEqual(response.json()['project'],job['project'])
                    else:self.assertNotIn('Private route',response.text)
                finally:client.close()

    def test_owner_can_open_simplified_organizer_page(self):
        client=self.client_for(1)
        try:
            with patch.object(main,'_guard_user_route',return_value=None):
                response=client.get('/ui/gps-3d-studio-organizer')
            self.assertEqual(response.status_code,200)
            self.assertEqual(response.headers['cache-control'],'private, no-store')
            self.assertIn('Page publique',response.text)
            self.assertIn('Créateur de parcours 3D',response.text)
            self.assertIn('name="organizer-sport" value="vtt"',response.text)
            self.assertIn('id="organizer-landing"',response.text)
            self.assertIn('id="organizer-landing-import"',response.text)
            self.assertIn('Visualiser mon parcours',response.text)
            self.assertIn('class="organizer-video-button"',response.text)
            self.assertIn('aria-label="Lire sur YouTube :',response.text)
            self.assertIn('/ui/gps-3d-studio/organizer-assets/gps-3d-organizer.js',response.text)
            self.assertIn('default-ui-hidden',response.text)
            for step in range(1,10):
                self.assertIn(f'data-step="{step}"',response.text)
            self.assertIn('id="organizer-confirm-distance"',response.text)
            self.assertIn('id="organizer-confirm-km"',response.text)
            self.assertIn('id="organizer-confirm-duration"',response.text)
            self.assertNotIn('organizer-preview-heading',response.text)
            self.assertNotIn('organizer-camera-mode',response.text)
            self.assertIn('id="organizer-progress"',response.text)
            self.assertIn('id="organizer-trace-width"',response.text)
            self.assertIn('id="organizer-trace-color"',response.text)
            self.assertNotIn('id="organizer-smoothing-points"',response.text)
            self.assertNotIn('id="organizer-lookahead"',response.text)
            self.assertIn('id="organizer-confirm-camera"',response.text)
            self.assertIn('id="organizer-confirm-style"',response.text)
            self.assertNotIn('id="organizer-record"',response.text)
            self.assertIn('id="organizer-camera-height" type="range"',response.text)
            step5=response.text.split('data-step="5"',1)[1].split('data-step="6"',1)[0]
            step7=response.text.split('data-step="7"',1)[1].split('</section>',1)[0]
            for control in ['organizer-profile-enabled','organizer-confirm-profile']:
                self.assertIn(f'id="{control}"',step7)
            self.assertNotIn('id="organizer-profile-width"',response.text)
            self.assertIn('id="organizer-profile-hud"',response.text)
            step8=response.text.split('data-step="8"',1)[1].split('</section>',1)[0]
            for control in ('organizer-title-enabled','organizer-title','organizer-subtitle'):
                self.assertNotIn(f'id="{control}"',step5)
                self.assertIn(f'id="{control}"',step8)
            self.assertNotIn('organizer-logo',response.text)
            step9=response.text.split('data-step="9"',1)[1].split('</section>',1)[0]
            for control in ('organizer-contact-firstname','organizer-contact-lastname','organizer-contact-email','organizer-contact-phone','organizer-event-race','organizer-event-name','organizer-event-date','organizer-event-start','organizer-event-publish','organizer-submit'):
                self.assertIn(f'id="{control}"',step9)
        finally:client.close()

    def test_organizer_submit_emails_settings_and_route_separately(self):
        payload={
            'settings':{'sport':'vtt','title':{'text':'Trail des Crêtes'},
                        'contact':{'firstName':'Élise','lastName':'Durand','email':'orga@example.com','phone':'06 12 34 56 78'},
                        'event':{'raceName':'Trail des Crêtes 42 km','eventName':'Festival des Crêtes','raceDate':'2026-09-20','startTime':'08:30','publishDate':'2026-06-01'},
                        'segments':[]},
            'route':{'segments':[{'points':[[45,6,100,0],[45.001,6,110,111]]}]},
        }
        client=self.client_for(1)
        try:
            with tempfile.TemporaryDirectory() as folder, \
                 patch.object(main,'GPS_ORGANIZER_EXPORT_DIR',folder), \
                 patch.object(main.settings,'GPS_ORGANIZER_ADMIN_EMAIL','admin@example.com'), \
                 patch.object(main,'_send_email_with_attachments') as send:
                response=client.post('/ui/gps-3d-studio-organizer/submit',json=payload)
                self.assertEqual(response.status_code,200,response.text)
                body=response.json()
                self.assertTrue(body['routeSent'])
                self.assertEqual(len(os.listdir(os.path.join(folder,body['submissionId']))),2)
            self.assertEqual(send.call_count,2)
            names=[call.kwargs['attachments'][0][0] for call in send.call_args_list]
            stem=f"trail-des-cretes-42-km-durand-elise-{body['submissionId']}.json"
            self.assertEqual(names,[f'parametrage-{stem}',f'parcours-{stem}'])
            for call in send.call_args_list:
                self.assertEqual(call.kwargs['reply_to'],'orga@example.com')
                for expected in ('Élise Durand','06 12 34 56 78','Trail des Crêtes 42 km','Festival des Crêtes','20/09/2026 à 08:30','01/06/2026'):
                    self.assertIn(expected,call.kwargs['body'])
                self.assertIn('Sport            : vtt',call.kwargs['body'])
                self.assertIn('Trail des Crêtes 42 km · Élise Durand · 20/09/2026',call.kwargs['subject'])
            self.assertEqual({call.kwargs['to_email'] for call in send.call_args_list},{'admin@example.com'})
            sent=json.loads(send.call_args_list[0].kwargs['attachments'][0][1])
            self.assertEqual(sent['submittedByUserId'],1)
            self.assertEqual(sent['sport'],'vtt')
            for group,key,value in (('contact','email','invalide'),('contact','phone','12'),('contact','lastName',''),('event','raceName',' ')):
                broken=json.loads(json.dumps(payload)); broken['settings'][group][key]=value
                with patch.object(main,'_send_email_with_attachments') as send:
                    response=client.post('/ui/gps-3d-studio-organizer/submit',json=broken)
                self.assertEqual(response.status_code,400,(key,value))
                send.assert_not_called()
        finally:client.close()

    def test_organizer_quote_sends_contact_and_reports_failures(self):
        client=self.client_for(1)
        payload={'name':'Élise Durand','email':'orga@example.com','race':'Trail des Crêtes','message':'Une vidéo avec voix off.'}
        url='/ui/gps-3d-studio-organizer/quote'
        hostname=main.urlsplit(main.settings.APP_BASE_URL or '').hostname or 'testserver'
        verification=httpx.Response(200,json={'success':True,'action':'organizer_quote','hostname':hostname},request=httpx.Request('POST','https://challenges.cloudflare.com/turnstile/v0/siteverify'))
        self.addCleanup(client.close)
        for name,value in [('TURNSTILE_SITE_KEY','test-site'),('TURNSTILE_SECRET_KEY','test-secret'),('TURNSTILE_HOSTNAMES',hostname)]:
            setting=patch.object(main.settings,name,value)
            setting.start()
            self.addCleanup(setting.stop)
        verify=patch.object(main.httpx.AsyncClient,'post',new=AsyncMock(return_value=verification))
        verify.start()
        self.addCleanup(verify.stop)
        def submit(data):
            return client.post(url,data={**data,'cf-turnstile-response':'test-token'})
        try:
            with patch.object(main,'_gps_organizer_admin_email',return_value='admin@example.com'), \
                 patch.object(main,'_send_email_with_attachments') as send:
                response=submit(payload)
                self.assertEqual(response.status_code,200)
                self.assertEqual(response.json(),{'sent':True})
                self.assertEqual(send.call_args.kwargs['to_email'],'admin@example.com')
                self.assertEqual(send.call_args.kwargs['reply_to'],payload['email'])
                for value in payload.values():
                    self.assertIn(value,send.call_args.kwargs['body'])
                send.reset_mock()
                for changes in ({'email':'invalide'},{'name':' '},{'message':' '},{'race':'x'*161}):
                    response=submit({**payload,**changes})
                    self.assertEqual(response.status_code,400)
                send.assert_not_called()
                send.side_effect=OSError('SMTP unavailable')
                response=submit(payload)
                self.assertEqual(response.status_code,502)
            with patch.object(main,'_gps_organizer_admin_email',return_value=''):
                self.assertEqual(submit(payload).status_code,503)
        finally:client.close()

    def test_public_quote_requires_verified_captcha_and_fails_closed(self):
        payload={'name':'Organizer','email':'orga@example.com','race':'Trail','message':'Une vidéo.'}
        url='/ui/gps-3d-studio-organizer/quote'
        with self.client_for(None) as client, \
             patch.object(main.settings,'TURNSTILE_SITE_KEY','test-site'), \
             patch.object(main.settings,'TURNSTILE_SECRET_KEY','test-secret'), \
             patch.object(main.settings,'TURNSTILE_HOSTNAMES','www.runningdataplan.com'), \
             patch.object(main,'_gps_organizer_admin_email',return_value='admin@example.com'), \
             patch.object(main,'_send_email_with_attachments') as send, \
             patch.object(main.httpx.AsyncClient,'post',new=AsyncMock()) as verify:
            page=client.get('/ui/gps-3d-studio-organizer').text
            self.assertIn('data-action="organizer_quote"',page)
            self.assertIn('turnstile/v0/api.js',page)
            self.assertIn('render=explicit',page)
            self.assertIn('id="organizer-quote-turnstile"',page)
            self.assertIn('type="submit" disabled',page)
            self.assertNotIn('test-secret',page)
            self.assertEqual(client.post(url,data=payload).status_code,400)
            verify.assert_not_awaited()
            for response_body in ({'success':False},{'success':True,'action':'different'},{'success':True,'action':'organizer_quote','hostname':'foreign.example'},[]):
                verify.return_value=httpx.Response(200,json=response_body,request=httpx.Request('POST','https://test.invalid'))
                response=client.post(url,data={**payload,'cf-turnstile-response':'token'})
                self.assertIn(response.status_code,(400,503))
            send.assert_not_called()
            verify.side_effect=httpx.ConnectError('unavailable')
            self.assertEqual(client.post(url,data={**payload,'cf-turnstile-response':'token'}).status_code,503)
            send.assert_not_called()
            verify.side_effect=None
            hostname='www.runningdataplan.com'
            verify.return_value=httpx.Response(200,json={'success':True,'action':'organizer_quote','hostname':hostname},request=httpx.Request('POST','https://test.invalid'))
            self.assertEqual(client.post(url,data={**payload,'cf-turnstile-response':'token'}).status_code,200)
            self.assertEqual(verify.call_args.kwargs['data'],{'secret':'test-secret','response':'token'})
            send.assert_called_once()
            # Cloudflare is the authority for single-use tokens; its replay
            # rejection must gate the existing handler on every request.
            verify.return_value=httpx.Response(200,json={'success':False,'error-codes':['timeout-or-duplicate']},request=httpx.Request('POST','https://test.invalid'))
            self.assertEqual(client.post(url,data={**payload,'cf-turnstile-response':'token'}).status_code,400)
            send.assert_called_once()
            with patch.object(main.settings,'TURNSTILE_SECRET_KEY',None):
                self.assertEqual(client.post(url,data={**payload,'cf-turnstile-response':'token'}).status_code,503)
                page=client.get('/ui/gps-3d-studio-organizer').text
                self.assertIn('type="submit" disabled',page)
                self.assertNotIn('turnstile/v0/api.js',page)

    def test_organizer_render_admin_loads_submission_and_starts_job(self):
        submission='20261128-205906-7a0551'
        settings_payload={'schema':'gps-3d-organizer/settings','version':1,'submissionId':submission,
                          'title':{'text':'Trail'},'sport':'trail','video':{'durationSec':10},'segments':[{}]}
        route_payload={'schema':'gps-3d-organizer/route','version':1,'submissionId':submission,'segments':[{'points':[[45,6,1,0],[45.1,6,2,1]]}]}
        client=self.client_for(1)
        try:
            with tempfile.TemporaryDirectory() as exports, tempfile.TemporaryDirectory() as output, \
                 patch.object(main,'GPS_ORGANIZER_EXPORT_DIR',exports), \
                 patch.object(main,'_guard_user_route',return_value=None), \
                 patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS,{},clear=True), \
                 patch.object(main,'_run_gps_studio_browser_render',new=AsyncMock()):
                folder=os.path.join(exports,submission)
                os.makedirs(folder)
                for name,content in ((f'parametrage-trail-durand-elise-{submission}.json',settings_payload),(f'parcours-trail-durand-elise-{submission}.json',route_payload)):
                    with open(os.path.join(folder,name),'w') as handle:json.dump(content,handle)
                self.assertIn('href="/ui/gps-3d-studio-organizer/render"',client.get('/ui/gps-3d-studio-organizer').text)
                page=client.get('/ui/gps-3d-studio-organizer/render')
                self.assertEqual(page.status_code,200)
                self.assertIn('gps-3d-organizer-admin.js',page.text)
                self.assertIn('id="render-start"',page.text)
                self.assertNotIn('id="organizer-landing"',page.text)
                listing=client.get('/ui/gps-3d-studio-organizer/submissions').json()['submissions']
                self.assertEqual([item['submissionId'] for item in listing],[submission])
                loaded=client.get(f'/ui/gps-3d-studio-organizer/submissions/{submission}').json()
                self.assertEqual(loaded['route'],route_payload)
                self.assertEqual(client.get('/ui/gps-3d-studio-organizer/submissions/..%2F..').status_code,404)
                response=client.post('/ui/gps-3d-studio-organizer/render-jobs',json={
                    **loaded,'aspect_ratio':'16:9','resolution':'4k','quality_mode':'fast','output_directory':output})
                self.assertEqual(response.status_code,200,response.text)
                job=response.json()
                self.assertEqual((job['width'],job['height'],job['total_frames']),(3840,2160,300))
                self.assertTrue(os.path.isfile(os.path.join(job['output_directory'],'project.json')))
                self.assertEqual(os.path.dirname(job['output_directory']),os.path.realpath(output))
                render_page=client.get(f"/ui/gps-3d-studio/organizer-render/{job['job_id']}")
                self.assertIn(f'data-render-job="{job["job_id"]}"',render_page.text)
                self.assertIn('is-recording',render_page.text)
                self.assertIn('/organizer-assets/gps-3d-organizer-record.js',render_page.text)
                recorder=client.get('/ui/gps-3d-studio/organizer-assets/gps-3d-organizer-record.js')
                self.assertEqual(recorder.status_code,200)
                self.assertIn('__gps3dRenderFrame',recorder.text)
                self.assertNotIn('id="organizer-landing"',render_page.text)
                project=client.get(f"/ui/gps-3d-studio/organizer-render/{job['job_id']}/project").json()
                self.assertEqual((project['aspect_ratio'],project['settings']['submissionId']),('16:9',submission))
                bad=client.post('/ui/gps-3d-studio-organizer/render-jobs',json={**loaded,'aspect_ratio':'4:3','resolution':'hd','output_directory':output})
                self.assertEqual(bad.status_code,400)
        finally:client.close()

    def test_studio_links_to_organizer_page(self):
        client=self.client_for(1)
        try:
            with patch.object(main,'_guard_user_route',return_value=None):
                response=client.get('/ui/gps-3d-studio')
            self.assertEqual(response.status_code,200)
            self.assertIn('Page privée',response.text)
            self.assertIn('href="/ui/gps-3d-studio-organizer"',response.text)
            self.assertIn('href="/ui/gps-3d-studio/visuels"',response.text)
        finally:client.close()

    def test_studio_opens_in_portrait_without_elevation_profile(self):
        with self.client_for(1) as client, patch.object(main,'_guard_user_route',return_value=None):
            response=client.get('/ui/gps-3d-studio')
            self.assertEqual(response.status_code,200)
            stage=response.text.partition('<section class="studio-stage">')[2].partition('<gmp-map-3d')[0]
            self.assertIn('class="map-frame ratio-9-16" id="map-frame"',stage)
            self.assertIn('data-ratio="9:16" class="active" aria-pressed="true"',stage)
            self.assertIn('data-ratio="16:9" aria-pressed="false"',stage)
            profile=response.text.partition('data-card="hud-profile"')[2].partition('</details>')[0]
            self.assertIn('id="elevation-profile-enabled" type="checkbox">',profile)
            self.assertIn('id="elevation-profile-controls" hidden',profile)

    def test_owner_can_open_visual_studio(self):
        client = self.client_for(1)
        try:
            with patch.object(main, '_guard_user_route', return_value=None):
                response = client.get('/ui/gps-3d-studio/visuels')
            self.assertEqual(response.status_code, 200)
            self.assertIn('Studio Visuels', response.text)
            self.assertIn('id="visual-export"', response.text)
        finally:
            client.close()

    def test_render_worker_passes_session_privately_and_removes_it_from_job(self):
        async def empty_stream():
            if False: yield b''
        process=SimpleNamespace(stdout=empty_stream(),stderr=empty_stream(),returncode=0,wait=AsyncMock(return_value=0))
        job={'base_url':'http://localhost:8000','session_cookie':'test-signed-session',
             'output_directory':'/tmp/not-created','width':1920,'height':1080,
             'total_frames':30,'quality_mode':'fast'}
        with patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS,{'render-test':job},clear=True), \
             patch.object(main,'_gps_studio_chrome_binary',return_value='/test/chrome'), \
             patch.object(main.shutil,'which',return_value='/test/node'), \
             patch.object(main.asyncio,'create_subprocess_exec',new=AsyncMock(return_value=process)) as spawn:
            asyncio.run(main._run_gps_studio_browser_render('render-test'))
        self.assertEqual(job['status'],'complete')
        self.assertNotIn('session_cookie',job)
        self.assertEqual(spawn.call_args.kwargs['env']['GPS_STUDIO_SESSION_COOKIE'],'test-signed-session')
        self.assertNotIn('test-signed-session',' '.join(spawn.call_args.args))

    def test_studio_entry_is_only_visible_to_owner_session(self):
        from starlette.requests import Request
        # Full pages are covered in DataPagesTests. Check the owner link in those
        # same pages without replacing authorization with a template user ID.
        from tests.test_data_pages import make_fixture
        from contextlib import ExitStack
        app,engine,factory=make_fixture()
        with ExitStack() as stack:
            stack.enter_context(patch.object(main,'SessionLocal',factory))
            stack.enter_context(patch.object(main,'_guard_user_route',lambda *args:None))
            stack.enter_context(patch.object(main,'_maybe_refresh_glucose_for_page_view',lambda *args,**kwargs:None))
            stack.enter_context(patch.object(main,'_payment_pilot_allowed',lambda *args:False))
            for owner,visible in [(10,False),(1,True)]:
                request=Request({'type':'http','method':'GET','scheme':'http','server':('testserver',80),
                                 'path':'/ui/user/10','query_string':b'','headers':[],
                                 'session':{'user_id':owner}})
                response=main.ui_user_dashboard(10,request)
                self.assertEqual('/ui/gps-3d-studio' in response.body.decode(),visible)
        engine.dispose()

    def test_render_progress_reports_phase_timings_without_exposing_project_or_session(self):
        import json
        async def progress_stream():
            yield (json.dumps({'event': 'progress', 'frame': 1200, 'elapsedMs': 120000,
                'remainingMs': 50000, 'averageFrameMs': 100, 'lastFrameMs': 250,
                'recentFrameMs': 210, 'renderMs': 140, 'captureMs': 90, 'writeMs': 20,
                'heapMb': 456}) + '\n').encode()
        async def empty_stream():
            if False: yield b''
        process=SimpleNamespace(stdout=progress_stream(),stderr=empty_stream(),returncode=0,wait=AsyncMock(return_value=0))
        job={'job_id':'timing-test','base_url':'http://localhost:8000','session_cookie':'private-test-session',
             'project':{'private':'data'},'output_directory':'/tmp/not-created','width':1920,'height':1080,
             'total_frames':1800,'quality_mode':'fast','image_format':'JPG'}
        with patch.dict(main.GPS_STUDIO_BROWSER_RENDER_JOBS,{'timing-test':job},clear=True), \
             patch.object(main,'_gps_studio_chrome_binary',return_value='/test/chrome'), \
             patch.object(main.shutil,'which',return_value='/test/node'), \
             patch.object(main.asyncio,'create_subprocess_exec',new=AsyncMock(return_value=process)):
            asyncio.run(main._run_gps_studio_browser_render('timing-test'))
        payload=main._gps_studio_browser_job_payload(job)
        for key,value in [('recent_frame_ms',210),('render_ms',140),('capture_ms',90),('write_ms',20),('heap_mb',456)]:
            self.assertEqual(payload[key],value)
        self.assertNotIn('project',payload)
        self.assertNotIn('session_cookie',payload)


if __name__=='__main__':unittest.main()
