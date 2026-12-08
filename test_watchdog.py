"""No rented Pods or network calls: fake clock/API exercises real persisted state."""
import copy
import io
import json
import os
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

import runpod_auto_stop as app


class Clock:
    def __init__(self): self.now = 1_800_000_000
    def __call__(self): return self.now
    def tick(self, seconds=300): self.now += seconds


class FakeAPI:
    def __init__(self, clock):
        self.clock = clock
        self.pods = {'pod1': {'id': 'pod1', 'status': 'RUNNING', 'startedAt': '2026-01-01T00:00:00Z',
            'gpu': {'count': 1}, 'runtime': {'cpu': {'util': 0}, 'gpus': [{'util': 0, 'memoryUtil': 95}]}}}
        self.stops, self.gets = [], []
        self.on_get = None
        self.stop_error = False
        self.verify_status = 'EXITED'

    def list_pods(self):
        return [{'id': p['id'], 'runtime': None} for p in self.pods.values()]

    def get(self, identifier):
        self.gets.append(identifier)
        if self.on_get: self.on_get(len(self.gets))
        p = copy.deepcopy(self.pods[identifier])
        if isinstance(p.get('runtime'), dict):
            p['runtime']['uptime'] = self.clock.now - 1_800_000_000 + 1
        return p

    def stop(self, identifier):
        self.stops.append(identifier)
        if self.stop_error: raise app.WatchdogError('Runpod POST returned HTTP 503')
        self.pods[identifier]['status'] = self.verify_status
        return copy.deepcopy(self.pods[identifier])


class WatchdogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.config = app.Settings()
        self.clock = Clock()
        self.api = FakeAPI(self.clock)
        self.events = []

    def check(self, apply=True):
        return app.Watchdog(self.api, self.config, self.directory, self.clock,
                            lambda event, **fields: self.events.append((event, fields))).check(apply)

    def hour(self):
        for _ in range(12):
            self.assertEqual(self.check(), 0)
            self.clock.tick()

    def test_twelve_samples_are_only_55_minutes_then_stop_at_full_hour(self):
        self.hour()
        self.assertEqual(self.api.stops, [])
        self.assertEqual(self.check(), 0)
        self.assertEqual(self.api.stops, ['pod1'])
        self.assertEqual(self.api.pods['pod1']['status'], 'EXITED')
        self.assertIn('pod_stopped', [x[0] for x in self.events])

    def test_dry_run_never_posts(self):
        for _ in range(14):
            self.check(apply=False); self.clock.tick()
        self.assertFalse(self.api.stops)
        self.assertIn('would_stop', [x[0] for x in self.events])

    def test_gpu_busy_resets_hour_even_when_other_gpu_idle(self):
        self.hour()
        self.api.pods['pod1']['gpu']['count'] = 2
        self.api.pods['pod1']['runtime']['gpus'] = [{'util': 0}, {'util': 5}]
        self.check()
        self.clock.tick()
        self.api.pods['pod1']['runtime']['gpus'][1]['util'] = 0
        for _ in range(11): self.check(); self.clock.tick()
        self.assertFalse(self.api.stops)
        self.check(); self.assertEqual(self.api.stops, ['pod1'])

    def test_cpu_busy_and_cpu_only_pods_are_supported(self):
        pod = self.api.pods['pod1']; pod.pop('gpu'); pod['runtime']['gpus'] = []
        pod['runtime']['cpu']['util'] = 15
        self.hour(); self.check(); self.assertFalse(self.api.stops)
        pod['runtime']['cpu']['util'] = 0
        for _ in range(12): self.clock.tick(); self.check()
        self.assertEqual(self.api.stops, ['pod1'])

    def test_loaded_gpu_memory_is_not_activity(self):
        self.hour(); self.check(); self.assertEqual(self.api.stops, ['pod1'])

    def test_heartbeat_uses_actual_timestamp_without_extra_freshness_grace(self):
        self.hour()
        app.heartbeat(self.directory, 'pod1', self.clock() - 150)
        self.check(); self.assertFalse(self.api.stops)
        for _ in range(11): self.clock.tick(); self.check()
        self.assertFalse(self.api.stops)
        self.clock.tick(); self.check(); self.assertEqual(self.api.stops, ['pod1'])

    def test_heartbeat_can_arrive_while_polling_without_waiting_for_check_lock(self):
        self.hour()
        initial_gets = len(self.api.gets)
        def concurrent_heartbeat(count):
            if count == initial_gets + 2:
                app.heartbeat(self.directory, 'pod1', self.clock())
        self.api.on_get = concurrent_heartbeat
        self.check(); self.assertFalse(self.api.stops)
        self.assertIn('stop_cancelled', [x[0] for x in self.events])

    def test_busy_or_restart_on_final_recheck_cancels_stop(self):
        for kind in ['busy', 'restart']:
            with self.subTest(kind=kind):
                self.setUp(); self.hour(); initial_gets = len(self.api.gets)
                def change(count):
                    if count == initial_gets + 2:
                        if kind == 'busy': self.api.pods['pod1']['runtime']['gpus'][0]['util'] = 100
                        else: self.api.pods['pod1']['startedAt'] = '2026-01-02T00:00:00Z'
                self.api.on_get = change
                self.check(); self.assertFalse(self.api.stops)

    def test_missing_invalid_and_partial_metrics_never_count_as_idle(self):
        for runtime in [None, {}, {'cpu': {'util': 0}}, {'cpu': {'util': 0}, 'gpus': [{'util': False}]},
                        {'cpu': {'util': 0}, 'gpus': [{'util': -1}]},
                        {'cpu': {'util': 0}, 'gpus': [{'util': float('nan')}]}]:
            with self.subTest(runtime=runtime):
                self.setUp(); self.hour(); self.api.pods['pod1']['runtime'] = runtime
                self.assertEqual(self.check(), 1); self.assertFalse(self.api.stops)
                self.api.pods['pod1']['runtime'] = {'cpu': {'util': 0}, 'gpus': [{'util': 0}]}
                self.clock.tick(); self.check(); self.assertFalse(self.api.stops)

    def test_polling_gap_and_backward_clock_require_fresh_hour(self):
        for delta in [901, -300]:
            with self.subTest(delta=delta):
                self.setUp(); self.hour(); self.clock.tick(delta)
                self.check(); self.assertFalse(self.api.stops)

    def test_stopped_restarted_and_excluded_pods_are_not_accidentally_stopped(self):
        self.hour(); self.api.pods['pod1']['status'] = 'EXITED'; self.check()
        self.api.pods['pod1']['status'] = 'RUNNING'; self.clock.tick(); self.check()
        self.assertFalse(self.api.stops)
        self.config.exclude_pod_ids = ['pod1']; self.hour(); self.check()
        self.assertFalse(self.api.stops)

    def test_stop_failure_retried_next_cron_without_waiting_another_hour(self):
        self.hour(); self.api.stop_error = True
        self.assertEqual(self.check(), 1)
        self.api.stop_error = False; self.clock.tick()
        self.assertEqual(self.check(), 0)
        self.assertEqual(self.api.stops, ['pod1', 'pod1'])

    def test_stop_requires_exit_verification_and_retries_if_still_running(self):
        self.hour(); self.api.verify_status = 'RUNNING'
        self.assertEqual(self.check(), 1)
        self.api.verify_status = 'EXITED'; self.clock.tick(); self.check()
        self.assertEqual(self.api.stops, ['pod1', 'pod1'])

    def test_list_or_detail_outage_does_not_bridge_unknown_idle_period(self):
        for method in ['list_pods','get']:
            with self.subTest(method=method):
                self.setUp(); self.hour()
                with patch.object(self.api, method, side_effect=app.WatchdogError('HTTP 503')):
                    self.assertEqual(self.check(), 1)
                self.clock.tick(); self.check(); self.assertFalse(self.api.stops)

    def test_frozen_runtime_counter_does_not_establish_idle(self):
        self.hour()
        old=json.loads((self.directory/'state.json').read_text())['pods']['pod1']['uptime']
        original=self.api.get
        def frozen(identifier):
            pod=original(identifier);pod['runtime']['uptime']=old;return pod
        with patch.object(self.api,'get',side_effect=frozen):
            self.assertEqual(self.check(),1)
        self.assertFalse(self.api.stops)

    def test_missing_metrics_on_final_recheck_are_unhealthy_and_cancel_stop(self):
        self.hour();before=len(self.api.gets)
        def disappear(count):
            if count==before+2:self.api.pods['pod1']['runtime']=None
        self.api.on_get=disappear
        self.assertEqual(self.check(),1)
        self.assertFalse(self.api.stops)

    def test_corrupt_state_refuses_to_act(self):
        (self.directory/'state.json').write_text('{')
        with self.assertRaises(app.WatchdogError): self.check()
        self.assertFalse(self.api.gets)

    def test_bad_heartbeat_and_path_traversal_never_stop(self):
        self.hour(); app.atomic_json(self.directory/'heartbeats/pod1.json', {'at': self.clock()+1000})
        self.assertEqual(self.check(), 1); self.assertFalse(self.api.stops)
        with self.assertRaises(app.WatchdogError): app.heartbeat(self.directory, '../secret', self.clock())

    def test_lock_prevents_overlapping_checks(self):
        with app.check_lock(self.directory) as first:
            with app.check_lock(self.directory) as second:
                self.assertTrue(first); self.assertFalse(second)


class APITests(unittest.TestCase):
    def test_pagination_follows_encoded_cursors(self):
        client = app.Runpod('secret', app.Settings())
        with patch.object(client, 'request', side_effect=[
            {'pods':[{'id':'one'}],'pagination':{'hasNextPage':True,'nextCursor':'a/b+'}},
            {'pods':[{'id':'two'}],'pagination':{'hasNextPage':False}}]) as request:
            self.assertEqual([p['id']for p in client.list_pods()], ['one','two'])
            self.assertIn('cursor=a%2Fb%2B', request.call_args.args[0])

    def test_stop_is_post_action_never_delete(self):
        client = app.Runpod('secret', app.Settings())
        with patch.object(client.opener, 'open', return_value=io.BytesIO(b'{"status":"EXITED"}')) as send:
            client.stop('pod1')
            req=send.call_args.args[0]
            self.assertEqual(req.method,'POST')
            self.assertEqual(json.loads(req.data),{'action':'stop'})
            self.assertEqual(req.full_url,'https://api.runpod.io/v2/pods/pod1/action')

    def test_api_error_does_not_expose_body_or_token(self):
        client=app.Runpod('secret-token', app.Settings())
        error=urllib.error.HTTPError('https://api.runpod.io/v2/pods',403,'secret-token',{},io.BytesIO(b'secret-token'))
        with patch.object(client.opener, 'open', side_effect=error):
            with self.assertRaises(app.WatchdogError)as caught:client.list_pods()
        self.assertNotIn('secret-token',str(caught.exception))

    def test_redirect_does_not_forward_authorization(self):
        import threading
        from http.server import BaseHTTPRequestHandler,HTTPServer
        paths=[]
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                paths.append(self.path)
                self.send_response(302 if self.path=='/' else 200)
                self.send_header('Location',f'http://127.0.0.1:{self.server.server_port}/redirected')
                self.end_headers()
            def log_message(self,*args):pass
        server=HTTPServer(('127.0.0.1',0),Handler)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        client=app.Runpod('secret-token',app.Settings())
        try:
            req=app.urllib.request.Request(f'http://127.0.0.1:{server.server_port}/',headers={'Authorization':'Bearer secret-token'})
            with self.assertRaises(app.WatchdogError):client.opener.open(req,timeout=2)
            self.assertEqual(paths,['/'])
        finally:server.shutdown();server.server_close();thread.join()

    def test_parse_key_without_executing_shell(self):
        with tempfile.TemporaryDirectory()as temp, patch.dict(os.environ,{},clear=True):
            path=Path(temp)/'key';config=app.Settings(key_file=str(path))
            path.write_text('export RUNPOD_APIKEY="test-token"\n');path.chmod(0o600)
            self.assertEqual(app.api_key(config),'test-token')
            sentinel=Path(temp)/'sentinel'
            path.write_text(f'export RUNPOD_APIKEY="$(touch {sentinel})"')
            with self.assertRaises(app.WatchdogError):app.api_key(config)
            self.assertFalse(sentinel.exists())
            path.write_text('test-token');path.chmod(0o644)
            with self.assertRaises(app.WatchdogError):app.api_key(config)


if __name__=='__main__':unittest.main()
