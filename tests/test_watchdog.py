"""Fake time/API exercises real persisted counters; no rented Pods are touched."""
import copy
import io
import json
import threading
import urllib.error
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import runpod_auto_stop as app


class Clock:
    def __init__(self):
        self.now = 1_800_000_000  # A five-minute boundary.

    def __call__(self):
        return self.now

    def tick(self, seconds=300):
        self.now += seconds


class FakeAPI:
    def __init__(self, clock):
        self.clock = clock
        self.pods = {'pod1': {'id': 'pod1', 'status': 'RUNNING', 'startedAt': app.timestamp(clock()),
            'gpu': {'count': 1}, 'runtime': {'cpu': {'util': 0}, 'gpus': [{'util': 0, 'memoryUtil': 95}]}}}
        self.stops, self.gets = [], []
        self.stop_error = False
        self.verify_status = 'EXITED'

    def list_pods(self):
        return [dict(p, runtime=None) for p in self.pods.values()]

    def get(self, identifier):
        self.gets.append(identifier)
        pod = copy.deepcopy(self.pods[identifier])
        if isinstance(pod.get('runtime'), dict):
            pod['runtime']['uptime'] = self.clock() - 1_800_000_000 + 1
        return pod

    def stop(self, identifier):
        self.stops.append(identifier)
        if self.stop_error:
            raise app.WatchdogError('Runpod POST returned HTTP 503')
        self.pods[identifier]['status'] = self.verify_status
        return copy.deepcopy(self.pods[identifier])


class Rig:
    def __init__(self, directory):
        self.directory = directory
        self.config = app.Settings()
        self.clock = Clock()
        self.api = FakeAPI(self.clock)
        self.events = []

    def check(self, apply=True):
        return app.Watchdog(self.api, self.config, self.directory, self.clock,
                           lambda event, **fields: self.events.append((event, fields))).check(apply)

    def eleven(self):
        for _ in range(11):
            assert self.check() == 0
            self.clock.tick()
        assert not self.api.stops

    def state(self):
        return json.loads((self.directory / 'state.json').read_text())


@pytest.fixture
def rig(tmp_path):
    return Rig(tmp_path)


def test_stop_on_twelfth_idle_observation_without_second_poll(rig, monkeypatch):
    rig.eleven()
    before = len(rig.api.gets)
    reads = []
    original = app.heartbeat_time

    def read(*args):
        reads.append(args)
        return original(*args)

    monkeypatch.setattr(app, 'heartbeat_time', read)
    assert rig.check() == 0
    assert rig.api.stops == ['pod1']
    assert len(rig.api.gets) == before + 1
    assert len(reads) == 1
    assert rig.api.pods['pod1']['status'] == 'EXITED'


def test_repeated_polls_in_same_slot_do_not_inflate_counter(rig):
    for _ in range(20):
        rig.check()
    assert rig.state()['pods']['pod1']['idle_observations'] == 1
    assert not rig.api.stops


def test_dry_run_never_posts(rig):
    for _ in range(14):
        rig.check(apply=False)
        rig.clock.tick()
    assert not rig.api.stops
    assert 'would_stop' in [event for event, _ in rig.events]


@pytest.mark.parametrize('cpu,busy', [(0, False), (2, False), (2.001, True), (100, True)])
def test_cpu_strictly_above_two_percent_is_activity(rig, cpu, busy):
    rig.eleven()
    rig.api.pods['pod1']['runtime']['cpu']['util'] = cpu
    rig.check()
    assert bool(rig.api.stops) is not busy


def test_any_busy_gpu_resets_counter(rig):
    rig.eleven()
    pod = rig.api.pods['pod1']
    pod['gpu']['count'] = 2
    pod['runtime']['gpus'] = [{'util': 0}, {'util': 5}]
    rig.check()
    assert rig.state()['pods']['pod1']['idle_observations'] == 0
    pod['runtime']['gpus'][1]['util'] = 0
    for _ in range(11):
        rig.clock.tick()
        rig.check()
    assert not rig.api.stops
    rig.clock.tick()
    rig.check()
    assert rig.api.stops == ['pod1']


def test_cpu_only_pods_are_supported(rig):
    pod = rig.api.pods['pod1']
    pod.pop('gpu')
    pod['runtime']['gpus'] = []
    rig.eleven()
    rig.check()
    assert rig.api.stops == ['pod1']


def test_loaded_gpu_memory_is_not_activity(rig):
    rig.eleven()
    rig.check()
    assert rig.api.stops == ['pod1']


def test_workload_heartbeat_resets_counter(rig):
    rig.eleven()
    app.heartbeat(rig.directory, 'pod1', rig.clock())
    rig.check()
    assert rig.state()['pods']['pod1']['idle_observations'] == 0
    for _ in range(11):
        rig.clock.tick()
        rig.check()
    assert not rig.api.stops
    rig.clock.tick()
    rig.check()
    assert rig.api.stops == ['pod1']


@pytest.mark.parametrize('runtime', [None, {}, {'cpu': {'util': 0}},
    {'cpu': {'util': 0}, 'gpus': [{'util': False}]},
    {'cpu': {'util': 0}, 'gpus': [{'util': -1}]},
    {'cpu': {'util': 0}, 'gpus': [{'util': float('nan')}]}])
def test_missing_invalid_partial_metrics_count_as_idle(rig, runtime):
    rig.api.pods['pod1']['runtime'] = runtime
    rig.eleven()
    rig.check()
    assert rig.api.stops == ['pod1']


def test_frozen_runtime_counts_as_missing_idle(rig, monkeypatch):
    original = rig.api.get

    def frozen(identifier):
        pod = original(identifier)
        pod['runtime']['uptime'] = 1
        return pod

    monkeypatch.setattr(rig.api, 'get', frozen)
    rig.eleven()
    rig.check()
    assert rig.api.stops == ['pod1']


def test_missed_scheduled_polls_count_as_idle(rig):
    rig.check()
    rig.clock.tick(11 * 300)
    rig.check()
    assert rig.api.stops == ['pod1']


def test_first_poll_backfills_missing_slots_only_since_pod_start(rig):
    rig.api.pods['pod1']['startedAt'] = app.timestamp(rig.clock() - 11 * 300)
    rig.check()
    assert rig.api.stops == ['pod1']


def test_pre_start_slots_are_not_counted(rig):
    rig.api.pods['pod1']['startedAt'] = app.timestamp(rig.clock() - 300)
    rig.check()
    assert rig.state()['pods']['pod1']['idle_observations'] == 2
    assert not rig.api.stops


def test_partial_slot_before_start_is_excluded(rig):
    rig.api.pods['pod1']['startedAt'] = app.timestamp(rig.clock() - 11 * 300 + 1)
    rig.check()
    assert rig.state()['pods']['pod1']['idle_observations'] == 11
    assert not rig.api.stops
    rig.clock.tick()
    rig.check()
    assert rig.api.stops == ['pod1']


def test_pod_restart_discards_previous_lifecycle_observations(rig):
    rig.eleven()
    rig.api.pods['pod1']['startedAt'] = app.timestamp(rig.clock())
    rig.check()
    assert rig.state()['pods']['pod1']['idle_observations'] == 1
    assert not rig.api.stops


def test_missing_start_time_uses_first_seen_without_restarting_grace_each_poll(rig):
    rig.api.pods['pod1'].pop('startedAt')
    rig.eleven()
    rig.check()
    assert rig.api.stops == ['pod1']


@pytest.mark.parametrize('method', ['list_pods', 'get'])
def test_read_failure_counts_idle_and_does_not_prevent_stop_attempt(rig, monkeypatch, method):
    rig.eleven()

    def fail(*args):
        raise app.WatchdogError('HTTP 503')

    monkeypatch.setattr(rig.api, method, fail)
    assert rig.check() == 1  # API health is degraded, but stopping still proceeds.
    assert rig.api.stops == ['pod1']


def test_listing_outage_can_poll_explicitly_configured_ids(rig, monkeypatch):
    rig.config.pod_ids = ['pod1']
    rig.api.pods['pod1']['startedAt'] = app.timestamp(rig.clock() - 11 * 300)

    def fail():
        raise app.WatchdogError('HTTP 503')

    monkeypatch.setattr(rig.api, 'list_pods', fail)
    assert rig.check() == 1
    assert rig.api.stops == ['pod1']


def test_stop_failure_retries_next_cron_without_reset(rig):
    rig.eleven()
    rig.api.stop_error = True
    assert rig.check() == 1
    rig.api.stop_error = False
    rig.clock.tick()
    assert rig.check() == 0
    assert rig.api.stops == ['pod1', 'pod1']


def test_stop_response_must_confirm_exited(rig):
    rig.eleven()
    rig.api.verify_status = 'RUNNING'
    assert rig.check() == 1
    rig.api.verify_status = 'EXITED'
    rig.clock.tick()
    rig.check()
    assert rig.api.stops == ['pod1', 'pod1']


def test_stopped_and_excluded_pods_are_skipped(rig):
    rig.eleven()
    rig.api.pods['pod1']['status'] = 'EXITED'
    rig.check()
    rig.api.pods['pod1']['status'] = 'RUNNING'
    rig.config.exclude_pod_ids = ['pod1']
    rig.clock.tick(3600)
    rig.check()
    assert not rig.api.stops


def test_corrupt_state_refuses_to_act(rig):
    (rig.directory / 'state.json').write_text('{')
    with pytest.raises(app.WatchdogError):
        rig.check()
    assert not rig.api.gets


def test_bad_heartbeat_counts_idle_and_path_traversal_is_rejected(rig):
    rig.eleven()
    app.atomic_json(rig.directory / 'heartbeats/pod1.json', {'at': rig.clock() + 1000})
    rig.check()
    assert rig.api.stops == ['pod1']
    with pytest.raises(app.WatchdogError):
        app.heartbeat(rig.directory, '../secret', rig.clock())


def test_lock_prevents_overlapping_checks(rig):
    with app.check_lock(rig.directory) as first:
        with app.check_lock(rig.directory) as second:
            assert first
            assert not second


def test_pagination_follows_encoded_cursors(monkeypatch):
    client = app.Runpod('test-token', app.Settings())
    pages = iter([
        {'pods': [{'id': 'one'}], 'pagination': {'hasNextPage': True, 'nextCursor': 'a/b+'}},
        {'pods': [{'id': 'two'}], 'pagination': {'hasNextPage': False}},
    ])
    paths = []

    def request(path):
        paths.append(path)
        return next(pages)

    monkeypatch.setattr(client, 'request', request)
    assert [p['id'] for p in client.list_pods()] == ['one', 'two']
    assert 'cursor=a%2Fb%2B' in paths[-1]


def test_stop_is_post_action_never_delete(monkeypatch):
    client = app.Runpod('test-token', app.Settings())
    sent = []

    def send(request, **kwargs):
        sent.append(request)
        return io.BytesIO(b'{"status":"EXITED"}')

    monkeypatch.setattr(client.opener, 'open', send)
    client.stop('pod1')
    request, = sent
    assert request.method == 'POST'
    assert json.loads(request.data) == {'action': 'stop'}
    assert request.full_url == 'https://api.runpod.io/v2/pods/pod1/action'


def test_api_error_does_not_expose_body_or_token(monkeypatch):
    client = app.Runpod('secret-token', app.Settings())

    def fail(*args, **kwargs):
        raise urllib.error.HTTPError('https://api.runpod.io/v2/pods', 403, 'secret-token', {}, io.BytesIO(b'secret-token'))

    monkeypatch.setattr(client.opener, 'open', fail)
    with pytest.raises(app.WatchdogError) as caught:
        client.list_pods()
    assert 'secret-token' not in str(caught.value)


def test_redirect_does_not_forward_authorization():
    paths = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            paths.append(self.path)
            self.send_response(302 if self.path == '/' else 200)
            self.send_header('Location', f'http://127.0.0.1:{self.server.server_port}/redirected')
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = app.Runpod('secret-token', app.Settings())
        request = app.urllib.request.Request(f'http://127.0.0.1:{server.server_port}/',
                                            headers={'Authorization': 'Bearer secret-token'})
        with pytest.raises(app.WatchdogError):
            client.opener.open(request, timeout=2)
        assert paths == ['/']
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_parse_key_without_executing_shell(tmp_path, monkeypatch):
    monkeypatch.delenv('RUNPOD_API_KEY', raising=False)
    monkeypatch.delenv('RUNPOD_APIKEY', raising=False)
    path = tmp_path / 'key'
    config = app.Settings(key_file=str(path))
    path.write_text('export RUNPOD_APIKEY="test-token"\n')
    path.chmod(0o600)
    assert app.api_key(config) == 'test-token'
    sentinel = tmp_path / 'sentinel'
    path.write_text(f'export RUNPOD_APIKEY="$(touch {sentinel})"')
    with pytest.raises(app.WatchdogError):
        app.api_key(config)
    assert not sentinel.exists()
    path.write_text('test-token')
    path.chmod(0o644)
    with pytest.raises(app.WatchdogError):
        app.api_key(config)
