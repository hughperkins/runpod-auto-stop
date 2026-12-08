#!/usr/bin/env python3
"""One-shot, deterministic Runpod idle watchdog for five-minute cron invocations."""
from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import fcntl
import json
import math
import os
import re
import shlex
import stat
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from pathlib import Path


class WatchdogError(Exception):
    """An operational error whose message contains no credentials or API response body."""


def timestamp(value):
    return dt.datetime.fromtimestamp(value, dt.timezone.utc).isoformat()


def log(event, **fields):
    print(json.dumps({'at': timestamp(time.time()), 'event': event, **fields}), flush=True)


def number(value, minimum=0, maximum=float('inf')):
    try:
        return (type(value) in (int, float) and math.isfinite(value)
                and minimum <= value <= maximum)
    except OverflowError:
        return False


def pod_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', value):
        raise WatchdogError('Invalid Pod ID')
    return value


@dataclasses.dataclass
class Settings:
    idle_seconds: int = 3600
    max_sample_gap_seconds: int = 900
    gpu_busy_percent: float = 1
    cpu_busy_percent: float = 10
    request_timeout_seconds: int = 20
    max_run_seconds: int = 240
    key_file: str = '~/.config/runpod-auto-stop/api-key'
    state_dir: str = '~/.local/state/runpod-auto-stop'
    pod_ids: list[str] = dataclasses.field(default_factory=list)
    exclude_pod_ids: list[str] = dataclasses.field(default_factory=list)

    def validate(self):
        for name in ('idle_seconds', 'max_sample_gap_seconds', 'request_timeout_seconds', 'max_run_seconds'):
            if not number(getattr(self, name), 1):
                raise WatchdogError(f'{name} must be positive')
        for name in ('gpu_busy_percent', 'cpu_busy_percent'):
            if not number(getattr(self, name), 0.01, 100):
                raise WatchdogError(f'{name} must be greater than zero and at most 100')
        for name in ('pod_ids', 'exclude_pod_ids'):
            values = getattr(self, name)
            if not isinstance(values, list):
                raise WatchdogError(f'{name} must be a list of Pod IDs')
            for value in values:
                pod_id(value)
        for name in ('key_file', 'state_dir'):
            if not isinstance(getattr(self, name), str) or not getattr(self, name):
                raise WatchdogError(f'{name} must be a path')
        return self


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise WatchdogError(f'Cannot read valid JSON from {path}') from error


def settings(path=None, **overrides):
    path = Path(path).expanduser() if path else Path.home() / '.config/runpod-auto-stop/config.json'
    values = read_json(path) if path.exists() else {}
    if not isinstance(values, dict) or set(values) - {f.name for f in dataclasses.fields(Settings)}:
        raise WatchdogError('Configuration must be an object containing only documented settings')
    values.update({k: str(v) for k, v in overrides.items() if v is not None})
    return Settings(**values).validate()


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, prefix='.' + path.name, delete=False) as out:
            temporary = Path(out.name)
            json.dump(value, out, indent=2, allow_nan=False)
            out.write('\n')
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


@contextmanager
def check_lock(directory):
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(directory / 'check.lock', os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True
    finally:
        os.close(fd)


def api_key(config, environ=None):
    environ = os.environ if environ is None else environ
    for name in ('RUNPOD_API_KEY', 'RUNPOD_APIKEY'):
        if environ.get(name, '').strip():
            return environ[name].strip()
    path = Path(config.key_file).expanduser()
    try:
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise WatchdogError('API key file must be owned by this user with no group/other access (chmod 600)')
        text = path.read_text().strip()
    except OSError as error:
        raise WatchdogError('API key file is unavailable; configure key_file or RUNPOD_API_KEY') from error
    # Parse a plain token or one assignment. Never source/execute a shell file.
    lines = [line.strip() for line in text.splitlines() if line.strip() and not line.lstrip().startswith('#')]
    if len(lines) != 1:
        raise WatchdogError('API key file must contain one token or one RUNPOD_API_KEY/RUNPOD_APIKEY assignment')
    match = re.fullmatch(r'(?:export\s+)?(?:RUNPOD_API_KEY|RUNPOD_APIKEY)\s*=\s*(.*)', lines[0])
    words = shlex.split(match.group(1) if match else lines[0], comments=True)
    if len(words) != 1 or not words[0] or any(c in words[0] for c in ('$','`','\n')):
        raise WatchdogError('Invalid API key file format; shell expansion is not supported')
    return words[0]


class RejectRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, message, headers, new_url):
        raise WatchdogError('Refusing API redirect; Authorization must not be forwarded')


class Runpod:
    def __init__(self, key, config):
        self.key, self.config = key, config
        self.deadline = time.monotonic() + config.max_run_seconds
        self.opener = urllib.request.build_opener(RejectRedirect())

    def request(self, path, data=None):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise WatchdogError('Run time budget exhausted')
        method = 'POST' if data is not None else 'GET'
        request = urllib.request.Request('https://api.runpod.io/v2' + path,
            data=json.dumps(data).encode() if data is not None else None,
            headers={'Authorization': 'Bearer ' + self.key, 'Content-Type': 'application/json'}, method=method)
        try:
            with self.opener.open(request, timeout=min(remaining, self.config.request_timeout_seconds)) as response:
                raw = response.read(16 * 1024 * 1024 + 1)
                if len(raw) > 16 * 1024 * 1024:
                    raise WatchdogError('API response exceeds size limit')
                result = json.loads(raw)
                if not isinstance(result, dict):
                    raise WatchdogError('API response must be an object')
                return result
        except urllib.error.HTTPError as error:
            # Do not log API bodies: Pod responses can contain sensitive env vars.
            raise WatchdogError(f'Runpod {method} returned HTTP {error.code}') from None
        except (OSError, ValueError, urllib.error.URLError) as error:
            raise WatchdogError(f'Runpod {method} failed ({type(error).__name__})') from None

    def list_pods(self):
        pods, cursors = [], set()
        path = '/pods?limit=100'
        while True:
            data = self.request(path)
            page = data.get('pods')
            pagination = data.get('pagination')
            if not isinstance(page, list) or not isinstance(pagination, dict):
                raise WatchdogError('Malformed Pod listing/pagination')
            for pod in page:
                if not isinstance(pod, dict):
                    raise WatchdogError('Malformed Pod listing entry')
                pod_id(pod.get('id'))
            pods.extend(page)
            if pagination.get('hasNextPage') is False:
                return pods
            cursor = pagination.get('nextCursor')
            if not isinstance(cursor, str) or not cursor or cursor in cursors:
                raise WatchdogError('Invalid or repeated pagination cursor')
            cursors.add(cursor)
            path = '/pods?limit=100&cursor=' + urllib.parse.quote(cursor, safe='')

    def get(self, identifier):
        pod = self.request('/pods/' + pod_id(identifier))
        if pod.get('id') != identifier:
            raise WatchdogError('API returned a different Pod ID')
        return pod

    def stop(self, identifier):
        return self.request('/pods/' + pod_id(identifier) + '/action', {'action': 'stop'})


def heartbeat(directory, identifier, now):
    atomic_json(directory / 'heartbeats' / (pod_id(identifier) + '.json'), {'at': now})


def heartbeat_time(directory, identifier, now):
    path = directory / 'heartbeats' / (identifier + '.json')
    if not path.exists():
        return None
    value = read_json(path)
    at = value.get('at') if isinstance(value, dict) else None
    if not number(at) or at > now + 60:
        raise WatchdogError('Invalid or future workload heartbeat')
    return min(now, at)


def usage(pod, config):
    runtime = pod.get('runtime')
    if not isinstance(runtime, dict):
        return 'unknown', {}
    cpu = runtime.get('cpu', {}).get('util') if isinstance(runtime.get('cpu'), dict) else None
    count = pod.get('gpu', {}).get('count', 0) if isinstance(pod.get('gpu'), dict) else 0
    if type(count) is not int or count < 0:
        return 'unknown', {}
    gpus = runtime.get('gpus', [])
    gpu_values = [g.get('util') if isinstance(g, dict) else None for g in gpus] if isinstance(gpus, list) else []
    valid_cpu = number(cpu, 0, 100)
    valid_gpus = len(gpu_values) == count and all(number(g, 0, 100) for g in gpu_values)
    metrics = {'cpu_percent': cpu if valid_cpu else None,
               'gpu_percent': gpu_values if valid_gpus else None}
    if (valid_cpu and cpu >= config.cpu_busy_percent) or any(number(g, config.gpu_busy_percent, 100) for g in gpu_values):
        return 'busy', metrics
    if not valid_cpu or not valid_gpus:
        return 'unknown', metrics
    return 'idle', metrics


def observe(pod, previous, config, directory, now):
    """Advance a sampled idle interval. Unknowns/gaps/restarts require a fresh hour."""
    identifier = pod_id(pod.get('id'))
    epoch = pod.get('startedAt')
    if not isinstance(epoch, str) or not epoch:
        raise WatchdogError('Running Pod has no lifecycle timestamp')
    activity, metrics = usage(pod, config)
    runtime = pod.get('runtime') or {}
    uptime = runtime.get('uptime') if isinstance(runtime, dict) else None
    uptime = uptime if number(uptime) else None
    old = previous or {}
    last_sample = old.get('last_sample_at')
    if (old.get('epoch') == epoch and number(last_sample) and now - last_sample >= 60
            and number(uptime) and uptime == old.get('uptime')):
        activity = 'unknown'  # A frozen runtime counter is not a fresh idle sample.
    discontinuity = (old.get('epoch') != epoch or not number(last_sample)
                     or now < last_sample or now - last_sample > config.max_sample_gap_seconds
                     or old.get('valid') is not True or not number(old.get('last_activity_at'))
                     or old.get('last_activity_at', now) > now
                     or (number(uptime) and number(old.get('uptime')) and uptime < old['uptime']))
    last_activity = now if discontinuity else old['last_activity_at']
    if activity in ('busy', 'unknown'):
        last_activity = now
    at = heartbeat_time(directory, identifier, now)
    if at is not None:
        last_activity = max(last_activity, at)
    entry = {'epoch': epoch, 'last_sample_at': now, 'last_activity_at': last_activity,
             'valid': activity != 'unknown', 'activity': activity, 'uptime': uptime,
             'cpu_percent': None, 'gpu_percent': None, **metrics}
    due = activity == 'idle' and now - last_activity >= config.idle_seconds
    return entry, due


class Watchdog:
    def __init__(self, api, config, directory, clock=time.time, emit=log):
        self.api, self.config, self.directory, self.clock, self.emit = api, config, directory, clock, emit
        self.path = directory / 'state.json'
        self.state = read_json(self.path) if self.path.exists() else {'version': 1, 'pods': {}}
        if (not isinstance(self.state, dict) or self.state.get('version') != 1
                or not isinstance(self.state.get('pods'), dict)
                or any(not isinstance(v, dict) for v in self.state['pods'].values())):
            raise WatchdogError('Invalid state file; refusing to act')

    def save(self):
        atomic_json(self.path, self.state)

    def invalidate(self, identifier, error):
        self.state['pods'][identifier] = {'valid': False}
        self.emit('pod_check_failed', pod_id=identifier, error=str(error))

    def check(self, apply=False):
        self.state['last_attempt_at'] = self.clock()
        self.state['last_mode'] = 'apply' if apply else 'dry-run'
        self.save()
        errors = []
        try:
            pods = self.api.list_pods()
            identifiers = [pod_id(p.get('id')) for p in pods]
            if len(identifiers) != len(set(identifiers)):
                raise WatchdogError('Duplicate Pod IDs in listing')
        except WatchdogError as error:
            self.state['pods'] = {identifier: {'valid': False} for identifier in self.state['pods']}
            self.state['last_error'] = str(error)
            self.save()
            self.emit('check_failed', error=str(error))
            return 1
        seen = set()
        for listed in pods:
            identifier = pod_id(listed['id'])
            if ((self.config.pod_ids and identifier not in self.config.pod_ids)
                    or identifier in self.config.exclude_pod_ids or listed.get('cluster')):
                continue
            seen.add(identifier)
            stopping = False
            try:
                pod = self.api.get(identifier)  # list runtime is always null; fetch live detail.
                if pod.get('status') != 'RUNNING':
                    self.state['pods'].pop(identifier, None)
                    self.emit('pod_not_running', pod_id=identifier, status=pod.get('status'))
                    continue
                entry, due = observe(pod, self.state['pods'].get(identifier), self.config,
                                     self.directory, self.clock())
                self.state['pods'][identifier] = entry
                self.save()
                self.emit('pod_observed', pod_id=identifier, activity=entry['activity'],
                          idle_seconds=round(entry['last_sample_at'] - entry['last_activity_at']),
                          gpu_percent=entry['gpu_percent'], cpu_percent=entry['cpu_percent'], dry_run=not apply)
                if entry['activity'] == 'unknown':
                    errors.append(identifier)
                    self.emit('telemetry_unknown', pod_id=identifier, action='fresh idle period required')
                if not due:
                    continue
                # Recheck lifecycle, CPU/GPU usage, and workload heartbeat just before stopping.
                fresh = self.api.get(identifier)
                if fresh.get('status') != 'RUNNING':
                    self.state['pods'].pop(identifier, None)
                    continue
                entry, due = observe(fresh, entry, self.config, self.directory, self.clock())
                self.state['pods'][identifier] = entry
                self.save()
                if not due:
                    if entry['activity'] == 'unknown':
                        errors.append(identifier)
                        self.emit('telemetry_unknown', pod_id=identifier, action='fresh idle period required')
                    self.emit('stop_cancelled', pod_id=identifier, activity=entry['activity'])
                    continue
                if not apply:
                    self.emit('would_stop', pod_id=identifier)
                    continue
                stopping = True
                self.emit('stop_requested', pod_id=identifier)
                self.api.stop(identifier)
                actual = self.api.get(identifier)
                if actual.get('status') != 'EXITED':
                    raise WatchdogError('Stop not confirmed as EXITED; retry on next invocation')
                self.state['pods'].pop(identifier, None)
                self.emit('pod_stopped', pod_id=identifier, verified=True)
            except WatchdogError as error:
                errors.append(identifier)
                if stopping:
                    self.emit('stop_failed', pod_id=identifier, error=str(error), retry='next invocation')
                else:
                    self.invalidate(identifier, error)
            finally:
                self.save()
        self.state['pods'] = {k: v for k, v in self.state['pods'].items() if k in seen}
        now = self.clock()
        self.state.update(last_completed_check=now, last_error=None if not errors else 'Pod checks failed: ' + ', '.join(errors))
        if not errors:
            self.state['last_successful_check'] = now
        self.save()
        self.emit('check_complete', checked_pods=len(seen), errors=len(errors), dry_run=not apply)
        return int(bool(errors))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, help='JSON config; default ~/.config/runpod-auto-stop/config.json if present')
    parser.add_argument('--state-dir', type=Path)
    parser.add_argument('--key-file', type=Path)
    commands = parser.add_subparsers(dest='command', required=True)
    check = commands.add_parser('check', help='Poll once; dry-run unless --apply is supplied')
    check.add_argument('--apply', action='store_true', help='Actually stop Pods after the idle threshold')
    pulse = commands.add_parser('heartbeat', help='Record real workload activity; no API key required')
    pulse.add_argument('pod_id')
    status = commands.add_parser('status', help='Show health/state; exit nonzero if stale or unhealthy')
    status.add_argument('--max-age-seconds', type=float, default=900)
    args = parser.parse_args(argv)
    try:
        if args.config is not None and not args.config.expanduser().exists():
            raise WatchdogError('Requested config file does not exist')
        config = settings(args.config, state_dir=args.state_dir, key_file=args.key_file)
        directory = Path(config.state_dir).expanduser().resolve()
        if args.command == 'heartbeat':
            heartbeat(directory, args.pod_id, time.time())
            log('heartbeat', pod_id=args.pod_id)
            return 0
        if args.command == 'status':
            state = read_json(directory / 'state.json') if (directory / 'state.json').exists() else {}
            if not isinstance(state, dict) or not number(args.max_age_seconds, 1):
                raise WatchdogError('Invalid state or status age limit')
            last = state.get('last_successful_check')
            print(json.dumps({'last_successful_check': timestamp(last) if number(last) else None,
                'seconds_since_success': round(time.time() - last) if number(last) else None,
                'mode': state.get('last_mode'),
                'last_error': state.get('last_error'), 'pods': state.get('pods', {})}, indent=2))
            return int(not number(last, time.time() - args.max_age_seconds, time.time() + 60)
                       or bool(state.get('last_error')))
        with check_lock(directory) as acquired:
            if not acquired:
                log('already_running')
                return 0
            api = Runpod(api_key(config), config)
            return Watchdog(api, config, directory).check(apply=args.apply)
    except (WatchdogError, OSError, ValueError) as error:
        # Key parsing errors must never include the token or shell file contents.
        message = str(error) if isinstance(error, WatchdogError) else type(error).__name__
        log('fatal_error', error=message)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
