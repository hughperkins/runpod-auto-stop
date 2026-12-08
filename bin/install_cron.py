#!/usr/bin/env python3
"""Print or install this watchdog's five-minute cron entry, preserving other jobs."""
import argparse
import math
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import runpod_auto_stop as watchdog

BEGIN = '# BEGIN runpod-auto-stop'
END = '# END runpod-auto-stop'


def replace_block(existing, replacement):
    lines = existing.splitlines(keepends=True)
    begins = [i for i, line in enumerate(lines) if line.strip() == BEGIN]
    ends = [i for i, line in enumerate(lines) if line.strip() == END]
    if not begins and not ends:
        if not replacement:
            return existing
        return existing + ('\n' if existing and not existing.endswith('\n') else '') + replacement + '\n'
    if len(begins) != 1 or len(ends) != 1 or begins[0] >= ends[0]:
        raise watchdog.WatchdogError('Malformed/duplicate managed cron block; refusing to edit')
    return ''.join(lines[:begins[0]]) + (replacement + '\n' if replacement else '') + ''.join(lines[ends[0]+1:])


def cron_block(script, python, config, config_path=None, apply=False, log_path=None):
    timeout = shutil.which('timeout')
    if not timeout:
        raise watchdog.WatchdogError('GNU timeout is required for the cron process deadline')
    directory = Path(config.state_dir).expanduser().resolve()
    output = Path(log_path).expanduser().resolve() if log_path else directory / 'watchdog.log'
    # Cron treats % specially even inside shell quotes. Newlines cannot occur in a job.
    args = [timeout, '--signal=TERM', '--kill-after=10s', str(math.ceil(config.max_run_seconds)),
            str(Path(python).resolve()), str(Path(script).resolve())]
    if config_path:
        args += ['--config', str(Path(config_path).expanduser().resolve())]
    args += ['--state-dir', str(directory), '--key-file', str(Path(config.key_file).expanduser().resolve()), 'check']
    if apply:
        args.append('--apply')
    if any('\n' in value or '\r' in value for value in args + [str(output)]):
        raise watchdog.WatchdogError('Cron paths cannot contain newlines')
    command = shlex.join(args) + ' >> ' + shlex.quote(str(output)) + ' 2>&1'
    command = command.replace('%', r'\%')
    return f'{BEGIN}\n*/5 * * * * {command}\n{END}', output


def read_crontab():
    try:
        result = subprocess.run(['crontab', '-l'], capture_output=True, text=True, timeout=10,
                                env={'PATH': '/usr/bin:/bin', 'LC_ALL': 'C'})
    except (OSError, subprocess.TimeoutExpired) as error:
        raise watchdog.WatchdogError('Unable to read user crontab') from error
    if result.returncode == 0:
        return result.stdout
    if result.returncode == 1 and 'no crontab for' in result.stderr.lower():
        return ''
    raise watchdog.WatchdogError('crontab -l failed; existing jobs were not changed')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path)
    parser.add_argument('--state-dir', type=Path)
    parser.add_argument('--key-file', type=Path)
    parser.add_argument('--log-file', type=Path)
    parser.add_argument('--apply', action='store_true', help='Allow the scheduled checks to stop Pods')
    action = parser.add_mutually_exclusive_group()
    action.add_argument('--install', action='store_true', help='Write the proposed user crontab; default is print only')
    action.add_argument('--remove', action='store_true', help='Remove only this watchdog job')
    args = parser.parse_args(argv)
    try:
        existing = read_crontab()
        if args.remove:
            proposed = replace_block(existing, '')
        else:
            if args.config is not None and not args.config.expanduser().exists():
                raise watchdog.WatchdogError('Requested config file does not exist')
            config = watchdog.settings(args.config, state_dir=args.state_dir, key_file=args.key_file)
            block, output = cron_block(Path(__file__).with_name('runpod_auto_stop.py'), sys.executable,
                                       config, args.config, args.apply, args.log_file)
            proposed = replace_block(existing, block)
            if args.install:
                # Cron does not inherit the current interactive shell's exported key.
                watchdog.api_key(config, environ={})
                directory = Path(config.state_dir).expanduser().resolve()
                directory.mkdir(parents=True, exist_ok=True, mode=0o700)
                output.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                output.touch(mode=0o600, exist_ok=True)
        if not (args.install or args.remove):
            print(proposed, end='')
            return 0
        if proposed != existing:
            result = subprocess.run(['crontab', '-'], input=proposed, text=True, timeout=10)
            if result.returncode != 0:
                raise watchdog.WatchdogError('crontab installation failed')
        watchdog.log('cron_removed' if args.remove else 'cron_installed',
                     mode='apply' if args.apply else 'dry-run')
        return 0
    except (watchdog.WatchdogError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        watchdog.log('cron_error', error=str(error) if isinstance(error, watchdog.WatchdogError) else type(error).__name__)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
