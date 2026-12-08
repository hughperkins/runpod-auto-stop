import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import install_cron as cron
import runpod_auto_stop as app


def test_install_update_remove_preserves_unrelated_jobs():
    original = '# user comments\n0 4 * * * echo original\n'
    block = cron.BEGIN + '\n*/5 * * * * echo watchdog\n' + cron.END
    installed = cron.replace_block(original, block)
    assert installed.startswith(original)
    assert cron.replace_block(installed, block) == installed
    updated = cron.replace_block(installed, block.replace('echo watchdog', 'echo new-watchdog'))
    assert updated.count(cron.BEGIN) == 1
    assert cron.replace_block(updated, '') == original
    assert cron.replace_block(original, '') == original


@pytest.mark.parametrize('text', [cron.BEGIN, cron.END, cron.END + '\n' + cron.BEGIN,
    cron.BEGIN + '\n' + cron.BEGIN + '\n' + cron.END])
def test_malformed_blocks_refuse_to_touch_crontab(text):
    with pytest.raises(app.WatchdogError):
        cron.replace_block(text, 'replacement')


def test_absolute_paths_timeout_quoting_and_percent_escaping():
    config = app.Settings(state_dir='/tmp/a space%here', key_file='/tmp/key file')
    block, output = cron.cron_block('/tmp/repo space/bin/runpod_auto_stop.py', '/usr/bin/python3', config, apply=True)
    assert '*/5 * * * * ' in block
    assert '--kill-after=10s 240' in block
    assert "'/tmp/repo space/bin/runpod_auto_stop.py'" in block
    assert r'space\%here' in block
    assert '--apply' in block
    assert output == Path('/tmp/a space%here/watchdog.log')


def test_newline_path_rejected():
    with pytest.raises(app.WatchdogError):
        cron.cron_block('/tmp/a\nfile', '/usr/bin/python3', app.Settings())


def test_print_only_default_does_not_modify_crontab_or_require_key(monkeypatch, capsys):
    monkeypatch.setattr(cron, 'read_crontab', lambda: '')

    def unexpected(*args, **kwargs):
        pytest.fail('Print-only mode must not write the crontab')

    monkeypatch.setattr(cron.subprocess, 'run', unexpected)
    assert cron.main([]) == 0
    output = capsys.readouterr().out
    assert '*/5 * * * *' in output
    assert '--apply' not in output


def test_install_validates_file_credential_and_preserves_jobs(tmp_path, monkeypatch):
    key = tmp_path / 'api-key'
    key.write_text('test-token')
    key.chmod(0o600)
    monkeypatch.setattr(cron, 'read_crontab', lambda: '0 4 * * * echo original\n')
    calls = []

    def execute(*args, **kwargs):
        calls.append((args, kwargs))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(cron.subprocess, 'run', execute)
    assert cron.main(['--key-file', str(key), '--state-dir', str(tmp_path / 'state'), '--apply', '--install']) == 0
    args, kwargs = calls[0]
    assert args[0] == ['crontab', '-']
    proposed = kwargs['input']
    assert proposed.startswith('0 4 * * * echo original\n')
    assert '--apply' in proposed
    assert 'test-token' not in proposed
    assert (tmp_path / 'state/watchdog.log').stat().st_mode & 0o777 == 0o600


def test_interactive_environment_key_is_insufficient_for_cron(tmp_path, monkeypatch):
    monkeypatch.setenv('RUNPOD_API_KEY', 'test-token')
    monkeypatch.setattr(cron, 'read_crontab', lambda: '')

    def unexpected(*args, **kwargs):
        pytest.fail('Invalid cron credentials must not install a job')

    monkeypatch.setattr(cron.subprocess, 'run', unexpected)
    assert cron.main(['--key-file', str(tmp_path / 'missing-key'), '--state-dir', str(tmp_path), '--install']) == 1


def test_status_signals_no_success_yet(tmp_path):
    assert app.main(['--state-dir', str(tmp_path), 'status']) == 1


@pytest.mark.parametrize('age,error,expected', [(0, None, 0), (1000, None, 1), (0, 'HTTP 503', 1), (-1000, None, 1)])
def test_status_signals_stale_failed_and_successful_checks(tmp_path, age, error, expected):
    (tmp_path / 'state.json').write_text(json.dumps({
        'last_successful_check': app.time.time() - age, 'last_error': error, 'pods': {}}))
    assert app.main(['--state-dir', str(tmp_path), 'status']) == expected
