import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import install_cron as cron
import runpod_auto_stop as app


class CronTests(unittest.TestCase):
    def test_install_update_remove_preserves_unrelated_jobs(self):
        original='# user comments\n0 4 * * * echo original\n'
        block=cron.BEGIN+'\n*/5 * * * * echo watchdog\n'+cron.END
        installed=cron.replace_block(original,block)
        self.assertTrue(installed.startswith(original))
        self.assertEqual(cron.replace_block(installed,block),installed)
        replacement=block.replace('echo watchdog','echo new-watchdog')
        updated=cron.replace_block(installed,replacement)
        self.assertEqual(updated.count(cron.BEGIN),1)
        self.assertEqual(cron.replace_block(updated,''),original)
        self.assertEqual(cron.replace_block(original,''),original)

    def test_malformed_blocks_refuse_to_touch_crontab(self):
        for text in [cron.BEGIN,cron.END,cron.END+'\n'+cron.BEGIN,
                     cron.BEGIN+'\n'+cron.BEGIN+'\n'+cron.END]:
            with self.subTest(text=text),self.assertRaises(app.WatchdogError):cron.replace_block(text,'replacement')

    def test_absolute_paths_timeout_quoting_and_percent_escaping(self):
        config=app.Settings(state_dir='/tmp/a space%here',key_file='/tmp/key file')
        block,output=cron.cron_block('/tmp/repo space/runpod_auto_stop.py','/usr/bin/python3',config,apply=True)
        self.assertIn('*/5 * * * * ',block)
        self.assertIn('--kill-after=10s 240',block)
        self.assertIn("'/tmp/repo space/runpod_auto_stop.py'",block)
        self.assertIn(r'space\%here',block)
        self.assertIn('--apply',block)
        self.assertEqual(output,Path('/tmp/a space%here/watchdog.log'))

    def test_newline_path_rejected(self):
        with self.assertRaises(app.WatchdogError):cron.cron_block('/tmp/a\nfile','/usr/bin/python3',app.Settings())

    def test_print_only_default_does_not_modify_crontab_or_require_key(self):
        with patch.object(cron,'read_crontab',return_value=''),patch.object(cron.subprocess,'run')as execute,contextlib.redirect_stdout(io.StringIO())as out:
            self.assertEqual(cron.main([]),0)
        execute.assert_not_called()
        self.assertIn('*/5 * * * *',out.getvalue())
        self.assertNotIn('--apply',out.getvalue())

    def test_install_validates_file_credential_and_preserves_jobs(self):
        with tempfile.TemporaryDirectory()as temp:
            root=Path(temp);key=root/'api-key';key.write_text('test-token');key.chmod(0o600)
            with patch.object(cron,'read_crontab',return_value='0 4 * * * echo original\n'), \
                 patch.object(cron.subprocess,'run')as execute,contextlib.redirect_stdout(io.StringIO()):
                execute.return_value.returncode=0
                self.assertEqual(cron.main(['--key-file',str(key),'--state-dir',str(root/'state'),'--apply','--install']),0)
            self.assertEqual(execute.call_args.args[0],['crontab','-'])
            proposed=execute.call_args.kwargs['input']
            self.assertTrue(proposed.startswith('0 4 * * * echo original\n'))
            self.assertIn('--apply',proposed)
            self.assertNotIn('test-token',proposed)
            self.assertEqual((root/'state/watchdog.log').stat().st_mode&0o777,0o600)

    def test_interactive_environment_key_is_insufficient_for_cron(self):
        with tempfile.TemporaryDirectory()as temp,patch.dict(app.os.environ,{'RUNPOD_API_KEY':'test-token'}):
            with patch.object(cron,'read_crontab',return_value=''),patch.object(cron.subprocess,'run')as execute,contextlib.redirect_stdout(io.StringIO()):
                result=cron.main(['--key-file',str(Path(temp)/'missing-key'),'--state-dir',temp,'--install'])
            self.assertEqual(result,1);execute.assert_not_called()

    def test_status_signals_missing_stale_failed_and_successful_checks(self):
        with tempfile.TemporaryDirectory()as temp,contextlib.redirect_stdout(io.StringIO()):
            base=['--state-dir',temp,'status']
            self.assertEqual(app.main(base),1)
            now=app.time.time()
            path=Path(temp)/'state.json'
            for last,error,expected in [(now,None,0),(now-1000,None,1),(now,'HTTP 503',1),(now+1000,None,1)]:
                path.write_text(json.dumps({'last_successful_check':last,'last_error':error,'pods':{}}))
                self.assertEqual(app.main(base),expected)


if __name__=='__main__':unittest.main()
