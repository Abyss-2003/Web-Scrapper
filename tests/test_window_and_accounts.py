"""The IST date window (collectors.common.window) and accounts.json (collectors.common.accounts)."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from collectors.common import accounts
from collectors.common.store import RowBuffer
from collectors.common.window import DEFAULT_DAYS, IST, TimeWindow, resolve_window
from pipeline.config import ConfigError, environment, window_params

NOW = datetime(2026, 11, 28, 12, 0, tzinfo=IST)


def unix(*parts):
    return int(datetime(*parts, tzinfo=IST).timestamp())


class WindowTests(unittest.TestCase):
    def test_the_default_is_the_last_two_days(self):
        window = resolve_window(now=NOW)
        self.assertEqual(DEFAULT_DAYS, 2)
        self.assertEqual((window.start, window.end), (unix(2026, 11, 26, 12, 0), 0),
                         'from 48 hours before the start, with no end: what is posted during the run is kept')
        self.assertTrue(window.contains(unix(2026, 11, 28, 15, 0)), 'posted three hours into the run')
        self.assertFalse(window.explicit)
        self.assertIn('last 2 days', window.label)

    def test_dates_are_whole_ist_days_both_ends_included(self):
        window = resolve_window('2026-11-20', '2026-11-25', now=NOW)
        self.assertEqual((window.start, window.end), (unix(2026, 11, 20), unix(2026, 11, 25, 23, 59, 59)))
        self.assertTrue(window.explicit)
        self.assertEqual(window.label, '20 Nov 2026 00:00 to 25 Nov 2026 23:59 IST')
        # 19 Nov 18:30 UTC is already 20 Nov 00:00 in India
        self.assertTrue(window.contains(datetime(2026, 11, 19, 18, 30, tzinfo=timezone.utc).timestamp()))
        self.assertFalse(window.contains(datetime(2026, 11, 19, 18, 29, 59, tzinfo=timezone.utc).timestamp()))
        self.assertTrue(window.contains(unix(2026, 11, 25, 23, 59, 59)))
        self.assertFalse(window.contains(unix(2026, 11, 26)))

    def test_one_end_only_and_no_limit(self):
        self.assertEqual(resolve_window('2026-11-27', now=NOW).end, 0, 'from only: no end, so nothing new is lost')
        self.assertEqual(resolve_window('2026-11-27', now=NOW).label, '27 Nov 2026 00:00 IST onwards')
        to_only = resolve_window('', '2026-11-25', 3, now=NOW)
        self.assertEqual(to_only.end - to_only.start + 1, 3 * 86400, 'to only: the days before its end')
        self.assertFalse(resolve_window('', '', 0, now=NOW).limited, 'days 0 and no dates: no limit')
        self.assertEqual(resolve_window('', '', '', now=NOW).start, unix(2026, 11, 26, 12, 0), "'' days: the default 2")

    def test_unknown_times_are_kept_and_bad_input_is_explained(self):
        window = resolve_window(now=NOW)
        for unknown in (0, None, '', 'n/a'):
            self.assertTrue(window.contains(unknown), unknown)
        self.assertTrue(TimeWindow().contains(1), 'no window keeps everything')
        for args, message in ((('26/13/2026',), 'Could not read the date'), (('2026-11-25', '2026-11-20'), 'after'),
                              (('2026-12-25',), 'in the future'), (('', '', 'two'), 'whole number'),
                              (('', '', '-1'), 'whole number')):
            with self.assertRaisesRegex(ValueError, message):
                resolve_window(*args, now=NOW)

    def test_an_iso_time_with_an_offset_is_exact(self):
        window = resolve_window('2026-11-27T18:00:00+05:30', '2026-11-27T20:00:00Z', now=NOW)
        self.assertEqual(window.start, unix(2026, 11, 27, 18))
        self.assertEqual(window.end, int(datetime(2026, 11, 27, 20, tzinfo=timezone.utc).timestamp()))

    def test_before_start_is_for_newest_first_listings(self):
        window = resolve_window('2026-11-27', now=NOW)
        self.assertTrue(window.before_start(unix(2026, 11, 26, 23)))
        self.assertFalse(window.before_start(0))
        self.assertFalse(window.before_start(unix(2026, 11, 27, 1)))


class RowBufferFilterTests(unittest.TestCase):
    def test_left_out_rows_count_as_seen_but_are_not_saved(self):
        saved = []
        buffer = RowBuffer('p', 0, lambda rows: saved.extend(rows) or True, keep=lambda row: row['t'] > 5)
        self.assertTrue(buffer.add({'comment_id': 'a', 't': 9}))
        self.assertFalse(buffer.add({'comment_id': 'b', 't': 1}))
        self.assertFalse(buffer.add({'comment_id': 'b', 't': 1}), 'a repeat is not counted twice')
        buffer.page_done()
        self.assertEqual(([row['comment_id'] for row in saved], buffer.left_out), (['a'], 1))


class AccountsTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='accounts_'))
        self.path = self.folder / 'accounts.json'

    def write(self, data):
        self.path.write_text(json.dumps(data) if not isinstance(data, str) else data, encoding='utf-8')

    def test_session_files_live_next_to_accounts_json(self):
        self.write({'instagram': {'username': 'me', 'password': 'pw'}})
        with mock.patch.dict(os.environ, {'IG_AUTH_FILE': ''}):
            self.assertEqual(accounts.auth_file('instagram', path=self.path, env={}),
                             (self.folder / 'auth' / 'instagram_auth.json').resolve())
        self.write({'auth_dir': 'elsewhere/sessions'})
        self.assertEqual(accounts.auth_dir(path=self.path), (self.folder / 'elsewhere' / 'sessions').resolve())
        self.assertEqual(accounts.auth_file('reddit', path=self.path, env={'REDDIT_AUTH_FILE': r'C:\keys\r.json'}),
                         Path(r'C:\keys\r.json'), 'an explicit *_AUTH_FILE wins')

    def test_credentials_come_from_accounts_json_first(self):
        self.write({'reddit': {'username': ' someone ', 'password': ' pw '}})
        env = {'REDDIT_USERNAME': 'env-user', 'REDDIT_PASSWORD': 'env-pw'}
        found = accounts.credentials('reddit', accounts.load_accounts(self.path), env)
        self.assertEqual(found, {'username': 'someone', 'password': ' pw '}, 'passwords are kept exactly')
        self.assertEqual(accounts.credentials('reddit', {}, env), {'username': 'env-user', 'password': 'env-pw'})
        self.assertEqual(accounts.credentials('instagram', {}, {}), {'username': '', 'password': ''})

    def test_unusable_files_are_explained_and_a_missing_one_is_empty(self):
        self.assertEqual(accounts.load_accounts(self.folder / 'none.json'), {})
        for content, message in (('{oops', 'not valid JSON'), ('[]', 'JSON object'),
                                 ({'x': 'me'}, '"x" must be an object'), ({'reddit': {'password': 5}}, 'must be text'),
                                 ({'auth_dir': 3}, 'auth_dir')):
            self.write(content)
            with self.assertRaisesRegex(accounts.AccountsError, message):
                accounts.load_accounts(self.path)

    def test_the_pipeline_hands_accounts_to_every_collector(self):
        self.write({'x': {'username': 'xu', 'password': 'xp'}, 'auth_dir': 'auth'})
        env = accounts.account_env(path=self.path, env={'IG_AUTH_FILE': r'C:\mine.json'})
        self.assertEqual((env['X_USERNAME'], env['X_PASSWORD']), ('xu', 'xp'))
        self.assertNotIn('IG_USERNAME', env, 'a platform without an account leaves the environment alone')
        self.assertNotIn('IG_AUTH_FILE', env, 'an explicit session file is kept')
        self.assertEqual(env['X_AUTH_FILE'], str((self.folder / 'auth' / 'x_auth.json').resolve()))
        self.assertEqual(env['TRIBUTARY_AUTH_DIR'], str((self.folder / 'auth').resolve()))
        self.assertEqual(env['TRIBUTARY_ACCOUNTS'], str(self.path.resolve()))
        with mock.patch.dict(os.environ, {'TRIBUTARY_ACCOUNTS': str(self.path)}):
            self.assertEqual(environment(self.folder)['X_USERNAME'], 'xu')
            self.write('{broken')
            with self.assertRaises(ConfigError):
                environment(self.folder)

    def test_an_earlier_session_is_moved_once(self):
        local = self.folder / 'local'
        (local / 'Tributary' / 'reddit').mkdir(parents=True)
        (local / 'Tributary' / 'reddit' / 'auth.json').write_text('{"cookies": []}', encoding='utf-8')
        target = self.folder / 'auth' / 'reddit_auth.json'
        with mock.patch.dict(os.environ, {'LOCALAPPDATA': str(local)}):
            self.assertTrue(accounts.adopt_legacy_session('reddit', target))
            target.write_text('{"cookies": [1]}', encoding='utf-8')
            self.assertFalse(accounts.adopt_legacy_session('reddit', target), 'an existing session is never replaced')
        self.assertEqual(target.read_text(encoding='utf-8'), '{"cookies": [1]}')


class PipelineWindowTests(unittest.TestCase):
    def test_window_params_for_the_collectors(self):
        params, resolved = window_params({'from': '', 'to': '', 'days': 2})
        self.assertEqual(params, {'date_from': '', 'date_to': '', 'days': '2'})
        self.assertTrue(resolved.limited)
        params, resolved = window_params({'from': '2026-11-01', 'to': '2026-11-05'})
        self.assertEqual((params['date_from'], params['date_to'], resolved.explicit), ('2026-11-01', '2026-11-05', True))
        self.assertEqual(window_params({'days': 0})[0]['days'], '0')
        with self.assertRaisesRegex(ConfigError, 'window: '):
            window_params({'from': 'soon'})

    def test_the_window_reaches_every_collector_command(self):
        from pipeline.config import load_manifest
        root = Path(__file__).resolve().parent.parent
        for platform in ('x', 'instagram', 'reddit'):
            manifest = load_manifest(f'agents/{platform}/agent.json', platform, env={}, root=root)
            command = ' '.join(manifest['command'])
            for flag in ('--from {date_from}', '--to {date_to}', '--days {days}'):
                self.assertIn(flag, command, platform)
            self.assertEqual((manifest['params']['date_from'], manifest['params']['days']), ('', 2), platform)


if __name__ == '__main__':
    unittest.main()
