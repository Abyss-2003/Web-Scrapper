"""pipeline/sessions.py: reading how long a saved sign-in lasts (Playwright session files), without its value, and how `pipeline sessions` / `pipeline check` report it."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

from pipeline.__main__ import session_check_line, setup_check_problem
from pipeline.config import load_manifest
from pipeline.sessions import WARN_DAYS, all_statuses, expand_paths, session_status, storage_state_expiry

ROOT = Path(__file__).resolve().parent.parent
NOW = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)


def stamp(days):
    return (NOW + timedelta(days=days)).timestamp()


def write_state(path, cookies):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({'cookies': cookies, 'origins': []}), encoding='utf-8')
    return path


def cookie(name='sessionid', domain='.instagram.com', days=365, value='secret-value'):
    return {'name': name, 'value': value, 'domain': domain, 'path': '/',
            'expires': stamp(days) if days is not None else -1}


def manifest(block, mode='local', name='instagram', label='Instagram'):
    return {'platform': name, 'display_name': label, 'mode': mode, 'session': block,
            'login_help': 'run --login-only'}


class StorageStateTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='sessions_'))

    def test_the_latest_expiry_of_the_named_cookie_for_the_domain(self):
        path = write_state(self.folder / 'auth.json', [
            cookie(days=200), cookie(days=365), cookie('csrftoken', days=900), cookie(domain='.example.com', days=999),
            cookie(days=800, value='')])   # an emptied cookie is a signed-out one
        self.assertEqual(storage_state_expiry(path, 'sessionid', 'instagram.com').date(), (NOW + timedelta(days=365)).date())

    def test_a_cookie_without_an_end_date_and_a_missing_one(self):
        path = write_state(self.folder / 'auth.json', [cookie(days=None)])
        self.assertEqual(storage_state_expiry(path, 'sessionid', 'instagram.com'), 'session')
        self.assertIsNone(storage_state_expiry(path, 'reddit_session', 'reddit.com'))

    def test_unreadable_or_odd_files(self):
        broken = self.folder / 'broken.json'
        broken.write_text('{not json', encoding='utf-8')
        with self.assertRaises(ValueError):
            storage_state_expiry(broken, 'sessionid', 'instagram.com')
        odd = self.folder / 'odd.json'
        odd.write_text(json.dumps({'cookies': [1, None, {'name': 'sessionid', 'value': 'x', 'domain': 'instagram.com',
                                                         'expires': 'soon'}]}), encoding='utf-8')
        self.assertEqual(storage_state_expiry(odd, 'sessionid', 'instagram.com'), 'session')
        odd.write_text('[]', encoding='utf-8')
        self.assertIsNone(storage_state_expiry(odd, 'sessionid', 'instagram.com'))


class StatusTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='sessions_status_'))
        self.env = {'LOCALAPPDATA': str(self.folder)}
        self.block = {'storage_state': ['%IG_AUTH_FILE%', '%LOCALAPPDATA%\\Tributary\\instagram\\auth.json'],
                      'cookie': 'sessionid', 'domain': 'instagram.com', 'credentials_env': ['IG_USERNAME', 'IG_PASSWORD']}
        self.auth = self.folder / 'Tributary' / 'instagram' / 'auth.json'

    def status(self, env=None):
        return session_status(manifest(self.block), env or self.env, now=NOW)

    def test_ok_expiring_expired_by_the_days_left(self):
        write_state(self.auth, [cookie(days=364.25)])   # 2027-11-27 18:00 UTC
        status = self.status()
        self.assertEqual((status['state'], status['expires'], status['days_left']), ('ok', '2027-11-27', 364))
        self.assertEqual(status['message'], 'signed in until 2027-11-27 (364 days left)')
        write_state(self.auth, [cookie(days=WARN_DAYS - 1)])
        self.assertEqual(self.status()['state'], 'expiring')
        self.assertIn('in 29 days', self.status()['message'])
        write_state(self.auth, [cookie(days=-1)])
        self.assertEqual((self.status()['state'], self.status()['days_left']), ('expired', 0))

    def test_missing_file_or_cookie_and_an_unreadable_file(self):
        self.assertEqual(self.status()['state'], 'missing')
        write_state(self.auth, [cookie('csrftoken')])
        self.assertEqual(self.status()['message'], 'not signed in on this machine yet')
        self.auth.write_text('{', encoding='utf-8')
        status = self.status()
        self.assertEqual(status['state'], 'unreadable')
        self.assertNotIn('secret-value', json.dumps(status))

    def test_the_first_existing_file_counts_and_unset_variables_are_skipped(self):
        override = write_state(self.folder / 'elsewhere.json', [cookie(days=10)])
        write_state(self.auth, [cookie(days=300)])
        self.assertEqual(self.status()['days_left'], 300, 'IG_AUTH_FILE unset: the default file')
        self.assertEqual(self.status({**self.env, 'IG_AUTH_FILE': str(override)})['days_left'], 10)
        self.assertEqual(expand_paths(['%NOPE%\\a.json', 'plain.json'], {}), [Path('plain.json')])

    def test_automatic_needs_every_credential(self):
        write_state(self.auth, [cookie()])
        self.assertFalse(self.status()['automatic'])
        self.assertFalse(self.status({**self.env, 'IG_USERNAME': 'someone'})['automatic'])
        self.assertTrue(self.status({**self.env, 'IG_USERNAME': 'someone', 'IG_PASSWORD': 'pw'})['automatic'])

    def test_no_block_or_another_machine_means_nothing_to_report(self):
        self.assertIsNone(session_status({'platform': 'demo', 'mode': 'local'}, self.env))
        self.assertIsNone(session_status(manifest(self.block, mode='remote'), self.env))
        write_state(self.auth, [cookie()])
        statuses = all_statuses({'instagram': manifest(self.block), 'far': manifest(self.block, mode='remote')}, self.env)
        self.assertEqual([status['platform'] for status in statuses], ['instagram'])

    def test_check_lines(self):
        write_state(self.auth, [cookie(days=12)])
        level, text = session_check_line(self.status())
        self.assertEqual(level, 'WARN')
        self.assertIn('renew it: run --login-only', text)
        level, text = session_check_line(self.status({**self.env, 'IG_USERNAME': 'a', 'IG_PASSWORD': 'b'}))
        self.assertIn('signs in again by itself', text)
        write_state(self.auth, [cookie(days=200)])
        self.assertEqual(session_check_line(self.status())[0], 'OK')
        self.auth.unlink()
        self.assertEqual(session_check_line(self.status())[0], 'INFO')


class ManifestTests(unittest.TestCase):
    def test_every_platform_describes_where_its_sign_in_lives(self):
        expected = {'x': ('auth_token', 'x.com', ['X_USERNAME', 'X_PASSWORD']),
                    'instagram': ('sessionid', 'instagram.com', ['IG_USERNAME', 'IG_PASSWORD']),
                    'reddit': ('reddit_session', 'reddit.com', ['REDDIT_USERNAME', 'REDDIT_PASSWORD'])}
        for platform, (cookie_name, domain, credentials) in expected.items():
            block = load_manifest(f'agents/{platform}/agent.json', platform, env={}, root=ROOT)['session']
            self.assertEqual((block['cookie'], block['domain'], block['credentials_env']), (cookie_name, domain, credentials))

    def test_the_manifest_paths_are_the_collectors_own_defaults(self):
        from collectors.instagram import settings as instagram_settings
        from collectors.reddit import settings as reddit_settings
        from collectors.x import settings as x_settings
        from collectors.common.accounts import auth_dir
        local = tempfile.mkdtemp(prefix='sessions_local_')
        env = {'LOCALAPPDATA': local, 'TRIBUTARY_AUTH_DIR': str(auth_dir())}   # what environment() fills in
        from unittest import mock
        with mock.patch.dict('os.environ', env, clear=False):
            for platform, default, variable in (('instagram', instagram_settings.default_auth_file, 'IG_AUTH_FILE'),
                                                ('reddit', reddit_settings.default_auth_file, 'REDDIT_AUTH_FILE'),
                                                ('x', x_settings.default_auth_file, 'X_AUTH_FILE')):
                block = load_manifest(f'agents/{platform}/agent.json', platform, env={}, root=ROOT)['session']
                with mock.patch.dict('os.environ', {variable: ''}):
                    self.assertEqual(expand_paths(block['storage_state'], env)[0], default())

    def test_reddit_credentials_count_as_set_up(self):
        reddit = load_manifest('agents/reddit/agent.json', 'reddit', env={}, root=ROOT)
        self.assertIsNone(setup_check_problem(reddit, {'REDDIT_USERNAME': 'someone'}))
        self.assertIn('accounts.json', setup_check_problem(reddit, {'LOCALAPPDATA': tempfile.mkdtemp()}))


if __name__ == '__main__':
    unittest.main()
