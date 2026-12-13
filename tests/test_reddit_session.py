"""collectors/reddit/session.py: recognising Reddit's sign-in wall, signing in by hand (cookie or Reddit's own word
for it), saving the session, and when open_browser asks for a sign-in. Browser replaced by fakes."""

from pathlib import Path
import tempfile
import time
import types
import unittest
from unittest import mock

from playwright.sync_api import Error as PlaywrightError

from collectors.reddit import session as session_module
from collectors.reddit.session import LoginError, RedditSession, open_browser
from collectors.reddit.settings import Settings
from tests.ig_fakes import make_progress


class FakeContext:
    def __init__(self, cookies=None):
        self.jar = list(cookies or [])
        self.saved_to = []
        self.route = mock.Mock()

    def cookies(self):
        return list(self.jar)

    def sign_in(self, value='fresh'):
        self.jar = [cookie for cookie in self.jar if cookie['name'] != 'reddit_session']
        self.jar.append({'name': 'reddit_session', 'value': value, 'domain': '.reddit.com'})

    def storage_state(self, path):
        self.saved_to.append(path)
        Path(path).write_text('{"cookies": []}', encoding='utf-8')

    def new_page(self):
        return self.page


class FakePage:
    """goto() lands where `landing(url)` says (a redirect to the sign-in form, or the page itself)."""

    def __init__(self, landing=None, fail_times=0):
        self.url = 'about:blank'
        self.visited = []
        self.landing = landing or (lambda url: url)
        self.fail_times = fail_times

    def goto(self, url, **kwargs):
        self.visited.append(url)
        if self.fail_times:
            self.fail_times -= 1
            raise PlaywrightError('Timeout 30000ms exceeded.')
        self.url = self.landing(url)

    def wait_for_timeout(self, ms):
        pass


LOR2 = 'https://old.reddit.com/login/?reason=lor2&dest=https%3A%2F%2Fold.reddit.com%2F'


def make_session(context=None):
    progress, clock, reporter = make_progress()
    folder = Path(tempfile.mkdtemp(prefix='reddit_session_'))
    session = RedditSession(context or FakeContext(), folder / 'auth.json', progress, progress.log)
    return session, progress, clock, reporter


class RefusedTests(unittest.TestCase):
    def test_the_sign_in_wall_is_recognised_by_its_address(self):
        for url, expected in ((LOR2, True), ('https://www.reddit.com/login/', True), ('https://old.reddit.com/login', True),
                              ('https://old.reddit.com/', False), ('https://old.reddit.com/r/login_help/', False),
                              ('about:blank', False)):
            self.assertEqual(RedditSession.refused(types.SimpleNamespace(url=url)), expected, url)


class SignInTests(unittest.TestCase):
    def test_a_new_session_cookie_ends_the_wait_and_is_saved(self):
        context = FakeContext([{'name': 'reddit_session', 'value': 'expired', 'domain': '.reddit.com'}])
        session, progress, clock, reporter = make_session(context)
        page = FakePage()
        sleeps = iter(range(100))
        progress.use_sleep(lambda seconds: context.sign_in() if next(sleeps) == 3 else clock.sleep(seconds))
        session.sign_in(page, reason='Reddit only lets signed-in users read it')
        self.assertEqual(page.visited[0], session_module.LOGIN_URL)
        self.assertEqual(page.visited[-1], session_module.HOME_URL, 'back to old.reddit.com afterwards')
        self.assertTrue(session.auth_file.exists())
        message = reporter.kinds('needs_human')[0][1]
        self.assertIn('Reddit only lets signed-in users read it', message)
        self.assertIn('username and password', message)

    def test_reddit_saying_who_is_signed_in_also_ends_the_wait(self):
        session, progress, clock, reporter = make_session()
        with mock.patch.object(RedditSession, 'account_name', return_value='collector_account'):
            session.sign_in(FakePage())
        self.assertTrue(session.confirmed and session.signed_in())
        self.assertTrue(session.auth_file.exists(), 'a confirmed session is saved even without the usual cookie')

    def test_nobody_signing_in_ends_with_a_clear_error(self):
        session, *_ = make_session()
        with mock.patch.object(RedditSession, 'account_name', return_value=''), self.assertRaises(LoginError) as caught:
            session.sign_in(FakePage(), minutes=1)
        self.assertIn('Reddit sign-in did not finish within 1 minutes', str(caught.exception))
        self.assertIn('--login-only', str(caught.exception))
        self.assertFalse(session.auth_file.exists(), 'nothing saved while signed out')

    def test_a_slow_page_after_signing_in_is_retried(self):
        session, progress, *_ = make_session(FakeContext())
        page = FakePage(fail_times=2)
        session.open_home(page, attempts=3)
        self.assertEqual(page.url, session_module.HOME_URL)
        with self.assertRaises(PlaywrightError):
            session.open_home(FakePage(fail_times=1), attempts=1)
        self.assertIn('did not load', progress.log.output.getvalue())

    def test_the_password_is_typed_at_most_once_every_30_minutes(self):
        context = FakeContext()
        session, progress, clock, reporter = make_session(context)
        session.username, session.password = 'collector_account', 'not-a-real-password'
        typed = []

        def submit(self, page):   # stands in for the form; Reddit accepts the sign-in at once
            typed.append(page)
            self._typed_marker.write_text(str(time.time()), encoding='utf-8')
            context.sign_in(f'auto-{len(typed)}')
            return True

        sleeps = iter(range(1000))
        progress.use_sleep(lambda seconds: context.sign_in('by-hand') if next(sleeps) == 3 else clock.sleep(seconds))
        with mock.patch.object(RedditSession, '_submit_credentials', submit), \
                mock.patch.object(RedditSession, '_password_rejected', return_value=False):
            session.sign_in(FakePage())
            self.assertEqual((len(typed), reporter.kinds('needs_human')), (1, []))
            session.sign_in(FakePage(), reason='Reddit wants a signed-in user for this')   # again, minutes later
            self.assertEqual(len(typed), 1, 'not typed a second time')
            self.assertIn('Sign in to Reddit', reporter.kinds('needs_human')[0][1])
            self.assertIn('password is not typed again', progress.log.output.getvalue())
            session._typed_marker.write_text(str(time.time() - 31 * 60), encoding='utf-8')
            session.sign_in(FakePage())
        self.assertEqual(len(typed), 2, 'allowed again after 30 minutes')

    def test_save_only_with_a_session(self):
        session, *_ = make_session()
        self.assertFalse(session.save())
        session.context.sign_in()
        self.assertTrue(session.save())


class OpenBrowserTests(unittest.TestCase):
    """open_browser with a fake Playwright: when does it ask for a sign-in?"""

    def run_open(self, landing, cookies=None, saved=False, login_only=False):
        folder = Path(tempfile.mkdtemp(prefix='reddit_open_'))
        settings = Settings(topic='neet', output_dir=folder, auth_file=folder / 'auth.json', login_only=login_only)
        if saved:
            settings.auth_file.write_text('{"cookies": []}', encoding='utf-8')
        context = FakeContext(cookies)
        context.page = FakePage(landing)
        browser = mock.Mock()
        browser.new_context.return_value = context
        playwright = mock.Mock()
        playwright.chromium.launch.return_value = browser
        progress, *_ = make_progress()
        reasons = []
        with mock.patch.object(RedditSession, 'sign_in', lambda self, page, reason='', minutes=5: reasons.append(reason)):
            opened = open_browser(playwright, settings, progress, progress.log)
        return opened, reasons

    def test_a_signed_out_browser_sent_to_the_sign_in_page_asks_for_a_sign_in(self):
        _, reasons = self.run_open(lambda url: LOR2)
        self.assertEqual(reasons, ['Reddit only lets signed-in users read it'])

    def test_an_expired_saved_session_says_so(self):
        _, reasons = self.run_open(lambda url: LOR2, cookies=[{'name': 'reddit_session', 'value': 'old', 'domain': '.reddit.com'}],
                                   saved=True)
        self.assertEqual(reasons, ['The saved Reddit session has expired'])

    def test_a_working_session_starts_at_once(self):
        opened, reasons = self.run_open(lambda url: url, cookies=[{'name': 'reddit_session', 'value': 'ok', 'domain': '.reddit.com'}],
                                        saved=True)
        self.assertEqual(reasons, [])
        self.assertEqual(opened.page.url, session_module.HOME_URL)
        opened.context.route.assert_called_once()

    def test_login_only_signs_in_unless_already_signed_in(self):
        opened, reasons = self.run_open(lambda url: url, login_only=True)
        self.assertEqual(reasons, ['Signing in only (--login-only)'])
        opened.context.route.assert_not_called()
        _, reasons = self.run_open(lambda url: url, cookies=[{'name': 'reddit_session', 'value': 'ok', 'domain': '.reddit.com'}],
                                   login_only=True)
        self.assertEqual(reasons, [])

    def test_the_session_is_saved_at_start_every_30_minutes_and_at_close_but_not_after(self):
        folder = Path(tempfile.mkdtemp(prefix='reddit_open_'))
        settings = Settings(topic='neet', output_dir=folder, auth_file=folder / 'auth.json')
        context = FakeContext([{'name': 'reddit_session', 'value': 'ok', 'domain': '.reddit.com'}])
        context.page = FakePage()
        browser = mock.Mock()
        browser.new_context.return_value = context
        playwright = mock.Mock()
        playwright.chromium.launch.return_value = browser
        progress, clock, _ = make_progress()
        opened = open_browser(playwright, settings, progress, progress.log)
        self.assertEqual(len(context.saved_to), 1, 'saved right after opening')
        clock.now += 29 * 60
        progress.pause(1)
        self.assertEqual(len(context.saved_to), 1)
        clock.now += 60
        progress.pause(1)
        self.assertEqual(len(context.saved_to), 2, 'saved again after 30 minutes')
        session_module.close_browser(opened, progress.log)
        self.assertEqual(len(context.saved_to), 3, 'and when the browser closes')
        clock.now += 3600
        progress.check_stop()
        self.assertEqual(len(context.saved_to), 3, 'nothing to save once closed')

    def test_credentials_go_to_the_session_and_never_into_the_settings_repr(self):
        folder = Path(tempfile.mkdtemp(prefix='reddit_open_'))
        settings = Settings(topic='neet', output_dir=folder, auth_file=folder / 'auth.json',
                            username='collector_account', password='not-a-real-password')
        self.assertNotIn('not-a-real-password', repr(settings))
        self.assertNotIn('collector_account', repr(settings))
        self.assertEqual(settings.problems(), [])
        half = Settings(topic='neet', output_dir=folder, username='collector_account')
        self.assertIn('Set both the Reddit username and password', ' '.join(half.problems()))
        context = FakeContext()
        context.page = FakePage(lambda url: LOR2)
        browser = mock.Mock()
        browser.new_context.return_value = context
        playwright = mock.Mock()
        playwright.chromium.launch.return_value = browser
        progress, *_ = make_progress()
        seen = []
        with mock.patch.object(RedditSession, 'sign_in', lambda self, page, reason='', minutes=5: seen.append(
                (self.username, self.password))):
            open_browser(playwright, settings, progress, progress.log)
        self.assertEqual(seen, [('collector_account', 'not-a-real-password')])

    def test_settings_read_the_credentials_from_the_environment(self):
        from collectors.reddit import cli
        with mock.patch.dict('os.environ', {'REDDIT_USERNAME': ' collector_account ', 'REDDIT_PASSWORD': 'pw value'}):
            settings = cli.settings_from_args(cli.build_parser().parse_args(['--topic', 'neet']))
        self.assertEqual((settings.username, settings.password), ('collector_account', 'pw value'))

    def test_a_failed_start_closes_the_browser(self):
        folder = Path(tempfile.mkdtemp(prefix='reddit_open_'))
        settings = Settings(topic='neet', output_dir=folder, auth_file=folder / 'auth.json')
        context = FakeContext()
        context.page = FakePage(fail_times=5)
        browser = mock.Mock()
        browser.new_context.return_value = context
        playwright = mock.Mock()
        playwright.chromium.launch.return_value = browser
        progress, *_ = make_progress()
        with self.assertRaises(PlaywrightError):
            open_browser(playwright, settings, progress, progress.log)
        browser.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
