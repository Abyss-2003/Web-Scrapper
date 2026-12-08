"""collectors/instagram/session.py: signing in, by the collector or by a person, and saving the session (fake pages)."""

from pathlib import Path
import tempfile
import unittest

from collectors.instagram.session import InstagramSession, LoginError, is_storage_state_error
from pipeline.diagnosis import Diagnoser, build_context
from tests.ig_fakes import FakeContext, FakeLoginPage, make_progress


def diagnose(message):
    return Diagnoser().diagnose(build_context(platform='instagram', exit_code=4, error_lines=[message]))


class SignInTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='ig_session_'))
        self.auth_file = self.folder / 'private' / 'auth.json'
        self.progress, self.clock, self.reporter = make_progress()
        self.context = FakeContext()

    def session(self, username='', password=''):
        return InstagramSession(self.context, self.auth_file, self.progress, self.progress.log, username, password)

    def test_a_person_signs_in_by_hand(self):
        page = FakeLoginPage()
        pauses = []
        original_sleep = self.progress._sleep

        def sleep(seconds):   # the person finishes signing in after a few checks
            pauses.append(seconds)
            if len(pauses) == 5:
                self.context.sign_in()
            original_sleep(seconds)

        self.progress.use_sleep(sleep)
        self.session().login(page, minutes=5)
        self.assertEqual(page.typed, [], 'nothing is typed without configured credentials')
        needs = self.reporter.kinds('needs_human')
        self.assertEqual(len(needs), 1)
        self.assertIn("Sign in to Instagram in the collector's browser window", needs[0][1])
        self.assertEqual(needs[0][2], 300)
        self.assertEqual(self.reporter.events[-1], ('running',))
        self.assertTrue(self.auth_file.exists(), 'the fresh session is saved')

    def test_a_typo_by_a_person_does_not_end_the_sign_in(self):
        page = FakeLoginPage(body='Sorry, your password was incorrect. Please double-check your password.')
        with self.assertRaises(LoginError) as caught:
            self.session().login(page, minutes=1)
        self.assertIn('did not finish within 1 minutes', str(caught.exception), 'the person had the whole minute')
        self.assertGreaterEqual(self.clock.now - 1000, 60)
        result = diagnose(f'Collection stopped: {caught.exception}')
        self.assertEqual((result['rule_id'], result['action']), ('instagram_signin_timeout', 'pause_platform'))

    def test_a_wrong_configured_password_stops_at_once_and_is_never_retried(self):
        page = FakeLoginPage(body='Sorry, your password was incorrect.')
        with self.assertRaises(LoginError) as caught:
            self.session('someone@example.com', 'wrong-password').login(page, minutes=5)
        self.assertEqual(page.typed, ['someone@example.com', 'wrong-password'])
        self.assertEqual(page.submitted, 1)
        self.assertLess(self.clock.now - 1000, 20, 'it stops at the first check, not after 5 minutes')
        self.assertNotIn('wrong-password', str(caught.exception))
        result = diagnose(f'Collection stopped: {caught.exception}')
        self.assertEqual((result['rule_id'], result['action']), ('bad_credentials', 'pause_platform'))
        self.assertFalse(self.auth_file.exists())

    def test_configured_credentials_sign_in(self):
        page = FakeLoginPage(on_submit=self.context.sign_in)
        self.session('someone@example.com', 'right-password').login(page, minutes=5)
        self.assertEqual(self.reporter.kinds('needs_human'), [])
        self.assertTrue(self.auth_file.exists())
        self.assertNotIn('someone@example.com', self.progress.log.output.getvalue())
        self.assertIn('so***@example.com', self.progress.log.output.getvalue())

    def test_an_expired_session_cookie_is_not_mistaken_for_success(self):
        self.context.sign_in('expired-session')
        with self.assertRaises(LoginError):
            self.session().login(FakeLoginPage(), minutes=1)

    def test_verification_is_announced_once(self):
        page = FakeLoginPage(url='https://www.instagram.com/challenge/action/')
        with self.assertRaises(LoginError):
            self.session().login(page, minutes=1)
        messages = [event[1] for event in self.reporter.kinds('needs_human')]
        self.assertEqual(sum('asks for verification' in message for message in messages), 1)

    def test_a_signed_out_session_never_overwrites_the_saved_one(self):
        self.auth_file.parent.mkdir(parents=True)
        self.auth_file.write_text('{"saved": "earlier"}', encoding='utf-8')
        self.assertFalse(self.session().save())
        self.assertEqual(self.auth_file.read_text(encoding='utf-8'), '{"saved": "earlier"}')
        self.context.sign_in()
        self.assertTrue(self.session().save())
        self.assertEqual(self.auth_file.read_text(encoding='utf-8'), '{"cookies": []}')

    def test_storage_state_errors_are_told_apart(self):
        self.assertTrue(is_storage_state_error(Exception('Error reading storage state from C:\\x\\auth.json'), 'C:\\x\\auth.json'))
        self.assertTrue(is_storage_state_error(Exception('Unexpected token in C:\\X\\AUTH.JSON'), 'C:\\x\\auth.json'))
        self.assertFalse(is_storage_state_error(Exception('Browser closed unexpectedly'), 'C:\\x\\auth.json'))


if __name__ == '__main__':
    unittest.main()
