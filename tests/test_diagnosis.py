"""Known errors must map to the right cause, fix and action; unknown ones must still point at the code."""

import threading
import unittest

from pipeline.diagnosis import Diagnoser, build_context
from pipeline.diagnosis.engine import fingerprint, parse_traceback

MANIFEST = {'display_name': 'X', 'command': ['.venv/Scripts/python.exe', '-m', 'collectors.x'], 'cwd': r'C:\work\project',
            '_path': 'agents/x/agent.json', 'login_help': 'run python -m collectors.x --login-only'}

PLAYWRIGHT_TIMEOUT = '''Traceback (most recent call last):
  File "C:\\work\\project\\collectors\\x\\comments.py", line 170, in open_thread
    self.page.locator(CARD).or_(marker).first.wait_for(timeout=self.settings['load_timeout_ms'])
  File "C:\\work\\project\\.venv\\Lib\\site-packages\\playwright\\sync_api\\_generated.py", line 17721, in wait_for
    self._sync(self._impl_obj.wait_for(timeout=timeout, state=state))
playwright._impl._errors.TimeoutError: Locator.wait_for: Timeout 15000ms exceeded.
Call log:
  - waiting for locator("article[data-testid=\\"tweet\\"]").first to be visible
'''


def diagnose(text=None, *, marker=None, exit_code=1, tail=None, rule_tail=None, repeat=1, platform='x'):
    traceback_text = text if text and 'Traceback' in text else ''
    errors = [] if traceback_text else ([text] if text else [])
    context = build_context(platform=platform, manifest=MANIFEST, exit_code=exit_code, marker=marker, tail=tail,
                            traceback_text=traceback_text, error_lines=errors, repeat_count=repeat, rule_tail=rule_tail)
    return Diagnoser().diagnose(context)


class RuleTests(unittest.TestCase):
    def test_x_login_missing_pauses_platform(self):
        d = diagnose('Collection stopped: Saved login is unavailable. Add login credentials to the config, or run '
                     'with --login-only interactively first.')
        self.assertEqual(d['rule_id'], 'login_required')
        self.assertEqual(d['action'], 'pause_platform')
        self.assertTrue(d['needs_human'])
        self.assertIn('--login-only', ' '.join(d['fix']))

    def test_x_sign_in_timeout_and_session_end(self):
        d = diagnose('Collection stopped: X sign-in did not finish within 5 minutes (last state: identifier). Sign in '
                     'once by hand: python -m collectors.x --login-only')
        self.assertEqual((d['rule_id'], d['action']), ('x_signin_timeout', 'pause_platform'))
        d = diagnose('Collection stopped: X signed the browser out during the search (state: identifier).')
        self.assertEqual((d['rule_id'], d['action']), ('x_session_ended', 'restart_fresh'))
        d = diagnose('Collection stopped: X has temporarily limited sign-ins on this account. Try again in a few hours.')
        self.assertEqual(d['rule_id'], 'account_challenge')

    def test_wrong_password_is_never_retried(self):
        d = diagnose('X rejected the configured password. Correct it in the config; no further automatic sign-in attempts were made.')
        self.assertEqual(d['rule_id'], 'bad_credentials')
        self.assertEqual(d['action'], 'pause_platform')

    def test_rate_limit_waits_without_using_an_attempt(self):
        d = diagnose('Collection stopped: X returned HTTP 429 during post collection; stopped before another page request.')
        self.assertEqual(d['rule_id'], 'rate_limited')
        self.assertEqual(d['action'], 'wait_rate_limit')
        self.assertFalse(d['counts_as_failure'])

    def test_selector_timeout_names_the_selector_and_the_line(self):
        d = diagnose(PLAYWRIGHT_TIMEOUT)
        self.assertEqual(d['rule_id'], 'selector_timeout')
        self.assertEqual(d['action'], 'restart_fresh')
        self.assertIn('article[data-testid', d['explanation'])
        self.assertIn('comments.py:170', d['frame'])

    def test_selector_timeout_escalates_when_it_repeats(self):
        d = diagnose(PLAYWRIGHT_TIMEOUT, repeat=2)
        self.assertTrue(d['escalated'])
        self.assertEqual(d['action'], 'pause_platform')
        self.assertIn('layout change', d['explanation'])

    def test_x_error_page_after_retries_cools_x_down(self):
        d = diagnose('Collection stopped: X search error page: X kept answering with "Something went wrong. Try '
                     'reloading." during search result loading after 5 retries over about 8 min. The account\'s search '
                     'is probably restricted for a while; try again later.')
        self.assertEqual(d['rule_id'], 'x_search_blank')
        self.assertEqual((d['action'], d['cooldown_minutes']), ('cooldown_platform', 20))

    def test_excel_lock_explains_and_retries(self):
        d = diagnose("PermissionError: [Errno 13] Permission denied: 'C:\\\\data\\\\raw\\\\x\\\\neet\\\\comments.csv'")
        self.assertEqual(d['rule_id'], 'file_locked')
        self.assertEqual(d['action'], 'retry')
        self.assertIn('Excel', d['explanation'])

    def test_missing_module_names_it(self):
        d = diagnose("ModuleNotFoundError: No module named 'playwright'")
        self.assertEqual(d['rule_id'], 'missing_module')
        self.assertIn('playwright', d['explanation'])
        self.assertIn('pip install -r requirements.txt', d['fix'][0])

    def test_network_waits_for_connectivity(self):
        d = diagnose('playwright._impl._errors.Error: Page.goto: net::ERR_INTERNET_DISCONNECTED at https://x.com/home')
        self.assertEqual(d['rule_id'], 'network_down')
        self.assertEqual(d['action'], 'retry_after_network')

    def test_worker_markers(self):
        self.assertEqual(diagnose(marker='STALL: no output or progress for 420 s (stage: comments)')['rule_id'], 'stalled')
        self.assertEqual(diagnose(marker='SPAWN_ERROR: working folder C:\\nope does not exist')['rule_id'], 'spawn_failed')
        self.assertEqual(diagnose(marker='NO_DATA: comments.csv has a header but no rows', exit_code=0)['rule_id'], 'no_data')

    def test_handled_rate_limit_line_does_not_explain_a_later_crash(self):
        """Lines the manifest recognised as normal progress are not used as evidence."""
        old_wait = 'X search rate limit reached during post collection. Partial data saved; waiting 15 min until 21:45:00'
        d = diagnose('RuntimeError: graph cursor rejected with code 7342', tail=[old_wait], rule_tail=[])
        self.assertEqual(d['source'], 'heuristic')

    def test_unknown_error_points_at_the_collector_code(self):
        text = '''Traceback (most recent call last):
  File "C:\\work\\collectors\\reddit\\scrape.py", line 88, in walk
    cursor = page_data["after"]["id"]
TypeError: string indices must be integers, not 'str'
'''
        d = diagnose(text)
        self.assertEqual(d['source'], 'heuristic')
        self.assertEqual(d['action'], 'retry')
        self.assertIn('scrape.py:88', d['frame'])

    def test_fingerprint_ignores_numbers_and_paths(self):
        one = build_context(platform='x', error_lines=["PermissionError: [Errno 13] Permission denied: 'C:\\a\\1.csv'"])
        two = build_context(platform='x', error_lines=["PermissionError: [Errno 13] Permission denied: 'D:\\b\\22.csv'"])
        self.assertEqual(fingerprint(one), fingerprint(two))

    def test_parse_traceback_keeps_the_playwright_message(self):
        parsed = parse_traceback(PLAYWRIGHT_TIMEOUT)
        self.assertEqual(parsed['exception_type'], 'TimeoutError')
        self.assertIn('Call log', parsed['exception'])
        self.assertTrue(parsed['app_frame']['file'].endswith('comments.py'))


class FakeLLM:
    model = 'fake'
    calls = 0

    def available(self):
        return True, None

    def diagnose(self, context):
        return {'title': 'Cursor format changed', 'category': 'parsing', 'severity': 'error',
                'explanation': 'The API now returns a string cursor.', 'fix': ['Read page_data["after"] as a string.'],
                'action': 'pause_platform', 'transient': False, 'needs_human': True, 'confidence': 0.8,
                'counts_as_failure': True, 'retry_delay': None, 'cooldown_minutes': None, 'escalated': False}


class LLMFallbackTests(unittest.TestCase):
    def test_unknown_error_is_refined_by_the_model(self):
        done = threading.Event()
        refined = {}

        def on_update(diagnosis):
            refined.update(diagnosis)
            done.set()

        context = build_context(platform='reddit', error_lines=['RuntimeError: graph cursor rejected with code 7342'])
        first = Diagnoser(llm=FakeLLM()).diagnose(context, on_update=on_update)
        self.assertEqual(first['source'], 'heuristic')
        self.assertEqual(first['llm_status'], 'pending')
        self.assertTrue(done.wait(5))
        self.assertEqual(refined['source'], 'claude')
        self.assertEqual(refined['action'], 'pause_platform')

    def test_known_errors_never_reach_the_model(self):
        class Exploding(FakeLLM):
            def diagnose(self, context):
                raise AssertionError('rules should have answered')

        context = build_context(platform='x', error_lines=["ModuleNotFoundError: No module named 'playwright'"])
        self.assertEqual(Diagnoser(llm=Exploding()).diagnose(context)['source'], 'rules')


if __name__ == '__main__':
    unittest.main()
