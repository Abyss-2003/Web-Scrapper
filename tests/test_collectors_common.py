"""collectors/common: the building blocks every collector shares."""

import csv
import io
import json
import logging
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest import mock

from collectors.common import csvio, textutil
from collectors.common.env import load_dotenv, private_dir
from collectors.common.logs import Redactor, setup_logging
from collectors.common.pacing import AdaptivePacer
from collectors.common.runtime import ExitCode, Progress, StopRequested
from collectors.common.state import ItemState
from pipeline.diagnosis.rules import RULES
from tests.ig_fakes import FakeClock, RecordingReporter, quiet_logger


def temp_dir():
    return Path(tempfile.mkdtemp(prefix='collectors_'))


class NumberAndTimeTests(unittest.TestCase):
    def test_to_int_reads_numbers_and_never_raises(self):
        self.assertEqual([textutil.to_int(value) for value in (12, '12', ' 12.9 ', 12.7, '-3')], [12, 12, 12, 12, -3])
        for bad in (None, '', 'abc', float('nan'), float('inf'), '1e999', object()):
            self.assertEqual(textutil.to_int(bad, default=-1), -1, bad)

    def test_to_float_rejects_non_finite(self):
        self.assertEqual(textutil.to_float('2.5'), 2.5)
        self.assertEqual(textutil.to_float('nan', 9.0), 9.0)
        self.assertEqual(textutil.to_float(None), 0.0)

    def test_unix_to_utc_handles_seconds_milliseconds_and_microseconds(self):
        expected = (1795700000, '2026-11-26 13:33:20')
        self.assertEqual(textutil.unix_to_utc(1795700000), expected)
        self.assertEqual(textutil.unix_to_utc('1795700000'), expected)
        self.assertEqual(textutil.unix_to_utc(1795700000123), expected)
        self.assertEqual(textutil.unix_to_utc(1795700000123456), expected)
        self.assertEqual(textutil.unix_to_utc(1795700000.9), expected)

    def test_unix_to_utc_rejects_missing_and_implausible_values(self):
        for bad in (None, True, False, 0, -5, '', 'soon', float('nan'), 1262303999, 4102444801, [], {}):
            self.assertEqual(textutil.unix_to_utc(bad), (0, ''), bad)
        self.assertEqual(textutil.unix_to_utc(textutil.MIN_UNIX), (textutil.MIN_UNIX, '2010-01-01 00:00:00'))

    def test_iso_to_utc(self):
        self.assertEqual(textutil.iso_to_utc('2026-11-26T13:33:20.000Z'), (1795700000, '2026-11-26 13:33:20'))
        self.assertEqual(textutil.iso_to_utc('2026-11-26T19:03:20+05:30'), (1795700000, '2026-11-26 13:33:20'))
        self.assertEqual(textutil.iso_to_utc('2026-11-26 13:33:20'), (1795700000, '2026-11-26 13:33:20'))
        self.assertEqual(textutil.iso_to_utc(''), (0, ''))
        self.assertEqual(textutil.iso_to_utc(None), (0, ''))
        self.assertEqual(textutil.iso_to_utc('yesterday'), (0, ''))

    def test_parse_date_accepts_every_documented_format(self):
        midnight = 1780272000   # 2026-06-01 00:00:00 UTC
        for text in ('2026-06-01', 'June 1, 2026', 'Jun 1, 2026', 'June 1 2026', '1 June 2026', '1 Jun 2026',
                     '01-06-2026', '2026/06/01', '  June   1,   2026 '):
            self.assertEqual(textutil.parse_date(text), midnight, text)
        self.assertEqual(textutil.parse_date('2026-06-01', end_of_day=True), midnight + 86399)
        self.assertEqual(textutil.parse_date(''), 0)
        self.assertEqual(textutil.parse_date(None), 0)

    def test_parse_date_rejects_unreadable_text(self):
        for bad in ('next week', '2026-13-01', 'June 31, 2026', '06/01/2026'):
            with self.assertRaises(ValueError):
                textutil.parse_date(bad)

    def test_parse_count_rounds_instead_of_truncating(self):
        cases = {'1,234': 1234, '1.2K': 1200, '1.2k': 1200, '0.57K': 570, '4.35K': 4350, '3M': 3000000,
                 '2.5 M': 2500000, '1B': 1000000000, '17': 17, '': 0, None: 0, 'abc': 0, '1.2.3': 0, 'K': 0,
                 '-5': 0, '12 likes': 0}
        for text, expected in cases.items():
            self.assertEqual(textutil.parse_count(text), expected, text)


class TextTests(unittest.TestCase):
    def test_strip_invisible_keeps_zero_width_joiners(self):
        text = 'NEET\u200b paper\u200e\ufeff\x07 leak \u0915\u094d\u200d\u0937'
        self.assertEqual(textutil.strip_invisible(text), 'NEET paper leak \u0915\u094d\u200d\u0937')

    def test_one_line_replaces_every_line_break(self):
        self.assertEqual(textutil.one_line(' a\r\nb\nc\rd '), 'a b c d')
        self.assertEqual(textutil.one_line(None), '')

    def test_hashtags_keep_devanagari_vowel_signs(self):
        self.assertEqual(textutil.find_hashtags('पेपर लीक #नीट_परीक्षा और #ReNEET!'), ['नीट_परीक्षा', 'ReNEET'])

    def test_hashtags_edge_cases(self):
        self.assertEqual(textutil.find_hashtags('##double #a#b C#sharp #a # alone #'), ['double', 'a', 'b', 'sharp'])
        self.assertEqual(textutil.find_hashtags('#love#instagood'), ['love', 'instagood'])
        self.assertEqual(textutil.find_hashtags(''), [])
        self.assertEqual(textutil.find_hashtags(None), [])
        self.assertEqual(textutil.find_hashtags('#😀 #tag😀'), ['tag'])

    def test_mentions_ignore_emails_and_trailing_dots(self):
        text = 'thanks @abc.def. and @abc.def, mail me at me@example.com @x_y @' + 'a' * 35
        self.assertEqual(textutil.find_mentions(text), ['abc.def', 'x_y', 'a' * 30])

    def test_format_duration(self):
        self.assertEqual(textutil.format_duration(0), '0m 00s')
        self.assertEqual(textutil.format_duration(125.9), '2m 05s')
        self.assertEqual(textutil.format_duration(3725), '1h 02m 05s')
        self.assertEqual(textutil.format_duration(-4), '0m 00s')

    def test_mask_identity(self):
        self.assertEqual(textutil.mask_identity('someone@example.com'), 'so***@example.com')
        self.assertEqual(textutil.mask_identity('handle'), 'h***')
        self.assertEqual(textutil.mask_identity(''), '')


class CsvTests(unittest.TestCase):
    def test_formula_test_matches_the_mergers(self):
        from pipeline.merger import needs_formula_escape as merger_test
        for text in ('=SUM(A1)', '+91 98', '-great', '@user hi', '  =x', '-12', '-1.5', 'plain', '', '12', '#tag'):
            self.assertEqual(csvio.needs_formula_escape(text), merger_test(text), text)

    def test_escape_and_unescape_round_trip(self):
        row = {'text': '=HYPERLINK("x")', 'username': '@me', 'caption': 'fine', 'likes': 3}
        escaped = csvio.escape_row(row, ('text', 'username', 'caption', 'likes'))
        self.assertEqual((escaped['text'], escaped['username']), ('\'=HYPERLINK("x")', "'@me"))
        self.assertEqual(json.loads(escaped[csvio.ESCAPED_FIELDS]), ['text', 'username'])
        self.assertEqual(csvio.unescape_row(escaped), row)

    def test_unescape_tolerates_damaged_marker_column(self):
        self.assertEqual(csvio.unescape_row({'text': "'x", 'csv_escaped_fields': 'not json'}), {'text': "'x"})
        self.assertEqual(csvio.unescape_row({'text': "'x", 'csv_escaped_fields': '{"a": 1}'}), {'text': "'x"})
        # A text that really starts with an apostrophe and was not escaped stays as it is.
        self.assertEqual(csvio.unescape_row({'text': "'quoted'", 'csv_escaped_fields': ''}), {'text': "'quoted'"})

    def test_write_then_read_keeps_unicode_newlines_and_formulas(self):
        path = temp_dir() / 'sub' / 'rows.csv'
        rows = [{'id': '1', 'text': 'नीट\nपेपर 😀'}, {'id': '2', 'text': '-minus'}]
        csvio.write_rows(path, ['id', 'text'], rows, ('text',))
        self.assertTrue(path.read_bytes().startswith(b'\xef\xbb\xbf'))
        self.assertEqual(csvio.read_header(path), ['id', 'text', csvio.ESCAPED_FIELDS])
        self.assertEqual(csvio.read_rows(path), rows)
        self.assertFalse(any(name.startswith('.') for name in os.listdir(path.parent)), 'temp file left behind')

    def test_append_writes_the_header_once(self):
        path = temp_dir() / 'rows.csv'
        self.assertTrue(csvio.append_rows(path, ['id'], [{'id': '1'}]))
        self.assertTrue(csvio.append_rows(path, ['id'], [{'id': '2'}, {'id': '3'}]))
        raw = path.read_bytes()
        self.assertEqual(raw.count(b'\xef\xbb\xbf'), 1, 'a BOM in the middle would corrupt the file')
        self.assertEqual([row['id'] for row in csvio.read_rows(path)], ['1', '2', '3'])

    def test_append_to_an_empty_file_writes_the_header(self):
        path = temp_dir() / 'rows.csv'
        path.write_bytes(b'')
        csvio.append_rows(path, ['id'], [{'id': '9'}])
        self.assertEqual(csvio.read_rows(path), [{'id': '9'}])

    def test_missing_file(self):
        missing = temp_dir() / 'none.csv'
        self.assertEqual(csvio.read_rows(missing), [])
        self.assertIsNone(csvio.read_header(missing))

    def test_locked_rewrite_raises_a_message_the_pipeline_recognises(self):
        path = temp_dir() / 'posts.csv'
        with mock.patch('collectors.common.csvio.os.replace', side_effect=PermissionError(13, 'denied')), \
                mock.patch('collectors.common.csvio.time.sleep') as sleep:
            with self.assertRaises(csvio.FileLockedError) as caught:
                csvio.write_rows(path, ['id'], [{'id': '1'}])
        self.assertEqual(sleep.call_count, len(csvio.LOCK_PAUSES))
        self.assertEqual(os.listdir(path.parent), [], 'the temp file must be removed')
        rule = next(rule for rule in RULES if rule.id == 'file_locked')
        self.assertIsNotNone(rule.match(f'Collection stopped: PermissionError: {caught.exception}'))

    def test_lock_that_clears_is_waited_out(self):
        path = temp_dir() / 'rows.csv'
        real_open = open
        attempts = []

        def flaky_open(*args, **kwargs):
            if args and str(args[0]) == str(path) and len(attempts) < 2:
                attempts.append(1)
                raise PermissionError(13, 'locked')
            return real_open(*args, **kwargs)

        with mock.patch('builtins.open', flaky_open), mock.patch('collectors.common.csvio.time.sleep'):
            self.assertTrue(csvio.append_rows(path, ['id'], [{'id': '1'}]))
        self.assertEqual(csvio.read_rows(path), [{'id': '1'}])

    def test_append_reports_a_lasting_lock_instead_of_raising(self):
        path = temp_dir() / 'rows.csv'
        with mock.patch('builtins.open', side_effect=PermissionError(13, 'locked')), \
                mock.patch('collectors.common.csvio.time.sleep'):
            self.assertFalse(csvio.append_rows(path, ['id'], [{'id': '1'}]))


class StateTests(unittest.TestCase):
    def test_mark_save_and_reload(self):
        path = temp_dir() / 'state.json'
        state = ItemState(path)
        self.assertTrue(state.mark('A1', 'done', comments=3))
        state.mark('B2', 'unavailable', reason='HTTP 404')
        again = ItemState(path)
        self.assertEqual(again.status('A1'), 'done')
        self.assertEqual(again.items['A1']['comments'], 3)
        self.assertIn('updated_at_utc', again.items['A1'])
        self.assertEqual(again.ids('done', 'unavailable'), {'A1', 'B2'})
        self.assertIsNone(again.status('missing'))

    def test_unreadable_state_is_set_aside_not_lost(self):
        folder = temp_dir()
        path = folder / 'state.json'
        path.write_text('{"items": {"A1": ', encoding='utf-8')
        state = ItemState(path)
        self.assertEqual(state.items, {})
        self.assertIsNotNone(state.recovered)
        self.assertEqual(state.recovered.read_text(encoding='utf-8'), '{"items": {"A1": ')
        self.assertFalse(path.exists())

    def test_wrong_shape_is_treated_as_unreadable(self):
        path = temp_dir() / 'state.json'
        path.write_text('[1, 2]', encoding='utf-8')
        self.assertIsNotNone(ItemState(path).recovered)

    def test_save_failure_returns_false_and_keeps_memory(self):
        state = ItemState(temp_dir() / 'state.json')
        with mock.patch('collectors.common.state.os.replace', side_effect=PermissionError(13, 'locked')), \
                mock.patch('collectors.common.state.time.sleep'):
            self.assertFalse(state.mark('A1', 'done'))
        self.assertEqual(state.status('A1'), 'done')
        self.assertTrue(state.save())


class EnvTests(unittest.TestCase):
    def test_dotenv_rules(self):
        path = temp_dir() / '.env'
        path.write_text('# comment\nIG_A=plain\nexport IG_B = "quoted value"\nIG_C=\'single\'\nIG_D=keep=equals\n'
                        'not a line\nIG_REAL=from file\n', encoding='utf-8')
        with mock.patch.dict(os.environ, {'IG_REAL': 'from environment'}, clear=False):
            loaded = load_dotenv(path)
            self.assertEqual(os.environ['IG_A'], 'plain')
            self.assertEqual(os.environ['IG_B'], 'quoted value')
            self.assertEqual(os.environ['IG_C'], 'single')
            self.assertEqual(os.environ['IG_D'], 'keep=equals')
            self.assertEqual(os.environ['IG_REAL'], 'from environment', 'real environment variables win')
            self.assertNotIn('IG_REAL', loaded)
            load_dotenv(path, override=True)
            self.assertEqual(os.environ['IG_REAL'], 'from file')
        for key in ('IG_A', 'IG_B', 'IG_C', 'IG_D'):
            os.environ.pop(key, None)

    def test_missing_dotenv_is_fine(self):
        self.assertEqual(load_dotenv(temp_dir() / 'none.env'), [])

    def test_private_dir_is_under_local_app_data(self):
        with mock.patch.dict(os.environ, {'LOCALAPPDATA': r'C:\Users\me\AppData\Local'}):
            self.assertEqual(private_dir('instagram'), Path(r'C:\Users\me\AppData\Local') / 'Tributary' / 'instagram')


class LoggingTests(unittest.TestCase):
    def test_redactor_masks_secrets_cookies_tokens_and_emails(self):
        redactor = Redactor(secrets=('hunter2pass', 'abc'))
        text = redactor.redact('pw hunter2pass sessionid=123abc; csrftoken: xyz Bearer abcdefghijk mail a.b@c.io abc')
        self.assertNotIn('hunter2pass', text)
        self.assertNotIn('123abc', text)
        self.assertNotIn('xyz', text)
        self.assertNotIn('abcdefghijk', text)
        self.assertNotIn('a.b@c.io', text)
        self.assertTrue(text.endswith('abc'), 'secrets shorter than 4 characters are not masked')

    def test_setup_logging_console_format_and_file(self):
        folder = temp_dir()
        stream = io.StringIO()
        log = setup_logging('test.common.logs', folder / 'logs' / 'run.log', secrets=('topsecret',), stream=stream)
        log.info('starting with topsecret')
        log.debug('only in the file')
        log.error('broke')
        for handler in list(log.handlers):
            handler.close()
            log.removeHandler(handler)
        console = stream.getvalue().splitlines()
        self.assertRegex(console[0], r'^\d\d:\d\d:\d\d \| INFO    \| starting with \[redacted\]$')
        self.assertRegex(console[1], r'\| ERROR   \| broke$')
        self.assertEqual(len(console), 2)
        written = (folder / 'logs' / 'run.log').read_text(encoding='utf-8')
        self.assertIn('only in the file', written)
        self.assertNotIn('topsecret', written)

    def test_console_level_word_is_what_the_pipeline_reads(self):
        from pipeline.eventlog import infer_level
        stream = io.StringIO()
        log = setup_logging('test.common.level', stream=stream)
        log.info('Collection stopped: error words in an INFO line')
        log.warning('Waiting')
        log.error('Instagram search found no posts')
        levels = [infer_level(line) for line in stream.getvalue().splitlines()]
        self.assertEqual(levels, ['info', 'warning', 'error'])


class ProgressTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.reporter = RecordingReporter()
        self.log = quiet_logger('test.common.progress')
        self.progress = Progress(self.log, reporter=self.reporter, clock=self.clock)
        self.progress.use_sleep(self.clock.sleep)

    def test_wait_is_logged_announced_sliced_and_resumed(self):
        self.progress.wait(12.5, 'Instagram is rate-limiting requests.')
        self.assertEqual(self.reporter.events[0], ('waiting', 12, 'Instagram is rate-limiting requests.'))
        self.assertEqual(self.reporter.events[-1], ('running',))
        self.assertEqual(self.clock.sleeps, [5.0, 5.0, 2.5])
        self.assertIn('WARNING | Instagram is rate-limiting requests. Waiting 0m 12s...', self.log.output.getvalue())

    def test_zero_wait_does_nothing(self):
        self.progress.wait(0, 'nothing')
        self.progress.wait(-3, 'nothing')
        self.assertEqual((self.reporter.events, self.clock.sleeps), ([], []))

    def test_stop_request_interrupts_a_wait(self):
        self.reporter.should_stop = lambda: self.clock.now >= 1010
        with self.assertRaises(StopRequested):
            self.progress.wait(600, 'long')
        self.assertLess(self.clock.now, 1020)

    def test_pause_checks_for_stop_first(self):
        self.reporter.should_stop = lambda: True
        with self.assertRaises(StopRequested):
            self.progress.pause(1)
        self.assertEqual(self.clock.sleeps, [])

    def test_a_periodic_task_runs_from_pauses_and_waits_once_per_interval(self):
        runs = []
        self.progress.every(60, lambda: runs.append(self.clock.now), 'Saving the session')
        self.progress.pause(30)
        self.assertEqual(runs, [], 'not due yet')
        self.progress.pause(31)
        self.progress.pause(1)
        self.assertEqual(len(runs), 1, 'due once: at the pause after 60 s')
        self.progress.wait(130, 'long wait')   # its 5-second slices check too
        self.assertEqual(len(runs), 3)

    def test_a_failing_periodic_task_is_logged_and_the_run_goes_on(self):
        def broken():
            raise OSError('disk full')
        self.progress.every(10, broken, 'Saving the session')
        self.clock.now += 11
        self.progress.pause(1)
        self.progress.pause(1)
        self.assertIn('WARNING | Saving the session failed: OSError: disk full', self.log.output.getvalue())
        self.assertEqual(self.log.output.getvalue().count('disk full'), 1, 'not retried before the next interval')

    def test_a_periodic_task_that_pauses_does_not_start_itself_again(self):
        runs = []

        def task():
            runs.append(1)
            self.clock.now += 100   # takes longer than its interval
            self.progress.pause(1)
        self.progress.every(10, task, 'slow task')
        self.clock.now += 11
        self.progress.pause(1)
        self.assertEqual(runs, [1])

    def test_stop_requests_still_win_over_periodic_tasks(self):
        self.progress.every(1, lambda: None, 'task')
        self.reporter.should_stop = lambda: True
        self.clock.now += 5
        with self.assertRaises(StopRequested):
            self.progress.pause(1)

    def test_needs_human_logs_and_reports(self):
        self.progress.needs_human('Sign in please', seconds=300)
        self.assertEqual(self.reporter.events, [('needs_human', 'Sign in please', 300)])
        self.assertIn('WARNING | Sign in please', self.log.output.getvalue())

    def test_exit_codes_are_stable(self):
        self.assertEqual([int(code) for code in ExitCode], [0, 1, 2, 3, 4, 130])

    def test_default_reporter_is_silent_outside_the_pipeline(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            progress = Progress(self.log)
        self.assertFalse(progress.reporter.enabled)
        self.assertFalse(progress.reporter.should_stop())


class PacerTests(unittest.TestCase):
    def make(self, workers=4):
        import random
        return AdaptivePacer(workers, rng=random.Random(1))

    def test_rate_limit_halves_streams_doubles_pauses_and_waits_longer_each_time(self):
        pacer = self.make(4)
        first = pacer.rate_limited()
        self.assertEqual((pacer.workers, pacer.factor), (2, 2.0))
        self.assertTrue(60 <= first <= 80)
        pacer.rate_limited()
        pacer.rate_limited()
        self.assertEqual((pacer.workers, pacer.factor), (1, 8.0))
        for _ in range(20):
            wait = pacer.rate_limited()
        self.assertTrue(600 <= wait <= 620, 'waits are capped at max_wait (+ jitter)')
        self.assertEqual(pacer.factor, 8.0)

    def test_success_speeds_up_and_regrows_streams(self):
        pacer = self.make(4)
        pacer.rate_limited()            # 2 workers, factor 2.0
        grown = [pacer.success() for _ in range(100)]
        self.assertEqual(grown.count(True), 1)
        self.assertEqual(pacer.workers, 3)
        self.assertLess(pacer.factor, 2.0)
        for _ in range(1000):
            pacer.success()
        self.assertEqual(pacer.workers, 4, 'never more than max_workers')
        self.assertEqual(pacer.factor, pacer.min_factor)

    def test_pause_is_within_base_times_factor(self):
        pacer = self.make()
        for _ in range(50):
            self.assertTrue(1.2 <= pacer.pause_seconds() <= 2.5)

    def test_at_least_one_worker(self):
        self.assertEqual(AdaptivePacer(0).workers, 1)


class BrowserHelperTests(unittest.TestCase):
    def test_is_closed_error(self):
        from playwright.sync_api import Error as PlaywrightError
        from collectors.common.browser import is_closed_error
        self.assertTrue(is_closed_error(PlaywrightError('Target page, context or browser has been closed')))
        self.assertFalse(is_closed_error(PlaywrightError('Timeout 30000ms exceeded')))
        self.assertFalse(is_closed_error(RuntimeError('has been closed')))

    def test_launch_falls_back_to_bundled_chromium_only_when_chrome_is_missing(self):
        from playwright.sync_api import Error as PlaywrightError
        from collectors.common.browser import launch_chromium
        playwright = mock.Mock()
        playwright.chromium.launch.side_effect = [PlaywrightError("Chromium distribution 'chrome' is not found at C:\\x"), 'bundled']
        self.assertEqual(launch_chromium(playwright), ('bundled', 'chromium'))
        playwright.chromium.launch.side_effect = [PlaywrightError('Browser crashed on start')]
        with self.assertRaises(PlaywrightError):
            launch_chromium(playwright)
        playwright.chromium.launch.side_effect = None
        playwright.chromium.launch.return_value = 'chrome browser'
        self.assertEqual(launch_chromium(playwright, 'chrome'), ('chrome browser', 'chrome'))
        self.assertEqual(launch_chromium(playwright, 'chromium'), ('chrome browser', 'chromium'))


if __name__ == '__main__':
    unittest.main()
