"""collectors/instagram/cli.py and settings.py: arguments, validation, and how a run ends (browser replaced by fakes)."""

import contextlib
import io
import os
from pathlib import Path
import tempfile
import types
import unittest
from unittest import mock

from collectors.common.csvio import FileLockedError
from collectors.common.runtime import ExitCode, StopRequested
from collectors.instagram import cli
from collectors.instagram.api import InstagramBlockedError
from collectors.instagram.comments import FetchReport
from collectors.instagram.search import SearchResult
from collectors.instagram.session import LoginError
from collectors.instagram.settings import Settings, query_for
from collectors.instagram.store import PostsFile
from tests.ig_fakes import FakeSession, post


def temp_dir():
    return Path(tempfile.mkdtemp(prefix='ig_cli_'))


def parse(*argv):
    return cli.settings_from_args(cli.build_parser().parse_args(list(argv)))


class SettingsTests(unittest.TestCase):
    def test_defaults_and_the_two_limits(self):
        with mock.patch.dict(os.environ, {'IG_USERNAME': ' me@example.com ', 'IG_PASSWORD': 'pw12345'}, clear=False):
            settings = parse('--topic', '  NEET   paper leak ', '--scrolls', '3', '--comments-limit', '2000')
        self.assertEqual(settings.topic, 'NEET paper leak')
        self.assertEqual(settings.output_dir, Path('output/instagram/NEET_paper_leak'))
        self.assertEqual((settings.scrolls, settings.comments_limit), (3, 2000))
        self.assertEqual((parse('-t', 'x').scrolls, parse('-t', 'x').comments_limit), (12, 0))
        self.assertEqual((settings.username, settings.password), ('me@example.com', 'pw12345'))
        self.assertNotIn('pw12345', repr(settings), 'credentials never appear in a repr')
        self.assertEqual(settings.problems(), [])
        self.assertEqual(settings.comment_mode_label, 'up to 2,000 per post')
        self.assertEqual(parse('-t', 'x').comment_mode_label, 'all of them')

    def test_removed_limits_are_no_longer_options(self):
        for option in ('--max-posts', '--enrich-limit', '--replies-limit', '--comment-workers',
                       '--comment-retries', '--retry-delay'):
            with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                cli.build_parser().parse_args(['-t', 'x', option, '1'])

    def test_output_dir_from_the_pipeline_and_names_windows_accepts(self):
        with mock.patch.dict(os.environ, {'PIPELINE_OUTPUT_DIR': r'C:\runs\raw\instagram\neet'}):
            self.assertEqual(parse('-t', 'x').output_dir, Path(r'C:\runs\raw\instagram\neet'))
        self.assertEqual(cli.default_output_dir('a<b>:c/d\\e|f?g*h "i". '), Path('output/instagram/abcdefgh_i'))
        self.assertEqual(cli.default_output_dir('...'), Path('output/instagram/topic'))
        self.assertEqual(cli.default_output_dir('नीट पेपर'), Path('output/instagram/नीट_पेपर'))

    def test_every_invalid_combination_is_explained(self):
        base = dict(topic='neet', output_dir=Path('o'))
        cases = [
            (dict(topic=''), '--topic is required'),
            (dict(topic='# @'), 'nothing left to search'),
            (dict(mode='hashtag'), '--mode must be'),
            (dict(scrolls=-1), '--scrolls cannot be negative'),
            (dict(comments_limit=-5), '--comments-limit cannot be negative'),
            (dict(comments_only=True, collect_comments=False), 'contradict'),
            (dict(username='me'), 'Set both the Instagram username and password'),
            (dict(browser_channel='Chrome'), 'The browser must be one of'),
        ]
        for change, message in cases:
            problems = Settings(**{**base, **change}).problems()
            self.assertTrue(any(message in problem for problem in problems), (change, problems))
        self.assertEqual(Settings(topic='', output_dir=Path('o'), login_only=True).problems(), [])

    def test_search_text(self):
        self.assertEqual(query_for('#NEETPaperLeak'), 'NEETPaperLeak')
        self.assertEqual(query_for(' @nta_official  results\u200b '), 'nta_official results')
        self.assertEqual(query_for('#'), '')

    def test_main_rejects_bad_arguments_with_exit_code_2(self):
        for argv in (['--topic', 'x', '--scrolls', '-1'], ['--topic', 'x', '--comments-limit', '-5'], ['--topic', '#'],
                     ['--mode', 'hashtag', '--topic', 'x']):
            with self.assertRaises(SystemExit) as caught, contextlib.redirect_stderr(io.StringIO()):
                cli.main(argv)
            self.assertEqual(caught.exception.code, 2, argv)


class FakeBrowserFactory:
    """Stands in for sync_playwright(): `with factory() as playwright:`."""

    def __call__(self):
        return contextlib.nullcontext(object())


class RunFlowTests(unittest.TestCase):
    """The whole flow of a run with the browser, the search and the comment fetcher replaced."""

    def setUp(self):
        self.folder = temp_dir()
        self.session = FakeSession()
        self.opened = types.SimpleNamespace(browser=None, context=None, page=None, session=self.session)
        self.closed = []
        self.search_calls = []
        self.fetch_calls = []
        self.search_result = SearchResult('neet paper leak')
        self.search_error = None
        self.fetch_report = FetchReport()
        self.fetch_error = None
        self.open_error = None
        self.scroll_groups = None   # how the fake search reveals its posts, scroll by scroll
        self.events = []            # ('scroll', codes) / ('now', codes) / ('final', codes), in order
        self.api_pages = []         # second tabs opened for comment requests

    def settings(self, **change):
        return Settings(**{'topic': 'neet paper leak', 'output_dir': self.folder, 'log_file': self.folder / 'run.log',
                           **change})

    def run_collector(self, settings, env=None):
        test = self

        class FakeSearch:
            def __init__(self, context, page, session, settings, progress, log, on_posts=None):
                test.search_calls.append(settings.scrolls)
                self.on_posts = on_posts

            def run(self, topic):
                if test.search_error:
                    raise test.search_error
                for group in test.scroll_groups or []:   # posts revealed scroll by scroll
                    test.events.append(('scroll', list(group)))
                    if self.on_posts:
                        self.on_posts([test.search_result.posts[code] for code in group])
                return test.search_result

        class FakeFetcher:
            def __init__(self, client, store, progress, log, **options):
                test.fetch_options = options
                test.store = store

            def fetch_now(self, posts):
                test.events.append(('now', [post['shortcode'] for post in posts]))
                return len(posts)

            def fetch(self, targets):
                test.events.append(('final', [target['shortcode'] for target in targets]))
                test.fetch_calls.append([target['shortcode'] for target in targets])
                if test.fetch_error:
                    raise test.fetch_error
                return test.fetch_report

        def fake_open(playwright, settings, progress, log):
            if test.open_error:
                raise test.open_error
            return test.opened

        output = io.StringIO()
        with mock.patch.object(cli, 'open_browser', fake_open), \
                mock.patch.object(cli, 'close_browser', lambda opened, log: test.closed.append(True)), \
                mock.patch.object(cli, 'PostSearch', FakeSearch), mock.patch.object(cli, 'CommentFetcher', FakeFetcher), \
                mock.patch.object(cli, 'ApiClient', lambda *args, **kwargs: None), \
                mock.patch.object(cli, 'open_api_page', lambda opened, log: test.api_pages.append(True)), \
                mock.patch.dict(os.environ, env or {}, clear=False), contextlib.redirect_stdout(output):
            code = cli.Run(settings, browser_factory=FakeBrowserFactory()).execute()
        return code, output.getvalue()

    def found(self, *posts_):
        self.search_result = SearchResult('neet paper leak', {p['shortcode']: p for p in posts_}, 3, 2)

    def test_success_saves_posts_and_fetches_comments_most_engaging_first(self):
        self.found(post('AAAAAAAAAAA', 11, likes=1), post('BBBBBBBBBBB', 22, likes=50))
        self.fetch_report = FetchReport(planned=2, finished=['BBBBBBBBBBB', 'AAAAAAAAAAA'], new_comments=7)
        code, output = self.run_collector(self.settings(scrolls=3, comments_limit=2000))
        self.assertEqual(code, ExitCode.SUCCESS)
        self.assertEqual(self.search_calls, [3], 'the search gets the scroll count')
        self.assertEqual(self.fetch_calls, [['BBBBBBBBBBB', 'AAAAAAAAAAA']], 'every post found, most engaging first')
        self.assertEqual(self.fetch_options, {'limit': 2000, 'window': self.settings().window},
                         'the comments limit and the date window are the only fetch settings')
        self.assertIn('Options: posts from 3 scrolls | dates: any date | comments: up to 2,000 per post (top-level comments '
                      'only, no replies)', output)
        saved = PostsFile(self.folder).load()
        self.assertEqual(set(saved), {'AAAAAAAAAAA', 'BBBBBBBBBBB'})
        self.assertTrue(saved['AAAAAAAAAAA']['collected_at_utc'].endswith('Z'))
        self.assertTrue((self.folder / 'comments.csv').exists())
        self.assertIn("Topic summary: 'neet paper leak' | 2 posts (searched as 'neet paper leak') | 7 new comments", output)
        self.assertIn('exit code 0', output)
        self.assertEqual(self.closed, [True])

    def test_comments_are_fetched_after_every_scroll_in_their_own_tab(self):
        self.found(post('AAAAAAAAAAA', 11, likes=1), post('BBBBBBBBBBB', 22, likes=50), post('CCCCCCCCCCC', 33))
        self.scroll_groups = [['BBBBBBBBBBB', 'AAAAAAAAAAA'], ['CCCCCCCCCCC']]
        code, output = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.SUCCESS)
        self.assertEqual(self.events[:4], [('scroll', ['BBBBBBBBBBB', 'AAAAAAAAAAA']), ('now', ['BBBBBBBBBBB', 'AAAAAAAAAAA']),
                                           ('scroll', ['CCCCCCCCCCC']), ('now', ['CCCCCCCCCCC'])],
                         'each scroll\'s posts get their comments before the next scroll')
        self.assertEqual(self.events[4][0], 'final', 'then the closing pass with retry rounds')
        self.assertEqual(self.api_pages, [True], 'comment requests run in a second tab')
        self.assertIn('Saved 2 posts (2 new)', output)
        self.assertIn('Saved 3 posts (1 new)', output, 'posts.csv grows scroll by scroll')

    def test_posts_outside_the_dates_are_left_out_and_undated_ones_wait_for_their_details(self):
        from collectors.common.window import resolve_window
        window = resolve_window('2026-11-20', '2026-11-25')
        inside, outside = window.start + 3600, window.start - 3600
        self.found(post('AAAAAAAAAAA', 11, timestamp_unix=inside), post('BBBBBBBBBBB', 22, timestamp_unix=outside),
                   post('CCCCCCCCCCC', 33, timestamp_unix=0))
        self.scroll_groups = [['AAAAAAAAAAA', 'BBBBBBBBBBB', 'CCCCCCCCCCC']]
        code, output = self.run_collector(self.settings(window=window))
        self.assertEqual(code, ExitCode.SUCCESS)
        self.assertEqual(self.events[1], ('now', ['AAAAAAAAAAA']), 'only dated posts inside the window, at once')
        self.assertEqual(sorted(PostsFile(self.folder).load()), ['AAAAAAAAAAA', 'CCCCCCCCCCC'],
                         'a post whose date stays unknown is kept: it cannot be judged')
        self.assertEqual(sorted(self.fetch_calls[0]), ['AAAAAAAAAAA', 'CCCCCCCCCCC'])
        self.assertIn('1 posts were posted outside', output)

    def test_earlier_runs_posts_keep_getting_comments_under_the_rolling_default(self):
        from collectors.common.window import resolve_window
        PostsFile(self.folder).save({'OLDOLDOLDOL': post('OLDOLDOLDOL', 9, timestamp_unix=1_700_000_000)})
        self.found(post('AAAAAAAAAAA', 11, timestamp_unix=0))
        self.run_collector(self.settings(window=resolve_window()))
        self.assertIn('OLDOLDOLDOL', self.fetch_calls[0], 'an earlier run left its comments unfinished: still fetched')
        self.fetch_calls.clear()
        self.run_collector(self.settings(window=resolve_window('2026-11-20', '2026-11-25')))
        self.assertNotIn('OLDOLDOLDOL', self.fetch_calls[0], 'with dates given, only posts from those dates')

    def test_all_posts_outside_the_dates_is_done_not_failed(self):
        from collectors.common.window import resolve_window
        window = resolve_window('2026-11-20', '2026-11-25')
        self.found(post('AAAAAAAAAAA', 11, timestamp_unix=window.end + 60))
        code, output = self.run_collector(self.settings(window=window))
        self.assertEqual(code, ExitCode.SUCCESS)
        self.assertIn('none of them from', output)

    def test_no_comments_opens_no_comment_tab(self):
        self.found(post('AAAAAAAAAAA', 11))
        self.scroll_groups = [['AAAAAAAAAAA']]
        code, _ = self.run_collector(self.settings(collect_comments=False))
        self.assertEqual((code, self.api_pages, [event[0] for event in self.events]), (ExitCode.SUCCESS, [], ['scroll']))

    def test_unfinished_comments_mean_partial(self):
        self.found(post('AAAAAAAAAAA', 11))
        self.fetch_report = FetchReport(planned=1, incomplete=['AAAAAAAAAAA'])
        code, _ = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.PARTIAL)

    def test_no_posts_is_a_failure_the_pipeline_recognises(self):
        code, output = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.FAILED)
        self.assertIn("ERROR   | Instagram search found no posts for 'neet paper leak' (also searched as 'neetpaperleak').", output)
        self.assertEqual(self.fetch_calls, [])
        self.assertTrue((self.folder / 'comments.csv').exists(), 'the file exists so the pipeline reads 0 rows')

    def test_security_check_and_sign_in_problems_need_a_person(self):
        self.search_error = InstagramBlockedError('checkpoint_required')
        code, output = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.NEEDS_HUMAN)
        self.assertIn('Collection stopped: Instagram flagged this account', output)
        self.search_error = None
        self.open_error = LoginError('Instagram rejected the configured password. Correct IG_PASSWORD in .env.')
        code, output = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.NEEDS_HUMAN)
        self.assertIn('Collection stopped: Instagram rejected the configured password', output)

    def test_stop_request_ctrl_c_and_locked_file(self):
        self.found(post('AAAAAAAAAAA', 11))
        self.fetch_error = StopRequested('stop')
        self.assertEqual(self.run_collector(self.settings())[0], ExitCode.SUCCESS)
        self.fetch_error = KeyboardInterrupt()
        code, output = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.INTERRUPTED)
        self.assertIn('Run the same command again', output)
        self.fetch_error = None
        with mock.patch.object(PostsFile, 'save', side_effect=FileLockedError(self.folder / 'posts.csv')):
            code, output = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.FAILED)
        self.assertIn("Collection stopped: PermissionError: [Errno 13] Permission denied: '", output)

    def test_unexpected_error_reaches_the_pipeline_with_its_traceback(self):
        self.search_error = TypeError('boom')
        code, output = self.run_collector(self.settings(), env={'PIPELINE_TASK_ID': 't1'})
        self.assertEqual(code, ExitCode.FAILED)
        self.assertIn('Collection stopped by an unexpected error: TypeError: boom', output)
        self.assertIn('@@PIPELINE {"message": "TypeError: boom"', output)
        self.assertIn('"fatal": true', output)
        self.assertIn('Traceback', (self.folder / 'run.log').read_text(encoding='utf-8'))

    def test_comments_only_needs_an_earlier_posts_file(self):
        code, output = self.run_collector(self.settings(comments_only=True))
        self.assertEqual(code, ExitCode.FAILED)
        self.assertIn('--comments-only needs the posts.csv of an earlier run', output)
        self.assertEqual(self.closed, [], 'no browser was opened')

    def test_comments_only_fetches_every_saved_post(self):
        PostsFile(self.folder).save({'AAAAAAAAAAA': post('AAAAAAAAAAA', 11, likes=9),
                                     'BBBBBBBBBBB': post('BBBBBBBBBBB', 22, likes=1)})
        code, _ = self.run_collector(self.settings(comments_only=True))
        self.assertEqual((code, self.search_calls, self.fetch_calls),
                         (ExitCode.SUCCESS, [], [['AAAAAAAAAAA', 'BBBBBBBBBBB']]))

    def test_rerun_merges_new_posts_into_the_saved_ones(self):
        PostsFile(self.folder).save({'AAAAAAAAAAA': post('AAAAAAAAAAA', 11, matched_keyword='old')})
        self.found(post('AAAAAAAAAAA', 11, likes=99), post('CCCCCCCCCCC', 33))
        code, output = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.SUCCESS)
        saved = PostsFile(self.folder).load()
        self.assertEqual(set(saved), {'AAAAAAAAAAA', 'CCCCCCCCCCC'})
        self.assertEqual((saved['AAAAAAAAAAA']['likes'], saved['AAAAAAAAAAA']['matched_keyword']), (99, 'old | neet'))
        self.assertIn('Saved 2 posts (1 new)', output)
        self.assertEqual(sorted(self.fetch_calls[0]), ['AAAAAAAAAAA', 'CCCCCCCCCCC'])

    def test_posts_only_run(self):
        self.found(post('AAAAAAAAAAA', 11))
        code, _ = self.run_collector(self.settings(collect_comments=False))
        self.assertEqual((code, self.fetch_calls), (ExitCode.SUCCESS, []))
        self.assertFalse((self.folder / 'comments.csv').exists())

    def test_login_only_saves_the_session_and_writes_nothing_else(self):
        folder = self.folder / 'never-created'
        code, output = self.run_collector(Settings(topic='', output_dir=folder, login_only=True))
        self.assertEqual((code, self.session.saved, folder.exists()), (ExitCode.SUCCESS, 1, False))
        self.assertIn('Signed in. The session is saved in', output)

    def test_password_never_reaches_the_log(self):
        self.found(post('AAAAAAAAAAA', 11, caption='x'))
        settings = self.settings(username='someone@example.com', password='s3cret-pass')
        self.search_error = RuntimeError('login failed for s3cret-pass')
        code, output = self.run_collector(settings)
        written = (self.folder / 'run.log').read_text(encoding='utf-8')
        for text in (output, written):
            self.assertNotIn('s3cret-pass', text)
            self.assertNotIn('someone@example.com', text)
        self.assertIn('automatic as so***@example.com', output)


if __name__ == '__main__':
    unittest.main()
