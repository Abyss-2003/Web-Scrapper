"""collectors/reddit/cli.py: arguments, validation and how every kind of run ends (exit codes, files, messages),
with the browser, the search and the comment fetcher replaced by fakes."""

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
from collectors.reddit import cli
from collectors.reddit.api import RedditBlockedError
from collectors.reddit.comments import FetchReport
from collectors.reddit.posts import post_from_listing
from collectors.reddit.search import SearchResult
from collectors.reddit.session import LoginError
from collectors.reddit.settings import Settings
from collectors.reddit.store import PostsFile
from tests.reddit_fakes import FakeSession, post_child


def temp_dir():
    return Path(tempfile.mkdtemp(prefix='reddit_cli_'))


def parse(*argv):
    return cli.settings_from_args(cli.build_parser().parse_args(list(argv)))


def found(*post_ids, comments=3):
    return {pid: post_from_listing(post_child(pid, comments=comments), keyword='neet', query='neet') for pid in post_ids}


class ArgumentTests(unittest.TestCase):
    def test_defaults_and_options(self):
        settings = parse('--topic', '  NEET   paper leak ', '--pages', '5', '--comments-limit', '200',
                         '--sort', 'new,TOP', '--time', 'year', '--from', ' 2026-06-06 ', '--to', '2026-07-25')
        from collectors.common.window import IST
        from datetime import datetime
        self.assertEqual(settings.topic, 'NEET paper leak')
        self.assertEqual(settings.output_dir, Path('output/reddit/NEET_paper_leak'))
        self.assertEqual((settings.pages, settings.comments_limit, settings.sorts, settings.time_filter),
                         (5, 200, ('new', 'top'), 'year'))
        self.assertEqual((settings.window.start, settings.window.end),
                         (int(datetime(2026, 6, 6, tzinfo=IST).timestamp()),
                          int(datetime(2026, 7, 25, 23, 59, 59, tzinfo=IST).timestamp())), 'IST days, both inclusive')
        self.assertEqual(settings.problems(), [])
        default = parse('-t', 'x')
        self.assertEqual((default.pages, default.comments_limit, default.sorts, default.time_filter), (3, 0, ('new',), 'auto'))
        self.assertEqual((default.window.end, default.window.explicit), (0, False), 'the last 2 days, with no end')
        self.assertEqual(default.search_time_filter(default.window.start + 2 * 86400), 'week',
                         "Reddit's smallest window covering 2 days")
        self.assertFalse(parse('-t', 'x', '--days', '0').window.limited, '--days 0: no date limit')

    def test_environment_supplies_topic_output_folder_and_browser(self):
        with mock.patch.dict(os.environ, {'PIPELINE_TOPIC': 'from env', 'PIPELINE_OUTPUT_DIR': r'C:\runs\raw\reddit\x',
                                          'REDDIT_BROWSER_CHANNEL': 'msedge', 'REDDIT_AUTH_FILE': r'C:\keys\r.json'}):
            settings = parse()
        self.assertEqual((settings.topic, settings.output_dir), ('from env', Path(r'C:\runs\raw\reddit\x')))
        self.assertEqual((settings.browser_channel, settings.auth_file), ('msedge', Path(r'C:\keys\r.json')))

    def test_folder_names_windows_accepts(self):
        self.assertEqual(cli.default_output_dir('a<b>:c/d\\e|f?g*h "i". '), Path('output/reddit/abcdefgh_i'))
        self.assertEqual(cli.default_output_dir('...'), Path('output/reddit/topic'))
        self.assertEqual(cli.default_output_dir('नीट पेपर'), Path('output/reddit/नीट_पेपर'))

    def test_bad_arguments_exit_with_code_2(self):
        for argv in (['--topic', 'x', '--pages', '0'], ['--topic', 'x', '--comments-limit', '-5'], ['--topic', '#'],
                     ['--topic', 'x', '--sort', 'best'], ['--topic', 'x', '--from', 'someday'],
                     ['--topic', 'x', '--time', 'decade'], ['--topic', 'x', '--to', '2026-01-01', '--from', '2026-02-01'],
                     ['--topic', 'x', '--fro', '2026-01-01'], ['--topic', 'x', '--no-comments', '--comments-only']):
            with self.assertRaises(SystemExit) as caught, contextlib.redirect_stderr(io.StringIO()):
                cli.main(argv)
            self.assertEqual(caught.exception.code, 2, argv)


class FakeBrowserFactory:
    def __call__(self):
        return contextlib.nullcontext(object())


class RunFlowTests(unittest.TestCase):
    def setUp(self):
        self.folder = temp_dir()
        self.session = FakeSession(signed=True)
        self.opened = types.SimpleNamespace(browser=None, context=None, page=None, session=self.session)
        self.closed = []
        self.search_result = SearchResult('neet')
        self.search_error = None
        self.searches = 0
        self.fetched = []             # what the closing pass was given
        self.fetched_now = []         # posts whose comments were fetched right after their search page
        self.events = []              # ('page', ids) / ('now', ids) / ('final', ids), in order
        self.pages = None             # how the fake search delivers its posts (default: one page)
        self.fetch_report = FetchReport()
        self.fetch_error = None
        self.open_error = None

    def settings(self, **change):
        return Settings(**{'topic': 'neet', 'output_dir': self.folder, 'log_file': self.folder / 'run.log', **change})

    def run_collector(self, settings):
        test = self

        class FakeSearch:
            def __init__(self, client, settings, progress, log, on_posts=None):
                self.on_posts = on_posts

            def run(self, topic):
                test.searches += 1
                if test.search_error:
                    raise test.search_error
                posts = test.search_result.posts
                for group in test.pages or ([list(posts)] if posts else []):
                    test.events.append(('page', list(group)))
                    if self.on_posts:
                        self.on_posts([posts[post_id] for post_id in group])
                return test.search_result

        class FakeFetcher:
            def __init__(self, client, store, progress, log, limit=0, window=None):
                test.fetch_limit = limit
                test.store = store

            def fetch_now(self, posts):
                ids = [post['post_id'] for post in posts]
                test.events.append(('now', ids))
                test.fetched_now.extend(ids)
                if test.fetch_error:
                    raise test.fetch_error
                return len(posts)

            def fetch(self, posts):
                test.fetched = [post['post_id'] for post in posts]
                test.events.append(('final', list(test.fetched)))
                for post in posts:
                    post['num_comments'] = 99
                if test.fetch_error:
                    raise test.fetch_error
                return test.fetch_report

        def fake_open(playwright, settings, progress, log):
            if test.open_error:
                raise test.open_error
            return test.opened

        with mock.patch.object(cli, 'open_browser', fake_open), \
                mock.patch.object(cli, 'close_browser', lambda opened, log: test.closed.append(True)), \
                mock.patch.object(cli, 'PostSearch', FakeSearch), mock.patch.object(cli, 'CommentFetcher', FakeFetcher), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            code = cli.Run(settings, browser_factory=FakeBrowserFactory()).execute()
        self.output = output.getvalue()
        return code

    def test_a_complete_run(self):
        self.search_result.posts = found('a1', 'b2')
        self.search_result.posts['b2']['num_comments'] = 50
        code = self.run_collector(self.settings(comments_limit=300))
        self.assertEqual(code, ExitCode.SUCCESS)
        self.assertEqual(self.fetched, ['b2', 'a1'], 'most discussed first')
        self.assertEqual(self.fetch_limit, 300)
        saved = PostsFile(self.folder).load()
        self.assertEqual(sorted(saved), ['a1', 'b2'])
        self.assertEqual(saved['a1']['num_comments'], 99, 'posts.csv gets the refreshed numbers')
        self.assertTrue(self.closed)
        self.assertIn('Topic summary:', self.output)
        self.assertTrue((self.folder / 'comments.csv').exists(), 'created even before any comment')

    def test_comments_are_fetched_right_after_each_search_page(self):
        self.search_result.posts = found('a1', 'a2', 'b1')
        self.pages = [['a1', 'a2'], ['b1']]
        self.assertEqual(self.run_collector(self.settings()), ExitCode.SUCCESS)
        self.assertEqual(self.events[:4], [('page', ['a1', 'a2']), ('now', ['a1', 'a2']), ('page', ['b1']), ('now', ['b1'])],
                         'each page\'s comments before the next page is searched')
        self.assertEqual(self.events[4][0], 'final', 'then the closing pass over every post')
        self.assertIn('Saved 2 posts (2 new)', self.output)
        self.assertIn('Saved 3 posts (1 new)', self.output, 'posts.csv grows page by page')

    def test_no_comments_means_no_comment_fetching_during_the_search(self):
        self.search_result.posts = found('a1')
        self.assertEqual(self.run_collector(self.settings(collect_comments=False)), ExitCode.SUCCESS)
        self.assertEqual((self.fetched_now, self.fetched), ([], []))

    def test_nothing_found_is_done_not_failed(self):
        code = self.run_collector(self.settings(topic='neet paper leak'))
        self.assertEqual(code, ExitCode.SUCCESS)
        self.assertIn('WARNING | Reddit search found no posts', self.output)
        self.assertIn('"neet paper leak" and neet paper leak', self.output)
        self.assertNotIn('ERROR', self.output)
        self.assertEqual(self.fetched, [])

    def test_a_failed_search_with_nothing_saved_fails(self):
        self.search_result.failed = ['new: timed out after 30s']
        code = self.run_collector(self.settings())
        self.assertEqual(code, ExitCode.FAILED)
        self.assertIn("ERROR   | Reddit search failed for 'neet': new: timed out after 30s", self.output)

    def test_a_partly_failed_search_is_partial(self):
        self.search_result.posts = found('a1')
        self.search_result.failed = ['top: HTTP 503']
        self.assertEqual(self.run_collector(self.settings()), ExitCode.PARTIAL)
        self.assertIn('search incomplete (top: HTTP 503)', self.output)

    def test_unfinished_comments_are_partial(self):
        self.search_result.posts = found('a1')
        self.fetch_report.incomplete = ['a1']
        self.assertEqual(self.run_collector(self.settings()), ExitCode.PARTIAL)

    def test_hidden_posts_are_named_in_the_summary(self):
        self.search_result.posts = found('a1')
        self.fetch_report.restricted = ['a1']
        self.assertEqual(self.run_collector(self.settings()), ExitCode.SUCCESS)
        self.assertIn('1 hidden from this session', self.output)

    def test_resume_merges_with_saved_posts(self):
        PostsFile(self.folder).save(found('old1'))
        self.search_result.posts = found('new1', 'old1')
        self.search_result.posts['old1']['score'] = 77
        self.run_collector(self.settings())
        saved = PostsFile(self.folder).load()
        self.assertEqual((sorted(saved), saved['old1']['score']), (['new1', 'old1'], 77))
        self.assertIn('Continuing an earlier run: 1 posts', self.output)
        self.assertIn('Saved 2 posts (1 new)', self.output)

    def test_saved_posts_alone_get_their_comments_even_if_the_search_finds_none(self):
        PostsFile(self.folder).save(found('old1'))
        self.assertEqual(self.run_collector(self.settings()), ExitCode.SUCCESS)
        self.assertEqual(self.fetched, ['old1'])

    def test_comments_only_uses_posts_csv_and_never_searches(self):
        self.assertEqual(self.run_collector(self.settings(comments_only=True)), ExitCode.FAILED)
        self.assertIn('--comments-only needs the posts.csv', self.output)
        PostsFile(self.folder).save(found('a1'))
        self.assertEqual(self.run_collector(self.settings(comments_only=True)), ExitCode.SUCCESS)
        self.assertEqual((self.searches, self.fetched), (0, ['a1']))

    def test_no_comments_skips_the_fetch(self):
        self.search_result.posts = found('a1')
        self.assertEqual(self.run_collector(self.settings(collect_comments=False)), ExitCode.SUCCESS)
        self.assertEqual(self.fetched, [])

    def test_blocks_and_unfinished_sign_ins_need_a_person(self):
        for error in (RedditBlockedError('blocked by network security'), LoginError('Reddit sign-in did not finish within 5 minutes.')):
            self.search_error = error
            self.assertEqual(self.run_collector(self.settings()), ExitCode.NEEDS_HUMAN, error)
            self.assertIn('ERROR   | Collection stopped: Reddit', self.output)

    def test_a_sign_in_wait_that_fails_while_opening_the_browser(self):
        self.open_error = LoginError('Reddit sign-in did not finish within 5 minutes.')
        self.assertEqual(self.run_collector(self.settings()), ExitCode.NEEDS_HUMAN)
        self.assertEqual(self.closed, [], 'open_browser closes what it opened itself')

    def test_stop_ctrl_c_locked_file_and_unexpected_errors(self):
        self.search_result.posts = found('a1')
        cases = [(StopRequested('stop'), ExitCode.SUCCESS, 'Stopped because the pipeline asked'),
                 (KeyboardInterrupt(), ExitCode.INTERRUPTED, 'Interrupted (Ctrl+C)'),
                 (FileLockedError(self.folder / 'comments.csv'), ExitCode.FAILED, 'PermissionError: [Errno 13]'),
                 (ValueError('surprise'), ExitCode.FAILED, 'unexpected error: ValueError: surprise')]
        for error, expected, message in cases:
            self.fetch_error = error
            self.assertEqual(self.run_collector(self.settings()), expected, error)
            self.assertIn(message, self.output)
            self.assertIn('a1', PostsFile(self.folder).load(), 'posts.csv is saved however the run ends')

    def test_a_locked_posts_file_after_the_fetch_is_only_a_warning(self):
        self.search_result.posts = found('a1')
        real_save = PostsFile.save
        calls = []

        def save(files, posts):
            calls.append(1)
            if len(calls) > 1:
                raise FileLockedError(files.path)
            return real_save(files, posts)

        with mock.patch.object(PostsFile, 'save', save):
            self.assertEqual(self.run_collector(self.settings()), ExitCode.SUCCESS)
        self.assertIn('posts.csv could not be updated with the latest numbers', self.output)

    def test_login_only(self):
        self.assertEqual(self.run_collector(self.settings(topic='', login_only=True)), ExitCode.SUCCESS)
        self.assertIn('The session is saved in', self.output)
        self.session.signed = False
        self.assertEqual(self.run_collector(self.settings(topic='', login_only=True)), ExitCode.NEEDS_HUMAN)

    def test_the_debug_log_is_written_and_released(self):
        self.search_result.posts = found('a1')
        self.run_collector(self.settings())
        text = (self.folder / 'run.log').read_text(encoding='utf-8')
        self.assertIn('Run ended after', text)
        os.remove(self.folder / 'run.log')   # the file handler was closed (Windows would refuse otherwise)


if __name__ == '__main__':
    unittest.main()
