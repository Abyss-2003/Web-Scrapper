"""collectors/x: card parsing, the search query, settings, the resumable files, rate-limit waits, the session file
and the manifest the pipeline runs it with."""

import csv
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

from collectors.common.runtime import Progress
from collectors.common.window import TimeWindow, resolve_window
from collectors.x import cards, xpage
from collectors.x.cli import build_parser, settings_from_args
from collectors.x.session import XSession
from collectors.x.settings import Settings, search_query
from collectors.x.store import CommentStore, PostsFile
from pipeline.config import load_manifest
from pipeline.merger import Merger

ROOT = Path(__file__).resolve().parent.parent
QUIET = mock.Mock()


def card(**overrides):
    base = {'post_id': '2126353660930314531', 'username': 'someone', 'display_name': 'Some One',
            'posted_at': '2026-11-27T16:33:13.000Z', 'text': '#NEET paper leak again @NTA_Exams', 'language': 'en',
            'replies': '12', 'reposts': '1.2K', 'likes': 'Like', 'bookmarks': '', 'views': '3.4M views',
            'is_reply': False, 'is_repost': False, 'is_promoted': False, 'truncated': False,
            'images': ['https://pbs.twimg.com/media/a.jpg'], 'video': '', 'quoted_post_url': ''}
    return {**base, **overrides}


class CardTests(unittest.TestCase):
    def test_counts_as_x_shows_them(self):
        self.assertEqual([cards.parse_count(text) for text in ('1,234', '1.2K', '3M', '12 Replies. Reply', 'Reply', '')],
                         [1234, 1200, 3000000, 12, 0, None])

    def test_post_record(self):
        post = cards.post_from_card(card(), '2026-11-28T10:00:00Z')
        self.assertEqual(list(post), cards.POST_FIELDS)
        self.assertEqual(post['post_url'], 'https://x.com/someone/status/2126353660930314531')
        self.assertEqual((post['posted_at_utc'], post['posted_unix']), ('2026-11-27 16:33:13', 1795797193))
        self.assertEqual((post['replies_count'], post['reposts_count'], post['likes_count'], post['bookmarks_count'],
                          post['views_count']), (12, 1200, 0, '', 3400000))
        self.assertEqual((json.loads(post['hashtags']), json.loads(post['mentions'])), (['#NEET'], ['@NTA_Exams']))
        self.assertEqual(json.loads(post['media']), ['https://pbs.twimg.com/media/a.jpg'])

    def test_comment_row_takes_its_parent_from_the_visited_post(self):
        parent = {'post_id': '900', 'post_url': 'https://x.com/p/status/900'}
        row = cards.comment_from_card(card(post_id='901', text='no tags', images=[]), parent, 'now')
        self.assertEqual(list(row), cards.COMMENT_FIELDS)
        self.assertEqual((row['parent_post_id'], row['parent_post_url'], row['depth']), ('900', parent['post_url'], 1))
        self.assertEqual((row['hashtags'], row['media']), ('', ''))

    def test_which_search_results_are_posts(self):
        self.assertIsNone(cards.search_skip_reason(card()))
        self.assertEqual(cards.search_skip_reason(card(post_id='')), 'no_id')
        self.assertEqual(cards.search_skip_reason(card(post_id='12ab')), 'no_id')
        self.assertEqual(cards.search_skip_reason(card(is_promoted=True)), 'ad')
        self.assertEqual(cards.search_skip_reason(card(is_repost=True)), 'repost')
        self.assertEqual(cards.search_skip_reason(card(is_reply=True)), 'reply')

    def test_seeing_a_post_again_refreshes_counts_and_completes_a_cut_text(self):
        old = cards.post_from_card(card(truncated=True, text='short', replies='2'), 'first')
        new = cards.post_from_card(card(text='short and then the rest of it #more', replies='5', views=''), 'later')
        cards.merge_post(old, new)
        self.assertEqual((old['replies_count'], old['views_count'], old['collected_at_utc']), (5, 3400000, 'first'))
        self.assertEqual((old['text'], old['text_truncated'], json.loads(old['hashtags'])),
                         ('short and then the rest of it #more', 'false', ['#more']))

    def test_the_page_script_is_shipped(self):
        self.assertIn('article[data-testid="tweet"]', cards.EXTRACT_SCRIPT)
        self.assertIn('main article:has(a[href*="/status/"])', cards.EXTRACT_SCRIPT)
        self.assertIn('after_discover_more', cards.EXTRACT_SCRIPT)


class QueryAndSettingsTests(unittest.TestCase):
    def test_query_carries_the_window_and_continues_further_back(self):
        window = resolve_window('2026-11-20', '2026-11-25', '')
        self.assertEqual(search_query('  NEET   paper leak ', window),
                         f'NEET paper leak since_time:{window.start} until_time:{window.end + 1} -filter:replies -filter:retweets')
        self.assertIn(f'until_time:{window.start + 100}', search_query('NEET', window, until=window.start + 100))
        self.assertEqual(search_query('#NEET', TimeWindow()), '#NEET -filter:replies -filter:retweets')

    def test_problems(self):
        good = Settings(topic='NEET', output_dir=Path('out'))
        self.assertEqual(good.problems(), [])
        bad = Settings(topic=' ', output_dir=Path('out'), scrolls=-1, comments_limit=-2, browser_channel='firefox',
                       username='me')
        self.assertEqual(len(bad.problems()), 5)
        self.assertEqual(Settings(topic='', output_dir=Path('o'), login_only=True).problems(), [])

    def test_command_line_reads_accounts_json_and_the_session_file_beside_it(self):
        folder = Path(tempfile.mkdtemp(prefix='x_cli_'))
        accounts = folder / 'accounts.json'
        accounts.write_text(json.dumps({'x': {'username': 'me', 'password': 'pw', 'email': 'me@example.com'}}),
                            encoding='utf-8')
        env = {'TRIBUTARY_ACCOUNTS': str(accounts), 'X_AUTH_FILE': '', 'X_USERNAME': '', 'X_PASSWORD': ''}
        with mock.patch.dict(os.environ, env):
            args = build_parser().parse_args(['--topic', 'NEET', '--scrolls', '3', '--comments-limit', '0', '--days', '1'])
            settings = settings_from_args(args)
        self.assertEqual((settings.scrolls, settings.comments_limit, settings.username, settings.email),
                         (3, 0, 'me', 'me@example.com'))
        self.assertEqual(settings.auth_file, (folder / 'auth' / 'x_auth.json').resolve())
        self.assertEqual(settings.output_dir, Path('output') / 'x' / 'NEET')
        self.assertNotIn('pw', repr(settings))

    def test_abbreviations_are_refused(self):
        with mock.patch('sys.stderr'), self.assertRaises(SystemExit):   # '--top' must never silently mean '--topic'
            build_parser().parse_args(['--top', 'NEET'])


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='x_store_'))

    def test_posts_round_trip_most_replied_first(self):
        posts = {item['post_id']: item for item in (
            cards.post_from_card(card(post_id='1', replies='2', text='=1+1'), 'now'),
            cards.post_from_card(card(post_id='2', replies='9'), 'now'))}
        PostsFile(self.folder).save(posts)
        with open(self.folder / 'posts.csv', encoding='utf-8-sig', newline='') as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual([row['post_id'] for row in rows], ['2', '1'])
        self.assertEqual(json.loads(rows[1]['csv_escaped_fields']), ['text'])   # Excel would run it as a formula
        loaded = PostsFile(self.folder).load()
        self.assertEqual(loaded['1']['text'], '=1+1')

    def test_comments_are_never_saved_twice_and_finished_threads_are_remembered(self):
        store = CommentStore(self.folder)
        parent = {'post_id': '900', 'post_url': 'u'}
        rows = [cards.comment_from_card(card(post_id=str(i)), parent, 'now') for i in (1, 2, 2)]
        self.assertEqual(store.save(rows), 2)
        store.mark_done('900', comments=2, reason='thread_exhausted')
        again = CommentStore(self.folder)
        self.assertEqual(again.total, 2)
        self.assertTrue(again.is_finished('900'))
        self.assertEqual(again.save(rows[:1]), 0)


class RateLimitTests(unittest.TestCase):
    def test_wait_until_the_published_reset(self):
        self.assertEqual(xpage.rate_wait_seconds({'x-rate-limit-reset': '1100'}, now=1000), 105)
        self.assertEqual(xpage.rate_wait_seconds({'retry-after': '30'}, now=1000), 35)
        self.assertEqual(xpage.rate_wait_seconds({}, now=1000), 905)

    def watch(self, now=1000):
        progress = mock.Mock()
        return xpage.RateLimitWatch(progress, QUIET, clock=lambda: now), progress

    def test_budget_used_up_waits_before_x_answers_429(self):
        watch, progress = self.watch()
        watch.budget = {'remaining': 1, 'reset': 1300}
        self.assertTrue(watch.wait_if_needed('post collection'))
        self.assertEqual(progress.wait.call_args[0][0], 305)
        self.assertIsNone(watch.budget)
        self.assertFalse(watch.wait_if_needed('post collection'))
        watch.budget = {'remaining': 1, 'reset': 1300}
        self.assertFalse(watch.wait_if_needed('thread', proactive=False), 'threads wait only for a real 429')

    def test_a_429_too_far_away_stops_the_run(self):
        watch, _ = self.watch()
        watch.limited.append({'x-rate-limit-reset': str(1000 + 3600)})
        with self.assertRaises(xpage.RateLimited) as caught:
            watch.wait_if_needed('search')
        self.assertIn('HTTP 429', str(caught.exception))

    def test_answers_are_read_from_search_and_thread_requests(self):
        watch, _ = self.watch()

        def response(url, status=200, headers=None, kind='fetch'):
            return mock.Mock(url=url, status=status, headers=headers or {}, request=mock.Mock(resource_type=kind))
        watch._response(response('https://x.com/i/api/graphql/abc/SearchTimeline', headers={
            'x-rate-limit-remaining': '7', 'x-rate-limit-reset': '1500'}))
        self.assertEqual(watch.budget, {'remaining': 7, 'reset': 1500})
        watch._response(response('https://x.com/i/api/graphql/abc/TweetDetail', status=429))
        watch._response(response('https://x.com/i/api/graphql/abc/BadgeCount', status=429))
        watch._response(response('https://example.com/x', status=429))
        self.assertEqual(len(watch.limited), 1)


class SessionFileTests(unittest.TestCase):
    def test_signed_in_home_timeline_is_recognized_when_navigation_test_ids_change(self):
        page = mock.Mock()
        page.url = 'https://x.com/home'
        page.is_closed.return_value = False
        page.context.cookies.return_value = [{'name': 'auth_token', 'value': 'present', 'domain': '.x.com'}]

        def locator(selector):
            item = mock.Mock()
            item.first = item
            item.is_visible.return_value = selector in (xpage.CARD, 'main article a[href*="/status/"]')
            return item

        page.locator.side_effect = locator
        self.assertTrue(xpage.signed_in(page))

        page.url = 'https://x.com/i/flow/login'
        self.assertFalse(xpage.signed_in(page))

    def test_signed_in_timeline_is_recognized_after_home_redirect(self):
        page = mock.Mock()
        page.url = 'https://x.com/'
        page.is_closed.return_value = False
        page.context.cookies.return_value = [{'name': 'auth_token', 'value': 'present', 'domain': '.x.com'}]

        def locator(selector):
            item = mock.Mock()
            item.first = item
            item.is_visible.return_value = selector == 'main article a[href*="/status/"]'
            return item

        page.locator.side_effect = locator
        self.assertTrue(xpage.signed_in(page))

    def test_timeline_without_an_x_session_cookie_is_not_signed_in(self):
        page = mock.Mock()
        page.url = 'https://x.com/home'
        page.is_closed.return_value = False
        page.context.cookies.return_value = []

        def locator(selector):
            item = mock.Mock()
            item.first = item
            item.is_visible.return_value = selector == xpage.CARD
            return item

        page.locator.side_effect = locator
        self.assertFalse(xpage.signed_in(page))

    def test_only_a_signed_in_browser_is_saved(self):
        folder = Path(tempfile.mkdtemp(prefix='x_session_'))
        auth = folder / 'auth' / 'x_auth.json'
        context = mock.Mock()
        context.cookies.return_value = [{'name': 'guest_id', 'value': 'v', 'domain': '.x.com'}]
        session = XSession(context, auth, Progress(QUIET), QUIET)
        self.assertFalse(session.save())
        context.storage_state.assert_not_called()
        context.cookies.return_value.append({'name': 'auth_token', 'value': 'secret', 'domain': '.x.com'})
        context.storage_state.side_effect = lambda path: Path(path).write_text('{"cookies": []}', encoding='utf-8')
        self.assertTrue(session.save())
        self.assertTrue(auth.is_file())
        session.closed = True
        self.assertFalse(session.save())


class LoginLimitTests(unittest.TestCase):
    """X's "We've temporarily limited your login": no further sign-in attempts for a while."""

    def make(self):
        folder = Path(tempfile.mkdtemp(prefix='x_limit_'))
        auth = folder / 'auth' / 'x_auth.json'
        session = XSession(mock.Mock(), auth, Progress(QUIET), QUIET,
                           {'username': 'someone', 'password': 'pw'})
        return session, auth

    def test_a_limit_is_remembered_and_blocks_the_next_attempts(self):
        from collectors.x import session as session_module
        from collectors.x.session import LoginError
        session, auth = self.make()
        error = session._limited('nothing was typed')
        self.assertIsInstance(error, LoginError)
        self.assertTrue(auth.with_name('x_auth.json.login-limited').is_file())
        self.assertGreater(session._limit_remaining(), (session_module.LOGIN_LIMIT_HOURS - 1) * 3600)
        page = mock.Mock()
        page.url = 'https://x.com/i/flow/login'
        with mock.patch.object(session, 'open_home', return_value='identifier'),                 mock.patch.object(session, 'sign_in') as sign_in:
            with self.assertRaises(LoginError) as raised:
                session.ensure_signed_in(page)
        sign_in.assert_not_called()   # the sign-in page is not even opened
        self.assertIn('no sign-in is attempted until', str(raised.exception))

    def test_the_limit_ends_and_a_successful_sign_in_clears_it(self):
        session, auth = self.make()
        marker = auth.with_name('x_auth.json.login-limited')
        marker.parent.mkdir(parents=True)
        marker.write_text(str(time.time() - 13 * 3600), encoding='utf-8')
        self.assertEqual(session._limit_remaining(), 0)
        session._clear_limit()
        self.assertFalse(marker.exists())

    def test_typing_the_username_counts_as_an_attempt(self):
        session, auth = self.make()
        field = mock.Mock()
        field.input_value.return_value = 'someone'
        with mock.patch('collectors.x.session.xpage.login_state', return_value='identifier'),                 mock.patch.object(XSession, '_usable', side_effect=[field, None, None, None] + [None] * 200),                 mock.patch.object(XSession, '_click_step'):
            session.progress = mock.Mock(clock=mock.Mock(side_effect=[0, 0, 1, 50, 60]), pause=mock.Mock())
            session._fill_form(mock.Mock())
        self.assertTrue(auth.with_name('x_auth.json.last-auto-sign-in').is_file())
        self.assertFalse(session._may_type(), 'no new automatic attempt within 30 minutes')


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.manifest = load_manifest('agents/x/agent.json', 'x', env={}, root=ROOT)

    def test_runs_the_package_from_the_project_folder(self):
        self.assertEqual(self.manifest['command'][1:3], ['-m', 'collectors.x'])
        self.assertNotIn('chrome_profile', self.manifest['session'])
        parser = build_parser()
        values = {'topic': 'NEET', 'output_dir': 'out', 'date_from': '', 'date_to': '', 'days': '2',
                  **{key: str(value) for key, value in self.manifest['params'].items()}}
        args = [part.format(**values) for part in self.manifest['command'][3:]]
        parsed = parser.parse_args(args)
        self.assertEqual((parsed.scrolls, parsed.comments_limit), (12, 500))

    def test_collector_output_merges_into_the_unified_schema(self):
        folder = Path(tempfile.mkdtemp(prefix='x_merge_'))
        raw = folder / 'raw' / 'x' / 'neet'
        parent = cards.post_from_card(card(post_id='900'), '2026-11-28T10:00:00Z')
        PostsFile(raw).save({'900': parent})
        CommentStore(raw).save([cards.comment_from_card(card(post_id='901', text='@a =SUM(1)'), parent, 'now')])
        summary = Merger(folder, {'x': self.manifest}).merge(
            [{'task_id': 't1', 'topic': 'NEET', 'platform': 'x', 'state': 'succeeded', 'output_dir': str(raw)}], 'run1')
        with open(summary['outputs']['comments'], encoding='utf-8-sig', newline='') as handle:
            row = next(csv.DictReader(handle))
        self.assertEqual((row['record_id'], row['parent_post_id'], row['author'], row['share_count'], row['view_count']),
                         ('x:901', '900', 'someone', '1200', '3400000'))
        self.assertEqual(row['created_at_utc'], '2026-11-27T16:33:13Z')
        self.assertEqual(json.loads(row['mentions']), ['@a'])


if __name__ == '__main__':
    unittest.main()
