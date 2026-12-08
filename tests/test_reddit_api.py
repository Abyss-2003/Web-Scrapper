"""collectors/reddit/api.py: page addresses, the sorting of answers into kinds, and the request loop (waits,
retries, sign-in, blocks, Reddit's rate-limit budget), against a fake Reddit and a fake clock. The browser part
(ApiClient.load: opening and reading real pages) is tested in test_reddit_browser.py."""

import unittest
import urllib.parse
from unittest import mock

from playwright.sync_api import Error as PlaywrightError

from collectors.common.runtime import StopRequested
from collectors.reddit import api
from collectors.reddit.api import ApiClient, RedditBlockedError, classify
from collectors.reddit.session import LoginError
from tests.reddit_fakes import (AGE_GATE, BLOCK_PAGE, NOT_FOUND, PRIVATE, RATE_LIMITED, SERVER_ERROR, SIGN_IN_PAGE,
                                TIMEOUT, FakeReddit, FakeSession, listing, make_client, make_progress, ok, serve)

URL = api.comments_url('p1')
KEY = ('comments', 'p1')


def query_of(url):
    return dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))


class UrlTests(unittest.TestCase):
    def test_search_pages_are_posts_only_100_at_a_time_with_the_cursor(self):
        url = api.search_url('"NEET paper leak"', 'top', 'year', after='t3_abc', count=100)
        parts = urllib.parse.urlsplit(url)
        self.assertEqual((parts.scheme, parts.netloc, parts.path), ('https', 'old.reddit.com', '/search'))
        self.assertEqual(query_of(url), {'q': '"NEET paper leak"', 'sort': 'top', 't': 'year', 'type': 'link',
                                         'limit': '100', 'count': '100', 'after': 't3_abc'})
        self.assertNotIn('after', api.search_url('x'))
        self.assertEqual(api.page_kind(url), 'search')

    def test_hindi_and_special_characters_are_encoded(self):
        url = api.search_url('नीट पेपर & लीक #1')
        self.assertEqual(query_of(url)['q'], 'नीट पेपर & लीक #1')
        self.assertNotIn(' ', url)

    def test_comment_and_thread_pages(self):
        self.assertEqual(api.comments_url('abc', 'https://www.reddit.com/r/india/comments/abc/a_title/'),
                         'https://old.reddit.com/r/india/comments/abc/a_title/?limit=500&sort=confidence')
        self.assertEqual(api.comments_url('abc'), 'https://old.reddit.com/comments/abc/?limit=500&sort=confidence')
        self.assertEqual(api.comments_url('abc', 'https://example.com/not/reddit'),
                         'https://old.reddit.com/comments/abc/?limit=500&sort=confidence')
        self.assertEqual(api.thread_url('abc', '19skhjk8z09uo'),
                         'https://old.reddit.com/comments/abc/_/19skhjk8z09uo/?limit=500&sort=confidence')
        self.assertEqual(api.page_kind(api.thread_url('abc', 'd')), 'comments')


class ClassifyTests(unittest.TestCase):
    def test_every_kind_of_answer(self):
        cases = [
            (ok(listing([])), api.OK),
            (ok([listing([]), listing([])]), api.OK),                       # a comment page: [post, comments]
            (RATE_LIMITED, api.RATE_LIMITED),
            ({'status': 200, 'data': None, 'text': 'whoa there, pardner!'}, api.RATE_LIMITED),
            (BLOCK_PAGE, api.BLOCKED),
            ({'status': 403, 'data': None, 'text': 'Forbidden'}, api.BLOCKED),
            (SIGN_IN_PAGE, api.LOGIN),
            (PRIVATE, api.GONE),
            ({'status': 404, 'data': {'reason': 'banned', 'message': 'banned'}}, api.GONE),
            (NOT_FOUND, api.GONE),                                          # a real "page not found" page
            ({'status': 404, 'data': None, 'text': 'Not Found'}, api.LOGIN),  # old.reddit's signed-out wall (live)
            ({'status': 451, 'data': {}}, api.GONE),
            (AGE_GATE, api.RESTRICTED),
            ({'status': 403, 'data': {'reason': 'quarantined', 'message': 'quarantined'}}, api.RESTRICTED),
            ({'status': 403, 'data': {'message': 'Forbidden', 'error': 403}}, api.LOGIN),
            ({'status': 401, 'data': {'message': 'Unauthorized'}}, api.LOGIN),
            (SERVER_ERROR, api.ERROR),
            ({'status': 200, 'data': None, 'text': 'a page without the expected content'}, api.ERROR),
            (TIMEOUT, api.ERROR),
            ({}, api.ERROR),
        ]
        for answer, expected in cases:
            self.assertEqual(classify(answer)[0], expected, answer)

    def test_messages_say_what_happened(self):
        self.assertEqual(classify(PRIVATE), (api.GONE, 'private'))
        self.assertEqual(classify(TIMEOUT), (api.ERROR, 'page error: Timeout 30000ms exceeded.'))
        self.assertEqual(classify(SERVER_ERROR), (api.ERROR, 'HTTP 503 (nothing readable on the page)'))
        self.assertIn('over-18', classify(AGE_GATE)[1])

    def test_listing_helpers_tolerate_odd_shapes(self):
        self.assertEqual(api.listing_children(listing([1, 2])), [1, 2])
        for odd in (None, [], 'x', {'data': None}, {'data': {'children': 'x'}}):
            self.assertEqual(api.listing_children(odd), [])
            self.assertIsNone(api.listing_after(odd))
        self.assertEqual(api.listing_after(listing([], after='t3_z')), 't3_z')


class RequestTests(unittest.TestCase):
    def setUp(self):
        self.reddit = FakeReddit()
        self.progress, self.clock, self.reporter = make_progress()
        self.session = FakeSession()

    def client(self, **options):
        return make_client(self.reddit, self.session, self.progress, **options)

    def request(self, **options):
        with serve(self.reddit):
            return self.client(**options).request(URL, 'test')

    def waits(self):
        return [event for event in self.reporter.events if event[0] == 'waiting']

    def test_ok_returns_data_after_a_polite_pause(self):
        self.reddit.on(KEY, ok({'a': 1}))
        self.assertEqual(self.request(), (api.OK, {'a': 1}, ''))
        self.assertTrue(self.clock.sleeps and 1.0 <= self.clock.sleeps[-1] <= 4.0, self.clock.sleeps)

    def test_gone_and_restricted_are_returned_without_retry_or_data(self):
        self.reddit.on(KEY, PRIVATE)
        self.assertEqual(self.request()[:2], (api.GONE, None))
        self.reddit.routes.clear()
        self.reddit.on(KEY, AGE_GATE)
        self.assertEqual(self.request()[0], api.RESTRICTED)
        self.assertEqual(len(self.reddit.requests), 2)

    def test_errors_are_retried_with_growing_announced_waits_then_given_up(self):
        self.reddit.on(KEY, TIMEOUT)
        kind, data, message = self.request(max_errors=4, error_wait=15)
        self.assertEqual((kind, data, message), (api.ERROR, None, 'page error: Timeout 30000ms exceeded.'))
        self.assertEqual(len(self.reddit.requests), 4)
        self.assertEqual([event[1] for event in self.waits()], [15, 30, 60])

    def test_a_passing_error_recovers(self):
        self.reddit.on(KEY, SERVER_ERROR, ok({'b': 2}))
        self.assertEqual(self.request()[:2], (api.OK, {'b': 2}))

    def test_rate_limit_waits_at_least_as_long_as_reddit_asks(self):
        self.reddit.on(KEY, {**RATE_LIMITED, 'headers': {'retry-after': '700'}}, ok({}))
        with mock.patch.object(api.AdaptivePacer, 'rate_limited', return_value=60):
            self.assertEqual(self.request()[0], api.OK)
        self.assertEqual(self.waits()[0][1], 700)

    def test_endless_rate_limits_give_up_after_the_wait_limit(self):
        self.reddit.on(KEY, RATE_LIMITED)
        kind, _, message = self.request(max_rate_waits=3)
        self.assertEqual(kind, api.ERROR)
        self.assertIn('rate-limited', message)
        self.assertEqual(len(self.waits()), 3)

    def test_exhausted_budget_waits_for_the_reset_before_the_next_request(self):
        self.reddit.on(KEY, ok({}, headers={'x-ratelimit-remaining': '0.0', 'x-ratelimit-reset': '120'}), ok({}))
        with serve(self.reddit):
            client = self.client()
            client.request(URL)
            self.assertEqual(self.waits(), [])
            client.request(URL)
        self.assertEqual(len(self.waits()), 1)
        self.assertGreater(self.waits()[0][1], 100)   # the reset (120 s) minus the pause already taken

    def test_a_healthy_budget_never_waits(self):
        self.reddit.on(KEY, ok({}, headers={'x-ratelimit-remaining': '95', 'x-ratelimit-reset': '300'}))
        with serve(self.reddit):
            client = self.client()
            for _ in range(3):
                client.request(URL)
        self.assertEqual(self.waits(), [])
        self.assertEqual(client.budget_remaining, 95.0)

    def test_unreadable_budget_headers_are_ignored(self):
        self.reddit.on(KEY, ok({}, headers={'x-ratelimit-remaining': 'lots', 'x-ratelimit-reset': '-5'}))
        with serve(self.reddit):
            client = self.client()
            client.request(URL)
            client.request(URL)
        self.assertEqual(self.waits(), [])
        self.assertIsNone(client.budget_remaining)

    def test_block_while_signed_out_asks_for_a_sign_in_once_then_continues(self):
        self.reddit.on(KEY, BLOCK_PAGE, ok({'c': 3}))
        self.assertEqual(self.request()[:2], (api.OK, {'c': 3}))
        self.assertEqual(len(self.session.sign_ins), 1)
        self.assertIn('blocks requests', self.session.sign_ins[0])

    def test_block_while_signed_in_stops_the_run(self):
        self.session.signed = True
        self.reddit.on(KEY, BLOCK_PAGE)
        with self.assertRaises(RedditBlockedError) as caught:
            self.request()
        self.assertIn('although the collector is signed in', str(caught.exception))
        self.assertEqual(self.session.sign_ins, [])

    def test_block_that_survives_a_sign_in_stops_the_run(self):
        self.reddit.on(KEY, BLOCK_PAGE)
        with self.assertRaises(RedditBlockedError):
            self.request()
        self.assertEqual(len(self.session.sign_ins), 1)

    def test_block_after_the_session_vanished_says_so(self):
        self.session.on_sign_in = lambda: setattr(self.session, 'signed', False)
        self.reddit.on(KEY, BLOCK_PAGE)
        with self.assertRaises(RedditBlockedError) as caught:
            self.request()
        self.assertIn('did not leave a Reddit session', str(caught.exception))

    def test_sign_in_not_completed_ends_the_run_with_login_error(self):
        self.session.sign_in_error = LoginError('Reddit sign-in did not finish within 5 minutes.')
        self.reddit.on(KEY, SIGN_IN_PAGE)
        with self.assertRaises(LoginError):
            self.request()

    def test_the_sign_in_page_asks_for_a_sign_in_even_with_a_stale_cookie(self):
        self.session.signed = True            # a cookie is there, but Reddit shows its sign-in page anyway
        self.reddit.on(KEY, SIGN_IN_PAGE, ok({'d': 4}))
        self.assertEqual(self.request()[:2], (api.OK, {'d': 4}))
        self.assertEqual(self.session.sign_ins, ['Reddit wants a signed-in user for this'])

    def test_the_signed_out_404_wall_asks_for_a_sign_in_and_is_never_recorded_as_gone(self):
        wall = {'status': 404, 'data': None, 'text': 'Not Found', 'headers': {'x-ratelimit-remaining': '221.0'}}
        self.reddit.on(KEY, wall, ok({'e': 5}))
        self.assertEqual(self.request()[:2], (api.OK, {'e': 5}))
        self.assertEqual(len(self.session.sign_ins), 1)

    def test_still_refused_after_signing_in_is_retryable_not_gone(self):
        self.reddit.on(KEY, SIGN_IN_PAGE)
        self.assertEqual(self.request()[0], api.ERROR)
        self.assertEqual(len(self.session.sign_ins), 1, 'one sign-in per run, not one per page')
        self.assertEqual(self.request()[0], api.ERROR)

    def test_one_sign_in_per_kind_per_run(self):
        self.reddit.on(KEY, BLOCK_PAGE, ok({}), SIGN_IN_PAGE, ok({}), SIGN_IN_PAGE)
        with serve(self.reddit):
            client = self.client()
            client.request(URL)
            client.request(URL)
            self.assertEqual(client.request(URL)[0], api.ERROR)
        self.assertEqual(len(self.session.sign_ins), 2, 'one for the block, one for the sign-in page')

    def test_stop_request_is_honoured_before_sending(self):
        progress, clock, reporter = make_progress(stop_after=0)
        with serve(self.reddit), self.assertRaises(StopRequested):
            make_client(self.reddit, self.session, progress).request(URL)
        self.assertEqual(self.reddit.requests, [])

    def test_requests_are_counted_and_comment_pages_get_the_expand_limit(self):
        self.reddit.on(KEY, ok({}))
        with serve(self.reddit):
            client = self.client()
            client.request(URL, expand_limit=200)
            client.request(api.search_url('x'))
        self.assertEqual(client.requests, 2)
        self.assertEqual(self.reddit.expand_limits, [200, None])


class FakePage:
    """Just enough of a Playwright page for ApiClient.load's error paths."""

    def __init__(self, error):
        self.error = error
        self.url = 'about:blank'

    def goto(self, url, **kwargs):
        raise self.error


class LoadErrorTests(unittest.TestCase):
    def test_a_broken_navigation_is_an_error_answer_but_a_closed_browser_raises(self):
        progress, *_ = make_progress()
        client = ApiClient(FakePage(PlaywrightError('net::ERR_CONNECTION_RESET at https://old.reddit.com/\n=== logs')),
                           FakeSession(), progress, progress.log)
        answer = client.get(URL)
        self.assertEqual((answer['status'], answer['data']), (0, None))
        self.assertEqual(answer['error'], 'page error: net::ERR_CONNECTION_RESET at https://old.reddit.com/')
        closed = ApiClient(FakePage(PlaywrightError('Target page, context or browser has been closed')),
                           FakeSession(), progress, progress.log)
        with self.assertRaises(PlaywrightError):
            closed.get(URL)


if __name__ == '__main__':
    unittest.main()
