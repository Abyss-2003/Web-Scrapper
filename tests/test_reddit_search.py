"""collectors/reddit/search.py: paging, several sort orders, the date window, the phrase -> words fallback and
search failures, against a fake Reddit."""

from pathlib import Path
import unittest

from collectors.common.window import resolve_window
from collectors.reddit.search import PostSearch
from collectors.reddit.settings import Settings
from tests.reddit_fakes import TIMEOUT, FakeReddit, FakeSession, listing, make_client, make_progress, ok, post_child, serve

PHRASE, WORDS = '"neet paper leak"', 'neet paper leak'
DAY = 86400
JUNE_10 = 1781049600   # 2026-06-10 00:00:00 UTC


def page(*post_ids, after=None, created=JUNE_10):
    return ok(listing([post_child(pid, created=created) for pid in post_ids], after=after))


class SearchTests(unittest.TestCase):
    def setUp(self):
        self.reddit = FakeReddit()
        self.progress, self.clock, self.reporter = make_progress()

    def search(self, topic='neet paper leak', **settings):
        settings = Settings(topic=topic, output_dir=Path('o'), **settings)
        with serve(self.reddit):
            client = make_client(self.reddit, FakeSession(), self.progress, max_errors=2, error_wait=1)
            return PostSearch(client, settings, self.progress, self.progress.log).run(topic)

    def test_pages_follow_the_cursor_up_to_the_page_limit(self):
        self.reddit.on(('search', PHRASE, 'new', None), page('a1', 'a2', after='t3_a2'))
        self.reddit.on(('search', PHRASE, 'new', 't3_a2'), page('a3', after='t3_a3'))
        self.reddit.on(('search', PHRASE, 'new', 't3_a3'), page('a4', after='t3_a4'))
        result = self.search(pages=2)
        self.assertEqual(sorted(result.posts), ['a1', 'a2', 'a3'])
        self.assertEqual((result.pages, result.query, result.complete), (3, f'{PHRASE} and {WORDS}', True),
                         'two phrase pages, then the plain words (one empty page)')
        self.assertEqual(result.posts['a1']['keyword'], 'neet paper leak')
        self.assertEqual(result.posts['a1']['search_query'], PHRASE)

    def test_the_last_page_ends_the_order_early(self):
        self.reddit.on(('search', PHRASE, 'new', None), page('a1', after=None))
        self.assertEqual(self.search(pages=10).pages, 2, 'one page for the phrase, one (empty) for the words')

    def test_several_orders_find_more_and_share_posts(self):
        self.reddit.on(('search', PHRASE, 'new', None), page('a1', 'a2'))
        self.reddit.on(('search', PHRASE, 'top', None), page('a2', 'b1'))
        result = self.search(sorts=('new', 'top'))
        self.assertEqual(sorted(result.posts), ['a1', 'a2', 'b1'])
        self.assertEqual(result.pages, 4, 'two orders for each of the two queries')

    def test_the_phrase_and_the_plain_words_are_both_searched_and_shared_posts_kept_once(self):
        self.reddit.on(('search', PHRASE, 'new', None), page('p1', 'both'))
        self.reddit.on(('search', WORDS, 'new', None), page('both', 'w1'))
        result = self.search()
        self.assertEqual(sorted(result.posts), ['both', 'p1', 'w1'])
        self.assertEqual([key[1] for key in self.reddit.requests], [PHRASE, WORDS])
        self.assertEqual(result.posts['w1']['search_query'], WORDS)
        self.assertEqual(result.posts['p1']['search_query'], PHRASE)

    def test_a_phrase_without_results_still_gets_the_words(self):
        self.reddit.on(('search', WORDS, 'new', None), page('w1'))
        self.assertEqual(sorted(self.search().posts), ['w1'])

    def test_one_word_topics_are_searched_once(self):
        self.search(topic='#NEET')
        self.assertEqual(self.reddit.requests, [('search', 'NEET', 'new', None)])

    def test_the_date_window_filters_and_new_stops_once_posts_are_older(self):
        self.reddit.on(('search', PHRASE, 'new', None),
                       ok(listing([post_child('in1', created=JUNE_10 + DAY), post_child('late', created=JUNE_10 + 30 * DAY),
                                   post_child('old', created=JUNE_10 - 30 * DAY)], after='t3_old')))
        result = self.search(window=resolve_window('2026-06-06', '2026-06-20'), pages=5)
        self.assertEqual(sorted(result.posts), ['in1'])
        self.assertEqual(result.outside_window, 2)
        self.assertEqual(result.pages, 2, 'no further phrase pages once the posts are older than --from (+1 for the words)')

    def test_other_orders_keep_paging_through_old_posts(self):
        self.reddit.on(('search', PHRASE, 'top', None), page('old1', after='t3_old1', created=JUNE_10 - 99 * DAY))
        self.reddit.on(('search', PHRASE, 'top', 't3_old1'), page('in2', created=JUNE_10))
        result = self.search(sorts=('top',), window=resolve_window('2026-06-06', '', 0), pages=3)
        self.assertEqual(sorted(result.posts), ['in2'])

    def test_posts_outside_the_window_are_left_out_for_both_queries(self):
        self.reddit.on(('search', PHRASE, 'new', None), page('old', created=JUNE_10 - 400 * DAY))
        self.reddit.on(('search', WORDS, 'new', None), page('old2', created=JUNE_10 - 400 * DAY))
        result = self.search(window=resolve_window('2026-06-01', '', 0))
        self.assertEqual((result.posts, result.outside_window), ({}, 2))

    def test_a_failing_order_is_reported_and_the_others_still_run(self):
        self.reddit.on(('search', PHRASE, 'new', None), TIMEOUT)
        self.reddit.on(('search', PHRASE, 'top', None), page('t1'))
        result = self.search(sorts=('new', 'top'))
        self.assertEqual(sorted(result.posts), ['t1'])
        self.assertFalse(result.complete)
        self.assertEqual(result.failed, ['new: page error: Timeout 30000ms exceeded.'])

    def test_a_failing_phrase_search_still_tries_the_words_and_is_reported(self):
        self.reddit.on(('search', PHRASE, 'new', None), TIMEOUT)
        self.reddit.on(('search', WORDS, 'new', None), page('w1'))
        result = self.search()
        self.assertEqual(sorted(result.posts), ['w1'])
        self.assertFalse(result.complete, 'the phrase search broke off: the search is incomplete')

    def test_odd_results_are_skipped(self):
        self.reddit.on(('search', PHRASE, 'new', None),
                       ok(listing([None, {'kind': 't5', 'data': {'id': 'sub'}}, post_child('BAD ID'), post_child('ok1')])))
        self.assertEqual(sorted(self.search().posts), ['ok1'])

    def test_progress_is_reported_per_page(self):
        self.reddit.on(('search', PHRASE, 'new', None), page('a1'))
        self.search(pages=4)
        self.assertIn(('stage', 'search', 8), self.reporter.events, '4 pages for the phrase, 4 for the words')
        self.assertIn(('progress', 1, 8, None), self.reporter.events)


if __name__ == '__main__':
    unittest.main()
