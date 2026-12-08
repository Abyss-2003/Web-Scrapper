"""collectors/reddit/posts.py and settings.py: post records from Reddit's JSON, merging, CSV round trips, the
date window, search queries and every validation message. Pure functions, no browser."""

import unittest

from collectors.common.window import resolve_window
from pathlib import Path

from collectors.reddit.posts import (POST_FIELDS, by_comments, clean_text, in_window, merge_post, permalink_url,
                                     post_from_listing, post_from_row, post_to_row, removal_of)
from collectors.reddit.settings import MAX_PAGES, Settings, parse_sorts, search_queries, search_words
from tests.reddit_fakes import post_child


class FromListingTests(unittest.TestCase):
    def test_a_full_post(self):
        post = post_from_listing(post_child('abc12', title='  NEET\n paper   leak ', comments=6, score=16,
                                            selftext='line one\r\n\r\nline two\t end', is_self=True, link_flair_text='News'),
                                 keyword='#NEETPaperLeak', query='"NEET paper leak"', collected_at='2026-11-28T10:00:00Z')
        self.assertEqual(post['post_id'], 'abc12')
        self.assertEqual(post['title'], 'NEET paper leak')
        self.assertEqual((post['score'], post['num_comments']), (16, 6))
        self.assertEqual(post['post_url'], 'https://www.reddit.com/r/india/comments/abc12/a_post/')
        self.assertEqual(post['subreddit'], 'r/india')
        self.assertEqual(post['posted_at'], '2026-11-26 13:33:20')
        self.assertEqual(post['created_unix'], 1795700000)
        self.assertEqual(post['text'], 'line one\n\nline two  end')
        self.assertEqual((post['link_url'], post['is_self'], post['flair']), ('', True, 'News'))
        self.assertEqual((post['keyword'], post['search_query']), ('#NEETPaperLeak', '"NEET paper leak"'))
        self.assertEqual(set(post), set(POST_FIELDS))

    def test_link_posts_keep_their_target(self):
        post = post_from_listing(post_child('l1', is_self=False, url='https://news.example/a',
                                            url_overridden_by_dest='https://news.example/b'))
        self.assertEqual(post['link_url'], 'https://news.example/b')

    def test_things_that_are_not_posts_are_ignored(self):
        for child in (None, 'x', {}, {'kind': 't1', 'data': {'id': 'c1'}}, {'kind': 't3'}, {'kind': 't3', 'data': 'x'},
                      post_child(''), post_child('BAD ID!'), post_child('a' * 21), post_child(None)):
            self.assertIsNone(post_from_listing(child), child)
        self.assertEqual(post_from_listing(post_child('ABC9'))['post_id'], 'abc9', 'ids are lower-case')
        self.assertEqual(post_from_listing(post_child('1y1uj4fq2k8m0'))['post_id'], '1y1uj4fq2k8m0', 'long ids are fine')

    def test_missing_and_unreadable_values(self):
        post = post_from_listing({'kind': 't3', 'data': {'id': 'z1', 'created_utc': 'soon', 'score': None,
                                                         'num_comments': -4, 'upvote_ratio': 'NaN', 'subreddit': 'test'}})
        self.assertEqual((post['created_unix'], post['posted_at'], post['score'], post['num_comments']), (0, '', 0, 0))
        self.assertEqual(post['upvote_ratio'], 0.0)
        self.assertEqual(post['subreddit'], 'r/test', 'built from the bare name when the prefixed one is missing')
        self.assertEqual(post['post_url'], 'https://www.reddit.com/comments/z1/', 'no permalink: a link that still works')

    def test_removed_posts_say_why(self):
        self.assertEqual(removal_of({'removed_by_category': 'moderator'}), 'moderator')
        self.assertEqual(removal_of({'selftext': ' [removed]\n'}), 'removed')
        self.assertEqual(removal_of({'selftext': '[deleted]'}), 'deleted')
        self.assertEqual(removal_of({'selftext': 'removed by me'}), '')

    def test_text_cleaning_keeps_paragraphs_and_hindi(self):
        self.assertEqual(clean_text('नीट​ पेपर\r\nलीक‍'), 'नीट पेपर\nलीक‍')
        self.assertEqual(clean_text(None), '')
        self.assertEqual(clean_text('  \n  '), '')
        self.assertEqual(permalink_url('https://old.reddit.com/x'), 'https://old.reddit.com/x')
        self.assertEqual(permalink_url('weird', 'fallback'), 'fallback')


class MergeAndRowTests(unittest.TestCase):
    def test_newer_numbers_win_text_is_never_blanked_queries_accumulate(self):
        old = post_from_listing(post_child('m1', comments=3, score=5, selftext='body'), query='"a b"',
                                collected_at='2026-11-28T10:00:00Z')
        new = post_from_listing(post_child('m1', comments=9, score=0, selftext='', removed_by_category='deleted'),
                                query='a b', collected_at='2026-11-28T09:00:00Z')
        merge_post(old, new)
        self.assertEqual((old['num_comments'], old['score'], old['removed']), (9, 0, 'deleted'))
        self.assertEqual(old['text'], 'body')
        self.assertEqual(old['search_query'], '"a b" | a b')
        self.assertEqual(old['collected_at_utc'], '2026-11-28T09:00:00Z', 'the earliest collection time')
        merge_post(old, {**new, 'search_query': '"a b"'})
        self.assertEqual(old['search_query'], '"a b" | a b', 'no repeats')

    def test_csv_round_trip(self):
        post = post_from_listing(post_child('r1', over_18=True, is_self=False, url='https://x', upvote_ratio=0.75))
        row = post_to_row(post)
        self.assertEqual((row['over_18'], row['is_self']), ('true', 'false'))
        text_row = {key: str(value) for key, value in row.items()}
        self.assertEqual(post_from_row(text_row), post)

    def test_rows_without_a_usable_id_are_skipped(self):
        self.assertIsNone(post_from_row({'post_id': ''}))
        self.assertIsNone(post_from_row({'post_id': 'no spaces!'}))
        partial = post_from_row({'post_id': 'R2', 'num_comments': '-3', 'score': '', 'over_18': 'TRUE'})
        self.assertEqual((partial['post_id'], partial['num_comments'], partial['score'], partial['over_18']), ('r2', 0, 0, True))

    def test_order_most_discussed_then_newest(self):
        posts = [post_from_listing(post_child(pid, comments=c, created=t))
                 for pid, c, t in (('a1', 5, 1795700000), ('b1', 50, 1795600000), ('c1', 5, 1795800000))]
        self.assertEqual([post['post_id'] for post in by_comments(posts)], ['b1', 'c1', 'a1'])

    def test_window(self):
        post = {'created_unix': 1000}
        self.assertTrue(in_window(post, 0, 0))
        self.assertTrue(in_window(post, 1000, 1000), 'both ends are inclusive')
        self.assertFalse(in_window(post, 1001, 0))
        self.assertFalse(in_window(post, 0, 999))
        self.assertTrue(in_window({'created_unix': 0}, 5000, 6000), 'a post without a time is kept')


class QueryTests(unittest.TestCase):
    def test_words_and_queries(self):
        self.assertEqual(search_words('#NEETPaperLeak'), 'NEETPaperLeak')
        self.assertEqual(search_words(' #NEET#protest @nta_official "leak"​ '), 'NEET protest nta_official leak')
        self.assertEqual(search_queries('NEET'), ['NEET'])
        self.assertEqual(search_queries('NEET  paper leak'), ['"NEET paper leak"', 'NEET paper leak'])
        self.assertEqual(search_queries('नीट पेपर'), ['"नीट पेपर"', 'नीट पेपर'])
        for empty in ('', '#', ' @ " ', '​'):
            self.assertEqual(search_queries(empty), [])

    def test_sorts(self):
        self.assertEqual(parse_sorts('New, top ,new;comments'), ('new', 'top', 'comments'))
        self.assertEqual(parse_sorts(''), ())
        self.assertEqual(parse_sorts(None), ())


class SettingsTests(unittest.TestCase):
    base = dict(topic='neet', output_dir=Path('o'))

    def test_defaults_are_valid(self):
        settings = Settings(**self.base)
        self.assertEqual(settings.problems(), [])
        self.assertEqual((settings.pages, settings.comments_limit, settings.sorts, settings.time_filter),
                         (3, 0, ('new',), 'auto'))
        self.assertEqual((settings.window.start, settings.window.end), (0, 0), 'no date limit unless one is given')
        self.assertEqual(settings.search_time_filter(), 'all')
        self.assertEqual((settings.comment_mode_label, settings.window_label), ('all of them', 'any date'))
        self.assertEqual(MAX_PAGES, 10)

    def test_every_invalid_combination_is_explained(self):
        cases = [
            (dict(topic=''), '--topic is required'),
            (dict(topic='# @'), 'nothing left to search'),
            (dict(pages=0), '--pages must be 1 or more'),
            (dict(comments_limit=-1), '--comments-limit cannot be negative'),
            (dict(sorts=()), '--sort needs at least one'),
            (dict(sorts=('new', 'best')), 'not best'),
            (dict(time_filter='decade'), '--time must be one of'),
            (dict(comments_only=True, collect_comments=False), 'contradict'),
            (dict(browser_channel='firefox'), 'The browser must be one of'),
        ]
        for change, message in cases:
            problems = Settings(**{**self.base, **change}).problems()
            self.assertTrue(any(message in problem for problem in problems), (change, problems))

    def test_login_only_and_comments_only_need_no_searchable_topic(self):
        self.assertEqual(Settings(topic='', output_dir=Path('o'), login_only=True).problems(), [])
        self.assertEqual(Settings(topic='#', output_dir=Path('o'), comments_only=True).problems(), [])

    def test_date_window_in_any_readable_format(self):
        settings = Settings(**self.base, window=resolve_window('June 6, 2026', '2026-06-06'))
        self.assertEqual(settings.window.end - settings.window.start, 86399, 'one whole day, both ends included')
        self.assertEqual(settings.window_label, '06 Jun 2026 00:00 to 06 Jun 2026 23:59 IST')
        self.assertEqual(Settings(**self.base, window=resolve_window('', '2026-06-06', 0)).window_label,
                         'up to 06 Jun 2026 23:59 IST')
        for bad, message in (("yesterday", "Could not read the date 'yesterday'"),):
            with self.assertRaisesRegex(ValueError, message):
                resolve_window(bad)
        with self.assertRaisesRegex(ValueError, 'is after the end date'):
            resolve_window('2026-07-25', '2026-06-06')

    def test_the_search_window_follows_the_dates(self):
        now = resolve_window('2026-06-01', '2026-06-20').end   # any fixed moment
        for days, expected in ((0.5, 'day'), (2, 'week'), (20, 'month'), (200, 'year'), (900, 'all')):
            window = resolve_window('', '', 0)
            window = type(window)(start=int(now - days * 86400), end=now)
            self.assertEqual(Settings(**self.base, window=window).search_time_filter(now), expected, days)
        self.assertEqual(Settings(**self.base, time_filter='month').search_time_filter(now), 'month', 'as set')

    def test_labels(self):
        self.assertEqual(Settings(**self.base, comments_limit=1500).comment_mode_label, 'up to 1,500 per post')
        self.assertEqual(Settings(**self.base, collect_comments=False).comment_mode_label, 'off')


if __name__ == '__main__':
    unittest.main()
