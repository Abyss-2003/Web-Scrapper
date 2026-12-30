"""collectors/reddit/comments.py and store.py: comment rows, the walk through Reddit's comment tree, and the fetcher
against a fake Reddit: deep threads, "load more comments" that did not load, limits, resume, refetching grown threads,
unavailable and hidden posts, retries, locked files and stop requests. (Clicking "load more comments" in a real page
is tested in test_reddit_browser.py.)"""

from pathlib import Path
import tempfile
import unittest
from unittest import mock

from collectors.common import csvio
from collectors.common.runtime import StopRequested
from collectors.reddit.comments import COMMENT_FIELDS, CommentFetcher, comment_row, should_refetch, walk
from collectors.reddit.posts import post_from_listing
from collectors.reddit.store import CommentStore, PostsFile
from tests.reddit_fakes import (AGE_GATE, NOT_FOUND, PRIVATE, TIMEOUT, FakeReddit, FakeSession, comment, comment_page,
                                continue_thread, make_client, make_progress, more, ok, post_child, serve)


def temp_dir():
    return Path(tempfile.mkdtemp(prefix='reddit_comments_'))


def post(post_id='p1', comments=5, **extra):
    return post_from_listing(post_child(post_id, comments=comments, **extra))


class RowTests(unittest.TestCase):
    def test_a_reply(self):
        data = comment('c2', body='=1+1 nice\r\nsecond line', parent='t1_c1', author='me', score=-3,
                       edited=1795700500.0, distinguished='moderator', stickied=True, is_submitter=True)['data']
        row = comment_row(data, post(), depth=1, collected_at='2026-11-28T10:00:00Z')
        self.assertEqual(set(row), set(COMMENT_FIELDS))
        self.assertEqual((row['comment_id'], row['parent_comment_id'], row['post_id'], row['depth']), ('c2', 'c1', 'p1', 2))
        self.assertEqual(row['comment'], '=1+1 nice\nsecond line')
        self.assertEqual((row['author'], row['score'], row['distinguished'], row['stickied'], row['is_submitter']),
                         ('me', -3, 'moderator', True, True))
        self.assertEqual(row['edited_at'], '2026-11-26 13:41:40')
        self.assertEqual(row['comment_url'], 'https://www.reddit.com/r/india/comments/p1/a_post/c2/')
        self.assertEqual((row['post_url'], row['subreddit']), ('https://www.reddit.com/r/india/comments/p1/a_post/', 'r/india'))

    def test_a_top_level_comment_without_permalink_time_or_score(self):
        data = {'id': 'C9', 'parent_id': 't3_p1', 'body': None, 'edited': False, 'created_utc': None, 'score': None}
        row = comment_row(data, post(), depth=0)
        self.assertEqual((row['comment_id'], row['parent_comment_id'], row['depth'], row['comment']), ('c9', '', 1, ''))
        self.assertEqual((row['created_at'], row['created_unix'], row['edited_at'], row['score']), ('', 0, '', ''),
                         'a hidden score stays empty, not 0')
        self.assertEqual(row['comment_url'], 'https://www.reddit.com/r/india/comments/p1/a_post/c9/')

    def test_images_and_gifs_are_kept_as_media(self):
        row = comment_row(comment('g1', body='', media=['https://giphy.com/gifs/abc', ''])['data'], post())
        self.assertEqual((row['comment'], row['media']), ('', '["https://giphy.com/gifs/abc"]'))
        self.assertEqual(comment_row(comment('g2', media='not a list')['data'], post())['media'], '')
        self.assertEqual(comment_row(comment('g3')['data'], post())['media'], '')

    def test_todays_13_character_ids_are_kept(self):
        row = comment_row(comment('19skhjk8z09uo')['data'], post())
        self.assertEqual(row['comment_id'], '19skhjk8z09uo')

    def test_deleted_comments_are_kept_as_reddit_shows_them(self):
        row = comment_row(comment('d1', body='[deleted]', author='[deleted]')['data'], post())
        self.assertEqual((row['comment'], row['author']), ('[deleted]', '[deleted]'))


class WalkTests(unittest.TestCase):
    def test_depth_first_with_stubs(self):
        tree = [
            comment('a', replies=[comment('a1', parent='t1_a', replies=[comment('a1x', parent='t1_a1')]),
                                  more(['a2', 'a3'], parent='t1_a')]),
            comment('b', replies=[continue_thread('b')]),
            more(['c', 'd']),
        ]
        comments, more_ids, threads = walk(tree)
        self.assertEqual([(data['id'], depth) for data, depth in comments], [('a', 0), ('a1', 1), ('a1x', 2), ('b', 0)])
        self.assertEqual(more_ids, ['a2', 'a3', 'c', 'd'])
        self.assertEqual(threads, ['b'])

    def test_odd_things_are_skipped(self):
        comments, more_ids, threads = walk([None, 'x', {'kind': 't1'}, {'kind': 't1', 'data': 'x'}, {'kind': 'more', 'data': {}},
                                            {'kind': 'more', 'data': {'children': [' ', None, 'E1'], 'parent_id': 't3_p'}},
                                            {'kind': 'more', 'data': {'children': [], 'parent_id': 't3_p1'}},
                                            {'kind': 'Listing', 'data': {}}, comment('ok', replies=[])])
        self.assertEqual([data['id'] for data, _ in comments], ['ok'])
        self.assertEqual((more_ids, threads), (['none', 'e1'], []))
        self.assertEqual(walk(None), ([], [], []))

    def test_a_thread_page_gives_replies_their_true_depth(self):
        depths = {}
        walk([comment('a', replies=[comment('b', parent='t1_a', replies=[continue_thread('b')])])], depths)
        self.assertEqual(depths, {'a': 0, 'b': 1})
        # b's own page shows b at the top (its parent read as the post) and its reply under it
        thread = [comment('b', parent='t3_p1', replies=[comment('c', parent='t1_b')])]
        comments, _, _ = walk(thread, depths)
        self.assertEqual([(data['id'], depth) for data, depth in comments], [('b', 0), ('c', 2)])
        self.assertEqual(depths['b'], 1, 'a depth once known is kept')

    def test_reddits_own_depth_is_used_when_the_parent_is_unknown(self):
        comments, _, _ = walk([comment('z', parent='t1_unknown', depth=4), comment('w', parent='t1_unknown2', depth=True)])
        self.assertEqual([(data['id'], depth) for data, depth in comments], [('z', 4), ('w', 0)])


class RefetchTests(unittest.TestCase):
    def test_only_clearly_grown_finished_posts(self):
        done = {'status': 'done', 'post_shows': 100}
        self.assertFalse(should_refetch({'num_comments': 109}, done))
        self.assertTrue(should_refetch({'num_comments': 110}, done))
        self.assertFalse(should_refetch({'num_comments': 14}, {'status': 'done', 'post_shows': 5}))
        self.assertTrue(should_refetch({'num_comments': 15}, {'status': 'done', 'post_shows': 5}))
        self.assertTrue(should_refetch({'num_comments': 1200}, {'status': 'done', 'post_shows': 1000}))
        self.assertFalse(should_refetch({'num_comments': 1099}, {'status': 'done', 'post_shows': 1000}))
        self.assertFalse(should_refetch({'num_comments': 999}, {'status': 'unavailable'}))
        self.assertFalse(should_refetch({'num_comments': 999}, {}))


class StoreTests(unittest.TestCase):
    def test_header_resume_and_old_columns(self):
        folder = temp_dir()
        store = CommentStore(folder)
        self.assertEqual(csvio.read_header(folder / 'comments.csv'), COMMENT_FIELDS + ['csv_escaped_fields'])
        row = comment_row(comment('c1', body='@mod hi')['data'], post())
        self.assertEqual((store.save([row, dict(row)]), store.save([row])), (1, 0))
        self.assertEqual(CommentStore(folder).seen_ids, {'c1'})
        self.assertEqual(csvio.read_rows(folder / 'comments.csv')[0]['comment'], '@mod hi', 'escaping is undone')
        old = temp_dir()   # the original collector's two-column file
        csvio.write_rows(old / 'comments.csv', ['post_url', 'comment', 'comment_id'], [{'post_url': 'u', 'comment': 'x', 'comment_id': 'z1'}])
        again = CommentStore(old)
        self.assertEqual(again.seen_ids, {'z1'})
        self.assertEqual(csvio.read_header(old / 'comments.csv'), COMMENT_FIELDS + ['csv_escaped_fields'])

    def test_posts_file_round_trip_skips_rows_without_ids(self):
        folder = temp_dir()
        files = PostsFile(folder)
        records = {pid: post(pid, comments=n) for pid, n in (('a1', 1), ('b2', 30))}
        files.save(records)
        self.assertEqual([row['post_id'] for row in csvio.read_rows(folder / 'posts.csv')], ['b2', 'a1'])
        self.assertEqual(files.load(), records)
        csvio.append_rows(folder / 'posts.csv', files.fields, [{'post_id': ''}, {'post_id': 'a1', 'title': 'dupe'}])
        self.assertEqual(files.load()['a1']['title'], 'A post', 'the first row of an id wins')


class FetcherTests(unittest.TestCase):
    def setUp(self):
        self.folder = temp_dir()
        self.store = CommentStore(self.folder)
        self.reddit = FakeReddit()
        self.progress, self.clock, self.reporter = make_progress()
        self.post = post('p1', comments=8)

    def fetcher(self, limit=0, retries=1, **client_options):
        client = make_client(self.reddit, FakeSession(), self.progress, **client_options)
        return CommentFetcher(client, self.store, self.progress, self.progress.log, limit=limit, retries=retries,
                              retry_delay=60)

    def fetch(self, posts=None, **options):
        with serve(self.reddit):
            return self.fetcher(**options).fetch(posts if posts is not None else [self.post])

    def saved(self):
        return {row['comment_id']: row for row in csvio.read_rows(self.folder / 'comments.csv')}

    def deep_thread(self):
        """A post page (its "load more comments" already clicked) with two reply chains continued on their own pages."""
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1', comments=200, selftext='the post body'), [
            comment('a', replies=[comment('a1', parent='t1_a', replies=[continue_thread('a1')])]),
            comment('b', replies=[continue_thread('b')]),
            comment('m1'), comment('m2')]))
        self.reddit.on(('thread', 'p1', 'a1'), comment_page(post_child('p1'), [
            comment('a1', parent='t3_p1', replies=[comment('deep', parent='t1_a1', replies=[comment('deeper', parent='t1_deep')])])]))
        self.reddit.on(('thread', 'p1', 'b'), comment_page(post_child('p1'), [
            comment('b', parent='t3_p1', replies=[comment('b1', parent='t1_b')])]))

    def test_every_comment_including_deep_threads(self):
        self.deep_thread()
        report = self.fetch()
        rows = self.saved()
        self.assertEqual(set(rows), {'a', 'a1', 'deep', 'deeper', 'b', 'b1', 'm1', 'm2'})
        self.assertEqual([rows[cid]['depth'] for cid in ('a', 'a1', 'deep', 'deeper', 'b1')], ['1', '2', '3', '4', '2'])
        self.assertEqual((rows['deep']['parent_comment_id'], rows['a1']['parent_comment_id']), ('a1', 'a'))
        self.assertEqual((report.finished, report.incomplete, report.new_comments), (['p1'], [], 8))
        self.assertEqual(self.reddit.requests, [('comments', 'p1'), ('thread', 'p1', 'a1'), ('thread', 'p1', 'b')])
        self.assertEqual(self.reddit.expand_limits, [0, 0, 0], '"load more comments" is opened in every page')
        self.assertEqual(self.store.details('p1')['post_shows'], 200, 'the comment page refreshed the post count')
        self.assertEqual((self.post['num_comments'], self.post['text']), (200, 'the post body'))
        progress = [event for event in self.reporter.events if event[0] == 'progress']
        self.assertEqual(progress[-1][1:], (1, 1, 8))

    def test_the_comment_page_is_found_by_the_posts_own_address(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1'), [comment('a')]))
        self.fetch()
        self.assertEqual(self.reddit.urls[0], 'https://old.reddit.com/r/india/comments/p1/a_post/?limit=500&sort=confidence')

    def test_limit_stops_loading_and_counts_as_done(self):
        self.deep_thread()
        report = self.fetch(limit=3)
        self.assertEqual(len(self.saved()), 3)
        self.assertEqual(report.finished, ['p1'])
        self.assertEqual(self.reddit.count('thread'), 0, 'no further pages once the limit is reached')
        self.assertEqual(self.reddit.expand_limits, [3])

    def test_load_more_that_did_not_load_leaves_the_post_unfinished_and_a_rerun_completes_it(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1'), [comment('a'), more(['b', 'c'])]))
        report = self.fetch(retries=0)
        self.assertEqual((report.incomplete, sorted(self.saved())), (['p1'], ['a']))
        self.assertIsNone(self.store.state.status('p1'))
        self.assertIn('2 comments behind "load more comments" did not load', self.progress.log.output.getvalue())
        self.reddit.routes[('comments', 'p1')] = [comment_page(post_child('p1'), [comment('a'), comment('b'), comment('c')])]
        self.store = CommentStore(self.folder)
        report = self.fetch()
        self.assertEqual((report.finished, sorted(self.saved()), report.new_comments), (['p1'], ['a', 'b', 'c'], 2))

    def test_a_limit_reached_before_the_leftover_stubs_still_counts_as_done(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1'), [comment('a'), comment('b'), more(['c'])]))
        self.assertEqual(self.fetch(limit=2).finished, ['p1'])

    def test_finished_posts_are_skipped_on_the_next_run_and_nothing_is_saved_twice(self):
        self.deep_thread()
        self.fetch()
        before = len(self.saved())
        self.store = CommentStore(self.folder)
        report = self.fetch()
        self.assertEqual((report.already_done, report.planned, len(self.saved())), (1, 0, before))

    def test_a_grown_thread_is_fetched_again_for_its_new_comments(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1', comments=2), [comment('a'), comment('b')]))
        self.fetch()
        self.reddit.routes.clear()
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1', comments=40), [comment('a'), comment('b'), comment('c')]))
        report = self.fetch([post('p1', comments=40)])
        self.assertEqual((report.refetched, report.new_comments), (1, 1))
        self.assertEqual(set(self.saved()), {'a', 'b', 'c'})
        self.assertEqual(self.store.details('p1')['post_shows'], 40)

    def test_zero_comment_posts_are_skipped_without_a_request(self):
        report = self.fetch([post('z1', comments=0)])
        self.assertEqual((report.zero_comments, report.planned, self.reddit.requests), (1, 0, []))
        self.assertIsNone(self.store.state.status('z1'), 'rechecked when Reddit later shows comments')

    def test_deleted_or_private_posts_are_recorded_and_never_retried(self):
        self.reddit.on(('comments', 'p1'), PRIVATE)
        report = self.fetch()
        self.assertEqual(report.unavailable, ['p1'])
        self.assertEqual(self.store.state.status('p1'), 'unavailable')
        self.store = CommentStore(self.folder)
        self.assertEqual(self.fetch().already_done, 1)
        self.assertEqual(self.reddit.count('comments'), 1)

    def test_posts_behind_a_gate_are_skipped_but_not_recorded(self):
        self.reddit.on(('comments', 'p1'), AGE_GATE)
        report = self.fetch()
        self.assertEqual((report.restricted, report.unavailable, report.incomplete), (['p1'], [], []))
        self.assertIsNone(self.store.state.status('p1'), 'a run with a suitable account later still collects it')

    def test_a_failed_post_gets_a_later_round(self):
        self.reddit.on(('comments', 'p1'), TIMEOUT, TIMEOUT, comment_page(post_child('p1'), [comment('a')]))
        report = self.fetch(max_errors=2)
        self.assertEqual((report.finished, report.incomplete), (['p1'], []))
        waits = [event[1] for event in self.reporter.events if event[0] == 'waiting']
        self.assertIn(60, waits, 'the retry round waits')

    def test_a_thread_page_that_fails_leaves_the_post_unfinished_but_keeps_what_was_saved(self):
        self.deep_thread()
        self.reddit.routes[('thread', 'p1', 'a1')] = [TIMEOUT]
        report = self.fetch(max_errors=1, retries=0)
        self.assertEqual(report.incomplete, ['p1'])
        self.assertTrue({'a', 'a1', 'b', 'm1'} <= set(self.saved()))
        log = self.progress.log.output.getvalue()
        self.assertIn('[INCOMPLETE]', log)
        self.assertIn('reply thread a1 of p1 could not be loaded', log)

    def test_thread_pages_that_vanished_are_skipped(self):
        self.deep_thread()
        self.reddit.routes[('thread', 'p1', 'a1')] = [NOT_FOUND]
        self.assertEqual(self.fetch().finished, ['p1'])

    def test_repeating_thread_stubs_cannot_loop_forever(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1'), [comment('a', replies=[continue_thread('a')])]))
        self.reddit.on(('thread', 'p1', 'a'), comment_page(post_child('p1'), [comment('a', parent='t3_p1', replies=[continue_thread('a')])]))
        self.assertEqual(self.fetch().finished, ['p1'])
        self.assertEqual(self.reddit.count('thread'), 1)

    def test_unexpected_page_shapes_are_reported_not_fatal(self):
        self.reddit.on(('comments', 'p1'), ok({'kind': 'Listing'}))
        report = self.fetch(retries=0)
        self.assertEqual(report.incomplete, ['p1'])
        self.assertIn('could not read the comment page', self.progress.log.output.getvalue())

    def test_a_locked_file_leaves_the_post_unfinished(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1'), [comment('a')]))
        with mock.patch.object(self.store, 'save', return_value=None):
            report = self.fetch(retries=0)
        self.assertEqual(report.incomplete, ['p1'])
        self.assertIsNone(self.store.state.status('p1'))
        self.assertIn('comments.csv could not be written', self.progress.log.output.getvalue())

    def test_an_unwritable_state_file_is_retried_at_the_end(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1'), [comment('a')]))
        with mock.patch.object(self.store.state, 'save', return_value=False):
            report = self.fetch()
        self.assertEqual(report.finished, ['p1'])
        self.assertIn('still cannot be written', self.progress.log.output.getvalue())

    def test_stop_request_mid_post_keeps_saved_rows_and_does_not_mark_done(self):
        self.deep_thread()
        progress, clock, reporter = make_progress()
        reporter.should_stop = lambda: len(self.reddit.requests) >= 2   # the pipeline asks after the 2nd page
        client = make_client(self.reddit, FakeSession(), progress)
        fetcher = CommentFetcher(client, self.store, progress, progress.log)
        with serve(self.reddit), self.assertRaises(StopRequested):
            fetcher.fetch([self.post])
        self.assertTrue(self.saved())
        self.assertIsNone(self.store.state.status('p1'))

    def test_fetch_now_takes_each_post_once_and_the_closing_pass_only_what_is_left(self):
        for pid in ('n1', 'n2'):
            self.reddit.on(('comments', pid), comment_page(post_child(pid), [comment(f'{pid}c')]))
        self.reddit.on(('comments', 'n3'), TIMEOUT, comment_page(post_child('n3'), [comment('n3c')]))
        with serve(self.reddit):
            fetcher = self.fetcher(max_errors=1)
            self.assertEqual(fetcher.fetch_now([post('n1'), post('n2')]), 2)
            self.assertEqual(fetcher.fetch_now([post('n3'), post('n1')]), 0, 'n3 failed; n1 is not fetched twice')
            self.assertEqual(self.reddit.requests, [('comments', 'n1'), ('comments', 'n2'), ('comments', 'n3')])
            report = fetcher.fetch([post('n1'), post('n2'), post('n3'), post('z0', comments=0)])
        self.assertEqual(self.reddit.requests[-1], ('comments', 'n3'), 'the closing pass retries only n3')
        self.assertEqual(self.reddit.count('comments'), 4)
        self.assertEqual((sorted(report.finished), report.incomplete, report.already_done, report.zero_comments),
                         (['n1', 'n2', 'n3'], [], 0, 1))
        self.assertEqual(report.new_comments, 3)
        log = self.progress.log.output.getvalue()
        self.assertIn('Fetching comments for 1 posts', log)
        self.assertIn('2 handled during the search', log)

    def test_while_interleaved_progress_moves_only_the_comment_total(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1'), [comment('a'), comment('b')]))
        with serve(self.reddit):
            self.fetcher().fetch_now([self.post])
        self.assertEqual([event for event in self.reporter.events if event[0] == 'stage'], [], 'the search keeps its stage')
        self.assertEqual([event for event in self.reporter.events if event[0] == 'progress'][-1], ('progress', None, None, 2))

    def test_hidden_posts_are_not_asked_for_again_in_the_closing_pass(self):
        self.reddit.on(('comments', 'p1'), AGE_GATE)
        with serve(self.reddit):
            fetcher = self.fetcher()
            fetcher.fetch_now([self.post])
            report = fetcher.fetch([self.post])
        self.assertEqual((self.reddit.count('comments'), report.restricted), (1, ['p1']))
        self.assertIn('No comments left to fetch', self.progress.log.output.getvalue())

    def test_posts_finished_in_an_earlier_run_are_skipped_by_fetch_now(self):
        self.store.mark_done('p1', captured=3, post_shows=8)
        with serve(self.reddit):
            fetcher = self.fetcher()
            self.assertEqual(fetcher.fetch_now([self.post]), 0)
            report = fetcher.fetch([self.post])
        self.assertEqual((self.reddit.requests, report.already_done), ([], 1))

    def test_many_posts_with_progress(self):
        for pid in ('q1', 'q2', 'q3'):
            self.reddit.on(('comments', pid), comment_page(post_child(pid), [comment(f'{pid}c')]))
        posts = [post('q1', comments=1), post('q2', comments=0), post('q3', comments=9)]
        report = self.fetch(posts)
        self.assertEqual((report.planned, report.zero_comments, report.finished), (2, 1, ['q1', 'q3']))
        self.assertEqual([key[1] for key in self.reddit.requests], ['q1', 'q3'], 'in the order given (the CLI sorts)')
        stage = [event for event in self.reporter.events if event[0] == 'stage']
        self.assertEqual(stage[-1], ('stage', 'comments', 2))

    def test_filter_noise_skips_deleted_and_bots_but_keeps_human_replies(self):
        self.reddit.on(('comments', 'p1'), comment_page(post_child('p1', comments=5), [
            comment('bot1', author='AutoModerator', body='Please read rules'),
            comment('del1', author='[deleted]', body='[deleted]',
                    replies=[comment('hum1', parent='t1_del1', author='alice', body='Real reply')]),
            comment('rem1', author='[deleted]', body='[removed]'),
            comment('hum2', author='bob', body='Another real comment'),
        ]))
        with serve(self.reddit):
            fetcher = self.fetcher(limit=2)
            fetcher.filter_noise = True
            report = fetcher.fetch([self.post])
        self.assertEqual(report.finished, ['p1'])
        self.assertEqual(sorted(self.saved()), ['hum1', 'hum2'])

    def test_long_headline_adds_condensed_reddit_query(self):
        from collectors.reddit.settings import search_queries
        queries = search_queries(
            "Winter Session of Parliament Day 5 LIVE: Govt labels people 'dimagi Naxal', says Rahul Gandhi"
        )
        self.assertEqual(len(queries), 3)
        self.assertEqual(queries[2], 'Winter Session Rahul Gandhi')


if __name__ == '__main__':
    unittest.main()
