"""collectors/instagram/comments.py and store.py: the comment fetcher and the files it keeps (fake Instagram API)."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from collectors.common import csvio
from collectors.common.runtime import StopRequested
from collectors.instagram import comments as comments_module
from collectors.instagram.api import InstagramBlockedError
from collectors.instagram.comments import (COMMENT_FIELDS, PARALLEL_POSTS, CommentBuffer, CommentFetcher, CommentStream,
                                           comment_row, next_page_query)
from collectors.instagram.store import CommentStore, PostsFile
from tests.ig_fakes import (TIMEOUT, FakeInstagram, FakeSession, comment, fake_client, failure, make_progress, page,
                            post, quiet_logger)


def temp_dir():
    return Path(tempfile.mkdtemp(prefix='ig_comments_'))


class RowTests(unittest.TestCase):
    def test_top_level_comment(self):
        row = comment_row(comment('17900', 'line one\nline two', username='fan', likes=4, replies=2), 'Df1-VeCPfcS', '371',
                          collected_at='2026-11-27T12:00:00Z')
        self.assertEqual(row['comment_id'], '17900')
        self.assertEqual((row['parent_comment_id'], row['depth']), ('', 1))
        self.assertEqual((row['username'], row['user_id'], row['likes'], row['reply_count']), ('fan', '900', 4, 2))
        self.assertEqual(row['text'], 'line one line two')
        self.assertEqual((row['date_utc'], row['timestamp_unix']), ('2026-11-26 13:33:20', 1795700000))
        self.assertEqual(row['post_url'], 'https://www.instagram.com/p/Df1-VeCPfcS/')
        self.assertEqual(row['comment_url'], 'https://www.instagram.com/p/Df1-VeCPfcS/c/17900/')
        self.assertEqual(row['collected_at_utc'], '2026-11-27T12:00:00Z')
        self.assertEqual(set(row), set(COMMENT_FIELDS))

    def test_reply_and_odd_values(self):
        row = comment_row({'id': 5, 'parent_comment_id': 17900, 'text': None, 'created_at_utc': 'soon', 'user': 'x',
                           'comment_like_count': -3}, 'Df1-VeCPfcS', '371')
        self.assertEqual((row['comment_id'], row['parent_comment_id'], row['depth']), ('5', '17900', 2))
        self.assertEqual(row['comment_url'], 'https://www.instagram.com/p/Df1-VeCPfcS/c/17900/r/5/')
        self.assertEqual((row['text'], row['username'], row['date_utc'], row['likes']), ('', '', '', 0))
        self.assertEqual(comment_row({}, 'X', '1')['comment_url'], '', 'no id, no link')

    def test_cursors(self):
        used = set()
        self.assertEqual(next_page_query({'next_min_id': '{"a": 1}'}, used), 'min_id=%7B%22a%22%3A%201%7D')
        self.assertIsNone(next_page_query({'next_min_id': '{"a": 1}'}, used), 'a repeated cursor ends the post')
        self.assertEqual(next_page_query({'next_max_id': 'm2'}, set()), 'max_id=m2')
        self.assertIsNone(next_page_query({}, set()))


class BufferAndStreamTests(unittest.TestCase):
    def test_buffer_deduplicates_caps_and_reoffers_unsaved_rows(self):
        saves = []
        locked = [True]

        def save(rows):
            if locked[0]:
                return False
            saves.append([row['comment_id'] for row in rows])
            return True

        buffer = CommentBuffer('X', 3, save)
        self.assertTrue(buffer.add({'comment_id': '1'}))
        self.assertFalse(buffer.add({'comment_id': '1'}))
        self.assertFalse(buffer.add({'comment_id': ''}))
        buffer.add({'comment_id': '2'})
        buffer.page_done()
        self.assertFalse(buffer.all_saved)
        locked[0] = False
        buffer.add({'comment_id': '3'})
        self.assertTrue(buffer.full)
        self.assertFalse(buffer.add({'comment_id': '4'}))
        buffer.page_done()
        self.assertEqual(saves, [['1', '2', '3']])
        self.assertTrue(buffer.all_saved)

    def test_progress_line_every_ten_pages(self):
        buffer = CommentBuffer('X', 0, lambda rows: True)
        due = [buffer.page_done() for _ in range(20)]
        self.assertEqual([index for index, value in enumerate(due, 1) if value], [10, 20])

    def test_stream_finishes_on_disabled_comments_full_buffer_or_no_cursor(self):
        stream = CommentStream(post('AAAAAAAAAAA', 11), 'l', CommentBuffer('AAAAAAAAAAA', 0, lambda rows: True))
        self.assertTrue(stream.advance({'comments_disabled': True}))
        stream = CommentStream(post('AAAAAAAAAAA', 11), 'l', CommentBuffer('AAAAAAAAAAA', 1, lambda rows: True))
        self.assertTrue(stream.advance(page([comment('1'), comment('2')], next_min='c2')['data']))
        self.assertEqual(len(stream.buffer.rows), 1)
        stream = CommentStream(post('AAAAAAAAAAA', 11), 'l', CommentBuffer('AAAAAAAAAAA', 0, lambda rows: True))
        self.assertFalse(stream.advance(page([comment('1')], next_min='c2')['data']))
        self.assertIn('min_id=c2', stream.url())
        self.assertTrue(stream.advance(page([comment('2')])['data']))

    def test_one_empty_page_does_not_end_a_post_but_three_do(self):
        stream = CommentStream(post('AAAAAAAAAAA', 11), 'l', CommentBuffer('AAAAAAAAAAA', 0, lambda rows: True))
        self.assertFalse(stream.advance(page([], next_min='c1')['data']))
        self.assertFalse(stream.advance(page([comment('1')], next_min='c2')['data']))
        self.assertFalse(stream.advance(page([], next_min='c3')['data']))
        self.assertFalse(stream.advance(page([], next_min='c4')['data']))
        self.assertTrue(stream.advance(page([], next_min='c5')['data']))


class StoreTests(unittest.TestCase):
    def test_new_folder_gets_a_header_only_comments_file(self):
        folder = temp_dir()
        store = CommentStore(folder)
        self.assertEqual(csvio.read_header(folder / 'comments.csv'), [*COMMENT_FIELDS, 'csv_escaped_fields'])
        self.assertEqual(store.total, 0)

    def test_save_deduplicates_and_survives_a_restart(self):
        folder = temp_dir()
        store = CommentStore(folder)
        rows = [comment_row(comment(str(n), '=formula' if n == 1 else 'ok'), 'AAAAAAAAAAA', '11') for n in (1, 2, 2)]
        self.assertEqual(store.save(rows), 2)
        self.assertEqual(store.save(rows), 0)
        again = CommentStore(folder)
        self.assertEqual(again.total, 2)
        saved = csvio.read_rows(folder / 'comments.csv')
        self.assertEqual(saved[0]['text'], '=formula', 'escaping is undone when reading')
        with open(folder / 'comments.csv', encoding='utf-8-sig') as handle:
            self.assertIn("'=formula", handle.read(), 'and present in the file Excel opens')

    def test_locked_file_returns_none(self):
        store = CommentStore(temp_dir())
        with mock.patch.object(csvio, 'append_rows', return_value=False):
            self.assertIsNone(store.save([comment_row(comment('1'), 'A', '1')]))
        self.assertEqual(store.total, 0)

    def test_a_file_from_the_original_scraper_is_upgraded(self):
        folder = temp_dir()
        old = ['post_shortcode', 'post_id', 'comment_id', 'parent_comment_id', 'username', 'user_id', 'is_verified',
               'date_utc', 'timestamp_unix', 'likes', 'reply_count', 'text']
        (folder / 'comments.csv').write_text(','.join(old) + '\nAAAAAAAAAAA,11,c1,,fan,9,False,2026-11-26 13:33:20,1795700000,0,0,hello\n',
                                             encoding='utf-8-sig')
        store = CommentStore(folder)
        self.assertEqual(store.seen_ids, {'c1'})
        self.assertEqual(csvio.read_header(folder / 'comments.csv'), [*COMMENT_FIELDS, 'csv_escaped_fields'])
        self.assertEqual(csvio.read_rows(folder / 'comments.csv')[0]['text'], 'hello')

    def test_state_and_posts_file(self):
        folder = temp_dir()
        store = CommentStore(folder)
        self.assertTrue(store.mark_done('AAAAAAAAAAA', captured=3))
        store.mark_unavailable('BBBBBBBBBBB', 'HTTP 404')
        self.assertTrue(CommentStore(folder).is_finished('AAAAAAAAAAA'))
        self.assertTrue(CommentStore(folder).is_finished('BBBBBBBBBBB'))
        self.assertFalse(store.is_finished('CCCCCCCCCCC'))
        files = PostsFile(folder)
        self.assertEqual(files.load(), {})
        first, second = post('AAAAAAAAAAA', 11, likes=1, caption='@lead nीट'), post('BBBBBBBBBBB', 22, likes=9)
        files.save({'AAAAAAAAAAA': first, 'BBBBBBBBBBB': second})
        loaded = files.load()
        self.assertEqual(list(loaded), ['BBBBBBBBBBB', 'AAAAAAAAAAA'], 'most liked first')
        self.assertEqual(loaded['AAAAAAAAAAA']['caption'], '@lead nीट')


class FetcherTests(unittest.TestCase):
    def setUp(self):
        self.folder = temp_dir()
        self.store = CommentStore(self.folder)
        self.log = quiet_logger('test.instagram.fetcher')
        self.progress, self.clock, self.reporter = make_progress(log=self.log)
        self.session = FakeSession()

    def fetch(self, instagram, posts, **options):
        client, patcher = fake_client(instagram, self.progress, log=self.log, session=self.session)
        fetcher = CommentFetcher(client, self.store, self.progress, self.log, **options)
        with patcher:
            report = fetcher.fetch(posts)
        return report, fetcher

    def saved_ids(self):
        return [row['comment_id'] for row in csvio.read_rows(self.folder / 'comments.csv')]

    def test_fetch_now_takes_new_posts_once_and_leaves_failures_to_the_closing_pass(self):
        instagram = FakeInstagram({
            '11': {'': page([comment('a1')])},
            '22': {'': [TIMEOUT, TIMEOUT, TIMEOUT, TIMEOUT, page([comment('b1')])]},
        })
        client, patcher = fake_client(instagram, self.progress, log=self.log, session=self.session)
        fetcher = CommentFetcher(client, self.store, self.progress, self.log, retries=1, retry_delay=5)
        with patcher:
            self.assertEqual(fetcher.fetch_now([post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22)]), 1)
            self.assertEqual(fetcher.fetch_now([post('AAAAAAAAAAA', 11)]), 0, 'a finished post is not fetched twice')
            stages_before = [event for event in self.reporter.events if event[0] == 'stage']
            report = fetcher.fetch([post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22), post('CCCCCCCCCCC', 33, comments=0, likes=4)])
        self.assertEqual(stages_before, [], 'during the search the comments have no stage of their own')
        self.assertEqual((sorted(report.finished), report.incomplete, report.already_done, report.zero_comments),
                         (['AAAAAAAAAAA', 'BBBBBBBBBBB'], [], 0, 1))
        self.assertEqual(report.new_comments, 2)
        self.assertIn('1 handled during the search', self.log.output.getvalue())
        self.assertEqual(sorted(self.saved_ids()), ['a1', 'b1'])

    def test_pages_through_several_posts_in_parallel(self):
        instagram = FakeInstagram({
            '11': {'': page([comment('a1'), comment('a2')], next_min='p2'), 'p2': page([comment('a3')])},
            '22': {'': page([comment('b1')])},
        })
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22)], workers=2)
        self.assertEqual(sorted(report.finished), ['AAAAAAAAAAA', 'BBBBBBBBBBB'])
        self.assertEqual((report.new_comments, report.incomplete, report.requests), (4, [], 3))
        self.assertEqual(sorted(self.saved_ids()), ['a1', 'a2', 'a3', 'b1'])
        self.assertEqual(self.store.state.status('AAAAAAAAAAA'), 'done')
        last = self.reporter.kinds('progress')[-1]
        self.assertEqual((last[1], last[2], last[3]), (2, 2, 4))

    def test_limit_per_post(self):
        instagram = FakeInstagram({'11': {'': page([comment(f'c{n}') for n in range(10)], next_min='p2')}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)], limit=4)
        self.assertEqual((report.finished, len(self.saved_ids()), len(instagram.urls)), (['AAAAAAAAAAA'], 4, 1))

    def test_skips_finished_and_zero_comment_posts(self):
        self.store.mark_done('AAAAAAAAAAA')
        instagram = FakeInstagram({'33': {'': page([comment('c1')])}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22, comments=0, likes=8),
                                           post('CCCCCCCCCCC', 33)])
        self.assertEqual((report.already_done, report.zero_comments, report.planned), (1, 1, 1))
        self.assertEqual(instagram.urls and {url.split('/')[4] for url in instagram.urls}, {'33'})

    def test_nothing_to_fetch(self):
        report, _ = self.fetch(FakeInstagram(), [post('BBBBBBBBBBB', 22, comments=0, likes=8)])
        self.assertEqual((report.planned, report.finished), (0, []))

    def test_deleted_post_is_unavailable_and_never_retried(self):
        instagram = FakeInstagram({'11': {'': failure(404, 'Media not found')}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)], retries=2)
        self.assertEqual((report.unavailable, report.incomplete, len(instagram.urls)), (['AAAAAAAAAAA'], [], 1))
        rerun, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)])
        self.assertEqual((rerun.already_done, len(instagram.urls)), (1, 1))

    def test_a_refused_later_page_is_retried_not_marked_unavailable(self):
        instagram = FakeInstagram({'11': {'': page([comment('a1')], next_min='stale'),
                                          'stale': [failure(400, 'Invalid cursor'), page([comment('a2')])]}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)], retries=1, retry_delay=5)
        self.assertEqual((report.finished, report.unavailable), (['AAAAAAAAAAA'], []))
        self.assertEqual(sorted(self.saved_ids()), ['a1', 'a2'])
        self.assertIn(('waiting', 5, 'Comment retry 1/1: 1 posts failed.'), self.reporter.events)

    def test_post_without_a_media_id_is_unavailable(self):
        report, _ = self.fetch(FakeInstagram(), [post('TooLongShortcodeX', '')])
        self.assertEqual(report.unavailable, ['TooLongShortcodeX'])

    def test_rate_limit_slows_down_and_continues(self):
        instagram = FakeInstagram({'11': {'': [failure(429), page([comment('a1')])]},
                                   '22': {'': page([comment('b1')])},
                                   '33': {'': page([comment('c1')])}})
        report, fetcher = self.fetch(instagram, [post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22), post('CCCCCCCCCCC', 33)],
                                     workers=2)
        self.assertEqual(sorted(report.finished), ['AAAAAAAAAAA', 'BBBBBBBBBBB', 'CCCCCCCCCCC'])
        self.assertEqual((fetcher.pacer.rate_hits, fetcher.pacer.workers), (1, 1))
        wait = self.reporter.kinds('waiting')[0]
        self.assertTrue(60 <= wait[1] <= 80)
        self.assertIn('rate-limiting', wait[2])

    def test_repeated_errors_give_up_then_retry_round_finishes(self):
        instagram = FakeInstagram({'11': {'': [TIMEOUT] * 4 + [page([comment('a1')])]}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)], retries=1, retry_delay=60)
        self.assertEqual((report.finished, report.incomplete), (['AAAAAAAAAAA'], []))
        self.assertIn('4 failed requests in a row', self.log.output.getvalue())

    def test_posts_that_keep_failing_are_reported_incomplete(self):
        instagram = FakeInstagram({'11': {'': TIMEOUT}, '22': {'': page([comment('b1')])}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22)], retries=2, retry_delay=10)
        self.assertEqual((report.incomplete, report.finished), (['AAAAAAAAAAA'], ['BBBBBBBBBBB']))
        self.assertIn('Run again on the same folder', self.log.output.getvalue())
        self.assertIsNone(self.store.state.status('AAAAAAAAAAA'))

    def test_security_check_stops_everything(self):
        instagram = FakeInstagram({'11': {'': failure(400, 'checkpoint_required')}})
        with self.assertRaises(InstagramBlockedError):
            self.fetch(instagram, [post('AAAAAAAAAAA', 11)])

    def test_sign_in_is_checked_when_instagram_asks(self):
        instagram = FakeInstagram({'11': {'': [failure(403, 'login_required'), page([comment('a1')])]}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)])
        self.assertEqual((report.finished, self.session.sign_ins), (['AAAAAAAAAAA'], 1))

    def test_locked_csv_keeps_the_post_unfinished(self):
        instagram = FakeInstagram({'11': {'': page([comment('a1')])}})
        with mock.patch.object(csvio, 'append_rows', return_value=False):
            report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)], retries=0)
        self.assertEqual((report.incomplete, self.saved_ids()), (['AAAAAAAAAAA'], []))
        rerun, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)])
        self.assertEqual((rerun.finished, self.saved_ids()), (['AAAAAAAAAAA'], ['a1']))

    def test_unwritable_state_file_is_reported(self):
        instagram = FakeInstagram({'11': {'': page([comment('a1')])}})
        with mock.patch.object(self.store.state, 'save', return_value=False):
            report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)])
        output = self.log.output.getvalue()
        self.assertEqual(report.finished, ['AAAAAAAAAAA'])
        self.assertEqual(output.count('Could not write comments_state.json'), 1)
        self.assertIn('still cannot be written', output)

    def test_stop_request_keeps_what_was_saved(self):
        self.progress.reporter.stop_after = 1
        instagram = FakeInstagram({'11': {'': page([comment('a1')], next_min='p2'), 'p2': page([comment('a2')])},
                                   '22': {'': page([comment('b1')])}})
        with self.assertRaises(StopRequested):
            self.fetch(instagram, [post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22)], workers=1)
        self.assertEqual(self.saved_ids(), ['a1'], 'the first page was saved before the stop')
        self.assertEqual(instagram.requests_for('22'), [], 'nothing more was requested after the stop')
        self.assertIsNone(self.store.state.status('AAAAAAAAAAA'), 'an interrupted post is not marked done')

    def test_comments_limit_is_reached_across_many_pages_and_replies_are_never_requested(self):
        pages = {'': page([comment(f'c{n}', replies=3) for n in range(15)], next_min='p1')}
        for number in range(1, 140):
            pages[f'p{number}'] = page([comment(f'c{number}-{n}', replies=2) for n in range(15)], next_min=f'p{number + 1}')
        instagram = FakeInstagram({'11': pages})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11, comments=5000)], limit=2000)
        self.assertEqual((report.finished, len(self.saved_ids())), (['AAAAAAAAAAA'], 2000))
        self.assertEqual(len(instagram.urls), 134, '15 comments per page: 134 pages for 2,000')
        self.assertFalse(any('child_comments' in url for url in instagram.urls), 'no reply requests at all')
        rows = csvio.read_rows(self.folder / 'comments.csv')
        self.assertEqual({row['depth'] for row in rows}, {'1'})
        self.assertEqual({row['parent_comment_id'] for row in rows}, {''})

    def test_a_post_with_fewer_comments_than_the_limit_is_done_when_instagram_has_no_more(self):
        instagram = FakeInstagram({'11': {'': page([comment('c1'), comment('c2')], next_min='p1'), 'p1': page([comment('c3')])}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11, comments=3)], limit=2000)
        self.assertEqual((report.finished, len(self.saved_ids())), (['AAAAAAAAAAA'], 3))

    def test_fixed_parallel_posts_by_default(self):
        _, fetcher = self.fetch(FakeInstagram(), [])
        self.assertEqual(fetcher.workers, PARALLEL_POSTS)

    def test_unexpected_page_shape_fails_only_that_post(self):
        instagram = FakeInstagram({'11': {'': {'status': 200, 'data': {'status': 'ok', 'comments': 'oops'}}},
                                   '22': {'': page([comment('b1')])}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11), post('BBBBBBBBBBB', 22)], retries=0)
        self.assertEqual((report.incomplete, report.finished), (['AAAAAAAAAAA'], ['BBBBBBBBBBB']))

    def test_mention_only_spam_is_skipped_before_limit_and_does_not_end_paging(self):
        spam = [comment(f's{i}', f'@friend{i} @other{i}') for i in range(5)]
        instagram = FakeInstagram({
            '11': {'': page(spam, next_min='p2'), 'p2': page(spam, next_min='p3'),
                   'p3': page(spam, next_min='p4'), 'p4': page([comment('real1', 'Real opinion!')])}
        })
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11)], limit=1)
        self.assertEqual(report.finished, ['AAAAAAAAAAA'])
        self.assertEqual(self.saved_ids(), ['real1'])

    def test_grown_finished_post_is_refetched_for_new_comments(self):
        instagram = FakeInstagram({'11': {'': page([comment('c1', 'initial')])}})
        self.fetch(instagram, [post('AAAAAAAAAAA', 11, comments=5)])
        instagram = FakeInstagram({'11': {'': page([comment('c2', 'new comment'), comment('c1', 'initial')])}})
        report, _ = self.fetch(instagram, [post('AAAAAAAAAAA', 11, comments=20)])
        self.assertEqual((report.finished, report.new_comments, sorted(self.saved_ids())),
                         (['AAAAAAAAAAA'], 1, ['c1', 'c2']))

    def test_collect_replies_fetches_child_comments_up_to_cap(self):
        from collectors.instagram import api as ig_api
        top = page([comment('c1', 'top 1', replies=2), comment('c2', 'top 2', replies=1)])
        replies = {'status': 200, 'data': {'status': 'ok', 'child_comments': [
            {'pk': 'r1', 'text': 'reply 1', 'created_at_utc': 1795700010, 'user': {'username': 'u2', 'pk': '2'}}
        ]}}
        calls = []

        def fake_many(page_obj, urls, *args, **kwargs):
            calls.extend(urls)
            out = []
            for url in urls:
                if 'child_comments' in url:
                    out.append(replies if 'c1' in url else failure(404, 'not found'))
                else:
                    out.append(top)
            return out

        client, patcher = fake_client(FakeInstagram(), self.progress, log=self.log, session=self.session)
        fetcher = CommentFetcher(client, self.store, self.progress, self.log, collect_replies=True,
                                 max_reply_requests=2)
        with patcher, mock.patch.object(ig_api, 'fetch_json_many', side_effect=fake_many):
            report = fetcher.fetch([post('AAAAAAAAAAA', 11)])
        self.assertEqual(report.finished, ['AAAAAAAAAAA'])
        self.assertEqual(sorted(self.saved_ids()), ['c1', 'c2', 'r1'])
        self.assertEqual(sum('child_comments' in u for u in calls), 2)

    def test_instagram_long_headline_attempts_and_window_continuation(self):
        from collectors.common.window import TimeWindow
        from collectors.instagram.search import PostSearch, SearchResult
        from collectors.instagram.settings import Settings
        attempts = PostSearch._attempts(
            "Winter Session of Parliament Day 5 LIVE: Govt labels people 'dimagi Naxal', says Rahul Gandhi"
        )
        self.assertEqual(attempts[0], ('keyword', "Winter Session of Parliament Day 5 LIVE: Govt labels people 'dimagi Naxal', says Rahul Gandhi"))
        self.assertTrue(any(mode == 'keyword' and len(text.split()) <= 4 for mode, text in attempts[1:]))
        self.assertTrue(any(mode == 'tag' and len(text) < 40 for mode, text in attempts))

        old_post = post('OLDPOST1111', 11)
        old_post['timestamp_unix'] = 1500000000
        fresh_post = post('FRESHPOST11', 22)
        fresh_post['timestamp_unix'] = 1800000000
        searcher = PostSearch(None, None, FakeSession(), Settings('neet leak', Path('o'), window=TimeWindow(1799000000, 0)),
                              self.progress, self.log)
        results = [
            SearchResult('neet leak', {'OLDPOST1111': old_post}, 1, 1),
            SearchResult('neetleak', {}, 0, 0),
            SearchResult('neetleak', {'FRESHPOST11': fresh_post}, 1, 1),
        ]
        with mock.patch.object(searcher, '_search', side_effect=results):
            combined = searcher.run('neet leak')
        self.assertEqual(sorted(combined.posts), ['FRESHPOST11', 'OLDPOST1111'])


if __name__ == '__main__':
    unittest.main()
