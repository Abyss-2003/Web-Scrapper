"""Progress parsing (collector lines, SDK events, tracebacks) and the per-platform -> unified merge."""

import csv
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

from pipeline import merger as merger_module
from pipeline.config import load_manifest
from pipeline.merger import Merger, to_count, to_iso
from pipeline.parsers import LineParser, ProgressTracker, TracebackAssembler
from pipeline.util import topic_slug

ROOT = Path(__file__).resolve().parent.parent
X_COMMENT_HEADER = ['comment_id', 'comment_url', 'parent_post_id', 'parent_post_url', 'depth', 'username', 'display_name',
                    'text', 'posted_at_utc', 'posted_unix', 'collected_at_utc', 'likes_count', 'reposts_count',
                    'replies_count', 'views_count', 'language', 'hashtags', 'mentions', 'media', 'text_truncated',
                    'csv_escaped_fields']


def x_parser():
    manifest = load_manifest('agents/x/agent.json', 'x', env={}, root=ROOT)
    tracker = ProgressTracker(manifest['progress']['stages'])
    return LineParser(manifest, tracker), tracker


class XLineTests(unittest.TestCase):
    """What collectors/x prints: log lines ('HH:MM:SS | LEVEL | message') plus SDK events for progress."""

    def test_search_then_comments_progress(self):
        parser, tracker = x_parser()
        parser.feed('@@PIPELINE {"type": "stage", "name": "search", "total": 12}')
        result = parser.feed('20:24:56 | INFO    | Scroll 2/12: 14 posts so far.')
        self.assertEqual(result['message'], 'Scroll 2/12: 14 posts found')
        parser.feed('@@PIPELINE {"type": "progress", "done": 2, "total": 12, "items": null}')
        parser.feed('@@PIPELINE {"type": "progress", "done": null, "total": null, "items": 30}')
        self.assertEqual((tracker.stage, tracker.stage_done, tracker.stage_total, tracker.items), ('search', 2, 12, 30))
        parser.feed('@@PIPELINE {"type": "stage", "name": "comments", "total": 4}')
        parser.feed('@@PIPELINE {"type": "progress", "done": 1, "total": 4, "items": 45}')
        self.assertEqual((tracker.stage, tracker.stage_done, tracker.items), ('comments', 1, 45))
        self.assertGreater(tracker.fraction, 0.88)
        result = parser.feed("20:30:01 | INFO    | Topic summary: 'NEET' | 15 posts (15 new, 3 scrolls, stop: scrolls_done)")
        self.assertEqual(result['message'], 'Topic finished')

    def test_error_lines_keep_their_level(self):
        parser, _ = x_parser()
        result = parser.feed('20:24:56 | ERROR   | Collection stopped: X search error page: X kept answering with '
                             '"Something went wrong. Try reloading." after 5 retries over about 8 min.')
        self.assertEqual(result['level'], 'error')
        result = parser.feed('20:24:56 | WARNING | Comments: X showed "Something went wrong" on 3 threads in a row. '
                             'Threads are no longer opened during the search; they are tried after it.')
        self.assertEqual(result['level'], 'warning')

    def test_rate_limit_wait_is_announced_not_a_hang(self):
        parser, tracker = x_parser()
        parser.feed('@@PIPELINE {"type": "waiting", "seconds": 600, "reason": "X rate limit reached during post collection"}')
        self.assertEqual(tracker.status, 'waiting')
        self.assertGreater(tracker.quiet_until, time.time() + 590)
        parser.feed('@@PIPELINE {"type": "running"}')
        self.assertEqual(tracker.status, 'running')

    def test_sign_in_by_hand_needs_a_person(self):
        parser, tracker = x_parser()
        parser.feed('@@PIPELINE {"type": "needs_human", "message": "Sign in to X in the browser window", '
                    '"seconds": 300}')
        self.assertEqual(tracker.status, 'needs_human')

    def test_sdk_events(self):
        parser, tracker = x_parser()
        result = parser.feed('@@PIPELINE {"type": "progress", "done": 3, "total": 10, "items": 120}')
        self.assertIsNotNone(result['sdk'])
        self.assertEqual((tracker.stage_done, tracker.items), (3, 120))
        parser.feed('@@PIPELINE {"type": "waiting", "seconds": 300, "reason": "rate limit"}')
        self.assertEqual(tracker.status, 'waiting')


class TracebackTests(unittest.TestCase):
    def test_chained_traceback_with_call_log(self):
        lines = '''Traceback (most recent call last):
  File "a.py", line 1, in f
    g()
KeyError: 'edges'

During handling of the above exception, another exception occurred:

Traceback (most recent call last):
  File "a.py", line 5, in main
    f()
playwright._impl._errors.TimeoutError: Locator.click: Timeout 2500ms exceeded.
Call log:
  - waiting for get_by_role("button", name="Show more replies")
Progress: 5/10 unique posts for t.'''.splitlines()
        assembler = TracebackAssembler()
        finished = [text for line in lines if (text := assembler.feed(line))]
        self.assertEqual(len(finished), 1)
        self.assertIn("KeyError: 'edges'", finished[0])
        self.assertIn('Call log:', finished[0])
        self.assertNotIn('Progress:', finished[0])

    def test_traceback_at_end_of_output(self):
        assembler = TracebackAssembler()
        for line in ['Traceback (most recent call last):', '  File "a.py", line 1, in f', 'ValueError: bad']:
            self.assertIsNone(assembler.feed(line))
        self.assertIn('ValueError: bad', assembler.flush())


def write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix='merge_'))
        self.manifests = {
            'x': load_manifest('agents/x/agent.json', 'x', env={}, root=ROOT),
            'instagram': load_manifest('agents/simulator/instagram.json', 'instagram', env={}, root=ROOT),
            'reddit': load_manifest('agents/simulator/reddit.json', 'reddit', env={}, root=ROOT),
        }
        x_dir, ig_dir, rd_dir = (self.dir / 'raw' / name / 'neet' for name in ('x', 'instagram', 'reddit'))
        write_csv(x_dir / 'comments.csv', X_COMMENT_HEADER,
                  [['1001', 'https://x.com/a/status/1001', '900', 'https://x.com/p/status/900', '1', 'alice', 'Alice A',
                    "'=SUM(A1)", '2026-11-20 10:00:00', '1795672800', '2026-11-27T10:00:00Z', '12', '1', '0', '', 'en',
                    '["#NEET"]', '', '', 'false', '["text"]'],
                   ['1002', 'https://x.com/b/status/1002', '900', 'https://x.com/p/status/900', '1', 'bob', 'Bob',
                    'line one\nline two, "quoted"', '2026-11-20 11:00:00', '1795676400', '2026-11-27T10:00:00Z', '3', '0',
                    '0', '40', 'hi', '', '', '', 'false', '[]']])
        write_csv(ig_dir / 'comments.csv',
                  ['shortcode', 'post_url', 'comment_pk', 'owner_username', 'comment_text', 'created_at', 'comment_like_count',
                   'child_comment_count', 'parent_comment_pk', 'is_verified', 'hashtags', 'mentions'],
                  [['Cx1', 'https://www.instagram.com/p/Cx1/', '77', 'carol', 'nice #neet #exam', '1764237600', '1.2K', '4', '',
                    'False', '#neet #exam', ''],
                   ['Cx1', 'https://www.instagram.com/p/Cx1/', '77', 'carol', 'duplicate row', '1764237600', '1', '0', '', 'False', '', '']])
        write_csv(rd_dir / 'comments.csv',
                  ['submission_id', 'subreddit', 'permalink', 'name', 'parent_id', 'author', 'body', 'created_utc', 'score',
                   'depth', 'is_submitter', 'controversiality', 'gilded'],
                  [['abc', 'r/india', '/r/india/comments/abc/_/t1x/', 't1_x', 't3_abc', 'dave', '-1 to this', '1764237600.0',
                    '-5', '0', 'False', '1', '0']])
        self.tasks = [
            {'task_id': 't1', 'topic': 'NEET', 'platform': 'x', 'state': 'succeeded', 'output_dir': str(x_dir)},
            {'task_id': 't2', 'topic': 'NEET', 'platform': 'instagram', 'state': 'partial', 'output_dir': str(ig_dir)},
            {'task_id': 't3', 'topic': 'NEET', 'platform': 'reddit', 'state': 'succeeded', 'output_dir': str(rd_dir)},
            {'task_id': 't4', 'topic': 'Dhoni', 'platform': 'reddit', 'state': 'blocked', 'output_dir': str(self.dir / 'none')},
        ]

    def read_unified(self, path):
        with open(path, encoding='utf-8-sig', newline='') as handle:
            return list(csv.DictReader(handle))

    def test_three_platforms_one_schema(self):
        summary = Merger(self.dir, self.manifests).merge(self.tasks, 'run1')
        rows = self.read_unified(summary['outputs']['comments'])
        self.assertEqual(summary['rows']['comments'], 4)                     # IG duplicate dropped
        by_id = {row['record_id']: row for row in rows}
        x1 = by_id['x:1001']
        self.assertEqual((x1['author'], x1['like_count'], x1['view_count']), ('alice', '12', ''))
        self.assertEqual(x1['text'], "'=SUM(A1)")                             # still defused for Excel
        self.assertEqual(json.loads(x1['csv_escaped_fields']), ['text'])
        self.assertEqual(json.loads(x1['platform_extra'])['display_name'], 'Alice A')
        self.assertIn('line two', by_id['x:1002']['text'])
        ig = by_id['instagram:77']
        self.assertEqual((ig['author'], ig['like_count'], ig['parent_post_id']), ('carol', '1200', 'Cx1'))
        self.assertEqual(ig['created_at_utc'], '2025-11-27T10:00:00Z')
        self.assertEqual(json.loads(ig['hashtags']), ['#neet', '#exam'])
        rd = by_id['reddit:t1_x']
        self.assertEqual((rd['like_count'], rd['text'], rd['parent_comment_id']), ('-5', "'-1 to this", 't3_abc'))
        self.assertEqual(json.loads(rd['platform_extra'])['subreddit'], 'r/india')
        self.assertEqual(summary['missing'], [{'platform': 'reddit', 'topic': 'Dhoni', 'state': 'blocked', 'task_id': 't4'}])

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_file_open_in_excel_gets_a_side_copy(self):
        merger = Merger(self.dir, self.manifests)
        first = merger.merge(self.tasks, 'run1')
        with open(first['outputs']['comments'], 'rb'):           # like Excel holding the file
            second = merger.merge(self.tasks, 'run1')
        self.assertNotEqual(first['outputs']['comments'], second['outputs']['comments'])
        self.assertTrue(any('open in another program' in w for w in second['warnings']))

    # ------------------------------------------------------------------ topics/<topic>/comments.csv
    def topic_file(self, topic, kind='comments'):
        return self.dir / 'topics' / topic_slug(topic) / f'{kind}.csv'

    def add_x_topic(self, topic, folder, ids):
        source = self.dir / 'raw' / 'x' / 'neet' / 'comments.csv'
        with open(source, encoding='utf-8-sig', newline='') as handle:
            header, first = list(csv.reader(handle))[:2]
        write_csv(self.dir / 'raw' / 'x' / folder / 'comments.csv', header,
                  [[comment_id] + first[1:] for comment_id in ids])
        return {'task_id': f't-{folder}', 'topic': topic, 'platform': 'x', 'state': 'succeeded',
                'output_dir': str(self.dir / 'raw' / 'x' / folder)}

    def touch(self, path, seconds=5):
        stat = path.stat()
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + seconds * 1_000_000_000))

    def test_each_topic_gets_its_own_merged_file_with_every_platform(self):
        dhoni = self.add_x_topic('Dhoni', 'dhoni', ['2001', '2002'])
        tasks = [self.tasks[0], dhoni, *self.tasks[1:]]   # a Dhoni task between the NEET ones
        summary = Merger(self.dir, self.manifests).merge(tasks, 'run1')
        unified = self.read_unified(summary['outputs']['comments'])
        self.assertEqual([row['topic'] for row in unified], ['NEET'] * 4 + ['Dhoni'] * 2,
                         'rows grouped by topic, in the order the topics first appear')
        neet = self.read_unified(self.topic_file('NEET'))
        self.assertEqual(neet, [row for row in unified if row['topic'] == 'NEET'], 'same columns, same values')
        self.assertEqual({row['platform'] for row in neet}, {'x', 'instagram', 'reddit'})
        self.assertEqual(next(r for r in neet if r['record_id'] == 'x:1001')['text'], "'=SUM(A1)", 'escaped once')
        self.assertEqual([row['record_id'] for row in self.read_unified(self.topic_file('Dhoni'))], ['x:2001', 'x:2002'])
        self.assertEqual(summary['topics']['NEET'], {'folder': str(self.topic_file('NEET').parent), 'comments': 4,
                                                     'comments_by_platform': {'x': 2, 'instagram': 1, 'reddit': 1}})
        self.assertFalse(self.topic_file('NEET', 'posts').exists(), 'no posts files in this fixture: none written')

    def test_a_topic_whose_files_did_not_change_is_not_rewritten(self):
        merger = Merger(self.dir, self.manifests)
        merger.merge(self.tasks, 'run1')
        neet = self.topic_file('NEET')
        with open(neet, 'a', encoding='utf-8', newline='') as handle:
            handle.write('MARKER\n')
        merger.merge(self.tasks, 'run1')
        self.assertIn('MARKER', neet.read_text(encoding='utf-8-sig'), 'sources unchanged: the file is kept')
        source = self.dir / 'raw' / 'reddit' / 'neet' / 'comments.csv'
        with open(source, 'a', encoding='utf-8', newline='') as handle:
            csv.writer(handle).writerow(['abc', 'r/india', '/r/india/comments/abc/_/t1y/', 't1_y', 't3_abc', 'erin',
                                         'new comment', '1764237700.0', '2', '0', 'False', '0', '0'])
        self.touch(source)
        merger.merge(self.tasks, 'run1')
        text = neet.read_text(encoding='utf-8-sig')
        self.assertNotIn('MARKER', text)
        self.assertIn('new comment', text)
        neet.unlink()
        merger.merge(self.tasks, 'run1')
        self.assertTrue(neet.exists(), 'a deleted topic file is written again')

    def test_a_merge_that_breaks_off_keeps_the_previous_topic_file(self):
        merger = Merger(self.dir, self.manifests)
        merger.merge(self.tasks, 'run1')
        neet = self.topic_file('NEET')
        before = neet.read_bytes()
        self.touch(self.dir / 'raw' / 'x' / 'neet' / 'comments.csv')   # the topic is due to be rewritten
        calls = iter(range(10_000))
        real = merger_module.needs_formula_escape

        def breaks_off(text):
            if next(calls) == 30:   # in the middle of the topic's rows
                raise RuntimeError('disk gone')
            return real(text)

        with mock.patch.object(merger_module, 'needs_formula_escape', breaks_off), self.assertRaises(RuntimeError):
            merger.merge(self.tasks, 'run1')
        self.assertEqual(neet.read_bytes(), before)
        self.assertEqual([path.name for path in neet.parent.iterdir()], ['comments.csv'], 'no temp file left')
        merger.merge(self.tasks, 'run1')
        self.assertEqual(len(self.read_unified(neet)), 4, 'written again by the next merge')

    def test_a_source_that_could_not_be_read_makes_the_topic_rewritten_next_time(self):
        merger = Merger(self.dir, self.manifests)
        real = Merger._read

        def flaky(self, path, platform, *args, **kwargs):
            if platform == 'reddit':
                raise OSError('locked for a moment')
            yield from real(self, path, platform, *args, **kwargs)

        with mock.patch.object(Merger, '_read', flaky):
            summary = merger.merge(self.tasks, 'run1')
        self.assertTrue(any('locked for a moment' in warning for warning in summary['warnings']))
        self.assertEqual(len(self.read_unified(self.topic_file('NEET'))), 3)
        merger.merge(self.tasks, 'run1')   # nothing changed on disk, but the last read was incomplete
        self.assertEqual(len(self.read_unified(self.topic_file('NEET'))), 4)

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_a_topic_file_open_in_excel_gets_a_side_copy(self):
        merger = Merger(self.dir, self.manifests)
        merger.merge(self.tasks, 'run1')
        neet = self.topic_file('NEET')
        self.touch(self.dir / 'raw' / 'x' / 'neet' / 'comments.csv')
        with mock.patch.object(merger_module, 'REPLACE_PAUSES', (0.01, 0.01)), open(neet, 'rb'):
            summary = merger.merge(self.tasks, 'run1')
        self.assertTrue(any(warning.startswith(f'topics/{topic_slug("NEET")}: comments.csv is open')
                            for warning in summary['warnings']), summary['warnings'])
        self.assertEqual(len(list(neet.parent.glob('comments.*.csv'))), 1)

    def test_value_normalisation(self):
        self.assertEqual(to_count('1.2K'), '1200')
        self.assertEqual(to_count('3,456'), '3456')
        self.assertEqual(to_count('2M views'), '2000000')
        self.assertEqual(to_iso('1764237600'), '2025-11-27T10:00:00Z')
        self.assertEqual(to_iso('1764237600000'), '2025-11-27T10:00:00Z')
        self.assertEqual(to_iso('2026-11-20 10:00:00'), '2026-11-20T10:00:00Z')


if __name__ == '__main__':
    unittest.main()


class KeywordMergeTests(MergeTests):
    """Keywords added by hand to a topic: searched separately, merged into the topic's own CSV."""

    def test_keyword_rows_go_into_their_topics_file_once(self):
        keyword = self.add_x_topic('neet leak', 'neet-leak', ['1001', '3001'])   # 1001 was also found by NEET
        keyword.update(csv_topic='NEET', csv_slug=topic_slug('NEET'), parent_topic='NEET', keyword=True)
        dhoni = self.add_x_topic('Dhoni', 'dhoni', ['2001'])
        summary = Merger(self.dir, self.manifests).merge([self.tasks[0], dhoni, keyword, *self.tasks[1:]], 'run1')
        neet = self.read_unified(self.topic_file('NEET'))
        ids = [row['record_id'] for row in neet]
        self.assertEqual(sorted(ids), sorted(['x:1001', 'x:1002', 'instagram:77', 'reddit:t1_x', 'x:3001']))
        self.assertEqual(next(r for r in neet if r['record_id'] == 'x:3001')['topic'], 'neet leak', 'which search found it')
        self.assertFalse(self.topic_file('neet leak').exists(), 'a keyword has no CSV of its own')
        self.assertFalse((self.topic_file('NEET').parent / 'comments_with_related.csv').exists())
        self.assertEqual(summary['topics']['NEET']['comments'], 5)
        self.assertEqual(summary['topics']['NEET']['comments_by_platform'], {'x': 3, 'instagram': 1, 'reddit': 1})
        unified = self.read_unified(summary['outputs']['comments'])
        self.assertEqual([row['topic'] for row in unified][-1], 'Dhoni', 'the keyword stays with its topic')
