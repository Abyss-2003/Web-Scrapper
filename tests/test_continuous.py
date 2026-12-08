"""Continuous collection: live merges while collectors write, passes until stopped, Stop & save."""

import csv
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from pipeline.__main__ import apply_continuous_params
from pipeline.config import load_manifest
from pipeline.merger import Merger, complete_records, snapshot_file
from tests.test_end_to_end import Harness

ROOT = Path(__file__).resolve().parent.parent
X_HEADER = ['comment_id', 'comment_url', 'parent_post_id', 'parent_post_url', 'conversation_id', 'depth', 'username',
            'text', 'posted_at_utc', 'collected_at_utc', 'likes_count', 'reposts_count', 'replies_count', 'views_count',
            'bookmarks_count', 'platform_language', 'media', 'hashtags', 'mentions', 'text_completeness', 'csv_escaped_fields']


def x_row(comment_id, text):
    return [comment_id, f'https://x.com/a/status/{comment_id}', '900', 'https://x.com/p/status/900', '900', '1', 'alice',
            text, '2026-11-20T10:00:00Z', '2026-11-27T10:00:00Z', '1', '0', '0', r'\N', r'\N', 'en', '[]', '[]', '[]',
            'complete', '[]']


def read_rows(path):
    with open(path, encoding='utf-8-sig', newline='') as handle:
        return list(csv.DictReader(handle))


class CompleteRecordsTests(unittest.TestCase):
    def test_cuts_a_half_written_last_row(self):
        self.assertEqual(complete_records(b'id,text\n1,ok\n2,par'), b'id,text\n1,ok\n')

    def test_a_newline_inside_quotes_is_not_the_end_of_a_record(self):
        data = b'id,text\n1,"line one\nline two"\n2,"half\nwritten'
        self.assertEqual(complete_records(data), b'id,text\n1,"line one\nline two"\n')

    def test_escaped_quotes_and_complete_files_are_kept_whole(self):
        data = b'id,text\n1,"say ""hi""\nthere"\n2,plain\n'
        self.assertEqual(complete_records(data), data)
        self.assertEqual(complete_records(b''), b'')

    def test_snapshot_of_a_missing_file(self):
        folder = Path(tempfile.mkdtemp(prefix='snap_'))
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        self.assertFalse(snapshot_file(folder / 'nope.csv', folder / 'copy.csv'))
        self.assertFalse((folder / 'copy.csv').exists())


class LiveMergeTests(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix='livemerge_'))
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.manifests = {'x': load_manifest('agents/x/agent.json', 'x', env={}, root=ROOT)}

    def write(self, folder, rows, tail=''):
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / 'comments.csv'
        with open(path, 'w', encoding='utf-8-sig', newline='') as handle:
            writer = csv.writer(handle)
            writer.writerow(X_HEADER)
            writer.writerows(rows)
            handle.write(tail)
        return path

    def test_running_and_stopped_tasks_are_merged(self):
        running_dir, stopped_dir = self.dir / 'raw' / 'x' / 'running', self.dir / 'raw' / 'x' / 'stopped'
        # The running collector is in the middle of appending row 1003 (its quoted text is not closed yet).
        original = self.write(running_dir, [x_row('1001', 'first'), x_row('1002', 'two\nlines')], tail='1003,"half wri')
        self.write(stopped_dir, [x_row('2001', 'kept after Stop & save')])
        tasks = [
            {'task_id': 't1', 'topic': 'live', 'platform': 'x', 'state': 'running', 'output_dir': str(running_dir)},
            {'task_id': 't2', 'topic': 'stopped', 'platform': 'x', 'state': 'cancelled', 'output_dir': str(stopped_dir)},
        ]
        summary = Merger(self.dir, self.manifests).merge(tasks, 'run1')
        rows = read_rows(summary['outputs']['comments'])
        self.assertEqual(sorted(row['comment_id'] for row in rows), ['1001', '1002', '2001'])
        self.assertEqual(summary['live_tasks'], ['t1'])
        self.assertEqual(next(r for r in rows if r['comment_id'] == '1002')['text'], 'two\nlines')
        # Provenance names the collector's own file, not the snapshot; the original is left untouched.
        self.assertTrue(all(r['source_file'].endswith('comments.csv') and '.live' not in r['source_file'] for r in rows))
        self.assertTrue(original.read_text(encoding='utf-8-sig').endswith('1003,"half wri'))
        self.assertTrue((self.dir / 'unified' / '.live' / 't1.comments.csv').exists())

    def test_a_task_waiting_for_its_next_pass_is_read_from_a_snapshot(self):
        folder = self.dir / 'raw' / 'x' / 'resting'
        self.write(folder, [x_row('3001', 'pass one')])
        tasks = [{'task_id': 't9', 'topic': 'resting', 'platform': 'x', 'state': 'retry_wait', 'output_dir': str(folder)}]
        summary = Merger(self.dir, self.manifests).merge(tasks, 'run1')
        self.assertEqual(summary['rows']['comments'], 1)
        self.assertEqual(summary['live_tasks'], ['t9'])


class ContinuousParamsTests(unittest.TestCase):
    def test_continuous_params_replace_limits_but_explicit_params_win(self):
        manifests = {
            'x': {'params': {'scrolls': 12, 'comments_limit': 500}, 'continuous_params': {'scrolls': 300, 'comments_limit': 1000000}},
            'instagram': {'params': {'scrolls': 12, 'comments_limit': 500}, 'continuous_params': {'scrolls': 1000, 'comments_limit': 0}},
            'reddit': {'params': {'posts_limit': 50}},
        }
        apply_continuous_params(manifests, {'x': {'scrolls': 50}})
        self.assertEqual(manifests['x']['params'], {'scrolls': 50, 'comments_limit': 1000000})
        self.assertEqual(manifests['instagram']['params'], {'scrolls': 1000, 'comments_limit': 0})
        self.assertEqual(manifests['reddit']['params'], {'posts_limit': 50})

    def test_shipped_manifests_have_no_limit_params(self):
        x = load_manifest('agents/x/agent.json', 'x', env={}, root=ROOT)
        instagram = load_manifest('agents/instagram/agent.json', 'instagram', env={}, root=ROOT)
        self.assertEqual(x['continuous_params']['comments_limit'], 0)           # 0 = every reply
        self.assertEqual(instagram['continuous_params']['comments_limit'], 0)   # 0 = every comment


class ContinuousRunTests(unittest.TestCase):
    """The real control plane and workers against the simulator: passes repeat, the unified CSV grows while
    collectors run, and Stop & save ends everything with a final merge that keeps every row."""

    def tearDown(self):
        self.harness.cleanup()

    def test_passes_live_merges_and_stop_and_save(self):
        self.harness = Harness({}, ['zeta topic'], speed=2.5, posts=5, comments=10)
        config = json.loads(self.harness.config_path.read_text(encoding='utf-8'))
        config['policies'].update(continuous=True, continuous_pause_seconds=1, live_merge_seconds=1)
        for platform in config['platforms'].values():
            platform['params']['growth'] = 3      # every pass finds 3 new posts, like a live topic
        self.harness.config_path.write_text(json.dumps(config), encoding='utf-8')
        cp = self.harness.start(topics=['zeta topic'])
        self.assertTrue(cp.state['continuous'])
        tasks = list(cp.tasks.values())

        # Live merges: rows reach the unified CSV while a collector is still running.
        live_seen = []
        def merged_while_running():
            merge = cp.state['merge']
            if merge.get('live') and merge.get('rows') and any(t['state'] == 'running' for t in tasks):
                live_seen.append(merge['rows'])
            return bool(live_seen)
        self.harness.wait(merged_while_running, timeout=90, what='a live merge while collecting')

        # Continuous: a finished topic is not done, it starts another pass.
        self.harness.wait(lambda: all((t.get('passes') or 0) >= 2 for t in tasks), timeout=150, what='two passes per task')
        self.assertEqual(cp.state['status'], 'running')

        # Stop while a collector is mid-pass: it must save and its rows must reach the final merge.
        self.harness.wait(lambda: any(t['state'] == 'running' and (t.get('progress') or {}).get('stage') == 'comments'
                                      for t in tasks), timeout=60, what='a collector in its comment stage')
        interrupted = [t for t in tasks if t['state'] == 'running']
        result = cp.action('stop_run')
        self.assertTrue(result['ok'])
        self.harness.wait(lambda: cp.state['status'] == 'completed' and cp.state['merge'].get('status') == 'done'
                          and cp._merge_requested_at is None and not (cp._merge_thread and cp._merge_thread.is_alive()),
                          timeout=60, what='Stop & save to finish')
        self.assertTrue(all(t['state'] in ('cancelled', 'succeeded') for t in tasks), [t['state'] for t in tasks])
        self.assertTrue(interrupted)
        for task in interrupted:
            self.assertIn(task['state'], ('cancelled', 'succeeded'))
            if task['state'] == 'cancelled':
                self.assertRegex(task['state_reason'], r'^Stop & save: [\d,]+ comments kept$')
        self.assertFalse(cp.state['merge'].get('live'))

        # The final unified CSV holds every row every collector wrote, with no duplicates.
        rows = read_rows(cp.state['merge']['outputs']['comments'])
        raw = 0
        for task in tasks:
            raw += len(read_rows(Path(task['output_dir']) / 'comments.csv'))
        self.assertEqual(len(rows), raw)
        self.assertEqual(len(rows), len({row['record_id'] for row in rows}))
        self.assertEqual({row['platform'] for row in rows}, {'x', 'instagram', 'reddit'})
        self.assertGreater(len(rows), live_seen[0])

        # Nothing starts again after a stop.
        self.assertNothingStarts(cp, tasks)

    def test_ctrl_c_also_ends_with_a_final_merge(self):
        self.harness = Harness({}, ['eta topic'], speed=1.5, posts=6, comments=10)
        config = json.loads(self.harness.config_path.read_text(encoding='utf-8'))
        config['policies'].update(continuous=True, continuous_pause_seconds=1, live_merge_seconds=60)
        self.harness.config_path.write_text(json.dumps(config), encoding='utf-8')
        cp = self.harness.start(topics=['eta topic'])
        tasks = list(cp.tasks.values())
        self.harness.wait(lambda: all((t.get('progress') or {}).get('stage') == 'comments' and (t.get('progress') or {}).get('stage_done')
                                      for t in tasks if t['state'] == 'running') and any(t['state'] == 'running' for t in tasks),
                          timeout=60, what='collectors in their comment stage')
        run_dir = cp.run_dir
        self.harness.stop()     # what Ctrl+C in the terminal does
        rows = read_rows(run_dir / 'unified' / 'comments_all.csv')
        raw = sum(len(read_rows(Path(t['output_dir']) / 'comments.csv')) for t in tasks
                  if (Path(t['output_dir']) / 'comments.csv').exists())
        self.assertGreater(raw, 0)
        self.assertEqual(len(rows), raw)

    def assertNothingStarts(self, cp, tasks):
        claims = sum(t['claims'] for t in tasks)
        cp.tick()
        self.assertEqual(cp.worker_claim({'worker_id': 'probe', 'platform': 'x'})['task'], None)
        self.assertEqual(sum(t['claims'] for t in tasks), claims)


if __name__ == '__main__':
    unittest.main()
