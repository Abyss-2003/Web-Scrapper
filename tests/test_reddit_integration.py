"""The Reddit collector inside the pipeline: manifest and pipeline.json, continuous params, diagnosis rules on its
real messages, the merge into the unified dataset, and the worker's verdict on each of its exit codes."""

import csv
import json
import os
from pathlib import Path
import sys
import tempfile
import textwrap
import unittest
from unittest import mock

from collectors.common.runtime import ExitCode
from collectors.reddit.api import RedditBlockedError
from collectors.reddit.comments import comment_row
from collectors.reddit.posts import post_from_listing
from collectors.reddit.store import CommentStore, PostsFile
from pipeline.__main__ import apply_continuous_params, setup_check_problem
from pipeline.config import load_manifest
from pipeline.contract import Outcome, UNIFIED_COMMENT_COLUMNS, UNIFIED_POST_COLUMNS
from pipeline.diagnosis import Diagnoser, build_context
from pipeline.merger import Merger
from pipeline.runner import AgentRun
from pipeline.util import SafeFormat
from tests.reddit_fakes import comment, post_child

ROOT = Path(__file__).resolve().parent.parent


def manifest():
    return load_manifest('agents/reddit/agent.json', 'reddit', env={}, root=ROOT)


def command(loaded, **values):
    values = SafeFormat({**loaded['params'], 'topic': 'NEET paper leak', 'output_dir': 'OUT', 'python': 'PY', **values})
    return [part.format_map(values) for part in loaded['command']]


def diagnose(message, exit_code=1, platform='reddit', repeat=1):
    context = build_context(platform=platform, manifest=manifest(), exit_code=exit_code, error_lines=[message],
                            repeat_count=repeat)
    return Diagnoser().diagnose(context)


class ManifestTests(unittest.TestCase):
    def test_command_runs_the_collector_from_the_repository_root(self):
        loaded = manifest()
        argv = command(loaded)
        self.assertEqual(argv[:7], ['PY', '-m', 'collectors.reddit', '--topic', 'NEET paper leak', '--output-dir', 'OUT'])
        self.assertNotIn('{', ' '.join(argv))
        self.assertEqual(Path(loaded['cwd']), ROOT)

    def test_every_param_is_an_option_the_collector_accepts(self):
        from collectors.reddit.cli import build_parser, settings_from_args
        loaded = manifest()
        for params in (loaded['params'], loaded['continuous_params']):
            # continuous_params are laid over the usual params (apply_continuous_params): the dates stay
            args = build_parser().parse_args(command({**loaded, 'params': {**loaded['params'], **params}})[3:])
            settings = settings_from_args(args)
            self.assertEqual(settings.problems(), [], params)
        self.assertEqual(set(loaded['params']), {'pages', 'comments_limit', 'sort', 'date_from', 'date_to', 'days'})

    def test_continuous_runs_take_everything_reddit_lists(self):
        manifests = {'reddit': manifest()}
        apply_continuous_params(manifests)
        params = manifests['reddit']['params']
        self.assertEqual((params['pages'], params['comments_limit']), (10, 0))
        self.assertEqual(set(params['sort'].split(',')), {'new', 'relevance', 'top', 'comments'})
        manifests = {'reddit': manifest()}
        apply_continuous_params(manifests, {'reddit': {'pages': 2}})
        self.assertEqual(manifests['reddit']['params']['pages'], 2, '--param still wins')

    def test_exit_codes_stages_and_column_map(self):
        loaded = manifest()
        self.assertEqual(loaded['exit_codes'], {'0': 'success', '3': 'partial', '130': 'interrupted'})
        self.assertEqual(int(ExitCode.PARTIAL), 3)
        self.assertEqual([stage['name'] for stage in loaded['progress']['stages']], ['login', 'search', 'comments'])
        self.assertTrue(set(loaded['column_map']['comments']) <= set(UNIFIED_COMMENT_COLUMNS))
        self.assertTrue(set(loaded['column_map']['posts']) <= set(UNIFIED_POST_COLUMNS))
        self.assertIn('--login-only', loaded['login_help'])

    def test_pipeline_json_enables_reddit_with_known_params(self):
        config = json.loads((ROOT / 'pipeline.json').read_text(encoding='utf-8'))
        block = config['platforms']['reddit']
        self.assertTrue(block['enabled'])
        self.assertEqual(block['manifest'], 'agents/reddit/agent.json')
        self.assertTrue(set(block['params']) <= set(manifest()['params']), 'a param the command never uses')

    def test_the_preflight_warns_until_reddit_is_signed_in(self):
        folder = Path(tempfile.mkdtemp(prefix='reddit_setup_'))
        loaded = manifest()
        problem = setup_check_problem(loaded, {'LOCALAPPDATA': str(folder)})
        self.assertIn('--login-only', problem)
        session = folder / 'Tributary' / 'reddit' / 'auth.json'
        session.parent.mkdir(parents=True)
        session.write_text('{}', encoding='utf-8')
        self.assertIsNone(setup_check_problem(loaded, {'LOCALAPPDATA': str(folder)}))
        custom = folder / 'elsewhere.json'
        custom.write_text('{}', encoding='utf-8')
        self.assertIsNone(setup_check_problem(loaded, {'LOCALAPPDATA': str(folder / 'x'), 'REDDIT_AUTH_FILE': str(custom)}))


class DiagnosisTests(unittest.TestCase):
    def test_a_block_pauses_reddit_for_a_person(self):
        result = diagnose(f'12:00:00 | ERROR   | Collection stopped: {RedditBlockedError("blocked by network security")}', 4)
        self.assertEqual((result['rule_id'], result['action'], result['needs_human']), ('reddit_blocked', 'pause_platform', True))

    def test_a_sign_in_nobody_finished_pauses_reddit_with_the_login_help(self):
        result = diagnose('12:00:00 | ERROR   | Collection stopped: Reddit sign-in did not finish within 5 minutes. '
                          'Sign in once by hand: python -m collectors.reddit --login-only', 4)
        self.assertEqual((result['rule_id'], result['action']), ('reddit_signin_timeout', 'pause_platform'))
        self.assertIn('--login-only', ' '.join(result['fix']))

    def test_search_failures_are_retried_and_rate_limits_waited_out(self):
        result = diagnose("12:00:00 | ERROR   | Reddit search failed for 'neet': new: HTTP 503 (not JSON)")
        self.assertEqual((result['rule_id'], result['action']), ('reddit_search_failed', 'retry'))
        result = diagnose("12:00:00 | ERROR   | Reddit search failed for 'neet': new: still rate-limited after 6 waits")
        self.assertEqual((result['rule_id'], result['action']), ('rate_limited', 'wait_rate_limit'))

    def test_reddit_rules_do_not_fire_for_other_platforms(self):
        result = diagnose("Reddit search failed for 'x': new: HTTP 503", platform='instagram')
        self.assertNotEqual(result['rule_id'], 'reddit_search_failed')


class MergeTests(unittest.TestCase):
    def test_collector_files_map_onto_the_unified_columns(self):
        run_dir = Path(tempfile.mkdtemp(prefix='reddit_merge_'))
        out = run_dir / 'raw' / 'reddit' / 'neet'
        post = post_from_listing(post_child('p1', title='-NEET leak', comments=2, score=-4, selftext='body\nline 2',
                                            subreddit='india'), keyword='NEET', query='NEET', collected_at='2026-11-28T10:00:00Z')
        PostsFile(out).save({'p1': post})
        store = CommentStore(out)
        store.save([comment_row(comment('c1', body='=SUM(A1) नीट', score=-2)['data'], post, 0, '2026-11-28T10:01:00Z'),
                    comment_row(comment('c2', body='@mod\nreply', parent='t1_c1')['data'], post, 1, '2026-11-28T10:01:00Z'),
                    comment_row(comment('19skgvcequ7s1', body='', score=None, media=['https://giphy.com/gifs/abc'])['data'], post, 0)])
        task = {'platform': 'reddit', 'topic': 'NEET paper leak', 'task_id': 't3', 'state': 'succeeded', 'output_dir': str(out)}
        summary = Merger(run_dir, {'reddit': manifest()}).merge([task], 'run1')
        self.assertEqual((summary['rows'], summary['warnings']), ({'comments': 3, 'posts': 1}, []))
        with open(run_dir / 'unified' / 'comments_all.csv', encoding='utf-8-sig', newline='') as handle:
            rows = {row['comment_id']: row for row in csv.DictReader(handle)}
        first, reply = rows['c1'], rows['c2']
        self.assertEqual((first['record_id'], first['platform'], first['topic']), ('reddit:c1', 'reddit', 'NEET paper leak'))
        self.assertEqual((first['parent_post_id'], first['parent_post_url']), ('p1', 'https://www.reddit.com/r/india/comments/p1/a_post/'))
        self.assertEqual((first['like_count'], first['depth'], first['created_at_utc']), ('-2', '1', '2026-11-26T13:35:00Z'))
        self.assertEqual((first['text'], first['csv_escaped_fields']), ("'=SUM(A1) नीट", '["text"]'))
        self.assertEqual((reply['parent_comment_id'], reply['depth'], reply['text']), ('c1', '2', "'@mod\nreply"))
        self.assertEqual(json.loads(first['platform_extra'])['subreddit'], 'r/india')
        gif = rows['19skgvcequ7s1']
        self.assertEqual((gif['media'], gif['like_count'], gif['text']), ('["https://giphy.com/gifs/abc"]', '', ''),
                         'a GIF-only comment keeps its link; a hidden score stays empty')
        with open(run_dir / 'unified' / 'posts_all.csv', encoding='utf-8-sig', newline='') as handle:
            merged = next(csv.DictReader(handle))
        self.assertEqual((merged['post_id'], merged['title'], merged['community'], merged['like_count'], merged['reply_count']),
                         ('p1', "'-NEET leak", 'r/india', '-4', '2'))
        self.assertEqual((merged['text'], merged['created_at_utc']), ('body\nline 2', '2026-11-26T13:33:20Z'))


STUB = textwrap.dedent('''
    import csv, os, sys
    out = sys.argv[sys.argv.index('--output-dir') + 1]
    rows, code, line = int(os.environ['STUB_ROWS']), int(os.environ['STUB_EXIT']), os.environ.get('STUB_LINE', '')
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, 'comments.csv'), 'w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['post_url', 'comment', 'comment_id'])
        for n in range(rows):
            writer.writerow(['https://www.reddit.com/comments/p1/', 'hello', f'c{n}'])
    if line:
        print(line, flush=True)
    sys.exit(code)
''')


class RunnerVerdictTests(unittest.TestCase):
    """How the worker judges an attempt by the collector's exit code and output."""

    def run_stub(self, rows, exit_code, line=''):
        folder = Path(tempfile.mkdtemp(prefix='reddit_runner_'))
        (folder / 'stub_collector.py').write_text(STUB, encoding='utf-8')
        loaded = manifest()
        loaded['command'] = [sys.executable, str(folder / 'stub_collector.py')] + loaded['command'][3:]
        loaded['cwd'] = str(folder)
        task = {'task_id': 't1', 'attempt_id': 'a1', 'topic': 'neet', 'topic_slug': 'neet', 'platform': 'reddit',
                'output_dir': str(folder / 'out'), 'run_id': 'test', 'attempt': 1, 'params': loaded['params']}
        with mock.patch.dict(os.environ, {'STUB_ROWS': str(rows), 'STUB_EXIT': str(exit_code), 'STUB_LINE': line}):
            result = AgentRun(loaded, task, emit=lambda event: None).run()
        context = build_context(platform='reddit', manifest=loaded, exit_code=result['exit_code'], marker=result['marker'],
                                tail=result['tail'], traceback_text=result['traceback'], error_lines=result['error_lines'],
                                rule_tail=result['diag_tail'])
        return result, Diagnoser().diagnose(context)

    def test_each_way_a_run_ends(self):
        result, _ = self.run_stub(5, 0, '12:00:00 | INFO    | Topic summary: done')
        self.assertEqual((result['outcome'], result['rows']['comments']), (Outcome.SUCCESS, 5))
        result, _ = self.run_stub(5, 3)
        self.assertEqual(result['outcome'], Outcome.PARTIAL)
        result, diagnosis = self.run_stub(0, 1, "12:00:00 | ERROR   | Reddit search failed for 'neet': new: HTTP 503")
        self.assertEqual((result['outcome'], diagnosis['rule_id']), (Outcome.FAILED, 'reddit_search_failed'))
        result, diagnosis = self.run_stub(3, 4, f'12:00:00 | ERROR   | Collection stopped: {RedditBlockedError("x")}')
        self.assertEqual((result['outcome'], diagnosis['rule_id']), (Outcome.FAILED, 'reddit_blocked'))

    def test_a_topic_reddit_has_no_posts_for_is_done_not_retried(self):
        result, diagnosis = self.run_stub(0, 0, "12:00:00 | WARNING | Reddit search found no posts for 'neet'")
        self.assertEqual(result['outcome'], Outcome.SUCCESS)
        self.assertTrue(result['marker'].startswith('NO_DATA'))
        self.assertEqual(diagnosis['rule_id'], 'no_data')


if __name__ == '__main__':
    unittest.main()
