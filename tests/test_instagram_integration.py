"""The Instagram collector inside the pipeline: manifest, diagnosis rules on its real messages, merge into the
unified dataset, the runner's verdict on its exit codes, the topics file and the preflight's setup check."""

import csv
import json
import os
from pathlib import Path
import sys
import tempfile
import textwrap
import unittest
from unittest import mock

from collectors.common.csvio import FileLockedError
from collectors.common.runtime import ExitCode
from collectors.instagram.api import InstagramBlockedError
from collectors.instagram.comments import comment_row
from collectors.instagram.posts import refresh_tags
from collectors.instagram.session import InstagramSession, LoginError
from collectors.instagram.store import CommentStore, PostsFile
from pipeline.__main__ import setup_check_problem
from pipeline.config import ConfigError, load_manifest, load_topics_file, unique_topics
from pipeline.contract import Outcome, UNIFIED_COMMENT_COLUMNS, UNIFIED_POST_COLUMNS
from pipeline.diagnosis import Diagnoser, build_context
from pipeline.merger import Merger
from pipeline.runner import AgentRun
from pipeline.util import SafeFormat
from tests.ig_fakes import FakeContext, FakeLoginPage, comment, make_progress, post

ROOT = Path(__file__).resolve().parent.parent


def manifest():
    return load_manifest('agents/instagram/agent.json', 'instagram', env={}, root=ROOT)


def diagnose(message, exit_code=1):
    context = build_context(platform='instagram', manifest=manifest(), exit_code=exit_code, error_lines=[message])
    return Diagnoser().diagnose(context)


class ManifestTests(unittest.TestCase):
    def test_command_expands_to_the_collector(self):
        loaded = manifest()
        values = SafeFormat({**loaded['params'], 'topic': 'NEET paper leak', 'output_dir': 'OUT', 'python': 'PY'})
        command = [part.format_map(values) for part in loaded['command']]
        self.assertEqual(command[:7], ['PY', '-m', 'collectors.instagram', '--topic', 'NEET paper leak', '--output-dir', 'OUT'])
        self.assertNotIn('{', ' '.join(command), 'every placeholder has a value')
        self.assertEqual(Path(loaded['cwd']), ROOT)

    def test_every_param_is_an_option_the_collector_accepts(self):
        from collectors.instagram.cli import build_parser
        loaded = manifest()
        values = SafeFormat({**loaded['params'], 'topic': 't', 'output_dir': 'o', 'python': 'py'})
        argv = [part.format_map(values) for part in loaded['command']][3:]
        args = build_parser().parse_args(argv)
        self.assertEqual((args.scrolls, args.comments_limit), (12, 500))
        self.assertEqual((args.date_from, args.date_to, args.days), ('', '', '2'), 'the last 2 days by default')
        self.assertEqual(loaded['params'], {'scrolls': 12, 'comments_limit': 500, 'date_from': '', 'date_to': '',
                                            'days': 2}, 'no other limits')

    def test_exit_codes_column_map_and_setup_check(self):
        loaded = manifest()
        self.assertEqual(loaded['exit_codes'], {'0': 'success', '3': 'partial', '130': 'interrupted'})
        self.assertEqual(int(ExitCode.PARTIAL), 3)
        self.assertTrue(set(loaded['column_map']['comments']) <= set(UNIFIED_COMMENT_COLUMNS))
        self.assertTrue(set(loaded['column_map']['posts']) <= set(UNIFIED_POST_COLUMNS))
        self.assertIn('IG_USERNAME', loaded['setup_check']['env_any'])

    def test_pipeline_json_enables_instagram_with_known_params(self):
        config = json.loads((ROOT / 'pipeline.json').read_text(encoding='utf-8'))
        block = config['platforms']['instagram']
        self.assertTrue(block['enabled'])
        self.assertTrue(set(block['params']) <= set(manifest()['params']), 'a param the command never uses')


class DiagnosisTests(unittest.TestCase):
    def login_error(self, minutes, body='', username='', password=''):
        """The message a real failed sign-in produces (InstagramSession.login against a fake page)."""
        progress, *_ = make_progress()
        session = InstagramSession(FakeContext(), Path(tempfile.mkdtemp()) / 'auth.json', progress, progress.log,
                                   username, password)
        with self.assertRaises(LoginError) as caught:
            session.login(FakeLoginPage(body=body), minutes=minutes)
        return f'Collection stopped: {caught.exception}'

    def test_security_check_pauses_instagram(self):
        result = diagnose(f'Collection stopped: {InstagramBlockedError("checkpoint_required")}', exit_code=4)
        self.assertEqual((result['rule_id'], result['action'], result['needs_human']), ('instagram_flagged', 'pause_platform', True))

    def test_sign_in_not_completed_pauses_instagram_with_the_login_help(self):
        result = diagnose(self.login_error(minutes=0), exit_code=4)
        self.assertEqual((result['rule_id'], result['action']), ('instagram_signin_timeout', 'pause_platform'))
        self.assertIn('--login-only', ' '.join(result['fix']))

    def test_wrong_password_is_never_retried(self):
        result = diagnose(self.login_error(minutes=1, body='Sorry, your password was incorrect.',
                                           username='someone', password='wrong-password'), exit_code=4)
        self.assertEqual((result['rule_id'], result['action']), ('bad_credentials', 'pause_platform'))

    def test_empty_search_is_retried_then_skipped(self):
        message = "12:00:00 | ERROR   | Instagram search found no posts for 'neet' (also searched as 'neet')."
        first = diagnose(message)
        self.assertEqual((first['rule_id'], first['action'], first['retry_delay']), ('instagram_no_posts', 'retry', 180))
        context = build_context(platform='instagram', manifest=manifest(), exit_code=1, error_lines=[message], repeat_count=3)
        third = Diagnoser().diagnose(context)
        self.assertEqual((third['action'], third['escalated']), ('skip_task', True))

    def test_locked_file(self):
        result = diagnose(f'Collection stopped: PermissionError: {FileLockedError("C:/run/raw/instagram/neet/posts.csv")}')
        self.assertEqual(result['rule_id'], 'file_locked')

    def test_instagram_rules_do_not_fire_for_other_platforms(self):
        context = build_context(platform='x', error_lines=['Instagram search found no posts for x'])
        self.assertNotEqual(Diagnoser().diagnose(context)['rule_id'], 'instagram_no_posts')


class MergeTests(unittest.TestCase):
    def test_collector_files_map_onto_the_unified_columns(self):
        run_dir = Path(tempfile.mkdtemp(prefix='ig_merge_'))
        out = run_dir / 'raw' / 'instagram' / 'neet'
        store = CommentStore(out)
        rows = [comment_row(comment('c1', '=1+1 leak'), 'Df1-VeCPfcS', '371', collected_at='2026-11-27T12:00:00Z'),
                comment_row(comment('c2', 'नीट #नीट', created=None), 'Df1-VeCPfcS', '371', parent_id='c1'),
                comment_row(comment('c3', '@nta answer'), 'Df1-VeCPfcS', '371')]
        store.save(rows)
        record = post('Df1-VeCPfcS', 371, comments=3, likes=40, caption='-news #NEET', timestamp_unix=1795700000,
                      date_utc='2026-11-26 13:33:20', video_play_count=900, display_url='https://cdn/i.jpg')
        refresh_tags(record)   # what every merge does for records built from Instagram's JSON
        PostsFile(out).save({'Df1-VeCPfcS': record})
        task = {'platform': 'instagram', 'topic': 'NEET paper leak', 'task_id': 't1', 'state': 'succeeded', 'output_dir': str(out)}
        summary = Merger(run_dir, {'instagram': manifest()}).merge([task], 'run1')
        self.assertEqual(summary['rows'], {'comments': 3, 'posts': 1})
        self.assertEqual(summary['warnings'], [])
        with open(run_dir / 'unified' / 'comments_all.csv', encoding='utf-8-sig', newline='') as handle:
            merged = {row['comment_id']: row for row in csv.DictReader(handle)}
        first = merged['c1']
        self.assertEqual((first['record_id'], first['platform'], first['topic']), ('instagram:c1', 'instagram', 'NEET paper leak'))
        self.assertEqual((first['parent_post_id'], first['parent_post_url']), ('Df1-VeCPfcS', 'https://www.instagram.com/p/Df1-VeCPfcS/'))
        self.assertEqual((first['created_at_utc'], first['collected_at_utc']), ('2026-11-26T13:33:20Z', '2026-11-27T12:00:00Z'))
        self.assertEqual((first['text'], first['csv_escaped_fields']), ("'=1+1 leak", '["text"]'))
        self.assertEqual((merged['c2']['parent_comment_id'], merged['c2']['depth'], merged['c2']['created_at_utc']), ('c1', '2', ''))
        self.assertEqual(merged['c2']['text'], 'नीट #नीट')
        self.assertEqual(merged['c3']['text'], "'@nta answer")
        self.assertEqual(json.loads(first['platform_extra'])['user_id'], '900')
        with open(run_dir / 'unified' / 'posts_all.csv', encoding='utf-8-sig', newline='') as handle:
            merged_post = next(csv.DictReader(handle))
        self.assertEqual((merged_post['post_id'], merged_post['author'], merged_post['reply_count'], merged_post['view_count']),
                         ('Df1-VeCPfcS', 'owner', '3', '900'))
        self.assertEqual((merged_post['text'], merged_post['hashtags'], merged_post['media']),
                         ("'-news #NEET", '["#NEET"]', '["https://cdn/i.jpg"]'))


STUB = textwrap.dedent('''
    import csv, os, sys
    out = sys.argv[sys.argv.index('--output-dir') + 1]
    rows, code, line = int(os.environ['STUB_ROWS']), int(os.environ['STUB_EXIT']), os.environ.get('STUB_LINE', '')
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, 'comments.csv'), 'w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['post_shortcode', 'comment_id', 'text'])
        for n in range(rows):
            writer.writerow(['Df1-VeCPfcS', f'c{n}', 'hello'])
    if line:
        print(line, flush=True)
    sys.exit(code)
''')


class RunnerVerdictTests(unittest.TestCase):
    """The worker's verdict on how an attempt ended, for each exit code the collector uses."""

    def run_stub(self, rows, exit_code, line=''):
        folder = Path(tempfile.mkdtemp(prefix='ig_runner_'))
        stub = folder / 'stub_collector.py'
        stub.write_text(STUB, encoding='utf-8')
        loaded = manifest()
        loaded['command'] = [sys.executable, str(stub)] + loaded['command'][3:]
        loaded['cwd'] = str(folder)
        task = {'task_id': 't1', 'attempt_id': 'a1', 'topic': 'neet', 'topic_slug': 'neet', 'platform': 'instagram',
                'output_dir': str(folder / 'out'), 'run_id': 'test', 'attempt': 1, 'params': loaded['params']}
        with mock.patch.dict(os.environ, {'STUB_ROWS': str(rows), 'STUB_EXIT': str(exit_code), 'STUB_LINE': line}):
            result = AgentRun(loaded, task, emit=lambda event: None).run()
        context = build_context(platform='instagram', manifest=loaded, exit_code=result['exit_code'], marker=result['marker'],
                                tail=result['tail'], traceback_text=result['traceback'], error_lines=result['error_lines'],
                                rule_tail=result['diag_tail'])
        return result, Diagnoser().diagnose(context)

    def test_success_partial_and_failures(self):
        result, _ = self.run_stub(5, 0, '12:00:00 | INFO    | Topic summary: done')
        self.assertEqual((result['outcome'], result['rows']['comments']), (Outcome.SUCCESS, 5))
        result, _ = self.run_stub(5, 3)
        self.assertEqual(result['outcome'], Outcome.PARTIAL)
        result, diagnosis = self.run_stub(0, 1, "12:00:00 | ERROR   | Instagram search found no posts for 'neet'.")
        self.assertEqual((result['outcome'], diagnosis['rule_id']), (Outcome.FAILED, 'instagram_no_posts'))
        result, diagnosis = self.run_stub(2, 4, f'12:00:00 | ERROR   | Collection stopped: {InstagramBlockedError("checkpoint")}')
        self.assertEqual((result['outcome'], diagnosis['rule_id']), (Outcome.FAILED, 'instagram_flagged'))

    def test_no_comments_on_found_posts_is_done_not_retried(self):
        result, diagnosis = self.run_stub(0, 0)
        self.assertTrue(result['marker'].startswith('NO_DATA'))
        self.assertEqual(diagnosis['rule_id'], 'no_data')


class TopicsFileTests(unittest.TestCase):
    def test_one_topic_per_line_hashtags_kept_repeats_dropped(self):
        path = Path(tempfile.mkdtemp(prefix='topics_')) / 'topics.txt'
        path.write_text('\ufeff#ChaloSansad\n\n  NEET   paper leak \nneet paper LEAK\nनीट पेपर लीक\n#chalosansad\n', encoding='utf-8')
        self.assertEqual(load_topics_file(path), ['#ChaloSansad', 'NEET paper leak', 'नीट पेपर लीक'])

    def test_bad_files_are_explained(self):
        folder = Path(tempfile.mkdtemp(prefix='topics_'))
        with self.assertRaisesRegex(ConfigError, 'not found'):
            load_topics_file(folder / 'none.txt')
        (folder / 'ansi.txt').write_bytes('caf\xe9'.encode('cp1252'))
        with self.assertRaisesRegex(ConfigError, 'not UTF-8'):
            load_topics_file(folder / 'ansi.txt')

    def test_large_topic_list_loads_in_order_with_repeats_removed(self):
        expected = [f'Exam result {number}' for number in range(98)]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'topics.txt'
            path.write_text('\n'.join(expected + ['EXAM   RESULT 0', 'exam result 97']), encoding='utf-8')
            topics = load_topics_file(path)
        self.assertEqual(topics, expected)
        self.assertEqual(len(topics), len(unique_topics(topics)))


class SetupCheckTests(unittest.TestCase):
    def test_credentials_or_a_session_file_count_as_set_up(self):
        folder = Path(tempfile.mkdtemp(prefix='setup_'))
        loaded = manifest()
        self.assertIn('--login-only', setup_check_problem(loaded, {'LOCALAPPDATA': str(folder)}))
        self.assertIsNone(setup_check_problem(loaded, {'LOCALAPPDATA': str(folder), 'IG_USERNAME': 'me'}))
        self.assertIsNotNone(setup_check_problem(loaded, {'LOCALAPPDATA': str(folder), 'IG_USERNAME': '  '}))
        session = folder / 'Tributary' / 'instagram' / 'auth.json'
        session.parent.mkdir(parents=True)
        session.write_text('{}', encoding='utf-8')
        self.assertIsNone(setup_check_problem(loaded, {'LOCALAPPDATA': str(folder)}))
        custom = folder / 'elsewhere.json'
        custom.write_text('{}', encoding='utf-8')
        self.assertIsNone(setup_check_problem(loaded, {'LOCALAPPDATA': str(folder / 'x'), 'IG_AUTH_FILE': str(custom)}))

    def test_manifests_without_a_setup_check_are_fine(self):
        self.assertIsNone(setup_check_problem({'login_help': 'x'}, {}))


if __name__ == '__main__':
    unittest.main()
