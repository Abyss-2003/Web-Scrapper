"""The runner's verdict on how an attempt ended, using the simulator's copy of the real X collector's output."""

from pathlib import Path
import tempfile
import unittest

from pipeline.config import load_manifest
from pipeline.contract import Outcome
from pipeline.diagnosis import Diagnoser, build_context
from pipeline.runner import AgentRun

ROOT = Path(__file__).resolve().parent.parent


def run_sim(fault):
    manifest = load_manifest('agents/simulator/x.json', 'x', env={}, root=ROOT)
    task = {'task_id': 't0001', 'attempt_id': 'a1', 'topic': 'NEET paper leak', 'topic_slug': 'neet', 'platform': 'x',
            'output_dir': tempfile.mkdtemp(prefix='runner_'), 'run_id': 'test', 'attempt': 1,
            'params': {**manifest['params'], 'fault': fault, 'speed': 10, 'posts': 4, 'comments_per_post': 5}}
    result = AgentRun(manifest, task, emit=lambda event: None).run()
    context = build_context(platform='x', manifest=manifest, exit_code=result['exit_code'], marker=result['marker'],
                            tail=result['tail'], traceback_text=result['traceback'], error_lines=result['error_lines'],
                            rule_tail=result['diag_tail'])
    return result, Diagnoser().diagnose(context)


class RunnerVerdictTests(unittest.TestCase):
    def test_x_error_page_is_a_failed_attempt_with_a_cooldown(self):
        """X answered the search with "Something went wrong": exit code 1 and 0 rows must not count as done."""
        result, diagnosis = run_sim('blank_search@1')
        self.assertEqual((result['exit_code'], result['rows']['comments']), (1, 0))
        self.assertEqual(result['outcome'], Outcome.FAILED)
        self.assertEqual(diagnosis['rule_id'], 'x_search_blank')
        self.assertEqual(diagnosis['action'], 'cooldown_platform')

    def test_topic_without_results_is_done_not_retried(self):
        result, diagnosis = run_sim('no_results@1')
        self.assertEqual((result['exit_code'], result['outcome']), (0, Outcome.SUCCESS))
        self.assertTrue(result['marker'].startswith('NO_DATA'))
        self.assertEqual(diagnosis['rule_id'], 'no_data')


if __name__ == '__main__':
    unittest.main()
