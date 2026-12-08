"""Whole system with simulated collectors: control plane + real worker processes + HTTP API.

Covers self-healing (crash, hang, network error), a worker process dying mid-task, and resuming a run
after the control plane stops. Takes about two minutes.
"""

import csv
import json
from pathlib import Path
import shutil
import socket
import sys
import tempfile
import time
import unittest

from pipeline.config import load_all_manifests, load_pipeline_config
from pipeline.controlplane import ControlPlane
from pipeline.server import DashboardServer
from pipeline.util import kill_tree

ROOT = Path(__file__).resolve().parent.parent


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


class Harness:
    """A throw-away pipeline.json + manifests in a temp folder, pointing at the simulator."""

    def __init__(self, faults, topics, speed=8.0, posts=6, comments=12, stall=5):
        self.dir = Path(tempfile.mkdtemp(prefix='e2e_'))
        platforms = {}
        for name in ('x', 'instagram', 'reddit'):
            manifest = json.loads((ROOT / 'agents' / 'simulator' / f'{name}.json').read_text(encoding='utf-8'))
            manifest['cwd'] = str(ROOT)
            manifest['timeouts'] = {'stall_seconds': stall, 'startup_seconds': 15, 'max_task_minutes': 5}
            manifest['retry'] = {'max_attempts': 4, 'backoff_seconds': [1, 1, 2, 2]}
            path = self.dir / f'{name}.json'
            path.write_text(json.dumps(manifest), encoding='utf-8')
            platforms[name] = {'enabled': True, 'mode': 'local', 'manifest': str(path),
                               'params': {'fault': faults.get(name, 'none'), 'speed': speed, 'posts': posts,
                                          'comments_per_post': comments}}
        self.config_path = self.dir / 'pipeline.json'
        self.config_path.write_text(json.dumps({
            'topics': topics, 'data_dir': str(self.dir / 'data'), 'platforms': platforms,
            'server': {'host': '127.0.0.1', 'port': free_port(), 'token': 'test-token'},
            'policies': {'lease_seconds': 8, 'merge_debounce_seconds': 0.5, 'internet_probe': {'enabled': False},
                         'circuit_breaker': {'failures': 6, 'cooldown_minutes': 1}},
            'diagnosis': {'llm': {'enabled': False}},
        }), encoding='utf-8')
        self.cp = self.httpd = None

    def start(self, resume=None, topics=None):
        config = load_pipeline_config(self.config_path, {'server': {'port': free_port()}})
        manifests = load_all_manifests(config)
        self.cp = ControlPlane(config, manifests, topics=topics, resume=resume, console=False)
        self.httpd = DashboardServer(self.cp, '127.0.0.1', config['server']['port'])
        self.httpd.start()
        self.cp.start()
        return self.cp

    def wait(self, predicate, timeout=150, what='condition'):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return
            time.sleep(0.5)
        states = {task['task_id']: (task['platform'], task['state'], task.get('state_reason')) for task in self.cp.tasks.values()}
        raise AssertionError(f'timed out waiting for {what}; tasks: {states}')

    def stop(self):
        if self.cp:
            self.cp.shutdown()
        if self.httpd:
            self.httpd.stop()
        self.cp = self.httpd = None

    def cleanup(self):
        self.stop()
        shutil.rmtree(self.dir, ignore_errors=True)


class EndToEnd(unittest.TestCase):
    def tearDown(self):
        self.harness.cleanup()

    def test_faults_heal_without_a_person(self):
        self.harness = Harness({'x': 'crash_selector@1', 'instagram': 'hang@1', 'reddit': 'network@1'},
                               ['alpha topic', 'beta topic'])
        cp = self.harness.start(topics=['alpha topic', 'beta topic'])
        self.harness.wait(lambda: cp.state['status'] == 'completed' and cp.state['merge'].get('runs')
                          and cp._merge_requested_at is None and not (cp._merge_thread and cp._merge_thread.is_alive()),
                          what='run completion')
        tasks = list(cp.tasks.values())
        self.assertEqual({task['state'] for task in tasks}, {'succeeded'})
        self.assertTrue(all(task['claims'] == 2 for task in tasks), [task['claims'] for task in tasks])
        incidents = list(cp.state['incidents'].values())
        rules = {incident['diagnosis'].get('rule_id') for incident in incidents}
        self.assertTrue({'selector_timeout', 'stalled', 'network_down'} <= rules, rules)
        self.assertTrue(all(incident['status'] == 'resolved' for incident in incidents))
        # A traceback seen live and the exit it causes count once; each fault fired once per topic.
        self.assertTrue(all(incident['count'] == len(incident['attempt_ids']) for incident in incidents))
        for rule in ('selector_timeout', 'stalled', 'network_down'):
            self.assertEqual(sum(i['count'] for i in incidents if i['diagnosis'].get('rule_id') == rule), 2, rule)
        unified = Path(cp.state['merge']['outputs']['comments'])
        with open(unified, encoding='utf-8-sig', newline='') as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual({row['platform'] for row in rows}, {'x', 'instagram', 'reddit'})
        self.assertEqual({row['topic'] for row in rows}, {'alpha topic', 'beta topic'})
        self.assertEqual(len(rows), len({(row['topic'], row['record_id']) for row in rows}))
        self.assertEqual(cp.state['merge']['rows'], len(rows))
        self.assertTrue((cp.run_dir / 'report.md').exists())
        self.assertTrue((cp.run_dir / 'logs' / 'pipeline.jsonl').stat().st_size > 0)

    def test_dead_worker_loses_its_task_back_to_the_queue(self):
        self.harness = Harness({}, ['gamma topic'], speed=0.8)
        cp = self.harness.start(topics=['gamma topic'])
        x_task = next(task for task in cp.tasks.values() if task['platform'] == 'x')
        self.harness.wait(lambda: x_task['state'] == 'running' and (x_task.get('progress') or {}).get('stage') == 'search',
                          what='x task running')
        worker = cp.state['workers'][x_task['worker_id']]
        self.assertTrue(kill_tree(worker['pid']))          # the worker (and, via its job object, the collector) dies
        self.harness.wait(lambda: x_task['state'] == 'succeeded', timeout=120, what='x task recovery')
        self.assertGreaterEqual(x_task['claims'], 2)
        lost = [i for i in cp.state['incidents'].values() if i['diagnosis'].get('rule_id') == 'worker_lost']
        self.assertTrue(lost and lost[0]['status'] == 'resolved')

    def test_resume_after_the_control_plane_stops(self):
        self.harness = Harness({}, ['delta topic', 'epsilon topic'], speed=1.5)
        cp = self.harness.start(topics=['delta topic', 'epsilon topic'])
        self.harness.wait(lambda: sum(task['state'] == 'succeeded' for task in cp.tasks.values()) >= 2, what='two finished tasks')
        finished = {task_id: task['claims'] for task_id, task in cp.tasks.items() if task['state'] == 'succeeded'}
        run_id = cp.run_id
        self.harness.stop()                                  # like Ctrl+C mid-run
        cp = self.harness.start(resume=run_id)
        self.harness.wait(lambda: cp.state['status'] == 'completed', what='resumed run completion')
        self.assertEqual({task['state'] for task in cp.tasks.values()}, {'succeeded'})
        for task_id, claims in finished.items():
            self.assertEqual(cp.tasks[task_id]['claims'], claims, 'a finished task was run again')
        self.assertEqual(cp.state['restarts'], 1)


if __name__ == '__main__':
    unittest.main()
