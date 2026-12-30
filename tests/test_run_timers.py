import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from pipeline.config import ConfigError, load_pipeline_config


class RunTimersTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'pipeline.json'
        self.path.write_text('{"platforms":{"x":{},"reddit":{}},"analysis":{"summary_seconds":77}}')
        self.env = self.path.with_name('.env')
        isolated = patch.dict(os.environ, {}, clear=True)
        isolated.start()
        self.addCleanup(isolated.stop)

    def test_schedule(self):
        self.env.write_text("""PIPELINE_LIVE_MERGE_SECONDS=0
PIPELINE_MERGE_DEBOUNCE_SECONDS=1
PIPELINE_VADER_SECONDS=2
PIPELINE_YOUTUBE_SECONDS=3
PIPELINE_GROQ_CLASSIFICATION_SECONDS=4
PIPELINE_GROQ_CLASSIFICATION_COMMENTS=5
PIPELINE_GROQ_CLASSIFICATION_BATCH_SIZE=64
PIPELINE_GROQ_SUMMARY_SECONDS=6
PIPELINE_RELATED_CHECK_MINUTES=7
PIPELINE_CONTINUOUS_PAUSE_SECONDS=8
PIPELINE_X_PASS_PAUSE_MINUTES=0
PIPELINE_INSTAGRAM_PASS_PAUSE_MINUTES=9""")
        cfg = load_pipeline_config(self.path)
        self.assertEqual(cfg['analysis'], dict(enabled=True, local_seconds=2, youtube_seconds=3,
                         classification_seconds=4, classification_comments=5,
                         classification_batch_size=64, summary_seconds=6))
        self.assertEqual(cfg['policies']['live_merge_seconds'], 0)
        self.assertEqual(cfg['policies']['merge_debounce_seconds'], 1)
        self.assertEqual(cfg['policies']['continuous_pause_seconds'], 8)
        self.assertEqual(cfg['related_topics']['check_every_minutes'], 7)
        self.assertEqual(cfg['platforms']['x']['pass_pause_minutes'], 0)
        self.assertNotIn('pass_pause_minutes', cfg['platforms']['reddit'])
        self.assertNotIn('instagram', cfg['platforms'])

    def test_precedence(self):
        self.env.write_text('PIPELINE_GROQ_SUMMARY_SECONDS=\nPIPELINE_CONTINUOUS_PAUSE_SECONDS=25')
        os.environ['PIPELINE_CONTINUOUS_PAUSE_SECONDS'] = '30'
        cfg = load_pipeline_config(self.path)
        self.assertEqual(cfg['analysis']['summary_seconds'], 77)
        self.assertEqual(cfg['policies']['continuous_pause_seconds'], 30)
        explicit = {'policies': {'continuous_pause_seconds': 12}}
        self.assertEqual(load_pipeline_config(self.path, explicit)['policies']['continuous_pause_seconds'], 12)

    def test_invalid_timer_names_setting_without_echoing_value(self):
        for variable in ('PIPELINE_YOUTUBE_SECONDS', 'PIPELINE_GROQ_CLASSIFICATION_BATCH_SIZE'):
            for bad in ('0', '-1', '1.5', 'secret', '10m'):
                with self.subTest(variable=variable, bad=bad):
                    self.env.write_text(f'{variable}={bad}')
                    with self.assertRaisesRegex(ConfigError, variable) as error:
                        load_pipeline_config(self.path)
                    self.assertNotIn('secret', str(error.exception))

    def test_run_limit_settings(self):
        defaults = load_pipeline_config(self.path)['policies']
        self.assertEqual(defaults['max_runtime_minutes'], 1440)
        for key in ('max_comments', 'max_relevant_comments', 'no_new_comments_minutes'):
            self.assertEqual(defaults[key], 0)
        self.env.write_text('PIPELINE_MAX_RUNTIME_MINUTES=60\nPIPELINE_MAX_COMMENTS=10000\n'
                            'PIPELINE_MAX_RELEVANT_COMMENTS=3000\nPIPELINE_NO_NEW_COMMENTS_MINUTES=15')
        policies = load_pipeline_config(self.path)['policies']
        self.assertEqual([policies[k] for k in ('max_runtime_minutes', 'max_comments',
                          'max_relevant_comments', 'no_new_comments_minutes')], [60, 10000, 3000, 15])
        for setting in ('MAX_RUNTIME_MINUTES=0', 'MAX_COMMENTS=-1', 'MAX_RELEVANT_COMMENTS=1.2',
                        'NO_NEW_COMMENTS_MINUTES=-1'):
            self.env.write_text('PIPELINE_' + setting)
            with self.assertRaises(ConfigError):
                load_pipeline_config(self.path)


class StopConditions(unittest.TestCase):
    def setUp(self):
        from pipeline.controlplane import ControlPlane
        import threading
        from unittest.mock import Mock
        cp = self.cp = ControlPlane.__new__(ControlPlane)
        cp.policies = {'continuous': True}
        cp.state = {'created_ts': 100, 'merge': {'rows': 4}}
        cp.lock = threading.RLock()
        cp.log = cp.store = cp.workers = Mock()
        cp.exit_requested = threading.Event()
        cp._check_dashboard_closed = Mock()

    def test_active_runtime_excludes_stopped_time_across_resumes(self):
        cp = self.cp
        cp.resumed = True
        # 10 hours already accumulated in an earlier session; PC was off for 5 hours before resuming at t=54100.
        cp.state = {'created_ts': 100, 'active_seconds': 36000.0, 'merge': {'rows': 4}}
        cp._active_checkpoint_ts = 54100.0
        cp._active_dirty_ts = 54100.0
        cp._limit_reached = False
        # 13h 59m 59s into the resumed session -> 23h 59m 59s active (28h 59m 59s wall-clock): still under 24h.
        self.assertIsNone(cp._run_limit(54100.0 + 50399.0))
        # Simulate normal 1s ticks advancing active_seconds to 86399s, then crossing 86400s.
        cp.state['active_seconds'] = 86399.0
        cp._active_checkpoint_ts = 104499.0
        with patch('pipeline.controlplane.time.time', return_value=104500.0):
            cp.tick()
        self.assertTrue(cp.exit_requested.is_set())
        self.assertTrue(cp.state['limit_reached'])
        self.assertIn('1440', cp.exit_reason)
        cp.workers.tick.assert_not_called()

    def test_sleep_gap_in_tick_does_not_burn_active_runtime(self):
        from unittest.mock import Mock
        cp = self.cp
        cp.policies['lease_seconds'] = 45
        cp._maybe_live_merge = Mock()
        cp._maybe_merge = Mock()
        cp.state = {'created_ts': 100, 'active_seconds': 1000.0, 'merge': {'rows': 4},
                    'task_order': [], 'tasks': {}, 'platforms': {}, 'workers': {}, 'status': 'running'}
        cp._active_checkpoint_ts = 1000.0
        cp._active_dirty_ts = 1000.0
        cp._limit_reached = False
        # Machine slept for 5 hours while process stayed open.
        with patch('pipeline.controlplane.time.time', return_value=19000.0):
            cp.tick()
        self.assertFalse(cp.exit_requested.is_set())
        self.assertEqual(cp.state['active_seconds'], 1001.0)

    def test_counts_and_idle(self):
        cp = self.cp
        cp.policies.update(no_new_comments_minutes=1)
        self.assertIsNone(cp._run_limit(159))
        self.assertIn('No increase', cp._run_limit(160))
        with patch('pipeline.controlplane.time.time', return_value=155):
            cp.record_analysis_counts(2, 3)
        with patch('pipeline.controlplane.time.time', return_value=200):
            cp.record_analysis_counts(2, 4)
        self.assertIsNone(cp._run_limit(214))
        self.assertIn('No increase', cp._run_limit(215))
        cp.policies.update(max_comments=6)
        self.assertIn('Collected 6', cp._run_limit(200))
        cp.policies.update(max_comments=0, max_relevant_comments=4)
        self.assertIn('Groq retained 4', cp._run_limit(200))


class ResumeAllTest(unittest.TestCase):
    def _write_run(self, data_dir, run_id, status, created_ts, *, stop_requested=False, limit_reached=False,
                   task_state='queued', window=None):
        from pipeline.store import STATE_VERSION
        import json
        run_dir = Path(data_dir) / 'runs' / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        state = {
            'version': STATE_VERSION,
            'run_id': run_id,
            'created_ts': created_ts,
            'status': status,
            'stop_requested': stop_requested,
            'limit_reached': limit_reached,
            'tasks': {'t1': {'task_id': 't1', 'state': task_state, 'platform': 'x', 'params': {}}},
            'task_order': ['t1'],
            'platforms': {},
            'workers': {},
            'topics': ['Exam'],
            'topic_parents': {},
            'incidents': {},
            'incident_order': [],
            'next_task_number': 2,
            'next_incident_number': 1,
            'merge': {'status': 'idle', 'last_at': None, 'outputs': {}, 'rows': 0, 'platform_rows': {}, 'runs': 0},
        }
        if window is not None:
            state['window'] = window
        (run_dir / 'state.json').write_text(json.dumps(state), encoding='utf-8')

    def test_find_stopped_runs_filters_and_orders_runs(self):
        from pipeline.controlplane import find_stopped_runs
        with tempfile.TemporaryDirectory() as tmp:
            self._write_run(tmp, 'r_done', 'completed', 100, task_state='succeeded')
            self._write_run(tmp, 'r_limit', 'stopped', 150, limit_reached=True)
            self._write_run(tmp, 'r_second', 'running', 300)
            self._write_run(tmp, 'r_first', 'stopped', 200)
            self._write_run(tmp, 'r_saved', 'completed', 400, stop_requested=True, task_state='queued')
            self.assertEqual(find_stopped_runs(tmp), ['r_first', 'r_second', 'r_saved'])

    def test_resume_all_runs_sequentially_and_stops_on_interrupt(self):
        import io
        from contextlib import redirect_stdout
        from pipeline.__main__ import main
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = root / 'pipeline.json'
            cfg.write_text('{"data_dir":"data","platforms":{"x":{}}}', encoding='utf-8')
            self._write_run(root / 'data', 'r1', 'stopped', 100)
            self._write_run(root / 'data', 'r2', 'stopped', 200)
            self._write_run(root / 'data', 'r3', 'completed', 300, task_state='succeeded')

            seen = []
            def fake_one(run_args, **kwargs):
                seen.append((run_args.resume, kwargs.get('resume_all'), run_args.no_browser))
                return 0, False

            with patch('pipeline.__main__._run_one_up', side_effect=fake_one), redirect_stdout(io.StringIO()):
                code = main(['up', '--config', str(cfg), '--resume-all', '--no-browser'])
            self.assertEqual(code, 0)
            self.assertEqual(seen, [('r1', True, True), ('r2', True, True)])

            seen.clear()
            with patch('pipeline.__main__._run_one_up', return_value=(0, True)) as mock_one, \
                    redirect_stdout(io.StringIO()):
                code = main(['up', '--config', str(cfg), '--resume-all', '--no-browser'])
            self.assertEqual(code, 0)
            self.assertEqual(mock_one.call_count, 1)

            with redirect_stdout(io.StringIO()), patch('sys.stderr', io.StringIO()):
                with self.assertRaises(SystemExit):
                    main(['up', '--resume', '--resume-all'])

    def test_resume_preserves_anchored_window_across_shutdown(self):
        import io
        from contextlib import redirect_stdout
        from pipeline import __main__ as cli
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = root / 'pipeline.json'
            cfg.write_text('{"data_dir":"data","platforms":{"x":{"enabled":true,"manifest":"agents/x/agent.json"}},"analysis":{"enabled":false}}',
                           encoding='utf-8')
            (root / 'agents' / 'x').mkdir(parents=True)
            (root / 'agents' / 'x' / 'agent.json').write_text('{"command":["echo"]}', encoding='utf-8')
            self._write_run(root / 'data', 'r_win', 'stopped', 1000,
                            window={'from': '2026-12-25T10:00:00+05:30', 'to': '', 'days': ''})
            with patch('pipeline.controlplane.ControlPlane') as control, patch('pipeline.server.DashboardServer'), \
                    patch.object(cli.signal, 'signal'), redirect_stdout(io.StringIO()):
                control.return_value.run_dir = root / 'data' / 'runs' / 'r_win'
                control.return_value.policies = {}
                control.return_value.stopping.wait.return_value = True
                code = cli.main(['up', '--config', str(cfg), '--resume', 'r_win', '--no-browser'])
            self.assertEqual(code, 0)
            manifests = control.call_args.args[1]
            self.assertEqual(manifests['x']['params']['date_from'], '2026-12-25T10:00:00+05:30')
            self.assertEqual(manifests['x']['params']['date_to'], '')
