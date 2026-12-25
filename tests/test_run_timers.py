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

    def test_original_deadline_on_resume(self):
        self.cp.resumed = True
        self.assertIsNone(self.cp._run_limit(86499))
        with patch('pipeline.controlplane.time.time', return_value=86500):
            self.cp.tick()
        self.assertTrue(self.cp.exit_requested.is_set())
        self.assertIn('1440', self.cp.exit_reason)
        self.cp.workers.tick.assert_not_called()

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
