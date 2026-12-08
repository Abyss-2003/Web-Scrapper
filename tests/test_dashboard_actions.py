"""The dashboard's folder actions: "+ Topics" creates a topic's folders at once and says where they are, the 📂
buttons open the right place (Explorer replaced by a recorder), and pipeline/desktop.py's Explorer handling.

No collector runs: the control plane is built but its workers are never started."""

import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request

from pipeline import desktop
from pipeline.config import load_all_manifests, load_pipeline_config
from pipeline.controlplane import ControlPlane
from pipeline.server import DashboardServer
from pipeline.util import topic_slug
from tests.test_end_to_end import Harness, free_port

PLATFORMS = ('x', 'instagram', 'reddit')


class PlaneCase(unittest.TestCase):
    def setUp(self):
        self.harness = Harness({}, ['alpha topic'])
        self.addCleanup(self.harness.cleanup)
        config = load_pipeline_config(self.harness.config_path, {'server': {'port': free_port()}})
        self.port = config['server']['port']
        self.cp = self.harness.cp = ControlPlane(config, load_all_manifests(config), topics=['alpha topic'], console=False)

    def topic_dir(self, topic):
        return self.cp.run_dir / 'topics' / topic_slug(topic)


class TopicFolderTests(PlaneCase):
    def test_planned_topics_have_their_folders_before_any_collector_starts(self):
        for platform in PLATFORMS:
            self.assertTrue((self.cp.run_dir / 'raw' / platform / topic_slug('alpha topic')).is_dir(), platform)
        self.assertTrue(self.topic_dir('alpha topic').is_dir())
        self.assertEqual({task['state'] for task in self.cp.tasks.values()}, {'queued'}, 'nothing has run')

    def test_a_topic_added_from_the_dashboard_gets_its_folders_and_the_message_says_where(self):
        result = self.cp.action('add_topics', topics=['Beta Topic'])
        folder = self.topic_dir('Beta Topic')
        self.assertTrue(folder.is_dir())
        self.assertEqual(result['folders'], {'Beta Topic': str(folder)})
        self.assertEqual(result['message'], f'Added "Beta Topic" (3 task(s)). Its folder: {folder}')
        for platform in PLATFORMS:
            self.assertTrue((self.cp.run_dir / 'raw' / platform / topic_slug('Beta Topic')).is_dir(), platform)

    def test_several_topics_point_to_the_topics_folder(self):
        result = self.cp.action('add_topics', topics=['gamma', 'delta', 'gamma'])
        self.assertEqual(set(result['folders']), {'gamma', 'delta'})
        self.assertIn(f'Added 2 topics (6 task(s)). Each has its own folder in {self.cp.run_dir / "topics"}',
                      result['message'])

    def test_the_same_topic_in_another_case_is_neither_planned_again_nor_given_a_second_folder(self):
        result = self.cp.action('add_topics', topics=['ALPHA TOPIC'])
        self.assertEqual(result['message'], 'Already in this run: alpha topic')
        self.assertEqual(result['folders'], {'alpha topic': str(self.topic_dir('alpha topic'))})
        self.assertEqual([path.name for path in (self.cp.run_dir / 'topics').iterdir()], [topic_slug('alpha topic')])
        self.assertEqual(len(self.cp.tasks), 3)

    def test_a_folder_that_cannot_be_made_does_not_stop_the_planning(self):
        with mock.patch.object(Path, 'mkdir', side_effect=OSError('read-only disk')):
            result = self.cp.action('add_topics', topics=['epsilon'])
        self.assertIn('Added "epsilon"', result['message'])
        self.assertEqual(sum(task['topic'] == 'epsilon' for task in self.cp.tasks.values()), 3)

    def test_what_the_folder_buttons_show(self):
        self.assertEqual(self.cp.folder_to_show(), self.cp.run_dir, 'before the first merge: the run folder')
        unified = self.cp.run_dir / 'unified' / 'comments_all.csv'
        unified.parent.mkdir(parents=True)
        with self.cp.lock:
            self.cp.state['merge']['outputs'] = {'comments': str(unified)}
        self.assertEqual(self.cp.folder_to_show(), unified.parent, 'the folder while the file is not there')
        unified.write_text('comment_id\n', encoding='utf-8')
        self.assertEqual(self.cp.folder_to_show(), unified, 'then the file itself, shown selected')
        self.assertEqual(self.cp.folder_to_show('ALPHA topic'), self.topic_dir('alpha topic'))
        (self.topic_dir('alpha topic') / 'comments.csv').write_text('comment_id\n', encoding='utf-8')
        self.assertEqual(self.cp.folder_to_show('alpha topic'), self.topic_dir('alpha topic') / 'comments.csv')
        self.assertIsNone(self.cp.folder_to_show('never added'))

    def test_a_deleted_topic_folder_is_made_again_when_asked_for(self):
        folder = self.topic_dir('alpha topic')
        folder.rmdir()
        self.assertEqual(self.cp.folder_to_show('alpha topic'), folder)
        self.assertTrue(folder.is_dir())


class SignInOnCardsTests(PlaneCase):
    def test_each_card_gets_its_sign_in_date_but_never_a_cookie_value_or_a_path(self):
        auth = Path(tempfile.mkdtemp(prefix='card_session_')) / 'auth.json'
        auth.write_text(json.dumps({'cookies': [{'name': 'sessionid', 'value': 'secret-value', 'domain': '.instagram.com',
                                                 'expires': time.time() + 20.5 * 86400}]}), encoding='utf-8')
        self.cp.manifests['instagram']['session'] = {'storage_state': [str(auth)], 'cookie': 'sessionid',
                                                     'domain': 'instagram.com', 'credentials_env': ['IG_USERNAME', 'IG_PASSWORD']}
        self.cp.env = {}
        self.cp._sessions_cache = (0, {})
        snapshot = self.cp.snapshot()
        cards = {platform['platform']: platform for platform in snapshot['platforms']}
        session = cards['instagram']['session']
        self.assertEqual((session['state'], session['days_left'], session['automatic']), ('expiring', 20, False))
        self.assertIn('in 20 days', session['message'])
        self.assertIsNone(cards['x']['session'], 'a manifest without a "session" block shows nothing')
        text = json.dumps(snapshot)
        self.assertNotIn('secret-value', text)
        self.assertNotIn(str(auth).replace('\\', '\\\\'), text)

    def test_the_dates_are_read_again_only_every_ten_minutes(self):
        with mock.patch('pipeline.controlplane.all_statuses', return_value=[]) as statuses:
            self.cp._sessions_cache = (0, {})
            self.cp.session_views()
            self.cp.session_views()
            self.assertEqual(statuses.call_count, 1)
            self.cp._sessions_cache = (time.time() - 601, {})
            self.cp.session_views()
            self.assertEqual(statuses.call_count, 2)


class OpenFolderEndpointTests(PlaneCase):
    def setUp(self):
        super().setUp()
        self.harness.httpd = DashboardServer(self.cp, '127.0.0.1', self.port)
        self.harness.httpd.start()
        self.shown = []
        patcher = mock.patch('pipeline.server.reveal', lambda path: self.shown.append(Path(path)) or True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def post(self, action, body):
        request = urllib.request.Request(f'http://127.0.0.1:{self.port}/api/control/{action}', method='POST',
                                         data=json.dumps(body).encode('utf-8'),
                                         headers={'Content-Type': 'application/json', 'X-Pipeline-Token': 'test-token'})
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read())

    def test_the_toolbar_button_opens_the_output_and_says_where(self):
        status, data = self.post('open_folder', {})
        self.assertEqual((status, data['ok'], data['path']), (200, True, str(self.cp.run_dir)))
        self.assertEqual(self.shown, [self.cp.run_dir])
        self.assertEqual(data['message'], f'Opened in Explorer: {self.cp.run_dir}')

    def test_a_topic_button_opens_that_topics_folder(self):
        status, data = self.post('open_folder', {'topic': 'alpha topic'})
        self.assertEqual((status, self.shown), (200, [self.topic_dir('alpha topic')]))
        merged = self.topic_dir('alpha topic') / 'comments.csv'
        merged.write_text('comment_id\n', encoding='utf-8')
        status, data = self.post('open_folder', {'topic': 'alpha topic'})
        self.assertEqual(self.shown[-1], merged)
        self.assertIn('(with comments.csv selected)', data['message'])

    def test_bad_requests_open_nothing(self):
        self.assertEqual(self.post('open_folder', {'topic': 'not in this run'})[0], 400)
        self.assertEqual(self.post('open_folder', {'topic': ['a list']})[0], 400)
        self.assertEqual(self.shown, [])

    def test_explorer_that_does_not_start_still_gives_the_path(self):
        with mock.patch('pipeline.server.reveal', return_value=False):
            status, data = self.post('open_folder', {})
        self.assertEqual((status, data['ok'], data['path'], data['message']), (200, False, str(self.cp.run_dir), None))

    def test_adding_topics_over_http_returns_their_folders(self):
        status, data = self.post('add_topics', {'topics': 'zeta topic'})
        self.assertEqual(status, 200)
        self.assertEqual(data['folders'], {'zeta topic': str(self.topic_dir('zeta topic'))})
        self.assertTrue(self.topic_dir('zeta topic').is_dir())


class RevealTests(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix='reveal_'))
        self.file = self.dir / 'unified' / 'comments_all.csv'
        self.file.parent.mkdir()
        self.file.write_text('comment_id\n', encoding='utf-8')

    def test_a_path_that_does_not_exist_is_not_opened(self):
        with mock.patch.object(desktop.subprocess, 'Popen') as popen:
            self.assertFalse(desktop.reveal(self.dir / 'missing'))
        popen.assert_not_called()

    @unittest.skipUnless(os.name == 'nt', 'Windows Explorer')
    def test_a_file_is_shown_selected_and_a_folder_is_opened_then_brought_forward(self):
        with mock.patch.object(desktop.subprocess, 'Popen') as popen, mock.patch.object(desktop.threading, 'Thread') as thread, \
                mock.patch.object(desktop, 'explorer_windows', return_value=[(11, 'unified - File Explorer')]):
            self.assertTrue(desktop.reveal(self.file))
            command = popen.call_args.args[0]
            self.assertTrue(command.startswith('"') and 'explorer.exe" /select,"' in command, command)
            self.assertTrue(command.endswith(f'/select,"{self.file}"'), command)
            self.assertEqual(thread.call_args.kwargs['args'], ('unified', {11}), 'windows open before are known')
            thread.return_value.start.assert_called_once()
            self.assertTrue(desktop.reveal(self.file.parent))
            self.assertTrue(popen.call_args.args[0].endswith(f'explorer.exe" "{self.file.parent}"'))

    @unittest.skipUnless(os.name == 'nt', 'Windows Explorer')
    def test_explorer_that_cannot_start_is_reported(self):
        with mock.patch.object(desktop.subprocess, 'Popen', side_effect=OSError('not found')), \
                mock.patch.object(desktop.threading, 'Thread') as thread:
            self.assertFalse(desktop.reveal(self.file))
        thread.assert_not_called()

    def test_the_new_window_is_preferred_over_one_already_open(self):
        listings = iter([[(1, 'unified - File Explorer')], [(2, 'unified - File Explorer'), (1, 'unified - File Explorer')]])
        activated = []
        with mock.patch.object(desktop, 'explorer_windows', lambda: next(listings)), \
                mock.patch.object(desktop, 'activate', lambda hwnd: activated.append(hwnd) or True), \
                mock.patch.object(desktop.time, 'sleep'):
            self.assertTrue(desktop.bring_to_front('unified', before={1}, seconds=5))
        self.assertEqual(activated, [2])

    def test_an_already_open_window_is_used_when_no_new_one_appears(self):
        clock = iter([0, 0, 1, 2, 3, 4, 5, 6])
        activated = []
        with mock.patch.object(desktop, 'explorer_windows', return_value=[(1, 'Unified - File Explorer')]), \
                mock.patch.object(desktop, 'activate', lambda hwnd: activated.append(hwnd) or True), \
                mock.patch.object(desktop.time, 'monotonic', lambda: next(clock)), mock.patch.object(desktop.time, 'sleep'):
            self.assertTrue(desktop.bring_to_front('unified', before={1}, seconds=5))
        self.assertEqual(activated, [1], 'Explorer reused the window it already had on that folder')

    def test_no_window_means_false_without_errors(self):
        clock = iter(range(0, 100))
        with mock.patch.object(desktop, 'explorer_windows', return_value=[(5, 'Downloads - File Explorer')]), \
                mock.patch.object(desktop.time, 'monotonic', lambda: next(clock)), mock.patch.object(desktop.time, 'sleep'):
            self.assertFalse(desktop.bring_to_front('unified', seconds=3))

    @unittest.skipUnless(os.name == 'nt', 'Windows API')
    def test_the_real_window_list_can_be_read(self):
        windows = desktop.explorer_windows()
        self.assertIsInstance(windows, list)
        self.assertTrue(all(isinstance(hwnd, int) and isinstance(title, str) for hwnd, title in windows))


if __name__ == '__main__':
    unittest.main()


class KeywordAndQueueTests(PlaneCase):
    def order(self):
        return [(self.cp.tasks[tid]['topic'], self.cp.tasks[tid]['platform']) for tid in self.cp.state['task_order']]

    def test_keywords_are_queued_with_their_topic_and_share_its_folder(self):
        self.cp.action('add_topics', topics=['beta'])
        result = self.cp.action('add_keywords', topic='ALPHA topic', keywords=['alpha leak', 'beta', 'alpha leak'])
        self.assertIn('alpha leak', result['message'])
        self.assertIn('skipped', result['message'])
        self.assertEqual(self.cp.state['keywords'], {'alpha topic': ['alpha leak']})
        topics = [topic for topic, _ in self.order()]
        self.assertEqual(topics, ['alpha topic'] * 3 + ['alpha leak'] * 3 + ['beta'] * 3)
        task = next(t for t in self.cp.tasks.values() if t['topic'] == 'alpha leak')
        self.assertEqual((task['csv_topic'], task['parent_topic']), ('alpha topic', 'alpha topic'))
        self.assertNotIn('alpha leak', self.cp.state['topics'])
        self.assertEqual(self.cp.folder_to_show('alpha leak'), self.topic_dir('alpha topic'))
        self.assertEqual(self.cp.snapshot()['run']['keywords'], {'alpha topic': ['alpha leak']})

    def test_a_new_topic_can_come_with_keywords(self):
        result = self.cp.action('add_topics', topics=['gamma'], keywords=['gamma one', 'gamma two'])
        self.assertIn('2 keyword(s)', result['message'])
        self.assertEqual(self.cp.state['keywords']['gamma'], ['gamma one', 'gamma two'])

    def claim(self, platform):
        return self.cp.worker_claim({'platform': platform, 'worker_id': f'w-{platform}', 'host': 'h', 'local': True})

    def sections(self):
        return [(item['section'], item['topic']) for item in self.cp.queue_view()]

    def test_moving_a_topic_up_next_brings_its_keywords_and_related_topics(self):
        self.cp.action('add_topics', topics=['beta', 'gamma'])
        self.cp.add_topics(['beta related'], source='related', parent='beta')
        self.cp.add_keywords('beta', ['beta kw'])
        self.claim('x')   # alpha is being collected
        self.cp.action('reorder_topics', order=['gamma', 'beta'])
        # alpha is the topic being collected, so it stays first; the order is what comes next
        self.assertEqual(self.cp.state['topics'], ['alpha topic', 'gamma', 'beta', 'beta related'])
        groups = list(dict.fromkeys(topic for topic, _ in self.order()))
        self.assertEqual(groups, ['alpha topic', 'gamma', 'beta', 'beta kw', 'beta related'])
        self.assertEqual(self.sections(), [('running', 'alpha topic'), ('next', 'gamma'), ('next', 'beta')])

    def test_one_topic_at_a_time_with_its_subtopics(self):
        self.cp.action('add_topics', topics=['beta'])
        self.cp.add_keywords('alpha topic', ['alpha kw'])
        first = self.claim('x')['task']
        self.assertEqual(first['topic'], 'alpha topic')
        self.cp.tasks[first['task_id']]['state'] = 'succeeded'
        self.cp.state['workers']['w-x']['status'] = 'idle'
        self.assertEqual(self.claim('x')['task']['topic'], 'alpha kw', 'the keyword runs within its topic')
        self.cp.tasks[next(t for t in self.cp.tasks if self.cp.tasks[t]['topic'] == 'alpha kw' and self.cp.tasks[t]['platform'] == 'x')]['state'] = 'succeeded'
        reply = self.claim('x')
        self.assertIsNone(reply['task'], 'beta waits while alpha is unfinished on the other platforms')
        self.assertIn('alpha topic', reply['reason'])

    def test_stop_and_save_takes_the_running_topic_out_and_the_queue_waits(self):
        self.cp.action('add_topics', topics=['beta', 'gamma'])
        task = self.claim('x')['task']
        result = self.cp.action('stop_run')
        self.assertIn('click Start', result['message'])
        alpha = [t for t in self.cp.tasks.values() if t['topic'] == 'alpha topic']
        self.assertTrue(all(t['closed'] == 'finished' for t in alpha))
        self.assertEqual(self.cp.tasks[task['task_id']]['cancel_intent'], 'stop', 'the running collector saves')
        self.assertEqual({t['state'] for t in self.cp.tasks.values() if t['topic'] != 'alpha topic'}, {'queued'})
        self.assertEqual(self.sections(), [('next', 'beta'), ('next', 'gamma'), ('finished', 'alpha topic')])
        self.assertIsNone(self.claim('instagram')['task'], 'nothing starts until Start')
        self.cp.action('retry_failed')
        self.assertTrue(all(t['state'] == 'cancelled' for t in alpha if t['task_id'] != task['task_id']),
                        'Retry failed does not bring back a finished topic')
        self.cp.action('start_queue')
        self.assertEqual(self.claim('instagram')['task']['topic'], 'beta')

    def test_finish_and_remove(self):
        self.cp.action('add_topics', topics=['beta', 'gamma'])
        self.cp.action('remove_topic', topic='gamma')
        self.cp.action('finish_topic', topic='alpha topic')
        self.assertEqual(self.sections(), [('running', 'beta'), ('finished', 'alpha topic'), ('finished', 'gamma')])
        self.assertTrue(self.cp.queue_view()[2]['removed'])
        self.assertFalse(self.cp.queue_view()[1]['removed'])
        self.assertEqual(self.claim('reddit')['task']['topic'], 'beta')

    def test_after_stop_and_save_the_counters_start_over_for_the_next_topic(self):
        self.cp.action('add_topics', topics=['beta'])
        task = self.claim('x')['task']
        self.cp.tasks[task['task_id']]['items'] = 120
        self.assertEqual(self.cp.snapshot()['current']['topic'], 'alpha topic')
        self.cp._snapshot_cache = (0, None)
        self.assertEqual(self.cp.snapshot()['current']['items'], 120)
        self.cp.action('stop_run')
        self.cp._snapshot_cache = (0, None)
        snap = self.cp.snapshot()
        self.assertEqual((snap['current']['topic'], snap['current']['items'], snap['current']['rows']), ('beta', 0, 0))
        self.assertTrue(snap['current']['path'].endswith(str(Path(topic_slug('beta')) / 'comments.csv')))
        self.assertEqual(snap['last_saved']['topics'][0]['topic'], 'alpha topic')

    def test_pause_holds_the_topic_runs_the_next_then_allows_resume(self):
        self.cp.action('add_topics', topics=['beta', 'gamma'])
        task = self.claim('x')['task']
        self.cp.tasks[task['task_id']]['items'] = 50
        result = self.cp.action('hold_topic')
        self.assertIn('"alpha topic" is on hold', result['message'])
        self.assertEqual(self.cp.tasks[task['task_id']]['cancel_intent'], 'hold')
        self.cp._task_cancelled(self.cp.tasks[task['task_id']], {'rows': {'comments': 50}})
        self.assertEqual(self.cp.tasks[task['task_id']]['state'], 'queued')
        self.assertEqual(self.sections(), [('running', 'beta'), ('held', 'alpha topic'), ('next', 'gamma')])
        self.assertEqual(self.claim('instagram')['task']['topic'], 'beta', 'the next topic runs in its place')
        self.cp._snapshot_cache = (0, None)
        self.assertEqual(self.cp.snapshot()['current']['topic'], 'beta', 'the dashboard shows the next topic')
        self.assertFalse(self.cp.action('resume_topic', topic='alpha topic')['ok'], 'not while beta runs')
        for t in self.cp.tasks.values():
            if t['topic'] == 'beta':
                t['state'] = 'succeeded'
        self.cp.state['workers']['w-instagram']['status'] = 'idle'
        self.assertIsNone(self.claim('instagram')['task'], 'gamma does not start: alpha waits for Resume')
        self.cp._check_completion()
        self.assertEqual(self.cp.state['status'], 'on_hold')
        self.assertTrue(self.cp.action('resume_topic', topic='alpha topic')['ok'])
        self.assertEqual(self.claim('reddit')['task']['topic'], 'alpha topic')
        self.cp._snapshot_cache = (0, None)
        current = self.cp.snapshot()['current']
        self.assertEqual((current['topic'], current['items']), ('alpha topic', 50), 'its numbers are back')

    def test_resume_after_stop_and_save(self):
        self.cp.action('add_topics', topics=['beta'])
        self.claim('x')
        self.cp.action('hold_topic')
        self.claim('instagram')
        self.cp.action('stop_run')
        self.assertTrue(self.cp.action('resume_topic', topic='alpha topic')['ok'])
        self.assertEqual(self.claim('reddit')['task']['topic'], 'alpha topic')


class RunFolderNameTests(unittest.TestCase):
    def test_the_run_folder_has_no_topic_in_its_name(self):
        from pipeline.controlplane import make_run_id
        self.assertRegex(make_run_id(['dhoni ipl retirement']), r'^\d{8}-\d{6}$')
        self.assertRegex(make_run_id(['dhoni'], name='demo'), r'^\d{8}-\d{6}-demo$')


class DashboardClosedTests(PlaneCase):
    def test_closing_the_last_dashboard_stops_the_run_after_a_grace_period(self):
        self.cp._check_dashboard_closed(time.time() + 100)
        self.assertFalse(self.cp.exit_requested.is_set(), 'no dashboard was ever open (e.g. --no-browser)')
        self.cp.dashboard_opened()
        self.cp.dashboard_opened()           # two tabs
        self.cp.dashboard_closed()
        self.cp._check_dashboard_closed(time.time() + 100)
        self.assertFalse(self.cp.exit_requested.is_set(), 'one tab is still open')
        self.cp.dashboard_closed()
        self.cp._check_dashboard_closed(time.time() + 5)
        self.assertFalse(self.cp.exit_requested.is_set(), 'a reload reconnects within the grace period')
        self.cp.dashboard_opened()           # the reload
        self.cp.dashboard_closed()
        self.cp._check_dashboard_closed(time.time() + 16)
        self.assertTrue(self.cp.exit_requested.is_set())
        self.assertEqual(self.cp.exit_reason, 'the dashboard was closed')

    def test_it_can_be_turned_off(self):
        self.cp.policies['exit_when_dashboard_closed'] = False
        self.cp.dashboard_opened()
        self.cp.dashboard_closed()
        self.cp._check_dashboard_closed(time.time() + 100)
        self.assertFalse(self.cp.exit_requested.is_set())


class XPacingTests(PlaneCase):
    def test_active_hours_hold_new_work_and_say_why(self):
        from datetime import datetime
        self.cp.config['platforms']['x']['active_hours'] = '08:00-23:00'
        self.assertIsNone(self.cp._outside_active_hours('x', datetime(2026, 11, 29, 12, 0)))
        night = self.cp._outside_active_hours('x', datetime(2026, 11, 29, 23, 30))
        self.assertIn('starts again at 08:00', night)
        self.assertIsNone(self.cp._outside_active_hours('reddit', datetime(2026, 11, 29, 23, 30)), 'only X has hours')
        with mock.patch.object(self.cp, '_outside_active_hours', side_effect=lambda p, m=None: night if p == 'x' else None):
            reply = self.claim('x')
            self.assertIsNone(reply['task'])
            self.assertIn('active hours', reply['reason'])
            self.assertEqual(self.claim('reddit')['task']['topic'], 'alpha topic')

    def test_x_rests_longer_between_passes(self):
        self.cp.config['platforms']['x']['pass_pause_minutes'] = 180
        self.assertEqual(self.cp._pass_pause('x'), 180 * 60)
        self.assertEqual(self.cp._pass_pause('reddit'), float(self.cp.policies.get('continuous_pause_seconds', 300)))
        task = next(t for t in self.cp.tasks.values() if t['platform'] == 'x')
        before = time.time()
        self.cp._next_pass(task, 10)
        self.assertGreaterEqual(task['next_attempt_at'], before + 180 * 60 - 1)

    def claim(self, platform):
        return self.cp.worker_claim({'platform': platform, 'worker_id': f'w-{platform}', 'host': 'h', 'local': True})


class PacingConfigTests(unittest.TestCase):
    def test_pipeline_json_keeps_x_light_also_in_continuous_runs(self):
        from pipeline.__main__ import apply_continuous_params
        config = load_pipeline_config(None)
        manifests = apply_continuous_params(load_all_manifests(config))
        params = manifests['x']['params']
        self.assertEqual((params['scrolls'], params['comments_limit'], params['min_replies']), (12, 150, 5))
        self.assertIn('--min-replies', manifests['x']['command'])
        self.assertEqual(config['platforms']['x']['active_hours'], '08:00-23:00')

    def test_bad_active_hours_are_refused(self):
        from pipeline.config import ConfigError
        harness = Harness({}, ['t'])
        self.addCleanup(harness.cleanup)
        with self.assertRaises(ConfigError):
            load_pipeline_config(harness.config_path, {'platforms': {'x': {'active_hours': '8 to 11'}}})
