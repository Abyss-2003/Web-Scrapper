"""Exercise the real merger, analysis CLI, local scoring and service clients using fake HTTP responses."""

from contextlib import redirect_stderr, redirect_stdout
import csv
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from pipeline.__main__ import main
from pipeline.analysis.pipeline import analyze_run
from pipeline.merger import Merger
from pipeline.util import read_json
from tests.test_analysis_groq import completion
from tests.test_analysis_youtube import search, thread, video


def response(body, status=200):
    return Mock(status_code=status, headers={}, json=Mock(return_value=body))


def classification(*labels):
    return response(completion(json.dumps({'labels': [{'id': i, 'label': label}
                                                      for i, label in enumerate(labels, 1)]})))


class AnalysisPipeline(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.run = self.root / 'data' / 'runs' / 'r1'
        self.run.mkdir(parents=True)
        self.folder = self.run / 'unified'
        self.target = self.folder / 'analysis.json'
        self.config = self.root / 'pipeline.json'
        self.config.write_text(json.dumps({'platforms': {'x': {}}, 'data_dir': 'data'}), encoding='utf-8')
        self.state = {'run_id': 'r1', 'topics': ['Exam'], 'tasks': {}, 'topic_parents': {},
                      'created_at': '2025-05-01T12:00:00Z', 'finished_at': '2025-05-03T12:00:00Z'}
        self.env = {'YOUTUBE_API_KEY': 'youtube-test-key', 'GROQ_API_KEY': 'groq-test-key'}
        network = patch('pipeline.analysis.http.requests.request', side_effect=AssertionError('Unexpected HTTP'))
        self.request = network.start()
        self.addCleanup(network.stop)

    def add_task(self, platform, rows, topic='Exam', parent=None, started='2025-05-03T05:30:00Z', **params):
        ident = str(len(self.state['tasks']) + 1)
        raw = self.run / 'raw' / ident
        raw.mkdir(parents=True)
        task = {'topic': topic, 'platform': platform, 'task_id': ident, 'state': 'succeeded', 'parent_topic': parent,
                'csv_topic': parent, 'output_dir': str(raw), 'started_at': started, 'params': params}
        self.state['tasks'][ident] = task
        if topic not in self.state['topics']:
            self.state['topics'].append(topic)
        if parent:
            self.state['topic_parents'][topic] = parent
        with (raw / 'comments.csv').open('w', encoding='utf-8', newline='') as handle:
            writer = csv.writer(handle)
            writer.writerow(['comment_id', 'text', 'author'])
            for comment_id, text in rows:
                writer.writerow([comment_id, text, 'sensitive-account'])
        return task

    def merge(self):
        tasks = list(self.state['tasks'].values())
        manifests = {t['platform']: {'output': {'comments': 'comments.csv'}} for t in tasks}
        summary = Merger(self.run, manifests).merge(tasks, 'r1')
        self.state['merge'] = {'status': 'done', 'last_at': summary['merged_at'], 'outputs': summary['outputs']}
        (self.run / 'state.json').write_text(json.dumps(self.state), encoding='utf-8')

    def cli(self, *args, **env):
        from pipeline.analysis.pipeline import analyze_run as compute
        env.setdefault('PIPELINE_MONGODB_URI', 'mongodb://localhost/test')
        def capture(*args, **kwargs):
            self.report = compute(*args, **kwargs)
            return self.report
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.dict(os.environ, env, clear=True), redirect_stdout(stdout), redirect_stderr(stderr):
            with patch('pipeline.analysis.pipeline.analyze_run', capture), patch('pipeline.analysis.mongo.NewsWriter.sync') as sync:
                code = main(['analyze', '--config', str(self.config), *args])
        self.assertFalse(self.target.exists())
        if '--offline' in args or code:
            sync.assert_not_called()
        else:
            sync.assert_called_once_with(self.report)
        return code, stdout.getvalue(), stderr.getvalue()

    def test_end_to_end_three_scrapers_youtube_and_validated_quotes(self):
        self.add_task('x', [('1', '@example I love it')])
        self.add_task('instagram', [('2', 'Terrible decision!')])
        self.add_task('reddit', [('3', 'Question?\nmail me@example.org')])
        self.add_task('x', [('1', 'same ID edited'), ('4', 'Another reply')], 'Exam news', 'Exam')
        self.merge()
        originals = {p: p.read_bytes() for p in self.folder.iterdir() if p.is_file()}
        (self.root / '.env').write_text('GROQ_API_KEY=from-file\nYOUTUBE_API_KEY=from-file', encoding='utf-8')
        pulse = {'summary': 'Mixed views.', 'keyTakeaway': 'Open questions.', 'emotionBreakdown': {'joy': 100},
                 'emotionCommentIds': {'joy': 5}}
        self.request.side_effect = [response(search('vid')), response({'items': [video('vid')]}),
                                    response({'items': [thread(' Terrible   DECISION! ', 'बहुत अच्छा')]}),
                                    response(search()),
                                    classification('positive', 'neutral', 'negative', 'neutral', 'positive'),
                                    response(completion(json.dumps(pulse)))]
        code, stdout, stderr = self.cli('--run', 'r1', GROQ_API_KEY='from-shell')
        self.assertEqual((code, stderr), (0, ''))
        self.assertIn('5 unique comments', stdout)
        self.assertEqual(self.request.call_args_list[0].kwargs['headers']['X-Goog-Api-Key'], 'from-file')
        self.assertEqual(self.request.call_args_list[3].kwargs['params']['q'], 'Exam news')
        self.assertEqual(self.request.call_args.kwargs['headers']['Authorization'], 'Bearer from-shell')
        messages = self.request.call_args.kwargs['json']['messages']
        self.assertNotIn('me@example.org', str(messages))
        self.assertNotIn('sensitive-account', str(messages))
        self.assertEqual(json.loads(messages[1]['content'])['comments'][0]['text'], '@example I love it')
        report = self.report
        self.assertEqual(report['runId'], 'r1')
        self.assertNotIn('from-shell', str(report))
        self.assertNotIn('from-file', str(report))
        item, = report['topics']
        self.assertEqual(item['topic'], 'Exam')
        self.assertEqual(item['totalComments'], 5)
        self.assertEqual(item['platformCounts'], {'x': 2, 'instagram': 1, 'reddit': 1, 'youtube': 1})
        self.assertEqual(item['duplicatesRemoved'], 2)
        self.assertEqual(item['source'], 'vader+groq')
        self.assertEqual(item['emotionComments'], {'joy': 'बहुत अच्छा'})
        self.assertEqual(item['sampleSize'], 5)
        self.assertEqual(item['groqClassified'], 5)
        self.assertEqual(item['platformSentiment']['youtube']['positivePct'], 100)
        self.assertEqual(item['platformSentiment']['x']['neutralPct'], 50)
        self.assertTrue(all(p.read_bytes() == content for p, content in originals.items()))

    def test_offline_cli_reads_latest_run_and_never_calls_network(self):
        self.add_task('reddit', [('1', 'Bad'), ('2', 'good'), ('3', 'text')])
        self.merge()
        code, stdout, stderr = self.cli('--offline', **self.env)
        self.assertEqual((code, stderr), (0, ''))
        self.assertIn('Offline preview', stdout)
        item, = self.report['topics']
        self.assertEqual(item['source'], 'vader')
        self.assertEqual(item['sampleSize'], 0)
        self.assertIsNone(item['youtubeWindow'])
        self.request.assert_not_called()

    def test_missing_keys_reported_and_topics_isolated(self):
        self.add_task('reddit', [('1', 'nice'), ('2', 'more'), ('3', 'other')])
        self.add_task('reddit', [('1', 'nice')], 'Exam 2')
        self.merge()
        code, _, stderr = self.cli()
        self.assertEqual(code, 0)
        self.assertIn('missing YOUTUBE_API_KEY', stderr)
        self.assertIn('missing GROQ_API_KEY', stderr)
        first, second = self.report['topics']
        self.assertEqual([first['totalComments'], second['totalComments']], [3, 1])
        self.assertTrue(all(i['aiSummary'] and i['keyTakeaway'] and i['summarySource'] == 'local'
                            and i['sampleSize'] == 0 for i in (first, second)))
        self.request.assert_not_called()

    def test_partial_provider_failures_preserve_metrics_and_hide_error_details(self):
        self.add_task('x', [('1', 'good'), ('2', 'bad'), ('3', 'other')])
        self.merge()
        self.request.side_effect = [response({'error': 'secret-1'}, 503), response({'error': 'secret-2'}, 401)]
        code, _, stderr = self.cli(**self.env)
        self.assertEqual(code, 0)
        self.assertIn('503', stderr)
        self.assertIn('401', stderr)
        item, = self.report['topics']
        self.assertEqual(item['totalComments'], 3)
        self.assertIn('3 public comments', item['aiSummary'])
        self.assertEqual(item['summarySource'], 'local')
        self.assertEqual(item['topEmotion'], 'Joy')
        self.assertNotIn('secret', stderr + str(item))

    def test_youtube_only_for_started_tasks_and_no_groq_for_tiny_corpus(self):
        self.add_task('reddit', [], started='2025-05-03T10:30:00Z')
        self.add_task('x', [], days=1)
        self.add_task('x', [], 'not started', started=None)
        self.add_task('x', [], 'removed')['closed'] = 'removed'
        self.state['merge'] = {'status': 'done', 'outputs': {}}
        self.request.side_effect = [response(search('vid')), response({'items': [video('vid')]}),
                                    response({'items': [thread('excellent')]})]
        results = analyze_run(self.run, self.state, self.env)['topics']
        item, = results
        self.assertEqual(item['platformCounts'], {'youtube': 1})
        self.assertEqual(item['youtubeWindow']['from'], '2025-05-02T11:00:00+05:30')
        self.assertEqual(item['youtubeWindow']['to'], '2025-05-03T17:30:00+05:30')
        self.assertEqual(item['positivePct'], 100)
        self.assertEqual(item['sampleSize'], 0)
        self.assertEqual(self.request.call_count, 3)

    def test_historical_ist_dates_and_no_comments(self):
        self.add_task('x', [], date_from='2025-04-01', date_to='2025-04-02')
        self.merge()
        self.request.side_effect = [response(search())]
        results = analyze_run(self.run, self.state, self.env)['topics']
        self.assertEqual(results[0]['totalComments'], 0)
        self.assertIsNone(results[0]['tone'])
        params = self.request.call_args.kwargs['params']
        self.assertEqual(params['publishedAfter'], '2025-03-24T18:30:00.000Z')
        self.assertEqual(params['publishedBefore'], '2025-04-02T18:30:00.000Z')

    def test_youtube_saved_with_ids_used_offline_and_failed_refresh_preserves_snapshot(self):
        self.add_task('x', [('1', 'good')])
        self.merge()
        reply = thread('excellent', 'unacceptable')
        self.request.side_effect = [response(search('vid')), response({'items': [video('vid')]}),
                                    response({'items': [reply]})]
        self.assertEqual(self.cli(YOUTUBE_API_KEY='key')[0], 0)
        path, = (self.run / 'raw' / 'youtube').glob('*/comments.json')
        before = path.read_bytes()
        self.assertEqual(read_json(path)['comments'][1]['parentCommentId'], 'c-excellent')
        self.assertNotIn('youtube-test-key', str(before))
        for args in ([], ['--offline']):
            self.assertEqual(self.cli(*args, YOUTUBE_API_KEY='key')[0], 0)
            item, = self.report['topics']
            self.assertEqual(item['youtubeSource'], 'saved')
            self.assertEqual(item['platformSentiment']['youtube']['negativePct'], 50)
        self.assertEqual(self.request.call_count, 3)
        self.request.side_effect = [response({}, 503)]
        code, _, stderr = self.cli('--refresh', YOUTUBE_API_KEY='key')
        self.assertEqual(code, 0)
        self.assertIn('Reusing saved comments', stderr)
        self.assertEqual(path.read_bytes(), before)
        self.state['tasks']['1']['params'] = {'days': 5}
        results = analyze_run(self.run, self.state, {}, offline=True)['topics']
        self.assertEqual(results[0]['platformCounts'], {'x': 1})

    def test_partial_youtube_snapshot_retried_and_limits_invalidate(self):
        self.add_task('x', [])
        self.merge()
        self.request.side_effect = [response(search('vid')), response({'items': [video('vid')]}),
                                    response({'items': [thread('good')], 'nextPageToken': 'more'}),
                                    response({}, 503), response(search()), response(search())]
        env = {'YOUTUBE_API_KEY': 'key'}
        first = analyze_run(self.run, self.state, env)['topics']
        self.assertEqual(first[0]['youtubeSource'], 'partial')
        self.assertEqual(first[0]['totalComments'], 1)
        retry = analyze_run(self.run, self.state, env)['topics']
        self.assertEqual(retry[0]['youtubeSource'], 'fetched')
        self.assertEqual(retry[0]['totalComments'], 0)
        analyze_run(self.run, self.state, dict(env, BHB_YOUTUBE_MAX_COMMENTS='5'))
        self.assertEqual(self.request.call_count, 6)

    def test_invalid_snapshots_do_not_prevent_recovery_or_reuse_out_of_limit_data(self):
        self.add_task('x', [('1', 'good')])
        self.merge()
        self.request.side_effect = [response(search('a')), response({'items': [video('a')]}),
                                    response({'items': [thread('one', 'two')]}), response({}, 503), response(search())]
        env = {'YOUTUBE_API_KEY': 'key'}
        analyze_run(self.run, self.state, env)
        path, = (self.run / 'raw' / 'youtube').glob('*/comments.json')
        results = analyze_run(self.run, self.state, dict(env, BHB_YOUTUBE_MAX_COMMENTS='1'))['topics']
        self.assertEqual(results[0]['platformCounts'], {'x': 1})
        path.write_text('{"comments": [null]}', encoding='utf-8')
        offline = analyze_run(self.run, self.state, {}, offline=True)['topics']
        self.assertIn('Invalid saved YouTube snapshot ignored.', offline[0]['warnings'])
        path.write_text('{"comments":', encoding='utf-8')
        online = analyze_run(self.run, self.state, env, refresh=True)['topics']
        self.assertIn('Invalid saved YouTube snapshot ignored.', online[0]['warnings'])
        self.assertTrue(read_json(path)['complete'])

    def test_filtering_changed_comments_and_model_invalidate_only_relevant_predictions(self):
        self.add_task('x', [('1', 'subscribe to my channel'), ('2', 'https://example.com'),
                            ('3', 'unrelated ad'), ('4', 'random sports score'), ('5', 'not good')])
        self.merge()
        self.request.side_effect = [classification('spam', 'unrelated', 'negative'),
                                    classification('positive'), classification('spam', 'unrelated', 'positive')]
        results = analyze_run(self.run, self.state, {'GROQ_API_KEY': 'key'})['topics']
        item, = results
        self.assertEqual(item['inputComments'], 5)
        self.assertEqual(item['excluded'], {'spam': 3, 'unrelated': 1})
        self.assertEqual(item['negativePct'], 100)
        self.assertEqual(item['totalComments'], 1)
        self.assertEqual(item['topNegative'], ['not good'])
        self.assertNotIn('subscribe to', str(self.request.call_args))
        raw = self.run / 'raw' / '1' / 'comments.csv'
        raw.write_text(raw.read_text(encoding='utf-8').replace('not good', 'perfect'), encoding='utf-8')
        self.merge()
        results = analyze_run(self.run, self.state, {'GROQ_API_KEY': 'key'})['topics']
        data = json.loads(self.request.call_args.kwargs['json']['messages'][1]['content'])
        self.assertEqual([r['text'] for r in data['comments']], ['perfect'])
        self.assertEqual(results[0]['positivePct'], 100)
        analyze_run(self.run, self.state, {'GROQ_API_KEY': 'key', 'GROQ_MODELS': 'another'})
        self.assertEqual(self.request.call_count, 3)

    def test_cache_db_failure_is_explained(self):
        self.add_task('x', [('1', 'good')])
        self.merge()
        (self.run / 'analysis').mkdir()
        (self.run / 'analysis' / 'cache.sqlite3').write_bytes(b'not a database')
        with self.assertRaisesRegex(ValueError, 'analysis cache'):
            analyze_run(self.run, self.state, {}, offline=True)

    def test_later_empty_merge_does_not_reuse_stale_comments_or_extend_window(self):
        self.add_task('x', [('1', 'stale text')])
        self.merge()
        self.state['merge'] = {'status': 'done', 'outputs': {}, 'last_at': '2099-01-01T12:00:00Z'}
        self.request.side_effect = [response(search())]
        results = analyze_run(self.run, self.state, self.env)['topics']
        self.assertEqual(results[0]['totalComments'], 0)
        self.assertEqual(self.request.call_args.kwargs['params']['publishedBefore'], '2025-05-03T12:00:01.000Z')

    def test_nested_keyword_maps_to_top_level_topic(self):
        self.add_task('x', [('1', 'one')])
        self.add_task('reddit', [('2', 'two')], 'Exam date', 'Exam')
        self.add_task('reddit', [('3', 'three')], 'Exam results date', 'Exam date')
        self.merge()
        results = analyze_run(self.run, self.state, {}, offline=True)['topics']
        item, = results
        self.assertEqual(item['platformCounts'], {'x': 1, 'reddit': 2})

    def test_manual_merge_manifest_takes_precedence_over_stale_state_and_excel_locked_file(self):
        self.add_task('x', [('1', 'great')])
        self.merge()
        self.state['merge']['last_at'] = '2025-05-01T00:00:00Z'
        manifest_path = self.folder / 'merge_manifest.json'
        manifest = read_json(manifest_path)
        path = self.folder / 'comments_all.csv'
        path.rename(self.folder / 'comments_all.123456.csv')
        path.write_text('stale data', encoding='utf-8')
        manifest['outputs']['comments'] = 'D:/previous-location/unified/comments_all.123456.csv'
        manifest_path.write_text(json.dumps(manifest), encoding='utf-8')
        results = analyze_run(self.run, self.state, {}, offline=True)['topics']
        self.assertEqual(results[0]['totalComments'], 1)

    def test_bad_snapshots_and_missing_topics_fail_before_requests_or_overwriting_report(self):
        self.folder.mkdir()
        self.target.write_text('previous report', encoding='utf-8')
        for merge, manifest in [({}, {}), ({'status': 'error'}, {}), ({'outputs': {'comments': '../other.csv'}}, {}),
                                ({'status': 'idle'}, {}), ({'status': 'done', 'outputs': {}}, {}),
                                ({}, {'run_id': 'other'}), ({'outputs': {'comments': 'comments_all.csv'}}, {})]:
            with self.subTest(merge=merge, manifest=manifest):
                self.state['merge'] = merge
                (self.folder / 'merge_manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
                with self.assertRaises((ValueError, FileNotFoundError)):
                    analyze_run(self.run, self.state, self.env)
                self.assertEqual(self.target.read_text(encoding='utf-8'), 'previous report')
        self.request.assert_not_called()

    def test_no_manifest_but_unified_csv_and_environment_data_dir(self):
        self.folder.mkdir()
        (self.folder / 'comments_all.csv').write_text('platform,topic,text\nx,Exam,great\n', encoding='utf-8')
        (self.run / 'state.json').write_text(json.dumps(self.state), encoding='utf-8')
        self.config.write_text('{"data_dir":"other","platforms":{"x":{}}}', encoding='utf-8')
        self.assertEqual(self.cli('--offline', PIPELINE_DATA_DIR=str(self.root / 'data'))[0], 0)
        self.assertEqual(self.report['topics'][0]['totalComments'], 1)

    def test_up_starts_live_analysis_by_default_and_flushes_after_last_merge(self):
        from pipeline import __main__ as cli
        with patch('pipeline.controlplane.ControlPlane') as control, patch('pipeline.server.DashboardServer'), \
                patch('pipeline.analysis.incremental.IncrementalAnalysis') as factory, patch.object(cli.signal, 'signal'):
            cp = control.return_value
            cp.run_dir = self.run
            cp.policies = {}
            cp.stopping.wait.return_value = True
            events = []
            cp.shutdown.side_effect = lambda: events.append('final merge')
            worker = factory.return_value
            worker.start.side_effect = lambda: events.append('start')
            worker.stop.side_effect = lambda: events.append('stop')
            worker.finish.side_effect = lambda: events.append('flush') or 0
            for args in ([], ['--no-analysis'], ['--analyze']):
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(main(['up', '--topics', 'exam', '--no-browser', *args]), 0)
            cycle = ['start', 'stop', 'final merge', 'flush']
            self.assertEqual(events, cycle + ['final merge'] + cycle)
