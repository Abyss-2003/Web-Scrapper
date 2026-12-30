"""Drive live merges and independent analysis deadlines without calling external services."""

import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from pipeline.analysis.incremental import IncrementalAnalysis
from pipeline.config import PIPELINE_DEFAULTS, ConfigError, load_pipeline_config
from tests.test_analysis_pipeline import classification, response
from tests.test_analysis_groq import completion
from tests.test_analysis_youtube import search, thread, video


class Live(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.csv = root / 'unified' / 'comments_all.csv'
        self.csv.parent.mkdir()
        self.state = dict(merge={'status': 'idle', 'runs': 0}, topics=['Exam'], topic_parents={},
                          status='running', run_id='r1', tasks={'1': dict(topic='Exam', started_at='2025-01-01T00:00:00Z')})
        self.cp = SimpleNamespace(record_analysis_counts=Mock(), state=self.state, run_dir=root, lock=threading.Lock(), run_id='r1',
                                  env={'YOUTUBE_API_KEY': 'test', 'GROQ_API_KEY': 'test'}, _merge_requested_at=None)
        self.now = 0
        self.worker = IncrementalAnalysis(self.cp, PIPELINE_DEFAULTS['analysis'], lambda: self.now)
        self.worker.groq.sleep = Mock()
        self.path = root / 'unified' / 'analysis.json'
        spy = patch.object(self.worker.news, 'sync', wraps=self.worker.news.sync)
        self.sync = spy.start()
        self.addCleanup(spy.stop)
        self.addCleanup(lambda: self.assertFalse(self.path.exists()))
        network = patch('pipeline.analysis.http.requests.request', side_effect=AssertionError('Unexpected request'))
        self.request = network.start()
        self.addCleanup(network.stop)

    def merge(self, rows):
        self.csv.write_text('platform,topic,text\n' + ''.join(f'x,Exam,comment {i}\n' for i in range(rows)),
                            encoding='utf-8')
        merge = self.state['merge']
        merge.update(status='done', runs=merge['runs'] + 1, rows=rows, last_at='2025-01-03T00:00:00Z',
                     outputs={'comments': str(self.csv)})

    def tick(self, seconds):
        self.now = seconds
        with patch('pipeline.analysis.incremental.utc_now_iso', return_value='2025-01-02T12:00:00Z'):
            self.worker.tick()
        return self.sync.call_args.args[0]['topics'][0]

    def test_independent_deadlines_and_unchanged_report(self):
        self.worker.tick()
        self.assertFalse(self.path.exists())
        self.merge(3)
        def full_pass():
            return [classification('positive', 'negative', 'spam', 'positive'), response(completion())]
        self.request.side_effect = [response(search()), *full_pass(), *full_pass(), response(search()),
                                    *full_pass(), *full_pass()]
        self.assertEqual(self.tick(1)['localClassified'], 3)
        self.merge(4)
        self.assertEqual(self.tick(59)['totalComments'], 3)
        self.assertEqual(self.tick(61)['totalComments'], 4)
        self.assertEqual(self.request.call_count, 1)
        item = self.tick(300)
        self.assertEqual(item['totalComments'], 3)
        self.assertEqual(item['groqClassified'], 4)
        self.cp.record_analysis_counts.assert_called_with(0, 3)
        self.assertEqual(item['summarySource'], 'groq')
        self.assertEqual(self.tick(600)['aiSummary'], 'ok')
        saved = self.sync.call_count
        saved_requests = self.request.call_count
        self.tick(601)
        self.assertEqual(self.request.call_count, saved_requests)
        self.assertEqual(self.sync.call_count, saved)

    def test_remote_previews_continue_during_blocked_groq_and_never_regress(self):
        self.merge(64)
        reports = []
        updated = threading.Event()

        def save(report):
            progress = report['topics'][0]['progress']
            reports.append(progress)
            if progress['fetched'] == 70:
                updated.set()
            return True

        writer = SimpleNamespace(live_progress=True, uri='remote', pending=None, sync=save,
                                 cancelled=threading.Event())
        settings = dict(PIPELINE_DEFAULTS['analysis'], local_seconds=0.05, classification_comments=32,
                        classification_batch_size=32)
        worker = IncrementalAnalysis(self.cp, settings, writer=writer, youtube=False)

        def classify_batch(system, data):
            if 'Classify each comment' not in system:
                return {'summary': 'Groq preview summary'}, 'test'
            if data['comments'][0]['text'] == 'comment 32':
                self.assertEqual(reports[-1]['classified'], 32)
                with self.cp.lock:
                    self.merge(70)
                self.assertTrue(updated.wait(5), 'local update stalled behind Groq')
            return {'labels': [{'id': entry['id'], 'label': 'unrelated' if entry['id'] == 1
                                else 'neutral'} for entry in data['comments']]}, 'test'

        worker.groq.complete_json = Mock(side_effect=classify_batch)
        worker.tick()
        self.assertEqual(worker.groq.complete_json.call_count, 3)
        self.assertEqual(reports[0]['pending'], 64)
        self.assertEqual(reports[-1], dict(fetched=70, unique=70, classified=64, excluded=2, pending=6))
        self.assertEqual([r['fetched'] for r in reports], sorted(r['fetched'] for r in reports))
        self.assertEqual(worker.groq.complete_json.call_count, 3)

    def test_groq_summary_reaches_backend_before_full_classification_finishes(self):
        self.merge(160)
        reports = []
        writer = SimpleNamespace(live_progress=True, uri='remote', pending=None,
                                 sync=lambda report: reports.append(report) or True,
                                 cancelled=threading.Event())
        settings = dict(PIPELINE_DEFAULTS['analysis'], classification_comments=100)
        worker = IncrementalAnalysis(self.cp, settings, lambda: self.now, writer=writer, youtube=False)

        def complete(system, data):
            if 'Classify each comment' in system:
                return {'labels': [{'id': row['id'], 'label': 'neutral'} for row in data['comments']]}, 'test'
            return {'summary': 'Groq summary', 'keyTakeaway': 'A grounded takeaway.'}, 'test'

        worker.groq.complete_json = Mock(side_effect=complete)
        self.now = 1
        with patch('pipeline.analysis.incremental.utc_now_iso', return_value='2025-01-02T12:00:00Z'):
            worker.tick()
        item = reports[-1]['topics'][0]
        summary_reports = [report['topics'][0] for report in reports
                           if report['topics'][0]['summarySource'] == 'groq']
        self.assertTrue(summary_reports)
        self.assertEqual(summary_reports[0]['progress']['classified'], 128)
        self.assertEqual(summary_reports[0]['sampleSize'], 32)
        self.assertEqual(item['summarySource'], 'groq')

    def test_groq_deadline_reuses_cached_labels_instead_of_reclassifying(self):
        self.merge(97)
        self.worker._youtube = None
        self.worker._next.update(classification=20, summary=25)
        labels, summaries = [], []

        def answer(prompt, data):
            texts = [r['text'] for r in data['comments']]
            if 'sentimentCounts' in data:
                summaries.append(texts)
                return {'summary': 'Complete'}, 'model'
            labels.extend(texts)
            return {'labels': [dict(id=r['id'], label='unrelated' if not summaries and
                                    r['text'] == 'comment 0' else 'neutral') for r in data['comments']]}, 'model'

        self.worker.groq.complete_json = Mock(side_effect=answer)
        self.assertEqual(self.tick(20)['totalComments'], 96)
        self.assertEqual(self.tick(25)['totalComments'], 96)
        expected = [f'comment {i}' for i in range(97)]
        self.assertEqual(labels, expected)
        self.assertEqual([len(sample) for sample in summaries], [32])
        self.assertLessEqual(set(summaries[0]), set(expected[1:]))

    def test_fetched_includes_empty_and_repeated_rows(self):
        self.merge(2)
        with self.csv.open('a', encoding='utf-8') as handle:
            handle.write('x,Exam,\nx,Exam,comment 0\n')
        self.request.side_effect = [response(search())]
        self.assertEqual(self.tick(1)['progress'],
                         dict(fetched=4, unique=2, classified=0, excluded=0, pending=2))

    def test_row_trigger_and_completed_dashboard_without_exit(self):
        self.worker.settings = dict(self.worker.settings, classification_batch_size=32)
        self.merge(1)
        self.request.side_effect = [response(search()), *[classification(*(['positive']*32)) for _ in range(3)],
                                    classification(*(['negative']*5)),
                                    classification('positive'), response(completion())]
        self.tick(1)
        self.merge(101)
        self.assertEqual(self.tick(2)['groqClassified'], 101)
        self.merge(102)
        self.state['status'] = 'completed'
        self.cp._merge_requested_at = 1
        self.assertEqual(self.tick(3)['groqClassified'], 101)
        self.cp._merge_requested_at = None
        self.assertEqual(self.tick(4)['groqClassified'], 102)
        self.assertEqual(self.tick(1800)['aiSummary'], 'ok')
        self.assertEqual(self.request.call_count, 7)

    def test_new_topic_gets_its_own_first_poll_and_cadence(self):
        self.merge(1)
        self.worker._next.update(classification=2000, summary=2000)
        self.request.side_effect = [response(search()), response(search()), response(search()), response(search())]
        self.tick(1)
        self.state['topics'].append('Next')
        self.state['tasks']['2'] = dict(self.state['tasks']['1'], topic='Next')
        self.merge(2)
        self.tick(62)
        self.tick(901)
        self.tick(962)
        self.assertEqual([c.kwargs['params']['q'] for c in self.request.call_args_list],
                         ['Exam', 'Next', 'Exam', 'Next'])

    def test_local_tick_does_not_reset_classification_count(self):
        self.worker.settings = dict(self.worker.settings, classification_batch_size=32)
        self.merge(70)
        self.request.side_effect = [response(search()), *[classification(*(['neutral']*32)) for _ in range(3)],
                                    classification(*(['positive']*4))]
        self.tick(1)
        self.merge(90)
        self.assertEqual(self.tick(65)['localClassified'], 90)
        self.merge(100)
        self.assertEqual(self.tick(69)['groqClassified'], 100)

    def test_provider_error_preserves_scraper_output(self):
        self.merge(1)
        self.request.side_effect = [response({}, 503)]
        item = self.tick(1)
        self.assertTrue(item['warnings'])
        self.assertEqual(item['platformCounts'], {'x': 1})
        self.merge(2)
        self.assertEqual(self.tick(65)['warnings'], item['warnings'])

    def test_first_large_merge_syncs_before_network(self):
        self.merge(3)
        self.worker.settings = dict(self.worker.settings, classification_comments=3)
        self.worker.news.uri = 'mongodb://localhost/test'
        collection = Mock()

        def check(*args, **kwargs):
            self.assertEqual(self.sync.call_args.args[0]['topics'][0]['youtubeSource'], 'pending')
            collection.update_one.assert_called_once()
            return [], 'fetched'

        self.request.side_effect = [classification('positive', 'negative', 'positive')]
        with patch.object(self.worker.news, '_collection', return_value=collection), \
                patch('pipeline.analysis.incremental.youtube_records', side_effect=check):
            self.assertEqual(self.tick(1)['groqClassified'], 3)
        self.assertEqual(collection.update_one.call_count, 2)

    def test_live_draft_updated_directly(self):
        try:
            import mongomock
        except ImportError:
            self.skipTest('Install mongomock for database integration tests')
        self.worker.news.uri = 'mongodb://localhost/test'
        client = mongomock.MongoClient(self.worker.news.uri)
        self.request.side_effect = [response(search())]
        with patch('pymongo.MongoClient', return_value=client):
            self.merge(1)
            self.tick(1)
            draft = client.test.news.find_one()
            self.assertEqual(draft['pulseAnalysis']['totalComments'], 1)
            self.merge(2)
            self.tick(62)
            self.assertEqual(client.test.news.count_documents({}), 1)
            updated = client.test.news.find_one({'_id': draft['_id']})
            self.assertEqual(updated['pulseAnalysis']['totalComments'], 2)

    def test_mongo_retry_without_another_merge(self):
        self.merge(1)
        self.request.side_effect = [response(search())]
        self.worker.news.uri = 'mongodb://localhost/test'
        collection = Mock()
        with patch.object(self.worker.news, '_collection', side_effect=[OSError(), collection]):
            self.assertEqual(self.tick(1)['totalComments'], 1)
            self.assertEqual(self.worker.news.pending, self.sync.call_args.args[0])
            self.tick(60)
            collection.update_one.assert_not_called()
            self.tick(61)
            collection.update_one.assert_called_once()
            self.assertIsNone(self.worker.news.pending)

    def test_growing_window_reuses_youtube_and_final_flush_covers_all(self):
        self.merge(1)
        self.request.side_effect = [response(search('a')), response({'items': [video('a')]}),
                                    response({'items': [thread('great')]}),
                                    classification('positive', 'negative', 'positive'), response(completion())]
        self.assertEqual(self.tick(2)['totalComments'], 2)
        self.merge(2)
        with patch('pipeline.analysis.incremental.utc_now_iso', return_value='2025-01-02T13:00:00Z'):
            self.now = 65
            self.worker.tick()
        self.assertEqual(self.sync.call_args.args[0]['topics'][0]['totalComments'], 3)
        self.worker.tick(final=True)
        self.assertEqual(self.sync.call_args.args[0]['topics'][0]['summarySource'], 'groq')
        self.assertEqual(self.request.call_count, 5)

    def test_worker_lifecycle_and_failed_merge_preserves_report(self):
        self.worker.start()
        self.worker.stop()
        self.sync.assert_not_called()
        self.state['merge']['status'] = 'error'
        self.assertEqual(self.worker.finish(), 1)
        self.sync.assert_not_called()
        self.worker = IncrementalAnalysis(self.cp, PIPELINE_DEFAULTS['analysis'])
        self.worker.news.sync = self.sync
        self.worker.start()
        self.worker.stop()
        self.merge(1)
        self.worker.groq.sleep = Mock()
        self.request.side_effect = [response(search()), classification('positive'), response(completion())]
        self.assertEqual(self.worker.finish(), 0)
        self.assertEqual(self.sync.call_args.args[0]['topics'][0]['totalComments'], 1)
        self.assertEqual(self.sync.call_args.args[0]['topics'][0]['sampleSize'], 1)

    def test_worker_retries_errors_with_backoff(self):
        self.worker._stop = Mock()
        self.worker._stop.wait.side_effect = [False, False, False, True]
        self.worker._safe_tick = Mock(side_effect=[False, True])
        self.worker._run()
        self.assertEqual(self.worker._safe_tick.call_count, 2)
        self.worker._stop.wait.assert_any_call(10)

    def test_invalid_intervals_rejected(self):
        path = self.cp.run_dir / 'pipeline.json'
        for analysis in (False, {'local_seconds': 0}, {'classification_comments': True}, {'youtube_seconds': -2}):
            path.write_text(json.dumps({'analysis': analysis, 'platforms': {'x': {}}}), encoding='utf-8')
            with self.assertRaises(ConfigError):
                load_pipeline_config(path)

    def test_incremental_youtube_reuses_discovered_videos_between_searches(self):
        self.merge(1)
        self.worker._next.update(classification=5000, summary=5000)
        self.worker._youtube.search_seconds = 1800
        self.request.side_effect = [
            response(search('a')),
            response({'items': [video('a')]}),
            response({'items': [thread('initial yt')]}),
            response({'items': [thread('newer yt')]}),
            response(search('a', 'b')),
            response({'items': [video('a'), video('b')]}),
            response({'items': [thread('newer yt')]}),
            response({'items': [thread('from b')]}),
        ]
        fake_now = [1000]
        with patch('pipeline.analysis.storage.time.time', side_effect=lambda: fake_now[0]):
            first = self.tick(1)
            self.assertEqual(first['platformCounts'], {'x': 1, 'youtube': 1})
            # At 901s (< 1800s search_seconds), YouTube polls commentThreads directly without search.list.
            fake_now[0] = 1900
            second = self.tick(901)
            self.assertEqual(second['platformCounts'], {'x': 1, 'youtube': 2})
            # At 1801s (elapsed >= 1800s), search.list runs again and discovers video 'b'.
            fake_now[0] = 2900
            third = self.tick(1801)
            self.assertEqual(third['platformCounts'], {'x': 1, 'youtube': 3})
        urls = [c.args[1] for c in self.request.call_args_list]
        self.assertEqual([u.rsplit('/', 1)[-1] for u in urls], [
            'search', 'videos', 'commentThreads',
            'commentThreads',
            'search', 'videos', 'commentThreads', 'commentThreads',
        ])
