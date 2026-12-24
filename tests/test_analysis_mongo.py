import io
from contextlib import redirect_stderr
from datetime import datetime
import unittest
from unittest.mock import patch

from pipeline.analysis.mongo import NewsWriter, news_update

try:
    import mongomock
except ImportError:
    mongomock = None


def report(second=1, run='run1', topic='Exam'):
    return dict(runId=run, topics=[dict(topic=topic, totalComments=second, aiSummary=f'Summary {second}',
                generatedAt=f'2026-12-24T12:00:0{second}.000Z', platformCounts={'reddit': second},
                warnings=['private'], classificationModels={'model': 1})])


class NewsSettings(unittest.TestCase):
    def test_disabled(self):
        with patch('pymongo.MongoClient') as client:
            self.assertTrue(NewsWriter({}).sync(report()))
            client.assert_not_called()

    def test_invalid_identity_and_timestamp(self):
        for field, value in [('topic', ''), ('topic', {}), ('generatedAt', '2026-12-24')]:
            with self.assertRaises(ValueError):
                news_update('run', dict(report()['topics'][0], **{field: value}))

    def test_failure_retains_latest_and_redacts(self):
        writer = NewsWriter({'PIPELINE_MONGODB_URI': 'secret'})
        errors = io.StringIO()
        with patch('pymongo.MongoClient', side_effect=ValueError('secret')), redirect_stderr(errors):
            self.assertFalse(writer.sync(report()))
            self.assertFalse(writer.sync(report(2)))
        self.assertEqual(writer.pending, report(2))
        self.assertNotIn('secret', errors.getvalue())


@unittest.skipUnless(mongomock, 'Install mongomock to run MongoDB integration tests')
class Drafts(unittest.TestCase):
    def setUp(self):
        self.env = {'PIPELINE_MONGODB_URI': 'mongodb://localhost/test'}
        self.client = mongomock.MongoClient(self.env['PIPELINE_MONGODB_URI'])
        factory = patch('pymongo.MongoClient', return_value=self.client)
        factory.start()
        self.addCleanup(factory.stop)
        self.writer = NewsWriter(self.env)
        self.news = self.client.test.news

    def test_replay_and_out_of_order(self):
        for n in (1, 2, 2, 1):
            self.assertTrue(self.writer.sync(report(n)))
        self.assertEqual(self.news.count_documents({}), 1)
        doc = self.news.find_one()
        self.assertEqual(doc['category'], 'Bolta Hai Bharat')
        self.assertEqual(doc['status'], 'draft')
        self.assertEqual(doc['article'], 'Summary 2')
        self.assertIsInstance(doc['pulseAnalysis']['generatedAt'], datetime)
        self.assertEqual(doc['pulseAnalysis']['totalComments'], 2)
        self.assertNotIn('warnings', doc['pulseAnalysis'])
        self.assertNotIn('classificationModels', doc['pulseAnalysis'])

    def test_preserve_publication_and_interactions(self):
        self.writer.sync(report())
        self.news.update_one({}, {'$set': {'comments': ['kept'], 'reactions': ['kept']}})
        self.writer.sync(report(2))
        self.news.update_one({}, {'$set': {'status': 'published', 'summary': 'Edited'}})
        self.assertTrue(self.writer.sync(report(3)))
        doc = self.news.find_one()
        self.assertEqual(doc['summary'], 'Edited')
        self.assertEqual(doc['comments'], doc['reactions'])
        self.assertEqual(doc['comments'], ['kept'])
        self.assertEqual(doc['pulseAnalysis']['totalComments'], 2)

    def test_multiple_topics_runs_and_empty(self):
        for data in (report(0), report(), report(topic='Other'), report(run='run2')):
            self.assertTrue(self.writer.sync(data))
        self.assertEqual(self.news.count_documents({}), 3)
