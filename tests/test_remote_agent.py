import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from pipeline.remote.agent import Agent, exclusive_agent
from pipeline.remote.client import Client, LostLease, Unavailable
from pipeline.remote.outbox import RemoteWriter
from tests.test_end_to_end import Harness


def settings():
    return dict(BACKEND_API_URL='http://localhost:9999', SCRAPER_API_TOKEN=secrets.token_hex(32),
                SCRAPER_MACHINE_ID='machine-1')


def report(total=1):
    return {'topics': [{'topic': 'Example', 'totalComments': total, 'platformCounts': {'x': total},
                        'warnings': ['private'], 'raw': 'private', 'positivePct': 100, 'neutralPct': 0,
                        'negativePct': 0}]}


class AgentTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = settings()
        self.agent = Agent(self.env, self.root)
        self.job = {'topic': 'Example', 'jobId': 'a' * 24, 'lease': 'lease', 'keywords': ['related'],
                    'platforms': ['x'], 'maxRuntimeMinutes': 5}
        self.agent.job = self.job
        self.agent.box.start(self.job)

    def test_only_one_agent_owns_the_workspace(self):
        with exclusive_agent(self.root):
            with self.assertRaises(ValueError):
                with exclusive_agent(self.root):
                    self.fail('Duplicate agent acquired the outbox')
        with exclusive_agent(self.root):
            pass

    def test_revocation_interrupts_collection(self):
        agent = self.agent
        agent.cp = Mock()
        agent.beat = 0
        agent.lost = agent.rejected = False
        agent.done = threading.Event()
        agent.wake.set()
        agent.client = Mock()
        agent.client.request.side_effect = LostLease()
        agent.communicate()
        agent.cp.exit_requested.set.assert_called_once()
        self.assertTrue(agent.cancelled.is_set())
        self.assertTrue(agent.lost)

    def test_destination_and_auth(self):
        for url in ('http://remote.invalid', 'https://user:pw@remote.invalid', 'file:///etc'):
            with self.assertRaises(ValueError):
                Client(dict(self.env, BACKEND_API_URL=url))
        with patch('pipeline.remote.client.requests.request') as send:
            send.return_value.status_code = 409
            with self.assertRaises(LostLease):
                self.agent.client.request('heartbeat', self.job)
            self.assertEqual(send.call_args.kwargs['headers']['X-Job-Lease'], 'lease')
            self.assertFalse(send.call_args.kwargs['allow_redirects'])
            send.return_value.status_code = 503
            with self.assertRaises(Unavailable):
                self.agent.client.claim()

    def test_outbox_survives_restart_and_coalesces(self):
        writer = RemoteWriter(self.agent)
        writer.sync(report())
        writer.sync(report(2))
        self.agent.box.finish(True)
        reboot = Agent(self.env, self.root)
        reboot.client = Mock()
        reboot.client.request.side_effect = [{}, Unavailable()]
        with self.assertRaises(Unavailable):
            reboot.step()
        self.assertTrue(reboot.box.load()['pulse'])
        reboot.client.request.side_effect = [{}, {'sequence': 2}, {}]
        reboot.step()
        sent = reboot.client.request.call_args_list[-2].args[2]
        self.assertEqual(sent['pulse']['totalComments'], 2)
        self.assertNotIn('private', str(sent))
        self.assertEqual(reboot.client.request.call_args.args[0], 'complete')
        self.assertIsNone(reboot.box.load())

    def test_source_only_updates_reach_the_backend(self):
        writer = RemoteWriter(self.agent)
        item = report()
        topic = item['topics'][0]
        topic.update(source='vader+groq', summarySource='local', emotionSource='local')
        client = Mock()
        for seq, sources in enumerate([('local', 'local'), ('groq', 'local'), ('groq', 'groq')], 1):
            topic['summarySource'], topic['emotionSource'] = sources
            writer.sync(item)
            client.request.return_value = {'sequence': seq}
            self.agent.box.flush(client, self.job)
            sent = client.request.call_args.args[2]
            self.assertEqual(sent['sequence'], seq)
            self.assertEqual((sent['pulse']['summarySource'], sent['pulse']['emotionSource']), sources)

    def test_ack_does_not_clear_concurrent_update(self):
        writer = RemoteWriter(self.agent)
        writer.sync(report())
        client = Mock()
        def newer(*args):
            writer.sync(report(3))
            return {'sequence': 1}
        client.request.side_effect = newer
        self.agent.box.flush(client, self.job)
        self.assertEqual(json.loads(self.agent.box.load()['pulse'])['totalComments'], 3)

    def test_all_excluded_corrects_a_previous_preview(self):
        writer = RemoteWriter(self.agent)
        writer.sync(report())
        empty = report(0)
        empty['topics'][0].update(positivePct=0, platformCounts={},
                                  progress=dict(fetched=2, unique=1, classified=1, excluded=1, pending=0))
        writer.sync(empty)
        pulse = json.loads(self.agent.box.load()['pulse'])
        self.assertEqual(pulse['totalComments'], 0)
        self.assertEqual(pulse['progress']['excluded'], 1)

    def test_lost_lease_stops_replay(self):
        self.agent.client = Mock()
        self.agent.client.request.side_effect = LostLease()
        self.agent.collect = Mock()
        self.agent.step()
        self.agent.collect.assert_not_called()
        self.assertIsNone(self.agent.box.load())

    def test_empty_collection_fails(self):
        self.agent.client = Mock()
        self.agent.collect = Mock(return_value=0)
        self.agent.step()
        self.assertEqual(self.agent.client.request.call_args.args[0], 'fail')


# Opt in with BNN_TEST_SERVER pointing to the backend's server directory.
@unittest.skipUnless(os.getenv('BNN_TEST_SERVER'), 'Needs BNN checkout and local test MongoDB')
class RemoteIntegration(unittest.TestCase):
    def test_simulator_to_real_express_and_mongo(self):
        harness = Harness({}, ['unused'], posts=4, comments=6)
        self.addCleanup(harness.cleanup)
        env = settings()
        script = """
const express = require('express'), mongoose = require('mongoose');
const routes = require('./src/routes/scraperRoutes');
const queue = require('./src/services/scraper/queue');
const Job = require('./src/models/ScrapeJob'), News = require('./src/models/News');
(async () => {
  const name = 'agent_test_' + require('crypto').randomBytes(12).toString('hex');
  await mongoose.connect('mongodb://127.0.0.1:27017/' + name);
  const app = express();
  app.use(express.json()); app.use('/api/scraper', routes);
  await Job.init();
  const job = await queue.enqueue({ topic:'Example', keywords:['related'], platforms:['reddit'] });
  const server = app.listen(0, '127.0.0.1', () => console.log(server.address().port));
  process.stdin.once('data', async () => {
    server.close();
    try {
      const result = await Job.findById(job._id);
      const article = await News.findById(job.newsId);
      console.log(JSON.stringify([result.status, article?.status, article?.pulseAnalysis.totalComments,
                                  article?.pulseAnalysis.progress, article?.pulseAnalysis.summarySource,
                                  article?.pulseAnalysis.emotionSource, Boolean(article?.publishedAt)]));
    } finally {
      if (mongoose.connection.name === name) await mongoose.connection.dropDatabase();
      await mongoose.disconnect();
    }
  });
})();
"""
        with subprocess.Popen(['node', '-e', script], cwd=os.environ['BNN_TEST_SERVER'], text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              env={**os.environ, **env, 'SCRAPER_QUEUE_ENABLED': 'true',
                                   'SCRAPER_AUTO_PUBLISH': 'true', 'SCRAPER_MIN_RELEVANT_COMMENTS': '20',
                                   'SCRAPER_REQUIRE_AI_SUMMARY': 'true', 'SCRAPER_REQUIRE_EMOTIONS': 'true'}) as server:
            try:
                port = int(server.stdout.readline())
                env['BACKEND_API_URL'] = f'http://127.0.0.1:{port}'
                agent = Agent(env, harness.dir)
                # Never use developer credentials inherited from another test.
                with patch('pipeline.analysis.incremental.GroqClient') as factory:
                    factory.return_value.models = ['simulator']
                    def complete(prompt, data):
                        if 'sentimentCounts' in data:
                            return {'summary': 'Simulated reactions', 'emotionBreakdown': {'trust': 100}}, 'simulator'
                        return {'labels': [{'id': c['id'], 'label': 'neutral'}
                                           for c in data['comments']]}, 'simulator'
                    factory.return_value.complete_json.side_effect = complete
                    self.assertTrue(agent.step())
                self.assertIsNone(agent.box.load())
                self.assertEqual(agent.cp.state['keywords']['Example'], ['related'])
                self.assertFalse((agent.cp.run_dir / 'unified' / 'analysis.json').exists())
            finally:
                output, _ = server.communicate('done\n', timeout=20)
            status, publication, count, progress, summary, emotion, stamped = json.loads(output.strip().splitlines()[-1])
            self.assertEqual((status, publication), ('completed', 'published'))
            self.assertEqual((summary, emotion, stamped), ('groq', 'groq', True))
            self.assertGreaterEqual(count, 20)
            self.assertEqual(progress['unique'], count + progress['excluded'])
            self.assertGreaterEqual(progress['fetched'], progress['unique'])
            self.assertEqual(progress['pending'], 0)
            self.assertEqual(progress['classified'], count)
