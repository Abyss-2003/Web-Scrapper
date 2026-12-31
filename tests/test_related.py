"""Related topics: Ollama-generated search queries, ControlPlane.find_related, and merger parent_topic/family CSVs."""

import csv
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from pipeline.analysis.http import ApiError
from pipeline.config import load_all_manifests, load_manifest, load_pipeline_config
from pipeline.contract import UNIFIED_COMMENT_COLUMNS
from pipeline.controlplane import ControlPlane
from pipeline.merger import Merger
from pipeline.related import Finder, normalize, pick, read_rows, tokens
from pipeline.util import topic_slug
from tests.test_end_to_end import Harness, free_port

ROOT = Path(__file__).resolve().parent.parent
TOPIC = 'dhoni ipl retirement'
HEADLINE = "Winter Session of Parliament Day 5 LIVE: Govt labels people 'dimagi Naxal' when they refuse to give up land, says Rahul Gandhi"


def row(text, tags=()):
    from pipeline.related import content_words, HASHTAG
    return (text, set(content_words(text)), {normalize(t) for t in list(tags) + HASHTAG.findall(text)})


def dhoni_rows():
    rows = []
    rows += [row('Dhoni IPL retirement confirmed?')] * 30
    rows += [row('Dhoni retirement is near, end of an era')] * 25
    rows += [row('Thala Dhoni forever, and Dhoni CSK always')] * 40
    rows += [row('#DhoniCSK #Dhoni what a player')] * 30
    return rows


class FinderTests(unittest.TestCase):
    def test_no_ollama_configured_returns_empty_and_never_generates_generic_pairs(self):
        noisy_rows = [row("don't give up on them")] * 40 + [row('give away everything')] * 40 + [row('give anything now')] * 40
        finder = Finder({'max_per_topic': 4})
        self.assertEqual(finder.candidates(HEADLINE, noisy_rows, [HEADLINE]), [])

    def test_ollama_generates_anchored_queries_and_filters_generic_or_unrelated_ones(self):
        payload = {
            'message': {
                'content': json.dumps({
                    'queries': [
                        "don't give",
                        'give away',
                        'Winter Session Rahul Gandhi',
                        'Parliament Naxal controversy',
                        'completely unrelated topic',
                        '#RahulGandhiParliament',
                        'Winter Session Rahul Gandhi',
                    ]
                })
            }
        }
        request = mock.Mock(return_value=payload)
        finder = Finder({'max_per_topic': 4}, env={'OLLAMA_MODEL': 'qwen2.5:3b'}, request=request)
        candidates = finder.candidates(HEADLINE, dhoni_rows(), [HEADLINE])
        self.assertEqual([c['topic'] for c in candidates], [
            'Winter Session Rahul Gandhi',
            'Parliament Naxal controversy',
            '#RahulGandhiParliament',
        ])
        self.assertTrue(all(c['kind'] == 'ollama' for c in candidates))
        body = request.call_args.kwargs['json']
        self.assertEqual(body['model'], 'qwen2.5:3b')
        user_msg = json.loads(body['messages'][1]['content'])
        self.assertIn('context', user_msg)
        self.assertIn('#dhonicsk', user_msg['context']['top_hashtags'])

    def test_ollama_errors_fail_gracefully_and_record_last_error(self):
        request = mock.Mock(side_effect=ApiError(503))
        finder = Finder({'max_per_topic': 4}, env={'OLLAMA_MODEL': 'qwen2.5:3b'}, request=request)
        self.assertEqual(finder.candidates(TOPIC, dhoni_rows(), [TOPIC]), [])
        self.assertIn('503', finder.last_error)

    def test_pick_skips_one_that_contains_a_better_one(self):
        candidates = [{'topic': 'dhoni retirement'}, {'topic': 'ms dhoni retirement'}, {'topic': 'dhoni csk'},
                      {'topic': 'thala dhoni'}]
        self.assertEqual([c['topic'] for c in pick(candidates, 2)], ['dhoni retirement', 'dhoni csk'])

    def test_words_and_anchors(self):
        self.assertEqual(tokens("Dhoni's last IPL’s game"), ['dhoni', 'last', 'ipl', 'game'])
        self.assertEqual(normalize('#Dhoni Retirement!'), 'dhoniretirement')
        configured = Finder({'anchors': {'Dhoni IPL Retirement': ['MSD']}, 'aliases': {'msd': ['thala']}})
        self.assertEqual(configured.anchors(TOPIC, dhoni_rows()), ['msd', 'thala'])


class ReadRowsTests(unittest.TestCase):
    def test_the_merged_files_text_titles_and_hashtags(self):
        folder = Path(tempfile.mkdtemp(prefix='related_rows_'))
        with open(folder / 'comments.csv', 'w', encoding='utf-8-sig', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=['record_id', 'text', 'hashtags'])
            writer.writeheader()
            writer.writerow({'record_id': 'x:1', 'text': "'-Dhoni forever #Thala7", 'hashtags': '["#DhoniCSK"]'})
            writer.writerow({'record_id': 'x:2', 'text': 'plain', 'hashtags': 'not json'})
        with open(folder / 'posts.csv', 'w', encoding='utf-8-sig', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=['record_id', 'title', 'text', 'hashtags'])
            writer.writeheader()
            writer.writerow({'record_id': 'r:1', 'title': 'Dhoni retires', 'text': 'body', 'hashtags': ''})
        rows = read_rows(folder)
        self.assertEqual(len(rows), 3)
        title, comment = rows[0], rows[1]
        self.assertEqual(title[0], 'Dhoni retires body')
        self.assertEqual(comment[0], '-Dhoni forever #Thala7', "the merger's spreadsheet guard removed")
        self.assertEqual(comment[2], {'thala7', 'dhonicsk'})
        self.assertEqual(read_rows(folder / 'missing'), [])
        self.assertEqual(len(read_rows(folder, limit=2)), 2)


def write_topic_file(folder, texts):
    folder.mkdir(parents=True, exist_ok=True)
    with open(folder / 'comments.csv', 'w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=UNIFIED_COMMENT_COLUMNS)
        writer.writeheader()
        for number, text in enumerate(texts):
            writer.writerow({'record_id': f'x:{number}', 'text': text, 'hashtags': ''})


class FindRelatedInTheRunTests(unittest.TestCase):
    def setUp(self):
        self.harness = Harness({}, [TOPIC])
        self.addCleanup(self.harness.cleanup)
        config = load_pipeline_config(self.harness.config_path, {
            'server': {'port': free_port()},
            'related_topics': {'min_records': 100, 'max_per_topic': 3}})
        self.cp = self.harness.cp = ControlPlane(
            config, load_all_manifests(config), topics=[TOPIC], console=False,
            env={'OLLAMA_MODEL': 'qwen2.5:3b'},
        )
        self.cp.state['status'] = 'running'
        self.folder = self.cp.topic_folder(TOPIC)
        write_topic_file(self.folder, [text for text, _, _ in dhoni_rows()])
        self.summary = {'topics': {TOPIC: {'folder': str(self.folder), 'comments': len(dhoni_rows())}}}

    def _mock_ollama(self, queries):
        return mock.patch.object(
            self.cp.finder, 'request',
            return_value={'message': {'content': json.dumps({'queries': queries})}},
        )

    def test_the_best_related_topics_are_added_with_their_parent(self):
        with self._mock_ollama(['dhoni retirement', 'dhoni csk', 'thala dhoni']):
            added = self.cp.find_related(self.summary, now=1000)
        self.assertEqual(added, ['dhoni retirement', 'dhoni csk', 'thala dhoni'])
        self.assertEqual(self.cp.state['topics'], [TOPIC] + added)
        self.assertEqual(self.cp.state['topic_parents'], {name: TOPIC for name in added})
        children = [task for task in self.cp.tasks.values() if task['topic'] in added]
        self.assertEqual(len(children), 9, 'three platforms each')
        self.assertTrue(all(task['parent_topic'] == TOPIC for task in children))
        self.assertTrue(all(task['parent_topic'] is None for task in self.cp.tasks.values() if task['topic'] == TOPIC))
        record = self.cp.state['related'][TOPIC]
        self.assertEqual(record['added'], added)
        self.assertTrue(all(task['csv_topic'] == TOPIC for task in children), 'appended to the parent topic CSV')
        self.assertFalse(self.cp.topic_folder('dhoni csk').is_dir(), 'a related topic has no CSV of its own')
        self.assertIn(self.cp.folder_to_show('dhoni csk'), (self.cp.topic_folder(TOPIC), self.cp.topic_folder(TOPIC) / 'comments.csv'))
        snapshot = self.cp.snapshot()['run']
        self.assertEqual(snapshot['topic_parents']['dhoni csk'], TOPIC)
        self.assertEqual(snapshot['related'][TOPIC]['added'], added)

    def test_checked_again_only_after_the_interval_and_never_past_the_limit(self):
        self.cp.related_settings['max_per_topic'] = 1
        with self._mock_ollama(['dhoni retirement']):
            self.assertEqual(self.cp.find_related(self.summary, now=1000), ['dhoni retirement'])
        self.assertEqual(self.cp.find_related(self.summary, now=1060), [], 'the limit is reached')
        self.cp.related_settings['max_per_topic'] = 2
        self.assertEqual(self.cp.find_related(self.summary, now=1060), [], 'checked a minute ago')
        with self._mock_ollama(['dhoni csk']):
            self.assertEqual(self.cp.find_related(self.summary, now=1000 + 601), ['dhoni csk'])

    def test_related_topics_get_none_of_their_own(self):
        with self._mock_ollama(['dhoni csk']):
            self.cp.find_related(self.summary, now=1000)
        child = self.cp.topic_folder('dhoni csk')
        write_topic_file(child, [text for text, _, _ in dhoni_rows()])
        summary = {'topics': {**self.summary['topics'], 'dhoni csk': {'folder': str(child), 'comments': 500}}}
        self.assertEqual(self.cp.find_related(summary, now=5000), [])

    def test_nothing_is_added_when_off_stopped_finished_or_too_small(self):
        for change in (lambda: self.cp.related_settings.update(auto_add=False),
                       lambda: self.cp.state.update(stop_requested=True),
                       lambda: self.cp.state.update(status='completed')):
            change()
            self.assertEqual(self.cp.find_related(self.summary, now=1000), [])
            self.cp.related_settings['auto_add'] = True
            self.cp.state.update(stop_requested=False, status='running')
        small = {'topics': {TOPIC: {'folder': str(self.folder), 'comments': 99}}}
        self.assertEqual(self.cp.find_related(small, now=1000), [])
        self.assertEqual(self.cp.state['topics'], [TOPIC])

    def test_a_merge_triggers_it_and_a_failure_never_breaks_the_merge(self):
        with mock.patch.object(ControlPlane, 'find_related', side_effect=RuntimeError('boom')):
            self.assertIsNotNone(self.cp.run_merge())


class MergerFamilyTests(unittest.TestCase):
    def test_parent_topic_column_and_the_family_file_without_duplicates(self):
        folder = Path(tempfile.mkdtemp(prefix='related_merge_'))
        manifests = {'reddit': load_manifest('agents/simulator/reddit.json', 'reddit', env={}, root=ROOT)}
        header = ['submission_id', 'subreddit', 'permalink', 'name', 'parent_id', 'author', 'body', 'created_utc', 'score',
                  'depth', 'is_submitter', 'controversiality', 'gilded']

        def source(name, ids):
            path = folder / 'raw' / 'reddit' / name / 'comments.csv'
            path.parent.mkdir(parents=True)
            with open(path, 'w', encoding='utf-8-sig', newline='') as handle:
                writer = csv.writer(handle)
                writer.writerow(header)
                for comment in ids:
                    writer.writerow(['abc', 'r/x', f'/r/x/comments/abc/_/{comment}/', f't1_{comment}', 't3_abc', 'a',
                                     f'text {comment}', '1764237600', '1', '0', 'False', '0', '0'])
            return str(path.parent)

        tasks = [{'task_id': 't1', 'topic': TOPIC, 'platform': 'reddit', 'state': 'succeeded',
                  'output_dir': source('parent', ['a', 'b'])},
                 {'task_id': 't2', 'topic': 'dhoni csk', 'platform': 'reddit', 'state': 'succeeded',
                  'parent_topic': TOPIC, 'output_dir': source('child', ['b', 'c'])}]
        summary = Merger(folder, manifests).merge(tasks, 'run1')
        with open(summary['outputs']['comments'], encoding='utf-8-sig', newline='') as handle:
            unified = list(csv.DictReader(handle))
        self.assertEqual([(r['topic'], r['parent_topic']) for r in unified],
                         [(TOPIC, TOPIC)] * 2 + [('dhoni csk', TOPIC)] * 2)
        family = folder / 'topics' / topic_slug(TOPIC) / 'comments_with_related.csv'
        with open(family, encoding='utf-8-sig', newline='') as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual([r['record_id'] for r in rows], ['reddit:t1_a', 'reddit:t1_b', 'reddit:t1_c'],
                         'the post both searches found is there once')
        self.assertEqual(summary['topics'][TOPIC]['comments_with_related'], 3)
        self.assertFalse((folder / 'topics' / topic_slug('dhoni csk') / 'comments_with_related.csv').exists())


if __name__ == '__main__':
    unittest.main()
