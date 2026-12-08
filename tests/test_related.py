"""Related topics: finding them in collected rows (pipeline/related.py), adding the best to a run by themselves
(ControlPlane.find_related), and the merger's parent_topic column and <kind>_with_related.csv files."""

import csv
import json
from pathlib import Path
import tempfile
import unittest

from pipeline.config import load_all_manifests, load_manifest, load_pipeline_config
from pipeline.contract import UNIFIED_COMMENT_COLUMNS
from pipeline.controlplane import ControlPlane
from pipeline.merger import Merger
from pipeline.related import Finder, normalize, pick, read_rows, tokens
from pipeline.util import topic_slug
from tests.test_end_to_end import Harness, free_port

ROOT = Path(__file__).resolve().parent.parent
TOPIC = 'dhoni ipl retirement'


def row(text, tags=()):
    from pipeline.related import content_words, HASHTAG
    return (text, set(content_words(text)), {normalize(t) for t in list(tags) + HASHTAG.findall(text)})


def dhoni_rows():
    rows = []
    rows += [row('Dhoni IPL retirement confirmed?')] * 30
    rows += [row('Dhoni retirement is near, end of an era')] * 25
    rows += [row('Thala Dhoni forever, and Dhoni CSK always')] * 40
    rows += [row('MS Dhoni retirement talk again')] * 20
    rows += [row('#DhoniCSK #Dhoni what a player')] * 30
    rows += [row('so sad, a legend')] * 300                     # comments that never name him
    rows += [row('Kohli scored a century in IPL')] * 50         # another subject
    return rows


class FinderTests(unittest.TestCase):
    def setUp(self):
        self.finder = Finder({'min_count': 10, 'min_share': 0.05})

    def topics(self, existing=(TOPIC,), rows=None):
        return {c['topic']: c for c in self.finder.candidates(TOPIC, rows or dhoni_rows(), list(existing))}

    def test_the_anchor_is_the_topic_word_most_rows_mention(self):
        self.assertEqual(self.finder.anchors(TOPIC, dhoni_rows()), ['dhoni'])
        configured = Finder({'anchors': {'Dhoni IPL Retirement': ['MSD']}, 'aliases': {'msd': ['thala']}})
        self.assertEqual(configured.anchors(TOPIC, dhoni_rows()), ['msd', 'thala'])

    def test_rules_phrases_and_hashtags_with_the_anchor(self):
        found = self.topics()
        self.assertEqual(found['dhoni retirement']['kind'], 'rule')
        self.assertIn('dhoni ipl', found)
        self.assertIn('dhoni csk', found, 'a two-word phrase from the text')
        self.assertIn('thala dhoni', found)
        self.assertNotIn('#DhoniCSK', found, 'the same search as "dhoni csk": the words win')
        self.assertIn('ms dhoni retirement', found, 'an initial plus the anchor gets the topic\'s specific word')
        self.assertNotIn('ms dhoni', found)
        self.assertFalse(any('kohli' in name for name in found), 'never without the anchor')
        self.assertFalse(any(name in ('dhoni', '#Dhoni') for name in found), 'never the anchor alone')

    def test_scores_count_rows_and_shares_are_of_the_rows_naming_the_subject(self):
        found = self.topics()
        retirement = found['dhoni retirement']
        self.assertEqual(retirement['score'], 30 + 25 + 20)
        naming = 30 + 25 + 40 + 20 + 30
        self.assertEqual(retirement['share'], round(75 / naming, 3))
        self.assertIn(f'of the {naming} collected posts and comments that mention dhoni', retirement['why'])
        ordered = [c['score'] for c in self.finder.candidates(TOPIC, dhoni_rows(), [TOPIC])]
        self.assertEqual(ordered, sorted(ordered, reverse=True))

    def test_thresholds(self):
        strict = Finder({'min_count': 60, 'min_share': 0.0})
        self.assertEqual([c['topic'] for c in strict.candidates(TOPIC, dhoni_rows(), [TOPIC])], ['dhoni retirement'])
        self.assertEqual(Finder({'min_share': 0.9}).candidates(TOPIC, dhoni_rows(), [TOPIC]), [])
        self.assertEqual(self.finder.candidates(TOPIC, [], [TOPIC]), [])
        self.assertEqual(self.finder.candidates(TOPIC, [row('nothing about him')] * 50, [TOPIC]), [])

    def test_topics_already_in_the_run_and_narrower_ones_are_left_out(self):
        found = self.topics(existing=(TOPIC, 'Dhoni CSK', 'dhoni retirement'))
        self.assertNotIn('dhoni csk', found)
        self.assertNotIn('dhoni retirement', found)
        self.assertNotIn('ms dhoni retirement', found, 'contains a topic already in the run')

    def test_pick_skips_one_that_contains_a_better_one(self):
        candidates = [{'topic': 'dhoni retirement'}, {'topic': 'ms dhoni retirement'}, {'topic': 'dhoni csk'},
                      {'topic': 'thala dhoni'}]
        self.assertEqual([c['topic'] for c in pick(candidates, 2)], ['dhoni retirement', 'dhoni csk'])

    def test_aliases_with_the_topics_specific_word(self):
        finder = Finder({'min_count': 5, 'min_share': 0.0, 'aliases': {'dhoni': ['thala']}})
        rows = dhoni_rows() + [row('Thala retirement news')] * 10 + [row('Dhoni IPL again')] * 60   # ipl: common
        found = {c['topic']: c for c in finder.candidates(TOPIC, rows, [TOPIC])}
        self.assertEqual(found['thala retirement']['kind'], 'rule')

    def test_words(self):
        self.assertEqual(tokens("Dhoni's last IPL’s game"), ['dhoni', 'last', 'ipl', 'game'])
        self.assertEqual(normalize('#Dhoni Retirement!'), 'dhoniretirement')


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
            'related_topics': {'min_records': 100, 'min_count': 10, 'max_per_topic': 3}})
        self.cp = self.harness.cp = ControlPlane(config, load_all_manifests(config), topics=[TOPIC], console=False)
        self.cp.state['status'] = 'running'
        self.folder = self.cp.topic_folder(TOPIC)
        write_topic_file(self.folder, [text for text, _, _ in dhoni_rows()])
        self.summary = {'topics': {TOPIC: {'folder': str(self.folder), 'comments': len(dhoni_rows())}}}

    def test_the_best_related_topics_are_added_with_their_parent(self):
        added = self.cp.find_related(self.summary, now=1000)
        self.assertEqual(added, ['dhoni retirement', 'dhoni csk', 'thala dhoni'])
        self.assertEqual(self.cp.state['topics'], [TOPIC] + added)
        self.assertEqual(self.cp.state['topic_parents'], {name: TOPIC for name in added})
        children = [task for task in self.cp.tasks.values() if task['topic'] in added]
        self.assertEqual(len(children), 9, 'three platforms each')
        self.assertTrue(all(task['parent_topic'] == TOPIC for task in children))
        self.assertTrue(all(task['parent_topic'] is None for task in self.cp.tasks.values() if task['topic'] == TOPIC))
        record = self.cp.state['related'][TOPIC]
        self.assertEqual((record['anchor'], record['added']), ('dhoni', added))
        self.assertTrue(all(task['csv_topic'] == TOPIC for task in children), 'appended to the parent topic CSV')
        self.assertFalse(self.cp.topic_folder('dhoni csk').is_dir(), 'a related topic has no CSV of its own')
        self.assertIn(self.cp.folder_to_show('dhoni csk'), (self.cp.topic_folder(TOPIC), self.cp.topic_folder(TOPIC) / 'comments.csv'))
        snapshot = self.cp.snapshot()['run']
        self.assertEqual(snapshot['topic_parents']['dhoni csk'], TOPIC)
        self.assertEqual(snapshot['related'][TOPIC]['added'], added)

    def test_checked_again_only_after_the_interval_and_never_past_the_limit(self):
        self.cp.related_settings['max_per_topic'] = 1
        self.assertEqual(self.cp.find_related(self.summary, now=1000), ['dhoni retirement'])
        self.assertEqual(self.cp.find_related(self.summary, now=1060), [], 'the limit is reached')
        self.cp.related_settings['max_per_topic'] = 2
        self.assertEqual(self.cp.find_related(self.summary, now=1060), [], 'checked a minute ago')
        self.assertEqual(self.cp.find_related(self.summary, now=1000 + 601), ['dhoni csk'])

    def test_related_topics_get_none_of_their_own(self):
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
        from unittest import mock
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
