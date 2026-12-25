"""Evidence, rounding, language support and boundaries between local metrics and Groq."""

from collections import Counter
import csv
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from pipeline.analysis.corpus import Corpus, read_comments, shares
from pipeline.analysis.groq import GroqError
from pipeline.analysis.pulse import summarize


class Reactions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scorer = SentimentIntensityAnalyzer()

    def test_original_unicode_kept_for_quotes_and_normalized_for_matching(self):
        corpus = Corpus()
        corpus.add('x', '  Café \n Straße  ', 'x:1')
        corpus.add('instagram', 'CAFE\u0301 strasse', 'instagram:2')
        corpus.add('reddit', 'Other', 'reddit:1')
        corpus.add('reddit', 'edited', 'reddit:1')
        corpus.add('reddit', '\t\n')
        corpus.add('', 'no platform')
        self.assertEqual(corpus.by_platform, {'x': ['Café \n Straße'], 'reddit': ['Other']})
        self.assertEqual(corpus.duplicates, 2)

    def test_csv_bom_quoted_multiline_and_selective_spreadsheet_unescaping(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'comments.csv'
            with path.open('w', encoding='utf-8-sig', newline='') as handle:
                writer = csv.writer(handle)
                writer.writerow(['platform', 'topic', 'parent_topic', 'text', 'csv_escaped_fields'])
                writer.writerows([
                    ['reddit', 'exam', '', "'=1", '["text"]'],
                    ['x', 'key', 'exam', "'@hello,\nnext", '["text","author"]'],
                    ['x', 'key', 'exam', "'quoted'", '["author"]'],
                    ['x', 'key', 'exam', "'original", 'invalid JSON'],
                    ['x', 'unrelated', '', 'ignored', ''],
                ])
            corpus = read_comments(path, 'run', ['exam'])['exam']
            self.assertEqual(corpus.by_platform, {'reddit': ['=1'], 'x': ['@hello,\nnext', "'quoted'", "'original"]})

    def test_csv_bad_input_does_not_silently_change_population(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'comments.csv'
            for raw in ('platform,text\nx,a', 'platform,topic,text,run_id\nx,a,b,different',
                        'platform,topic,text\nx,a', 'platform,topic,text\nx,a,b,c',
                        'platform,topic,text\nx,a,"truncated'):
                path.write_text(raw, encoding='utf-8')
                with self.subTest(raw=raw), self.assertRaises(ValueError):
                    read_comments(path, 'run', ['a'])

    def test_percentages_cover_all_remainders_and_empty_input(self):
        self.assertEqual(shares([1, 1, 1]), [34, 33, 33])
        self.assertEqual(shares([0, 0, 0]), [0, 0, 0])
        for total in range(1, 101):
            for count in range(total + 1):
                values = shares([count, (total - count) // 2, (total - count + 1) // 2])
                self.assertEqual(sum(values), 100)
                self.assertTrue(all(0 <= v <= 100 for v in values))

    def test_empty_or_one_sided_data_has_no_invented_values(self):
        corpus = Corpus()
        empty = corpus.metrics(self.scorer)
        self.assertEqual(empty['neutralPct'], 0)
        self.assertEqual(empty['totalComments'], 0)
        self.assertEqual(empty['keywords'], [])
        corpus.add('youtube', 'I really love this wonderful result!')
        metrics = corpus.metrics(self.scorer)
        self.assertEqual(metrics['positivePct'], 100)
        self.assertEqual(metrics['negativePct'], 0)
        self.assertEqual(metrics['topPositive'], ['I really love this wonderful result!'])
        self.assertEqual(metrics['topNegative'], [])

    def test_negation_neutral_and_original_language_keywords(self):
        corpus = Corpus()
        for text in ('not good', 'terrible disaster!', 'excellent!', 'भारत परीक्षा भारत'):
            corpus.add('youtube', text)
        metrics = corpus.metrics(self.scorer)
        self.assertEqual(metrics['topNegative'], ['terrible disaster!', 'not good'])
        self.assertEqual(metrics['topPositive'], ['excellent!'])
        self.assertEqual(metrics['negativePct'], 50)
        self.assertEqual(metrics['neutralPct'], 25)
        self.assertEqual(metrics['keywords'][0], 'भारत')

    def test_balanced_reproducible_bounded_sample_redacts_text(self):
        corpus = Corpus()
        for i in range(500):
            corpus.add('x', f'first {i}')
            corpus.add('youtube', f'last {i}')
        corpus.add('reddit', 'email me example@example.org token=private ' + 'a' * 500)
        sample = corpus.sample()
        self.assertEqual(sample, corpus.sample())
        self.assertEqual([r['id'] for r in sample], list(range(1, 81)))
        self.assertEqual(Counter(r['platform'] for r in sample), {'x': 40, 'youtube': 39, 'reddit': 1})
        self.assertTrue(any('first 49' in r['text'] for r in sample))
        self.assertTrue(all(len(row['text']) <= 220 for row in sample))
        self.assertNotIn('example.org', str(sample))
        self.assertNotIn('private', str(sample))
        self.assertEqual(len(corpus.sample(1)), 1)


class Pulse(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.sample = [{'id': i, 'text': text} for i, text in enumerate(['喜び', 'बहुत अच्छा', 'Why?'], 1)]

    def summarize(self, **values):
        self.client.complete_json.return_value = ({'summary': ' Summary. ', **values}, 'model')
        return summarize(self.client, 'ask me@example.org', self.sample)

    def test_skip_ai_on_tiny_samples(self):
        for size in (0, 1, 2):
            result = summarize(self.client, 'topic', self.sample[:size])
            self.assertIsNone(result['aiSummary'])
            self.assertIsNone(result['topEmotion'])
            self.assertEqual(result['aspects'], [])
        self.client.complete_json.assert_not_called()

    def test_large_summary_covers_every_row_and_preserves_real_quotes(self):
        rows = [{'id': i, 'text': str(i) + 'x' * 205, 'platform': 'reddit'} for i in range(1, 501)]
        seen, totals = [], []
        counts = {'positive': 400, 'negative': 100, 'neutral': 0}

        def answer(prompt, data):
            if 'groups' in data:
                totals.append(sum(group['count'] for group in data['groups']))
                return {'summary': 'Combined', 'emotionCommentIds': {'anger': 1}}, 'model'
            seen.extend(r['text'] for r in data['comments'])
            return {'summary': 'Group', 'emotionCommentIds': {'joy': 1}}, 'model'

        self.client.complete_json.side_effect = answer
        result = summarize(self.client, 'Exam', rows, counts=counts)
        self.assertEqual(seen, [r['text'] for r in rows])
        self.assertGreater(len(totals), 1)
        self.assertEqual(totals[-1], len(rows))
        self.assertEqual(self.client.complete_json.call_args.args[1]['sentimentCounts'], counts)
        self.assertEqual(result['aiSummary'], 'Combined')
        self.assertIn(result['emotionComments']['joy'], seen)
        self.assertNotIn('anger', result['emotionComments'])

    def test_only_in_range_integer_ids_can_supply_emotion_quotes(self):
        result = self.summarize(emotionCommentIds={'joy': 1, 'trust': 2, 'fear': True, 'anger': 0, 'sadness': '3',
                                                   'surprise': 4, 'other': 3},
                                emotionComments={'joy': 'forged'}, emotionBreakdown={'joy': 10, 'trust': 30},
                                topEmotion='anger', keyTakeaway=' Clear point. ')
        self.assertEqual(result['emotionComments'], {'joy': '喜び', 'trust': 'बहुत अच्छा'})
        self.assertEqual(result['topEmotion'], 'Trust')
        self.assertEqual(result['emotionBreakdown']['trust'], 75)
        self.assertEqual(sum(result['emotionBreakdown'].values()), 100)
        self.assertEqual(result['aiSummary'], 'Summary.')
        self.assertEqual(result['keyTakeaway'], 'Clear point.')
        self.assertNotIn('example.org', self.client.complete_json.call_args.args[1]['topic'])

    def test_invalid_percentages_and_unknown_fields_do_not_fabricate_an_emotion(self):
        for bad in ([], None, {'anger': -1, 'trust': True, 'joy': 101, 'surprise': '6', 'fear': float('nan')}):
            with self.subTest(bad=bad):
                result = self.summarize(emotionBreakdown=bad, narratives=1, aspects=[None], emotionCommentIds=3)
                self.assertIsNone(result['topEmotion'])
                self.assertIsNone(result['emotionBreakdown'])
                self.assertEqual(result['narratives'], [])

    def test_narratives_and_aspects_filter_validate_bound_and_dedup(self):
        narrative = {'title': ' Hope ', 'stance': 'SUPPORTIVE', 'summary': 's' * 500, 'sharePct': 20}
        aspect = {'aspect': 'Access', 'sentiment': 'Mixed', 'emotion': 'bad', 'summary': 'summary', 'sharePct': 50}
        result = self.summarize(narratives=[None, {}, dict(narrative, stance='bogus'), dict(narrative, sharePct=125),
                                            narrative, dict(narrative, title='HOPE'),
                                            *[dict(narrative, title=str(i)) for i in range(5)]],
                                aspects=[aspect, *[dict(aspect, aspect=str(i), emotion='fear') for i in range(5)]])
        self.assertEqual([n['title'] for n in result['narratives']], ['Hope', '0', '1'])
        self.assertEqual(result['narratives'][0]['stance'], 'supportive')
        self.assertEqual(len(result['narratives'][0]['summary']), 240)
        self.assertEqual(len(result['aspects']), 4)
        self.assertEqual(sum(item['sharePct'] for item in result['aspects']), 100)
        self.assertEqual(sum(item['sharePct'] for item in result['narratives']), 60)
        self.assertIsNone(result['aspects'][0]['emotion'])
        self.assertEqual(result['aspects'][1]['emotion'], 'fear')

    def test_missing_summary_rejected(self):
        for value in (None, {}, ' \t'):
            with self.subTest(value=value), self.assertRaises(GroqError):
                self.summarize(summary=value)
