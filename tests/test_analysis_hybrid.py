"""Phase 2 classification, deterministic insights and incremental cache behaviour."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from pipeline.analysis.classify import _labels, local_score
from pipeline.analysis.corpus import Corpus
from pipeline.analysis.groq import GroqError
from pipeline.analysis.pipeline import analyze_topic
from pipeline.analysis.storage import open_cache
from pipeline.analysis.vader_pulse import analyze, generate_pulse_insights, score_emotions, tone_of


class LocalRules(unittest.TestCase):
    def test_compound_thresholds_and_blank_text(self):
        scorer = Mock()
        for compound, expected in [(0.05, 0), (-0.05, -0.05), (-0.049, 0), (0.051, 0.051)]:
            scorer.polarity_scores.return_value = {'compound': compound}
            self.assertEqual(analyze('text', scorer), {'compound': compound, 'score': expected})
        self.assertEqual(analyze('  ', scorer), {'compound': 0, 'score': 0})
        self.assertEqual(scorer.polarity_scores.call_count, 4)

    def test_seven_tones_and_priority_at_boundaries(self):
        for pos, neg, tone in [(25, 44, 'divided'), (45, 25, 'positive'), (40, 0, 'very_positive'),
                               (15, 0, 'positive'), (0, 40, 'very_negative'), (0, 15, 'negative'),
                               (20, 19, 'muted'), (20, 20, 'mixed')]:
            with self.subTest(pos=pos, neg=neg):
                self.assertEqual(tone_of(pos, neg)[0], tone)
                data = dict(totalComments=100, positivePct=pos, negativePct=neg, neutralPct=100-pos-neg,
                            keywords=['exam', 'scores', 'appeals', 'omitted'])
                result = generate_pulse_insights(data, 'Test', [])
                self.assertTrue(result['keyTakeaway'])
                self.assertIn('exam, scores and appeals', result['aiSummary'])
                self.assertNotIn('omitted', result['aiSummary'])

    def test_lexicon_counts_each_word_once_per_comment_with_js_rounding_and_tie_order(self):
        self.assertEqual(score_emotions(['nothing here']), (None, None))
        top, breakdown = score_emotions(['LOVE love great', 'angry HATE', 'sad worried wow honest'])
        self.assertEqual(top, 'Joy')
        self.assertEqual(breakdown, dict(joy=25, anger=25, sadness=13, fear=13, surprise=13, trust=13))

    def test_offline_language_cues_and_negation(self):
        scorer = SentimentIntensityAnalyzer()
        for text in ('बहुत अच्छा', 'bahut achha', 'செய்தி அருமை', 'খুব ভালো', 'బాగుంది', 'गलत नहीं'):
            self.assertGreater(local_score(text, scorer), 0, text)
        for text in ('बिल्कुल गलत', 'yeh accha nahi hai', 'अच्छा नहीं', 'खराब', 'খারাপ', 'చెత్త', 'वाईट'):
            self.assertLess(local_score(text, scorer), 0, text)


def batch(size, label):
    return {'labels': [{'id': i, 'label': label} for i in range(size, 0, -1)]}, 'model'


def batch_labels(labels):
    return {'labels': [{'id': i, 'label': label} for i, label in enumerate(labels, 1)]}, 'model'


class Hybrid(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.client = Mock(models=['model'])
        self.scorer = Mock(wraps=SentimentIntensityAnalyzer())
        self.corpus = Corpus()
        for i in range(97):
            self.corpus.add('x' if i < 64 else 'reddit', f'great result {i}')

    def analyze(self, refresh=False, topic='Exam', batch_size=64):
        with open_cache(self.path, refresh) as cache:
            return analyze_topic(topic, self.corpus, self.scorer, self.client, cache, [],
                                 classification_batch_size=batch_size)

    def test_every_id_must_have_exactly_one_valid_label(self):
        for invalid in (True, 0, 3, 1, '2'):
            with self.assertRaisesRegex(GroqError, 'invalid'):
                _labels({'labels': [{'id': 1, 'label': 'spam'}, {'id': invalid, 'label': 'unrelated'}]}, 2)
        for row in [None, {'id': 1, 'label': ['neutral']}, {'id': 1, 'label': 'bogus'}]:
            with self.assertRaisesRegex(GroqError, 'invalid'):
                _labels({'labels': [row]}, 1)
        self.assertEqual(_labels({'labels': [{'id': 2, 'label': 'spam'}, {'id': 1, 'label': 'neutral'}]}, 2),
                         ['neutral', 'spam'])

    def test_all_batches_counted_by_comment_and_cache_reused_then_refreshed(self):
        responses = [batch_labels(['positive'] * 32 + ['neutral'] * 32), batch(33, 'negative'),
                     ({'summary': 'Two competing views.'}, 'model')]
        self.client.complete_json.side_effect = responses * 2
        item = self.analyze()
        self.assertEqual(item['groqClassified'], 97)
        self.assertEqual(item['sampleSize'], 32)
        sampled = {r['text'] for r in self.client.complete_json.call_args.args[1]['comments']}
        self.assertEqual(len(sampled), 32)
        self.assertLessEqual(sampled, {f'great result {i}' for i in range(97)})
        self.assertEqual(item['classificationModels'], {'model': 97})
        self.assertEqual(item['sentimentCounts'], dict(positive=32, negative=33, neutral=32))
        self.assertEqual(item['platformSentiment']['reddit']['negativePct'], 100)
        self.assertEqual(item['platformSentiment']['x']['neutralPct'], 50)
        self.assertEqual(item['emotionSource'], 'local')
        self.assertTrue(item['emotionComments']['joy'].startswith('great result '))
        self.assertTrue(item['keyTakeaway'])
        self.assertEqual(self.client.complete_json.call_args.args[1]['sentimentCounts'], item['sentimentCounts'])
        self.assertEqual(self.analyze()['aiSummary'], 'Two competing views.')
        self.assertEqual(self.client.complete_json.call_count, 3)
        self.assertEqual(self.scorer.polarity_scores.call_count, 97)
        self.analyze(refresh=True)
        self.assertEqual(self.client.complete_json.call_count, 6)
        self.assertEqual(self.scorer.polarity_scores.call_count, 194)

    def test_failed_batch_scored_locally_then_retried_without_repeating_successful_work(self):
        self.client.complete_json.side_effect = [
            batch(32, 'negative'), ({'labels': []}, 'model'), batch(32, 'neutral'), batch(1, 'positive'),
            GroqError('timeout'), batch(32, 'neutral'), ({'summary': 'updated'}, 'model')]
        item = self.analyze(batch_size=32)
        self.assertEqual(item['localClassified'], 32)
        self.assertEqual(item['sentimentCounts'], dict(positive=33, neutral=32, negative=32))
        self.assertEqual(item['summarySource'], 'local')
        self.assertEqual(item['warnings'], ['incomplete Groq classification batch', 'timeout'])
        again = self.analyze(batch_size=32)
        self.assertEqual(again['aiSummary'], 'updated')
        self.assertEqual(again['localClassified'], 0)
        self.assertEqual(again['sentimentCounts']['neutral'], 64)
        self.assertEqual(self.client.complete_json.call_count, 7)

    def test_repeated_outage_is_bounded_and_does_not_discard_comments(self):
        self.client.complete_json.side_effect = GroqError('down')
        item = self.analyze()
        self.assertEqual(item['source'], 'vader')
        self.assertEqual(item['localClassified'], 97)
        self.assertEqual(item['totalComments'], 97)
        self.assertEqual(item['tone'], 'very_positive')
        self.assertTrue(item['warnings'])
        self.assertLessEqual(self.client.complete_json.call_count, 3)
