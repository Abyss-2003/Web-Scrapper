"""Read the merger's schema and keep one copy of each reaction per parent topic."""

from collections import Counter, defaultdict
import csv
import heapq
import json
import unicodedata

from pipeline.related import STOPWORDS
from pipeline.util import redact
from .vader_pulse import analyze


def text_key(text):
    return ' '.join(unicodedata.normalize('NFC', text).casefold().split())


def words(text):
    """Keep combining marks, including vowel signs in Indian scripts."""
    return ''.join(ch if ch.isalnum() or unicodedata.category(ch).startswith('M') or ch in "'-"
                   else ' ' for ch in text).split()


class Corpus:
    def __init__(self):
        self.by_platform = defaultdict(list)
        self._seen = set()
        self._ids = set()
        self.fetched = 0
        self.duplicates = 0

    def add(self, platform, text, record_id=''):
        self.fetched += 1  # Include media-only rows in the collection count.
        if not platform or not text or not text.strip():
            return
        key = text_key(text)
        repeated_id = record_id and record_id in self._ids
        if record_id:
            self._ids.add(record_id)
        if repeated_id or key in self._seen:
            self.duplicates += 1
            return
        self._seen.add(key)
        self.by_platform[platform].append(text.strip())

    def __len__(self):
        return len(self._seen)

    def sample(self, limit=80):
        """Allocate slots round-robin, then spread them across each platform's collection."""
        sizes = Counter()
        remaining = min(limit, len(self))
        while remaining > 0:
            for platform, texts in self.by_platform.items():
                if sizes[platform] < len(texts):
                    sizes[platform] += 1
                    remaining -= 1
                    if not remaining:
                        break
        rows = []
        for platform, count in sizes.items():
            texts = self.by_platform[platform]
            for index in range(count):
                text = texts[(2 * index + 1) * len(texts) // (2 * count)]
                rows.append({'id': len(rows) + 1, 'platform': platform,
                             'text': ' '.join(redact(text, hide_user_paths=True).split())[:220]})
        return rows

    def metrics(self, scorer, scores=None):
        positive, negative, keywords = [], [], Counter()
        platforms = {}
        for platform, texts in self.by_platform.items():
            counts = [0, 0, 0]
            for text in texts:
                score = scores[text] if scores is not None else analyze(text, scorer)['score']
                if score > 0.05:
                    positive.append((score, text))
                    counts[0] += 1
                elif score <= -0.05:
                    negative.append((score, text))
                    counts[1] += 1
                else:
                    counts[2] += 1
                keywords.update(w for w in words(text.casefold()) if 3 <= len(w) <= 48
                                and w not in STOPWORDS and any(c.isalpha() for c in w))
            platforms[platform] = sentiment(counts)
        return {
            **sentiment([len(positive), len(negative), len(self) - len(positive) - len(negative)]),
            'duplicatesRemoved': self.duplicates, 'platformSentiment': platforms,
            'platformCounts': {key: len(texts) for key, texts in self.by_platform.items()},
            'topPositive': [text for _, text in heapq.nlargest(2, positive)],
            'topNegative': [text for _, text in heapq.nsmallest(2, negative)],
            'keywords': [word for word, _ in keywords.most_common(5)],
        }


def sentiment(counts):
    pos, neg, neutral = shares(counts)
    return {'totalComments': sum(counts), 'positivePct': pos, 'negativePct': neg, 'neutralPct': neutral,
            'sentimentCounts': dict(zip(('positive', 'negative', 'neutral'), counts))}


def shares(weights):
    """Integer percentages, largest remainders first so rounding preserves a total of 100."""
    total = sum(weights)
    if not total:
        return [0] * len(weights)
    result = [n * 100 // total for n in weights]
    order = sorted(range(len(weights)), key=lambda i: weights[i] * 100 % total, reverse=True)
    for i in order[:100 - sum(result)]:
        result[i] += 1
    return result


def read_comments(path, run_id, topics, parents=None):
    """A keyword and its parent may contain the same record. The merger preserves both in unified/."""
    corpora = {topic: Corpus() for topic in topics}
    parents = parents or {}
    if path is None:
        return corpora
    try:
        with open(path, encoding='utf-8-sig', newline='') as handle:
            reader = csv.DictReader(handle, strict=True)
            if not {'platform', 'topic', 'text'} <= set(reader.fieldnames or []):
                raise ValueError('Expected a unified comments CSV with platform, topic and text.')
            for row in reader:
                if None in row or None in row.values():
                    raise ValueError(f'Incomplete or malformed comments row at line {reader.line_num}.')
                if row.get('run_id') and row['run_id'] != run_id:
                    raise ValueError('Comments belong to a different run.')
                parent = row.get('parent_topic') or row['topic']
                parent = parents.get(parent, parent)
                if parent not in corpora:
                    continue
                text = row['text'] or ''
                if text.startswith("'") and row.get('csv_escaped_fields'):
                    try:
                        escaped = json.loads(row['csv_escaped_fields'])
                    except ValueError:
                        escaped = []
                    if isinstance(escaped, list) and 'text' in escaped:
                        text = text[1:]
                corpora[parent].add(row['platform'], text, row.get('record_id'))
    except csv.Error as error:
        raise ValueError(f'Invalid unified comments CSV: {error}') from None
    return corpora
