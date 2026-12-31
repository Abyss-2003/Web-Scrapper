"""Related topics: focused extra search queries generated via configured Ollama from the topic and data."""

from collections import Counter
import csv
import json
from pathlib import Path
import re
import sys

from pipeline.analysis.http import ApiError, request_json
from pipeline.ollama import STOP_WORDS as OLLAMA_STOP_WORDS, generate_queries, ollama_config

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))

MAX_ROWS = 60000   # rows read per topic (the newest are at the end of the files: the last ones are kept)
WORD = re.compile(r"[^\W\d_][\w'’]*", re.UNICODE)
HASHTAG = re.compile(r'#([^\W_][\w]{1,60})', re.UNICODE)
STOPWORDS = OLLAMA_STOP_WORDS | frozenset('''
via rt amp https http www com co org net html
miss missed fan fans love loved sir bro bhai yeah lol best thanks thank please time day days
'''.split())

RELATED_PROMPT = """Generate concise, high-precision social media search queries for X, Instagram, and Reddit
to find more public reactions about the given topic.
Stay strictly on the exact subject, named people, organizations, or events of the topic.
Never generate generic verb phrases, stopword phrases, or broad single words.
Return only JSON matching {"queries": ["query 1", "query 2"]}.
Each query must be 2 to 5 words (or one specific #hashtag), without quotes or explanations."""


def normalize(text):
    """'#Dhoni Retirement' -> 'dhoniretirement': how two spellings of one search are recognised as the same."""
    return re.sub(r'[\W_]+', '', str(text).casefold())


def tokens(text):
    """Lower-case words, possessives cut ("dhoni's" -> "dhoni")."""
    found = []
    for match in WORD.finditer(str(text)):
        word = match.group(0).casefold().replace('’', "'")
        word = word[:-2] if word.endswith("'s") else word.rstrip("'")
        if word:
            found.append(word)
    return found


def content_words(text):
    return [word for word in tokens(text)
            if word not in STOPWORDS and word.replace("'", '') not in STOPWORDS and len(word) >= 2]


def pick(candidates, count):
    """The best `count` candidates, skipping one that contains a better one already picked ("ms dhoni retirement"
    after "dhoni retirement": a search for the shorter one finds its posts anyway)."""
    chosen = []
    for candidate in candidates:
        key = normalize(candidate['topic'])
        if any(normalize(other['topic']) in key for other in chosen):
            continue
        chosen.append(candidate)
        if len(chosen) >= count:
            break
    return chosen


def read_rows(folder, limit=MAX_ROWS):
    """(text, set of words, set of normalized hashtags) for a topic's merged rows: its comments.csv and posts.csv
    (unified columns: text, title, hashtags as a JSON list)."""
    rows = []
    for name in ('posts.csv', 'comments.csv'):
        path = Path(folder) / name
        if not path.is_file():
            continue
        try:
            with open(path, encoding='utf-8-sig', newline='', errors='replace') as handle:
                kept = []
                for raw in csv.DictReader(handle):
                    kept.append(raw)
                    if len(kept) > limit:
                        kept = kept[-limit:]
        except (OSError, csv.Error):
            continue
        for raw in kept:
            text = ' '.join(filter(None, (raw.get('title'), raw.get('text'))))
            text = text[1:] if text.startswith("'") else text   # the merger's spreadsheet guard
            tags = {normalize(tag) for tag in HASHTAG.findall(text)}
            try:
                listed = json.loads(raw.get('hashtags') or '[]')
                tags |= {normalize(tag) for tag in listed if isinstance(tag, str)}
            except ValueError:
                pass
            rows.append((text, set(content_words(text)), {tag for tag in tags if tag}))
    return rows[-limit:]


def _sample_context(rows):
    """Summarize top hashtags and a few representative lines from collected rows for Ollama grounding."""
    if not rows:
        return None
    tags = Counter(tag for _, _, row_tags in rows for tag in row_tags if len(tag) >= 4)
    samples = []
    seen = set()
    for text, _, _ in rows[:500]:
        cleaned = ' '.join(str(text or '').split())[:180]
        if len(cleaned) >= 20 and cleaned.casefold() not in seen:
            seen.add(cleaned.casefold())
            samples.append(cleaned)
            if len(samples) >= 6:
                break
    context = {}
    if tags:
        context['top_hashtags'] = [f'#{tag}' for tag, _ in tags.most_common(10)]
    if samples:
        context['sample_posts'] = samples
    return context or None


class Finder:
    def __init__(self, settings, *, env=None, request=request_json):
        self.settings = settings or {}
        self.request = request
        self.last_error = None
        env = dict(env or {})
        url, model = ollama_config(env)
        self.ollama_url = str(self.settings.get('ollama_url') or url).strip().rstrip('/')
        self.ollama_model = str(self.settings.get('ollama_model') or model).strip()

    def anchors(self, topic, rows):
        """Configured anchor words for `topic`, or its main entity/content words."""
        configured = {normalize(name): words for name, words in (self.settings.get('anchors') or {}).items()}
        words = [word.casefold() for word in configured.get(normalize(topic), [])]
        if not words:
            entities = [w for w in content_words(topic) if len(w) >= 3]
            words = list(dict.fromkeys(entities))[:3]
        aliases = {normalize(name): values for name, values in (self.settings.get('aliases') or {}).items()}
        found = list(words)
        for word in words:
            found += [alias.casefold() for alias in aliases.get(normalize(word), [])]
        return list(dict.fromkeys(found))

    def candidates(self, topic, rows, existing):
        """Generate focused extra search queries for `topic` using configured Ollama."""
        self.last_error = None
        if not self.ollama_url or not self.ollama_model:
            return []
        limit = max(1, int(self.settings.get('max_per_topic', 4)))
        context = _sample_context(rows)
        try:
            queries = generate_queries(
                topic,
                existing=existing,
                count=limit,
                context=context,
                url=self.ollama_url,
                model=self.ollama_model,
                prompt=RELATED_PROMPT,
                request=self.request,
                min_words=2,
                max_words=5,
                allow_hashtag=True,
            )
        except (ApiError, ValueError, TypeError, AttributeError) as error:
            self.last_error = f'{type(error).__name__}: {error}'
            return []
        return [{
            'topic': query,
            'kind': 'ollama',
            'score': len(rows),
            'share': 1.0,
            'why': f'generated by Ollama ({self.ollama_model})',
        } for query in queries]
