"""Related topics: other searches that find more of what a topic is about, picked from the data already collected.

For "dhoni ipl retirement" the collected posts and comments keep mentioning "Dhoni CSK", "#DhoniRetirement" or
"MS Dhoni". Those are found and the best are added to the run as topics of their own, grouped under the topic they
came from (its "parent"). Nothing is guessed from outside the data except what pipeline.json says (aliases).

1. Anchor. Every related topic must contain the topic's main word, so it stays about the same subject: the topic
   word mentioned by the most collected rows ("dhoni"), unless pipeline.json names it ("anchors"). Configured
   aliases of the anchor ("aliases": {"dhoni": ["ms dhoni", "thala"]}) count as the anchor too.
2. Candidates.
   rules     the topic with one word left out, keeping the anchor ("dhoni retirement", "dhoni ipl"), and each alias
             with the topic's most specific word ("thala retirement")
   hashtags  hashtags in the collected rows that contain the anchor ("#DhoniRetirement", "#DhoniCSK")
   phrases   two-word phrases in the collected text with the anchor in them ("dhoni csk", "thala dhoni"). A phrase
             that is only the anchor and an initial ("ms dhoni") names the subject, not a topic: it gets the topic's
             most specific word added ("ms dhoni retirement").
3. Score: how many collected rows (posts and comments) mention the candidate. Kept only when that is at least
   `min_count` rows and `min_share` of the topic's rows.
4. Left out: the anchor alone (#dhoni: every Dhoni post ever), a topic already in the run, anything containing a
   topic already in the run (narrower: nothing new), and the weaker of two spellings of one candidate
   ("#DhoniRetirement" vs "dhoni retirement").
"""

from collections import Counter, defaultdict
import csv
import json
from pathlib import Path
import re
import sys

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))

MAX_ROWS = 60000   # rows read per topic (the newest are at the end of the files: the last ones are kept)
WORD = re.compile(r"[^\W\d_][\w'’]*", re.UNICODE)
HASHTAG = re.compile(r'#([^\W_][\w]{1,60})', re.UNICODE)
STOPWORDS = frozenset('''
a an and are as at be been but by for from has have he her his i if in into is it its just me my no not of on or
our out she so than that the their them then there these they this to too us was we were what when which who why
will with you your yours im ive dont doesnt didnt cant wont isnt its thats theres whats lets also very really more
most much many some any all can could would should may might must do does did done get got go going gone one two
like just now new about after before over under again only own same such here how where while who whom being am
via rt amp https http www com co org net html
never ever forever always still even back miss missed fan fans love loved sir bro bhai yes yeah lol good great best
thanks thank please time day days year years today last first next well way thing things people
need needs needed say says said make makes made know see want wants gonna wanna let
'''.split())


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
    return [word for word in tokens(text) if word not in STOPWORDS and len(word) >= 2]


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


class Finder:
    def __init__(self, settings):
        self.settings = settings

    def anchors(self, topic, rows):
        """The words every related topic must contain: the configured ones, else the topic word most rows mention;
        plus the configured aliases of those words."""
        configured = {normalize(name): words for name, words in (self.settings.get('anchors') or {}).items()}
        words = [word.casefold() for word in configured.get(normalize(topic), [])]
        if not words:
            topic_words = list(dict.fromkeys(word for word in content_words(topic) if len(word) >= 3))
            if not topic_words:
                return []
            counts = {word: sum(word in row_words for _, row_words, _ in rows) for word in topic_words}
            best = max(topic_words, key=lambda word: (counts[word], len(word)))
            words = [best] if counts[best] else []
        aliases = {normalize(name): values for name, values in (self.settings.get('aliases') or {}).items()}
        found = list(words)
        for word in words:
            found += [alias.casefold() for alias in aliases.get(normalize(word), [])]
        return list(dict.fromkeys(found))

    def candidates(self, topic, rows, existing):
        """Related topics for `topic`, best first: dicts with topic, score, share, kind, why."""
        if not rows:
            return []
        anchors = self.anchors(topic, rows)
        if not anchors:
            return []
        anchor_keys = {normalize(anchor) for anchor in anchors}
        topic_words = list(dict.fromkeys(content_words(topic)))
        anchor_words = {word for anchor in anchors for word in content_words(anchor)}
        others = [word for word in topic_words if word not in anchor_words]
        # The topic's most specific word (the least mentioned one still mentioned): "retirement" for this topic.
        mentions = {word: sum(word in row_words for _, row_words, _ in rows) for word in others}
        context = min((word for word in others if mentions[word]), key=lambda word: mentions[word], default=None)

        found = {}      # key -> candidate; word candidates are keyed by their words in any order
        spellings = {}  # 'dhonicsk' -> key of the word candidate "dhoni csk" (so #DhoniCSK is the same search)

        def offer(text, kind, words=None, tag=None):
            if words is not None:
                words = list(dict.fromkeys(words))
                key = '+'.join(sorted(words))
                if key in found:
                    return   # the first spelling offered is the most common one
                score = sum(all(word in row_words for word in words) for _, row_words, _ in rows)
                spellings[normalize(text)] = key
            else:
                key = normalize(text)
                if key in found or key in spellings:
                    return   # a word candidate already covers it
                score = sum(tag in row_tags for _, _, row_tags in rows)
            found[key] = {'topic': text, 'kind': kind, 'score': score, 'key': normalize(text)}

        # rules: the topic minus one word (keeping the anchor), and aliases with the topic's most specific word
        if len(topic_words) >= 3:
            for left_out in topic_words:
                kept = [word for word in topic_words if word != left_out]
                if anchor_words & set(kept):
                    offer(' '.join(kept), 'rule', words=kept)
        if context:
            for anchor in anchors[1:]:
                offer(f'{anchor} {context}', 'rule', words=content_words(anchor) + [context])

        # two-word phrases with the anchor in them, in their most common order
        pairs = Counter()
        for text, _, _ in rows:
            words = tokens(text)
            seen = set()
            for first, second in zip(words, words[1:]):
                if (first in anchor_words or second in anchor_words) and first != second                         and first not in STOPWORDS and second not in STOPWORDS:
                    seen.add((first, second))
            pairs.update(seen)
        for (first, second), _ in pairs.most_common(300):
            other = second if first in anchor_words else first
            if other in anchor_words or any(key in normalize(other) for key in anchor_keys) or other.isdigit():
                continue   # the anchor twice, or glued to itself ("msdhoni")
            if len(other) <= 2:   # "ms dhoni": the subject's name, so add what the topic is about
                if context:
                    offer(f'{first} {second} {context}', 'phrase', words=[first, second, context])
                continue
            offer(f'{first} {second}', 'phrase', words=[first, second])

        # hashtags with the anchor in them
        spelled = defaultdict(Counter)
        for text, _, _ in rows:
            for tag in HASHTAG.findall(text):
                spelled[normalize(tag)][tag] += 1
        tag_counts = Counter(tag for _, _, row_tags in rows for tag in row_tags)
        for tag, _ in tag_counts.most_common(400):
            hits = [key for key in anchor_keys if key in tag]
            if not hits or any(len(tag) - len(key) <= 2 for key in hits):
                continue   # not about the anchor, or the anchor alone (#dhoni, #msdhoni)
            shown = spelled[tag].most_common(1)[0][0] if spelled[tag] else tag
            offer(f'#{shown}', 'hashtag', tag=tag)

        # Shares are of the rows that name the subject at all: most comments never repeat it ("so sad, legend").
        about = [row for row in rows if any(word in row[1] for word in anchor_words)
                 or any(key in tag for key in anchor_keys for tag in row[2])]
        total = max(1, len(about))
        minimum = max(int(self.settings.get('min_count', 20)), float(self.settings.get('min_share', 0.05)) * total)
        known = [normalize(name) for name in existing]
        kept = []
        for candidate in found.values():
            key = candidate.pop('key')
            if key in anchor_keys or key in known or any(name and name in key for name in known):
                continue
            if candidate['score'] < minimum:
                continue
            candidate['share'] = round(candidate['score'] / total, 3)
            candidate['why'] = (f'in {candidate["score"]:,} of the {total:,} collected posts and comments that mention '
                                f'{anchors[0]}')
            kept.append(candidate)
        kept.sort(key=lambda item: (-item['score'], item['kind'] == 'hashtag', item['topic']))
        return kept
