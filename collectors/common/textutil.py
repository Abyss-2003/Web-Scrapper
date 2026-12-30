"""Text, number and time helpers shared by the collectors. Pure functions: no I/O, no logging."""

from datetime import datetime, timezone
import math
import re
import unicodedata

# Plausible post times. Anything outside this window is treated as a missing timestamp.
MIN_UNIX = 1262304000   # 2010-01-01 00:00:00 UTC
MAX_UNIX = 4102444800   # 2100-01-01 00:00:00 UTC

DATE_FORMATS = ('%Y-%m-%d', '%B %d, %Y', '%b %d, %Y', '%B %d %Y', '%b %d %Y', '%d %B %Y', '%d %b %Y',
                '%d-%m-%Y', '%Y/%m/%d')

_COUNT = re.compile(r'(\d+(?:\.\d+)?)\s*([KMB])?', re.IGNORECASE)
_MULTIPLIERS = {'K': 1e3, 'M': 1e6, 'B': 1e9}
# Control characters, zero-width space, direction marks and the BOM. ZWJ/ZWNJ (U+200C/D) stay: Indic
# scripts and emoji sequences need them.
_INVISIBLE = re.compile('[\x00-\x1f\x7f-\x9f​‎‏ -‮⁠-⁤﻿]')
_MENTION = re.compile(r'(?<![\w.@])@([A-Za-z0-9._]{1,30})')
_EMAIL = re.compile(r'^([^@\s]{1,2})[^@\s]*(@\S+)$')


def to_int(value, default=0):
    """12, '12', '12.0', ' 12 ' -> 12. Anything unreadable (None, '', 'abc', NaN, inf) -> default."""
    try:
        return int(float(str(value).strip()))
    except (TypeError, ValueError, OverflowError):
        return default


def to_float(value, default=0.0):
    """'2.5' -> 2.5. Anything unreadable or not finite -> default."""
    try:
        number = float(str(value).strip())
    except (TypeError, ValueError):
        return default
    return number if math.isfinite(number) else default


def unix_to_utc(raw):
    """A Unix time in seconds, milliseconds or microseconds -> (seconds, 'YYYY-MM-DD HH:MM:SS' in UTC).

    Missing, unreadable or implausible values (before 2010, after 2100) give (0, ''). Never raises, so a
    strange timestamp from the platform cannot crash a run (Windows raises OSError for some values)."""
    if raw is None or isinstance(raw, bool):
        return 0, ''
    try:
        seconds = float(raw) if isinstance(raw, (int, float)) else float(str(raw).strip())
    except (TypeError, ValueError, OverflowError):
        return 0, ''
    if not math.isfinite(seconds) or seconds <= 0:
        return 0, ''
    if seconds > 1e14:
        seconds /= 1e6
    elif seconds > 1e11:
        seconds /= 1e3
    whole = int(seconds)
    if not MIN_UNIX <= whole <= MAX_UNIX:
        return 0, ''
    return whole, datetime.fromtimestamp(whole, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')


def iso_to_utc(text):
    """'2026-11-17T12:08:27.000Z' (an HTML <time datetime>) -> (seconds, 'YYYY-MM-DD HH:MM:SS'); else (0, '')."""
    try:
        moment = datetime.fromisoformat(str(text or '').strip().replace('Z', '+00:00'))
    except ValueError:
        return 0, ''
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return unix_to_utc(moment.timestamp())


def parse_date(text, end_of_day=False):
    """'2026-06-01', 'June 1, 2026', '1 Jun 2026', ... -> Unix seconds at 00:00:00 UTC (23:59:59 with
    end_of_day). Empty text gives 0. Raises ValueError for text it cannot read."""
    clean = ' '.join(str(text or '').split())
    if not clean:
        return 0
    for fmt in DATE_FORMATS:
        try:
            day = datetime.strptime(clean, fmt)
        except ValueError:
            continue
        if end_of_day:
            day = day.replace(hour=23, minute=59, second=59)
        return int(day.replace(tzinfo=timezone.utc).timestamp())
    raise ValueError(f"Could not read the date '{text}'. Write it like 'June 6, 2026' or '2026-06-06'.")


def parse_count(text):
    """Counts as platforms display them: '1,234' -> 1234, '1.2K' -> 1200, '3M' -> 3000000. Unreadable -> 0."""
    found = _COUNT.fullmatch(str(text or '').strip().replace(',', ''))
    if not found:
        return 0
    return int(round(float(found.group(1)) * _MULTIPLIERS.get((found.group(2) or '').upper(), 1)))


def strip_invisible(text):
    """Removes control characters, zero-width spaces, direction marks and BOMs."""
    return _INVISIBLE.sub('', str(text or ''))


def collapse_spaces(text):
    return ' '.join(str(text or '').split())


def one_line(text):
    """Line breaks become spaces (so a CSV cell stays on one line in simple viewers); ends are trimmed."""
    return str(text or '').replace('\r\n', ' ').replace('\n', ' ').replace('\r', ' ').strip()


def _is_tag_char(char):
    return char.isalnum() or char == '_' or unicodedata.category(char).startswith('M') or char in '‌‍'


def find_hashtags(text):
    """Hashtags without '#', in order of first appearance. Unicode-aware: '#नीट' keeps its vowel sign
    (a plain \\w regex stops at Devanagari vowel signs). Like Instagram, every '#' starts a tag, so
    '#love#instagood' gives two."""
    text = str(text or '')
    tags = []
    index = text.find('#')
    while index != -1:
        end = index + 1
        while end < len(text) and _is_tag_char(text[end]):
            end += 1
        tag = text[index + 1:end]
        if tag and tag not in tags:
            tags.append(tag)
        index = text.find('#', max(end, index + 1))
    return tags


def find_mentions(text):
    """@usernames without '@', in order of first appearance. E-mail addresses are not mentions, and a
    sentence's final dot ('thanks @abc.') is not part of the name."""
    names = []
    for name in _MENTION.findall(str(text or '')):
        name = name.rstrip('.')
        if name and name not in names:
            names.append(name)
    return names


_UNSAFE_PATH_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def folder_name(text, fallback='topic', max_length=60):
    """A topic as a folder name Windows accepts: reserved characters dropped, spaces as '_', at most
    `max_length` characters, no leading/trailing dots or spaces. Nothing left gives `fallback`."""
    name = _UNSAFE_PATH_CHARS.sub('', str(text or '')).strip(' .').replace(' ', '_')[:max_length].strip(' ._')
    return name or fallback


def format_duration(seconds):
    seconds = max(0, int(seconds))
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    return f'{hours}h {minutes:02d}m {secs:02d}s' if hours else f'{minutes}m {secs:02d}s'


def mask_identity(value):
    """'someone@example.com' -> 'so***@example.com', 'handle' -> 'h***': enough to recognise in a log."""
    value = str(value or '').strip()
    if not value:
        return ''
    found = _EMAIL.match(value)
    return f'{found.group(1)}***{found.group(2)}' if found else f'{value[0]}***'


_STOP_WORDS = frozenset(
    'a an and are as at be by for from has have he in into is it its of on or says said she that the '
    'their them they this to was were when where which who why will with after over under about live'.split()
)


def _topic_words(text):
    return ''.join(ch if ch.isalnum() or unicodedata.category(ch).startswith('M') or ch in "'-"
                   else ' ' for ch in collapse_spaces(strip_invisible(text))).split()


def condense_topic(topic, max_words=4):
    """Return a concise search query when `topic` has more than `max_words` meaningful terms, else ''."""
    meaningful = [w for w in _topic_words(topic) if len(w) > 1 and w.casefold() not in _STOP_WORDS]
    if len(meaningful) <= max_words:
        return ''
    entities = [w for w in meaningful if w[0].isupper()]
    chosen = entities if len(entities) >= min(3, max_words) else meaningful
    if len(chosen) > max_words and max_words >= 4:
        # Headlines often put the event first and key person/subject at the end.
        half = max_words // 2
        chosen = chosen[:half] + chosen[-(max_words - half):]
    return ' '.join(chosen[:max_words])


def is_mention_only(text):
    """True when non-empty text contains @mentions and no other words (common Instagram tag spam)."""
    tokens = str(text or '').split()
    if not tokens:
        return False
    saw_mention = False
    for token in tokens:
        stripped = token.strip('.,!?:;()[]{}"\'')
        if not stripped:
            continue
        if stripped.startswith('@') and len(stripped) > 1:
            saw_mention = True
            continue
        return False
    return saw_mention
