"""Post and comment records from the cards X renders (cards.js reads them off the page). Pure: no browser here.

posts.csv holds the posts the search found (each post's thread is where its comments come from); comments.csv the
direct replies read on each post's page. Counts are as X displays them ('1.2K' -> 1200); an empty count means X
did not show that number. hashtags, mentions and media are JSON lists.
"""

import json
from pathlib import Path
import re

from collectors.common.textutil import find_hashtags, find_mentions, iso_to_utc

EXTRACT_SCRIPT = (Path(__file__).with_name('cards.js')).read_text(encoding='utf-8')
WEB_URL = 'https://x.com'

POST_FIELDS = [
    'post_id', 'post_url', 'username', 'display_name', 'text', 'posted_at_utc', 'posted_unix', 'collected_at_utc',
    'likes_count', 'reposts_count', 'replies_count', 'views_count', 'bookmarks_count', 'language', 'hashtags',
    'mentions', 'media', 'quoted_post_url', 'text_truncated',
]
POST_TEXT_FIELDS = ('username', 'display_name', 'text')
COMMENT_FIELDS = [
    'comment_id', 'comment_url', 'parent_post_id', 'parent_post_url', 'depth', 'username', 'display_name', 'text',
    'posted_at_utc', 'posted_unix', 'collected_at_utc', 'likes_count', 'reposts_count', 'replies_count',
    'views_count', 'language', 'hashtags', 'mentions', 'media', 'text_truncated',
]
COMMENT_TEXT_FIELDS = ('username', 'display_name', 'text')
COUNT_FIELDS = ('likes_count', 'reposts_count', 'replies_count', 'views_count', 'bookmarks_count')

_COUNT = re.compile(r'(\d[\d,]*(?:\.\d+)?)\s*([KMB])?', re.IGNORECASE)
_SCALE = {'': 1, 'K': 1_000, 'M': 1_000_000, 'B': 1_000_000_000}
_POST_ID = re.compile(r'^\d{1,25}$')


def parse_count(display):
    """A count as X shows it -> int: '1,234' -> 1234, '1.2K' -> 1200, '12 Replies. Reply' -> 12. A button
    without a number ('Reply') is 0 (X hides zero counts); '' (no such button on the card) is None."""
    display = str(display or '').replace(' ', ' ').strip()
    if not display:
        return None
    found = _COUNT.search(display)
    if not found:
        return 0
    number = float(found.group(1).replace(',', ''))
    return int(round(number * _SCALE[(found.group(2) or '').upper()]))


def post_url(username, post_id):
    return f'{WEB_URL}/{username}/status/{post_id}' if username else f'{WEB_URL}/i/status/{post_id}'


def _json_list(items):
    items = [item for item in items or [] if item]
    return json.dumps(items, ensure_ascii=False) if items else ''


def _common(card, collected_at):
    """What posts and comments share: author, text, time, counts, tags and media."""
    text = str(card.get('text') or '')
    unix, when = iso_to_utc(card.get('posted_at'))
    media = list(card.get('images') or [])
    if card.get('video'):
        media.append(card['video'])
    record = {
        'username': str(card.get('username') or ''), 'display_name': str(card.get('display_name') or ''),
        'text': text, 'posted_at_utc': when, 'posted_unix': unix or '', 'collected_at_utc': collected_at,
        'language': str(card.get('language') or ''),
        'hashtags': _json_list(f'#{tag}' for tag in find_hashtags(text)),
        'mentions': _json_list(f'@{name}' for name in find_mentions(text)),
        'media': _json_list(media), 'text_truncated': 'true' if card.get('truncated') else 'false',
    }
    for field, key in (('likes_count', 'likes'), ('reposts_count', 'reposts'), ('replies_count', 'replies'),
                       ('views_count', 'views'), ('bookmarks_count', 'bookmarks')):
        count = parse_count(card.get(key))
        record[field] = '' if count is None else count
    return record


def card_id(card):
    """The card's post id, or '' when it has none that X would use (a malformed or missing link)."""
    post_id = str(card.get('post_id') or '')
    return post_id if _POST_ID.match(post_id) else ''


def search_skip_reason(card):
    """Why a search result is not a post to collect (None: collect it). Replies are comments of other posts,
    reposts repeat a post found on its own, ads are not about the topic."""
    if not card_id(card):
        return 'no_id'
    if card.get('is_promoted'):
        return 'ad'
    if card.get('is_repost'):
        return 'repost'
    if card.get('is_reply'):
        return 'reply'
    return None


def post_from_card(card, collected_at):
    post_id = card_id(card)
    record = {'post_id': post_id, 'post_url': post_url(card.get('username'), post_id), **_common(card, collected_at),
              'quoted_post_url': str(card.get('quoted_post_url') or '')}
    return {field: record.get(field, '') for field in POST_FIELDS}


def comment_from_card(card, post, collected_at):
    """A direct reply on the post's page (depth 1). Its parent is the visited post, not read from the card."""
    comment_id = card_id(card)
    record = {'comment_id': comment_id, 'comment_url': post_url(card.get('username'), comment_id),
              'parent_post_id': post['post_id'], 'parent_post_url': post.get('post_url') or post_url('', post['post_id']),
              'depth': 1, **_common(card, collected_at)}
    return {field: record.get(field, '') for field in COMMENT_FIELDS}


def merge_post(old, new):
    """The same post seen again: newer counts and a fuller text replace the old; the first sighting's time stays."""
    for field in COUNT_FIELDS:
        if new.get(field) not in ('', None):
            old[field] = new[field]
    if len(new.get('text') or '') > len(old.get('text') or '') or old.get('text_truncated') == 'true':
        for field in ('text', 'hashtags', 'mentions', 'text_truncated'):
            old[field] = new[field]
    for field in POST_FIELDS:
        if old.get(field) in ('', None) and new.get(field) not in ('', None):
            old[field] = new[field]
    return old


def replies_of(post):
    try:
        return int(post.get('replies_count') or 0)
    except (TypeError, ValueError):
        return 0


def by_replies(posts):
    """Most-discussed first (the order of posts.csv and of the comment pass)."""
    return sorted(posts, key=replies_of, reverse=True)


def post_from_row(row):
    """A posts.csv row of an earlier run on this folder -> record (None for a row without a usable id)."""
    if not _POST_ID.match(str(row.get('post_id') or '').strip()):
        return None
    return {field: row.get(field, '') or '' for field in POST_FIELDS}


def post_to_row(record):
    return {field: record.get(field, '') for field in POST_FIELDS}
