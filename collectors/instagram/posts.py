"""Instagram post records.

A post is often seen several times, each time partly: as a grid link (shortcode, thumbnail, alt text), in the
JSON the search page loads (counts, owner, caption, exact time) and on its own page (meta description). Each view
becomes a record, and merge_post() folds them together keeping the best value of every field.

Pure functions, no browser. A record is a dict with the POST_FIELDS keys and native Python types.
"""

import re

from collectors.common.textutil import (find_hashtags, find_mentions, one_line, parse_count, parse_date,
                                        to_float, to_int, unix_to_utc)

POST_URL = 'https://www.instagram.com/p/{}/'
SHORTCODE_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
JSON_SHORTCODE = re.compile(r'[A-Za-z0-9_-]{8,15}')   # a shortcode as it appears in Instagram's JSON
GRID_SHORTCODE = re.compile(r'[A-Za-z0-9_-]{5,64}')   # what a /p/<code>/ or /reel/<code>/ link may carry
SECONDS_PER_DAY = 86400
UNKNOWN = 'Unknown'

MEDIA_TYPES = {
    1: 'Image', 2: 'Video/Reel', 8: 'Carousel',
    'GraphImage': 'Image', 'GraphVideo': 'Video/Reel', 'GraphSidecar': 'Carousel',
    'XDTGraphImage': 'Image', 'XDTGraphVideo': 'Video/Reel', 'XDTGraphSidecar': 'Carousel',
}

# A dict in Instagram's JSON describes a post when it has a shortcode and at least one of these keys.
MEDIA_MARKERS = ('media_type', 'image_versions2', 'display_url', 'thumbnail_src', 'carousel_media', 'video_versions',
                 'edge_media_to_caption', 'caption', 'like_count', 'edge_liked_by', 'edge_media_preview_like',
                 'taken_at', 'taken_at_timestamp')

# posts.csv columns. The first 25 are the original collector's, in its order; new columns come after them.
POST_FIELDS = [
    'matched_keyword', 'shortcode', 'post_id', 'media_type', 'product_type', 'owner_username', 'owner_full_name',
    'owner_id', 'is_verified', 'date_utc', 'timestamp_unix', 'likes', 'comments', 'video_view_count',
    'video_play_count', 'video_duration_sec', 'carousel_slide_count', 'location_name', 'location_id', 'hashtags',
    'mentions', 'post_url', 'display_url', 'video_url', 'caption',
    'collected_at_utc',
]
# Free text a spreadsheet could take for a formula (see collectors.common.csvio).
POST_TEXT_FIELDS = ('matched_keyword', 'owner_username', 'owner_full_name', 'location_name', 'hashtags',
                    'mentions', 'caption')

_FILL_IF_EMPTY = ('post_id', 'product_type', 'owner_full_name', 'owner_id', 'location_name', 'location_id',
                  'display_url', 'video_url', 'collected_at_utc')
_HIGHEST_WINS = ('likes', 'comments', 'video_view_count', 'video_play_count', 'video_duration_sec',
                 'carousel_slide_count')
_ALT_TEXT_PREFIXES = ('Photo by ', 'Video by ')
_ALT_TEXT_DATE = re.compile(r'\bon\s+([A-Z][a-z]+\s+\d{1,2},\s+\d{4})\b')
# '1,234 likes, 56 comments - someone on June 5, 2026: "caption"' (a post page's meta description)
_META_DESCRIPTION = re.compile(
    r'([\d.,]+[KMB]?)\s+likes?,\s*([\d.,]+[KMB]?)\s+comments?\s*-\s*(\S+)\s+on\s+([^:]+):\s*"?(.*?)"?\s*$',
    re.IGNORECASE | re.DOTALL)


def empty_post(shortcode, keyword=''):
    return {
        'matched_keyword': keyword, 'shortcode': shortcode, 'post_id': '', 'media_type': UNKNOWN,
        'product_type': '', 'owner_username': UNKNOWN, 'owner_full_name': '', 'owner_id': '', 'is_verified': False,
        'date_utc': '', 'timestamp_unix': 0, 'likes': 0, 'comments': 0, 'video_view_count': 0,
        'video_play_count': 0, 'video_duration_sec': 0.0, 'carousel_slide_count': 1, 'location_name': '',
        'location_id': '', 'hashtags': '', 'mentions': '', 'post_url': POST_URL.format(shortcode),
        'display_url': '', 'video_url': '', 'caption': '', 'collected_at_utc': '',
    }


def is_day_precision(timestamp):
    """Alt text and meta descriptions give only a date (midnight UTC); Instagram's JSON gives exact times."""
    return timestamp > 0 and timestamp % SECONDS_PER_DAY == 0


def is_alt_text(caption):
    return caption.startswith(_ALT_TEXT_PREFIXES)


def merge_keywords(old, new):
    """'a | b' + 'b | c' -> 'a | b | c' (every keyword that found the post, once)."""
    parts = [part.strip() for part in str(old or '').split(' | ') if part.strip()]
    for part in (piece.strip() for piece in str(new or '').split(' | ')):
        if part and part not in parts:
            parts.append(part)
    return ' | '.join(parts)


def refresh_tags(post):
    caption = post.get('caption') or ''
    post['hashtags'] = ', '.join(f'#{tag}' for tag in sorted(find_hashtags(caption)))
    post['mentions'] = ', '.join(f'@{name}' for name in sorted(find_mentions(caption)))


def merge_post(existing, new):
    """Fold another view of the same post into `existing` (in place), keeping the best value of each field."""
    if new.get('matched_keyword'):
        existing['matched_keyword'] = merge_keywords(existing.get('matched_keyword'), new['matched_keyword'])
    for key in _FILL_IF_EMPTY:
        if new.get(key) and not existing.get(key):
            existing[key] = str(new[key])

    new_type, old_type = new.get('media_type'), existing.get('media_type') or UNKNOWN
    # 'Image' is the weakest guess (every thumbnail looks like one): it never replaces Video/Reel or Carousel.
    if new_type and new_type != UNKNOWN and (old_type in (UNKNOWN, 'Image') or new_type != 'Image'):
        existing['media_type'] = new_type
    if new.get('owner_username') and new['owner_username'] != UNKNOWN:
        existing['owner_username'] = new['owner_username']
    if new.get('is_verified'):
        existing['is_verified'] = True
    for key in _HIGHEST_WINS:
        if (new.get(key) or 0) > (existing.get(key) or 0):
            existing[key] = new[key]

    new_ts, old_ts = new.get('timestamp_unix') or 0, existing.get('timestamp_unix') or 0
    if new_ts > 0 and (old_ts == 0 or (is_day_precision(old_ts) and not is_day_precision(new_ts))):
        existing['timestamp_unix'] = new_ts
        existing['date_utc'] = new.get('date_utc') or unix_to_utc(new_ts)[1]

    new_caption, old_caption = (new.get('caption') or '').strip(), (existing.get('caption') or '').strip()
    if new_caption and (not old_caption
                        or (is_alt_text(old_caption) and not is_alt_text(new_caption))
                        or (not is_alt_text(new_caption) and len(new_caption) > len(old_caption))):
        existing['caption'] = new_caption
    refresh_tags(existing)


def date_from_alt_text(alt_text):
    """'Photo by X on June 5, 2026. May be ...' -> (midnight of that day in Unix seconds, date text); else (0, '')."""
    found = _ALT_TEXT_DATE.search(str(alt_text or ''))
    if found:
        try:
            return unix_to_utc(parse_date(found.group(1)))
        except ValueError:
            pass
    return 0, ''


def parse_meta_description(text):
    """The counts, owner, date and caption in a post page's meta description, or None if it does not match."""
    found = _META_DESCRIPTION.search(str(text or ''))
    if not found:
        return None
    fields = {'likes': parse_count(found.group(1)), 'comments': parse_count(found.group(2)),
              'owner_username': found.group(3).strip(), 'caption': found.group(5).strip(),
              'timestamp_unix': 0, 'date_utc': ''}
    try:
        fields['timestamp_unix'], fields['date_utc'] = unix_to_utc(parse_date(found.group(4).strip()))
    except ValueError:
        pass
    return fields


def _count(node, *keys):
    """The first non-negative integer among node[key] or node[key]['count'] (Instagram's two JSON shapes)."""
    for key in keys:
        value = node.get(key)
        if isinstance(value, dict):
            value = value.get('count')
        if isinstance(value, int) and not isinstance(value, bool):
            return value if value >= 0 else 0
    return 0


def _first_image(versions):
    if isinstance(versions, dict):
        candidates = versions.get('candidates') or []
        if candidates and isinstance(candidates[0], dict):
            return candidates[0].get('url') or ''
    return ''


def post_from_node(node, keyword=''):
    """A post record from one media object of Instagram's JSON (web API v1 and GraphQL shapes)."""
    post = empty_post(node.get('shortcode') or node.get('code'), keyword)
    pk = node.get('pk') or node.get('id')
    if pk:
        post['post_id'] = str(pk).split('_')[0]

    raw_type = node.get('media_type') or node.get('__typename')
    post['media_type'] = MEDIA_TYPES.get(raw_type, UNKNOWN) if isinstance(raw_type, (int, str)) else UNKNOWN
    post['product_type'] = str(node.get('product_type') or '')
    if post['media_type'] == UNKNOWN and post['product_type'] == 'clips':
        post['media_type'] = 'Video/Reel'

    slides = node.get('carousel_media')
    sidecar = node.get('edge_sidecar_to_children')
    sidecar_edges = sidecar.get('edges') if isinstance(sidecar, dict) else None
    if isinstance(node.get('carousel_media_count'), int):
        post['carousel_slide_count'] = node['carousel_media_count']
    elif isinstance(slides, list) and slides:
        post['carousel_slide_count'], post['media_type'] = len(slides), 'Carousel'
    elif isinstance(sidecar_edges, list) and sidecar_edges:
        post['carousel_slide_count'], post['media_type'] = len(sidecar_edges), 'Carousel'

    owner = node.get('user') if isinstance(node.get('user'), dict) else node.get('owner')
    if isinstance(owner, dict) and owner:
        post['owner_username'] = owner.get('username') or UNKNOWN
        post['owner_full_name'] = owner.get('full_name') or ''
        post['owner_id'] = str(owner.get('pk') or owner.get('id') or '')
        post['is_verified'] = bool(owner.get('is_verified', False))

    caption = ''
    if isinstance(node.get('caption'), dict):
        caption = node['caption'].get('text') or ''
    elif isinstance(node.get('edge_media_to_caption'), dict):
        edges = node['edge_media_to_caption'].get('edges') or []
        if edges and isinstance(edges[0], dict):
            caption = (edges[0].get('node') or {}).get('text') or ''
    elif isinstance(node.get('accessibility_caption'), str):
        caption = node['accessibility_caption']
    post['caption'] = caption if isinstance(caption, str) else ''

    post['likes'] = _count(node, 'like_count', 'edge_liked_by', 'edge_media_preview_like')
    post['comments'] = _count(node, 'comment_count', 'edge_media_to_comment', 'edge_media_preview_comment',
                              'edge_media_to_parent_comment')
    views = node.get('view_count') or node.get('video_view_count') or 0
    plays = node.get('play_count') or node.get('ig_play_count') or node.get('video_play_count') or 0
    duration = node.get('video_duration') or 0.0
    post['video_view_count'] = to_int(views) if isinstance(views, (int, float)) else 0
    post['video_play_count'] = to_int(plays) if isinstance(plays, (int, float)) else 0
    post['video_duration_sec'] = round(to_float(duration), 2) if isinstance(duration, (int, float)) else 0.0

    timestamp, date = unix_to_utc(node.get('taken_at') or node.get('taken_at_timestamp'))
    if timestamp:
        post['timestamp_unix'], post['date_utc'] = timestamp, date
    elif isinstance(node.get('accessibility_caption'), str):
        post['timestamp_unix'], post['date_utc'] = date_from_alt_text(node['accessibility_caption'])

    location = node.get('location')
    if isinstance(location, dict):
        post['location_name'] = location.get('name') or ''
        post['location_id'] = str(location.get('pk') or location.get('id') or '')

    image = node.get('display_url') or node.get('thumbnail_src') or _first_image(node.get('image_versions2'))
    if not image and isinstance(slides, list) and slides and isinstance(slides[0], dict):
        image = _first_image(slides[0].get('image_versions2'))
    post['display_url'] = image if isinstance(image, str) else ''
    video = node.get('video_url') or ''
    versions = node.get('video_versions')
    if not video and isinstance(versions, list) and versions and isinstance(versions[0], dict):
        video = versions[0].get('url') or ''
    post['video_url'] = video if isinstance(video, str) else ''
    if post['media_type'] == UNKNOWN:
        post['media_type'] = 'Video/Reel' if post['video_url'] else 'Image' if post['display_url'] else UNKNOWN
    return post


def iter_media_nodes(payload):
    """Every dict in Instagram's JSON that describes a post, in document order. Iterative, so deeply nested
    responses cannot hit Python's recursion limit, and each dict is visited exactly once."""
    stack = [payload]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            code = current.get('shortcode') or current.get('code')
            if isinstance(code, str) and JSON_SHORTCODE.fullmatch(code) and any(key in current for key in MEDIA_MARKERS):
                yield current
            stack.extend(reversed(list(current.values())))
        elif isinstance(current, list):
            stack.extend(reversed(current))


def post_from_grid_item(item, keyword=''):
    """A post record from a search-grid link: {code, url, caption (the image's alt text), img_url}."""
    code = item.get('code') if isinstance(item, dict) else None
    if not isinstance(code, str) or not GRID_SHORTCODE.fullmatch(code):
        return None
    post = empty_post(code, keyword)
    post['post_url'] = item.get('url') or post['post_url']
    post['display_url'] = item.get('img_url') or ''
    post['caption'] = item.get('caption') or ''
    post['timestamp_unix'], post['date_utc'] = date_from_alt_text(post['caption'])
    refresh_tags(post)
    return post


def posts_from_payloads(payloads, grid_items=(), keyword=''):
    """{shortcode: record} from grid links (first, in the order Instagram showed them) and captured JSON."""
    posts = {}
    for item in grid_items:
        post = post_from_grid_item(item, keyword)
        if not post:
            continue
        if post['shortcode'] in posts:
            merge_post(posts[post['shortcode']], post)
        else:
            posts[post['shortcode']] = post   # the grid record is the base: it keeps the link as shown (/reel/...)
    for node in iter_media_nodes(payloads):
        post = post_from_node(node, keyword)
        merge_post(posts.setdefault(post['shortcode'], empty_post(post['shortcode'], keyword)), post)
    return posts


def needs_details(post):
    """Missing an owner, a date, or every count: worth opening the post's own page."""
    return (post['timestamp_unix'] == 0 or post['owner_username'] == UNKNOWN
            or (post['likes'] == 0 and post['comments'] == 0))


def sort_by_engagement(posts):
    return sorted(posts, key=lambda post: (post['likes'], post['comments'], post['video_play_count']), reverse=True)


def shows_no_comments(post):
    """The post's own counts say 0 comments, and likes > 0 shows the counts were really loaded."""
    return to_int(post.get('comments')) == 0 and to_int(post.get('likes')) > 0


def shortcode_to_media_id(shortcode):
    """Instagram's numeric media id from a shortcode (base-64 digits); '' for shortcodes that do not encode one."""
    if not shortcode or len(shortcode) > 11 or any(char not in SHORTCODE_ALPHABET for char in shortcode):
        return ''
    media_id = 0
    for char in shortcode:
        media_id = media_id * 64 + SHORTCODE_ALPHABET.index(char)
    return str(media_id)


def media_id_of(post):
    return str(post.get('post_id') or '').split('_')[0] or shortcode_to_media_id(post.get('shortcode') or '')


def post_to_row(post):
    """A posts.csv row: the caption on one line, an unknown owner left empty."""
    row = dict(post)
    row['caption'] = one_line(post.get('caption'))
    if row.get('owner_username') == UNKNOWN:
        row['owner_username'] = ''
    return row


def post_from_row(row):
    """A record from a posts.csv row (a rerun resumes from it), native types restored; None without a shortcode."""
    code = (row.get('shortcode') or '').strip()
    if not code:
        return None
    post = empty_post(code, (row.get('matched_keyword') or '').strip())
    for key in ('post_id', 'product_type', 'owner_full_name', 'owner_id', 'location_name', 'location_id',
                'hashtags', 'mentions', 'display_url', 'video_url', 'caption', 'collected_at_utc'):
        post[key] = (row.get(key) or '').strip()
    post['post_url'] = (row.get('post_url') or '').strip() or post['post_url']
    post['media_type'] = (row.get('media_type') or '').strip() or UNKNOWN
    post['owner_username'] = (row.get('owner_username') or '').strip() or UNKNOWN
    post['is_verified'] = str(row.get('is_verified') or '').strip().lower() in ('true', '1', 'yes')
    post['timestamp_unix'], post['date_utc'] = unix_to_utc(row.get('timestamp_unix'))
    for key in ('likes', 'comments', 'video_view_count', 'video_play_count'):
        post[key] = max(0, to_int(row.get(key)))
    post['video_duration_sec'] = max(0.0, to_float(row.get('video_duration_sec')))
    post['carousel_slide_count'] = max(1, to_int(row.get('carousel_slide_count'), 1))
    return post
