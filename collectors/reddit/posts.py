"""Post records: built from Reddit's search JSON, merged when a post is found again, written to and read back from
posts.csv. Pure functions: no browser, no files.

A record is a dict with the POST_FIELDS keys and Python values (ints, floats, bools); posts.csv holds the same
fields as text, and post_from_row() turns a row back into a record so a rerun continues from it.
"""

import re

from collectors.common.textutil import strip_invisible, to_float, to_int, unix_to_utc

WEB_URL = 'https://www.reddit.com'

# posts.csv columns. The first 7 are the original collector's, in its order (score and num_comments are now
# numbers instead of "16 points" / "6 comments"); new columns come after them.
POST_FIELDS = [
    'keyword', 'title', 'subreddit', 'posted_at', 'score', 'num_comments', 'post_url',
    'post_id', 'author', 'text', 'link_url', 'domain', 'upvote_ratio', 'over_18', 'is_self', 'flair', 'removed',
    'created_unix', 'search_query', 'collected_at_utc',
]
POST_TEXT_FIELDS = ('keyword', 'title', 'author', 'text', 'flair', 'search_query')
INT_FIELDS = ('score', 'num_comments', 'created_unix')
BOOL_FIELDS = ('over_18', 'is_self')
POST_ID = re.compile(r'^[a-z0-9]{1,20}$')   # base-36 ids keep growing (comment ids are 13 characters already)
QUERY_SEPARATOR = ' | '


def clean_text(value):
    """Post and comment bodies keep their line breaks (paragraphs, quotes); Windows line ends become '\\n',
    invisible characters are removed (strip_invisible keeps no newlines, so lines are cleaned one by one)."""
    lines = str(value or '').replace('\r\n', '\n').replace('\r', '\n').replace('\t', ' ').split('\n')
    return '\n'.join(strip_invisible(line).rstrip() for line in lines).strip()


def one_line(value):
    return ' '.join(clean_text(value).split())


def permalink_url(permalink, fallback=''):
    """Reddit's relative permalinks ('/r/x/comments/abc/title/') as full www.reddit.com addresses."""
    permalink = str(permalink or '').strip()
    if permalink.startswith('/'):
        return WEB_URL + permalink
    if permalink.startswith(('https://', 'http://')):
        return permalink
    return fallback


def removal_of(data):
    """Why a post is gone, as Reddit tells it ('moderator', 'deleted', 'reddit', ...); '' for a visible post."""
    category = data.get('removed_by_category')
    if category:
        return str(category)
    body = str(data.get('selftext') or '').strip()
    if body in ('[removed]', '[deleted]'):
        return body.strip('[]')
    return ''


def post_from_listing(child, keyword='', query='', collected_at=''):
    """A record from one child of a search Listing ({"kind": "t3", "data": {...}}); None for anything that is not
    a post with an id."""
    if not isinstance(child, dict) or child.get('kind') != 't3' or not isinstance(child.get('data'), dict):
        return None
    data = child['data']
    post_id = str(data.get('id') or '').strip().lower()
    if not POST_ID.match(post_id):
        return None
    created, posted_at = unix_to_utc(data.get('created_utc'))
    subreddit = str(data.get('subreddit') or '').strip()
    is_self = bool(data.get('is_self'))
    return {
        'keyword': keyword,
        'title': one_line(data.get('title')),
        'subreddit': str(data.get('subreddit_name_prefixed') or (f'r/{subreddit}' if subreddit else '')),
        'posted_at': posted_at,
        'score': to_int(data.get('score')),
        'num_comments': max(0, to_int(data.get('num_comments'))),
        'post_url': permalink_url(data.get('permalink'), f'{WEB_URL}/comments/{post_id}/'),
        'post_id': post_id,
        'author': str(data.get('author') or ''),
        'text': clean_text(data.get('selftext')),
        'link_url': '' if is_self else str(data.get('url_overridden_by_dest') or data.get('url') or ''),
        'domain': str(data.get('domain') or ''),
        'upvote_ratio': to_float(data.get('upvote_ratio')),
        'over_18': bool(data.get('over_18')),
        'is_self': is_self,
        'flair': one_line(data.get('link_flair_text')),
        'removed': removal_of(data),
        'created_unix': created,
        'search_query': query,
        'collected_at_utc': collected_at,
    }


def merge_post(old, new):
    """Fold a newer sighting of the same post into `old` (in place) and return it: Reddit's current numbers,
    flair and removal win; text is only filled in, never blanked; the earliest collection time and every
    search query that found the post are kept."""
    for key in ('score', 'num_comments', 'upvote_ratio', 'removed', 'flair', 'over_18'):
        if key in new and new[key] not in (None, ''):
            old[key] = new[key]
    for key in ('title', 'subreddit', 'posted_at', 'post_url', 'author', 'text', 'link_url', 'domain', 'keyword'):
        if not old.get(key) and new.get(key):
            old[key] = new[key]
    if not old.get('created_unix') and new.get('created_unix'):
        old['created_unix'] = new['created_unix']
    queries = [q for q in str(old.get('search_query') or '').split(QUERY_SEPARATOR) if q]
    for query in str(new.get('search_query') or '').split(QUERY_SEPARATOR):
        if query and query not in queries:
            queries.append(query)
    old['search_query'] = QUERY_SEPARATOR.join(queries)
    times = [t for t in (old.get('collected_at_utc'), new.get('collected_at_utc')) if t]
    old['collected_at_utc'] = min(times) if times else ''
    return old


def post_to_row(post):
    """A posts.csv row (text values; True/False as 'true'/'false')."""
    row = {}
    for key in POST_FIELDS:
        value = post.get(key, '')
        if isinstance(value, bool):
            value = 'true' if value else 'false'
        elif value is None:
            value = ''
        row[key] = value
    return row


def post_from_row(row):
    """A record from a posts.csv row (an earlier run), None when the row has no usable post id."""
    post_id = str(row.get('post_id') or '').strip().lower()
    if not POST_ID.match(post_id):
        return None
    post = {key: row.get(key) or '' for key in POST_FIELDS}
    post['post_id'] = post_id
    for key in INT_FIELDS:
        post[key] = to_int(post[key])
    post['num_comments'] = max(0, post['num_comments'])
    post['upvote_ratio'] = to_float(post['upvote_ratio'])
    for key in BOOL_FIELDS:
        post[key] = str(post[key]).strip().lower() in ('true', '1', 'yes')
    return post


def by_comments(posts):
    """Most discussed first (they hold most of the comments), newest first among equals."""
    return sorted(posts, key=lambda post: (-to_int(post.get('num_comments')), -to_int(post.get('created_unix')),
                                           post.get('post_id') or ''))


def in_window(post, start, end):
    """True when the post was created in [start, end] (Unix seconds; 0 = open end). A post without a time is kept."""
    created = to_int(post.get('created_unix'))
    if not created:
        return True
    return (not start or created >= start) and (not end or created <= end)
