"""Test doubles for the Reddit collector: a fake Reddit that answers the collector's old.reddit.com page addresses
(served through the real ApiClient by patching ApiClient.load, the part that drives the browser), a fake session, and
builders for what the page readers return (the same shapes as Reddit's JSON). Nothing here touches the network."""

from collections import defaultdict
import urllib.parse
from unittest import mock

from collectors.reddit import api
from collectors.reddit.api import ApiClient
from tests.ig_fakes import make_progress, quiet_logger  # noqa: F401  (re-exported for the Reddit tests)


# ------------------------------------------------------------------ what the page readers return
def post_child(post_id, title='A post', comments=3, score=10, created=1795700000, subreddit='india', **extra):
    data = {'id': post_id, 'name': f't3_{post_id}', 'title': title, 'subreddit': subreddit,
            'subreddit_name_prefixed': f'r/{subreddit}', 'author': 'poster', 'created_utc': created, 'score': score,
            'num_comments': comments, 'permalink': f'/r/{subreddit}/comments/{post_id}/a_post/', 'selftext': '',
            'is_self': True, 'domain': f'self.{subreddit}', 'upvote_ratio': 0.9, 'over_18': False}
    data.update(extra)
    return {'kind': 't3', 'data': data}


def listing(children, after=None):
    return {'kind': 'Listing', 'data': {'children': list(children), 'after': after}}


def comment(comment_id, body='a comment', parent='t3_p1', depth=None, replies=(), author='someone', score=1,
            created=1795700100, **extra):
    data = {'id': comment_id, 'name': f't1_{comment_id}', 'body': body, 'parent_id': parent, 'author': author,
            'score': score, 'created_utc': created, 'link_id': 't3_p1',
            'permalink': f'/r/india/comments/p1/a_post/{comment_id}/', 'replies': listing(replies) if replies else ''}
    if depth is not None:
        data['depth'] = depth
    data.update(extra)
    return {'kind': 't1', 'data': data}


def more(ids, parent='t3_p1', count=None):
    """A "load more comments" stub that did not load (the page reader leaves it in the tree)."""
    return {'kind': 'more', 'data': {'id': ids[0] if ids else '_', 'parent_id': parent, 'children': list(ids),
                                     'count': len(ids) if count is None else count}}


def continue_thread(parent_comment):
    return {'kind': 'more', 'data': {'id': '_', 'parent_id': f't1_{parent_comment}', 'children': [], 'count': 0}}


def ok(data, headers=None):
    answer = {'status': 200, 'data': data}
    if headers:
        answer['headers'] = headers
    return answer


def comment_page(post, comments):
    """A post's comment page as read: [post listing, comment listing]."""
    return ok([listing([post]), listing(comments)])


# ------------------------------------------------------------------ what ApiClient.load answers for problem pages
TIMEOUT = {'status': 0, 'data': None, 'error': 'page error: Timeout 30000ms exceeded.'}
SERVER_ERROR = {'status': 503, 'data': None, 'text': 'Ow! Something went wrong'}
RATE_LIMITED = {'status': 429, 'data': None, 'text': 'whoa there, pardner! too many requests', 'headers': {'retry-after': '30'}}
BLOCK_PAGE = {'status': 403, 'data': None, 'text': "You've been blocked by network security. If you think you've "
                                                   "been blocked by mistake, file a ticket below"}
SIGN_IN_PAGE = {'status': 401, 'data': None, 'text': 'Reddit showed its sign-in page instead'}
PRIVATE = {'status': 403, 'data': {'reason': 'private'}, 'text': 'This community is private'}
NOT_FOUND = {'status': 404, 'data': {'message': 'page not found'}, 'text': 'page not found'}
AGE_GATE = {'status': 200, 'data': None, 'text': 'over18 or quarantine gate'}


# ------------------------------------------------------------------ the fake site
class FakeReddit:
    """Answers by route: `routes[key]` is a list of answers given in turn (the last one repeats). Keys:
    ('search', query, sort, after), ('comments', post_id), ('thread', post_id, comment_id). Every request is
    recorded in `requests` (as its key) and the expand limit it was opened with in `expand_limits`."""

    def __init__(self):
        self.routes = defaultdict(list)
        self.requests = []
        self.urls = []
        self.expand_limits = []

    def on(self, key, *answers):
        self.routes[key].extend(answers)
        return self

    @staticmethod
    def key_of(url):
        parts = urllib.parse.urlsplit(url)
        query = dict(urllib.parse.parse_qsl(parts.query))
        path = parts.path.rstrip('/')
        if path.endswith('/search'):
            return ('search', query.get('q'), query.get('sort'), query.get('after'))
        pieces = path.split('/comments/', 1)[1].split('/')
        if len(pieces) >= 3 and pieces[1] == '_':
            return ('thread', pieces[0], pieces[2])
        return ('comments', pieces[0])

    def answer(self, url, expand_limit=None):
        self.urls.append(url)
        self.expand_limits.append(expand_limit)
        key = self.key_of(url)
        self.requests.append(key)
        answers = self.routes.get(key)
        if not answers:
            return ok(listing([])) if key[0] == 'search' else NOT_FOUND
        return answers.pop(0) if len(answers) > 1 else answers[0]

    def count(self, kind):
        return sum(1 for key in self.requests if key[0] == kind)


class FakeSession:
    """Stands in for RedditSession: `signed` says whether it is signed in; sign_in() signs in (or raises)."""

    def __init__(self, signed=False, sign_in_error=None, on_sign_in=None):
        self.signed = signed
        self.sign_ins = []
        self.saved = 0
        self.sign_in_error = sign_in_error
        self.on_sign_in = on_sign_in

    def signed_in(self):
        return self.signed

    def sign_in(self, page, reason='', minutes=5):
        self.sign_ins.append(reason)
        if self.sign_in_error:
            raise self.sign_in_error
        self.signed = True
        if self.on_sign_in:
            self.on_sign_in()

    def save(self):
        self.saved += 1
        return self.signed


def make_client(reddit, session=None, progress=None, **options):
    """The real ApiClient talking to `reddit`, with a fake clock; use it inside `with serve(reddit):`."""
    if progress is None:
        progress, _clock, _reporter = make_progress()
    return ApiClient(object(), session or FakeSession(), progress, progress.log, **options)


def serve(reddit):
    """Patch the browser part of the client so every page is answered by `reddit` (a context manager)."""
    return mock.patch.object(api.ApiClient, 'load', lambda client, url, expand_limit=None: reddit.answer(url, expand_limit))
