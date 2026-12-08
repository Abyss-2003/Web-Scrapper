"""Test doubles for the Instagram collector: a fake clock, a recording reporter, a fake Instagram comments API
served through the real ApiClient, and helpers to build API answers. Nothing here touches the network."""

import io
import logging
import re
from unittest import mock

from collectors.common.runtime import Progress, SilentReporter
from collectors.instagram import api
from collectors.instagram.api import ApiClient
from collectors.instagram.posts import empty_post


class FakeClock:
    """time.monotonic replacement that only moves when the code under test sleeps."""

    def __init__(self, start=1000.0):
        self.now = start
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class RecordingReporter(SilentReporter):
    """Records every SDK event; asks the collector to stop once `stop_after` progress events were sent."""
    enabled = True

    def __init__(self, stop_after=None):
        self.events = []
        self.stop_after = stop_after

    def stage(self, name, total=None):
        self.events.append(('stage', name, total))

    def progress(self, done=None, total=None, items=None, fraction=None, **counters):
        self.events.append(('progress', done, total, items))

    def waiting(self, seconds, reason='waiting'):
        self.events.append(('waiting', seconds, reason))

    def running(self):
        self.events.append(('running',))

    def needs_human(self, message, seconds=None):
        self.events.append(('needs_human', message, seconds))

    def error(self, exc=None, message=None, fatal=False):
        self.events.append(('error', message or str(exc), fatal))

    def should_stop(self):
        if self.stop_after is None:
            return False
        return sum(1 for event in self.events if event[0] == 'progress') >= self.stop_after

    def kinds(self, kind):
        return [event for event in self.events if event[0] == kind]


def quiet_logger(name='test.instagram'):
    """A logger whose output is kept in memory: logger.output.getvalue()."""
    logger = logging.getLogger(name)
    logger.handlers.clear()
    logger.filters.clear()
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    logger.output = io.StringIO()
    handler = logging.StreamHandler(logger.output)
    handler.setFormatter(logging.Formatter('%(levelname)s | %(message)s'))
    logger.addHandler(handler)
    return logger


def make_progress(stop_after=None, log=None):
    clock = FakeClock()
    reporter = RecordingReporter(stop_after)
    progress = Progress(log or quiet_logger(), reporter=reporter, clock=clock)
    progress.use_sleep(clock.sleep)
    return progress, clock, reporter


class FakeSession:
    def __init__(self):
        self.sign_ins = 0
        self.saved = 0

    def ensure_logged_in(self, page):
        self.sign_ins += 1

    def is_login_page(self, page):
        return False

    def save(self):
        self.saved += 1
        return True


# ------------------------------------------------------------------ sign-in pages
class FakeLocator:
    def __init__(self, page, count=1):
        self.page = page
        self._count = count

    @property
    def first(self):
        return self

    def count(self):
        return self._count

    def wait_for(self, **kwargs):
        pass

    def click(self, **kwargs):
        pass

    def press_sequentially(self, text, delay=0):
        self.page.typed.append(text)

    def press(self, key):
        self.page.submitted += 1
        if self.page.on_submit:
            self.page.on_submit()

    def inner_text(self, timeout=0):
        return self.page.body

    def is_visible(self):
        return False


class FakeLoginPage:
    """Instagram's sign-in page as InstagramSession.login() uses it. `body` is the visible text."""

    def __init__(self, url='https://www.instagram.com/accounts/login/', body='', on_submit=None):
        self.url = url
        self.body = body
        self.on_submit = on_submit
        self.typed = []
        self.submitted = 0

    def goto(self, url, **kwargs):
        pass

    def get_by_role(self, role, name=None):
        return FakeLocator(self, count=0)

    def locator(self, selector):
        return FakeLocator(self)


class FakeContext:
    """Cookie jar plus storage_state(); `cookies_after` pauses make a new sessionid appear (a person signing in)."""

    def __init__(self, cookies=None):
        self.jar = list(cookies or [])

    def cookies(self):
        return list(self.jar)

    def sign_in(self, value='fresh-session'):
        self.jar = [cookie for cookie in self.jar if cookie['name'] != 'sessionid']
        self.jar.append({'name': 'sessionid', 'value': value, 'domain': '.instagram.com'})

    def storage_state(self, path):
        with open(path, 'w', encoding='utf-8') as handle:
            handle.write('{"cookies": []}')


# ------------------------------------------------------------------ API answers
def comment(pk, text='nice post', username='someone', created=1795700000, likes=0, replies=0, **extra):
    return {'pk': pk, 'text': text, 'created_at': created, 'comment_like_count': likes,
            'child_comment_count': replies, 'user': {'username': username, 'pk': 900, 'is_verified': False}, **extra}


def page(comments, next_min=None, **extra):
    data = {'status': 'ok', 'comments': comments, **extra}
    if next_min:
        data['next_min_id'] = next_min
    return {'status': 200, 'data': data}


def replies_page(children, next_max=None):
    data = {'status': 'ok', 'child_comments': children}
    if next_max:
        data.update(has_more_tail_child_comments=True, next_max_child_cursor=next_max)
    return {'status': 200, 'data': data}


def failure(status, message='', **data):
    return {'status': status, 'data': {'status': 'fail', 'message': message, **data}}


TIMEOUT = {'status': 0, 'data': None, 'error': 'timed out after 30s'}


def parse_url(url):
    """(media_id, cursor or '', comment id for a replies URL or None)."""
    media = re.search(r'/media/(\d+)/comments/(?:([^/?]+)/child_comments/)?', url)
    cursor = re.search(r'(?:min_id|max_id)=([^&]+)', url)
    return media.group(1), cursor.group(1) if cursor else '', media.group(2)


class FakeInstagram:
    """Serves scripted answers. `pages[media_id][cursor]` is an answer, or a list of answers used in turn
    (the last one repeats). Replies: `replies[(media_id, comment_id)][cursor]`."""

    def __init__(self, pages=None, replies=None):
        self.pages = pages or {}
        self.replies = replies or {}
        self.urls = []
        self._turns = {}

    def answer(self, url):
        self.urls.append(url)
        media_id, cursor, comment_id = parse_url(url)
        table = self.replies.get((media_id, comment_id), {}) if comment_id else self.pages.get(media_id, {})
        script = table.get(cursor, failure(404, 'not scripted'))
        if isinstance(script, list):
            turn = self._turns.get(url, 0)
            self._turns[url] = turn + 1
            return script[min(turn, len(script) - 1)]
        return script

    def requests_for(self, media_id):
        return [url for url in self.urls if f'/media/{media_id}/' in url]


def fake_client(instagram, progress, log=None, session=None):
    """The real ApiClient with fetch_json_many patched to the fake Instagram. Use as a context manager."""
    client = ApiClient(page=None, session=session or FakeSession(), progress=progress, log=log or quiet_logger())
    patcher = mock.patch.object(api, 'fetch_json_many', lambda page, urls, *args, **kwargs: [instagram.answer(url) for url in urls])
    return client, patcher


def post(shortcode, media_id, comments=10, likes=5, **extra):
    record = empty_post(shortcode, 'neet')
    record.update(post_id=str(media_id), comments=comments, likes=likes, owner_username='owner', **extra)
    return record
