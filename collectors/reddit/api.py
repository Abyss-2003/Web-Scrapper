"""Reading Reddit: old.reddit.com pages opened in the signed-in browser, read into the same shapes as Reddit's
JSON (Listings of "t3" posts, "t1" comments with nested replies, and "more" stubs), and the sorting of every
answer into one of seven kinds the collector knows how to handle:

    ok            the page was read
    login         Reddit showed its sign-in page instead          -> ask a person to sign in once, then retry
    rate_limited  Reddit asks to slow down (429, "whoa there")    -> long, announced wait, then retry
    blocked       Reddit's network security refuses this browser  -> sign in (if not yet), else stop at once
    gone          deleted post, private or banned community       -> record it, never retry
    restricted    behind an over-18 or quarantine gate            -> skip it for now, without recording it
    error         timeout, 5xx, a page that could not be read     -> back off and retry a few times

Why pages and not Reddit's JSON (checked live on 2026-11-28): Reddit sends signed-out visitors of old.reddit.com
to its sign-in page, and it refuses every .json address ("You've been blocked by network security") even for a
signed-in browser, while the same browser can read old.reddit.com's search and comment pages normally. The original
collector read those pages too. Every comment on them carries its id, author, permalink and subreddit as
attributes, plus its time, score, text and nested replies, so nothing of the JSON is lost.

Pages are opened one at a time with a pause in between. "load more comments" links are clicked in the page (each
click is one request, paced the same way), and Reddit's rate-limit headers, when a page sends them, are respected.
"""

import logging
import urllib.parse

from playwright.sync_api import Error as PlaywrightError

from collectors.common.browser import is_closed_error
from collectors.common.pacing import AdaptivePacer
from collectors.common.textutil import to_float

BASE_URL = 'https://old.reddit.com'      # the pages that are read
WEB_URL = 'https://www.reddit.com'       # links written to the CSVs
RATE_HEADERS = ('x-ratelimit-remaining', 'x-ratelimit-reset', 'x-ratelimit-used', 'retry-after')
TIMEOUT_MS = 30000
SEARCH_PAGE_SIZE = 100                   # old.reddit's largest search page
COMMENT_PAGE_SIZE = 500                  # old.reddit's largest comment page for an ordinary account
COMMENT_SORT = 'confidence'              # Reddit's "Best"

MAX_ERRORS = 4                           # failed attempts of one page before giving up on it (for this run)
MAX_RATE_WAITS = 6                       # rate-limit waits for one page before giving up on it
BUDGET_RESERVE = 1.0                     # requests kept in reserve from Reddit's budget before waiting for the reset
BASE_PAUSE = (2.0, 4.0)                  # seconds between requests (the original collector paused 3-6 s per page)
MAX_EXPAND_CLICKS = 500                  # "load more comments" clicks on one page, at most
MAX_EXPAND_FAILURES = 2                  # clicks that load nothing before the page is read as it is
EXPAND_WAIT_MS = 15000                   # how long one "load more comments" may take
TEXT_CHARS = 600                         # how much of an error page's text is kept for classification

COMMENT_SELECTOR = 'div.commentarea div.thing.comment'
MORE_SELECTOR = 'div.commentarea span.morecomments a:not([data-tributary-failed])'

OK, LOGIN, RATE_LIMITED, BLOCKED, GONE, ERROR = 'ok', 'login', 'rate_limited', 'blocked', 'gone', 'error'
RESTRICTED = 'restricted'

BLOCK_HINTS = ('blocked by network security', 'developer token', 'your request has been blocked')
RATE_LIMIT_HINTS = ('too many requests', 'whoa there', 'pardner')
AGE_HINTS = ('over18', 'over 18', 'are you over eighteen', 'mature content', 'quarantine')
GONE_REASONS = ('private', 'banned', 'gold_only', 'gated')


class RedditBlockedError(RuntimeError):
    """Reddit refuses this browser's requests, and a sign-in did not help. Pushing on would make it worse."""

    def __init__(self, detail='', signed_in=True):
        state = ('although the collector is signed in' if signed_in
                 else 'and the sign-in did not leave a Reddit session in the browser')
        super().__init__(
            f'Reddit blocked the requests ({detail or "network security"}) {state}. Open reddit.com in a normal '
            'browser with this account, check that it works there, and leave Reddit alone for an hour. Everything '
            'collected so far is saved; a rerun continues where this one stopped.')


# ------------------------------------------------------------------ addresses
def search_url(query, sort='new', time_filter='all', after=None, count=0):
    """One page of old.reddit's post search (posts only, 100 per page)."""
    params = [('q', query), ('sort', sort), ('t', time_filter), ('type', 'link'), ('limit', SEARCH_PAGE_SIZE)]
    if after:
        params += [('count', count), ('after', after)]
    return f'{BASE_URL}/search?' + urllib.parse.urlencode(params)


def comments_url(post_id, post_url='', sort=COMMENT_SORT, limit=COMMENT_PAGE_SIZE):
    """A post with its comments (up to 500 at once; the rest behind "load more comments")."""
    path = urllib.parse.urlsplit(post_url).path if post_url else ''
    if '/comments/' not in path:
        path = f'/comments/{urllib.parse.quote(post_id)}/'
    query = urllib.parse.urlencode([('limit', limit), ('sort', sort)])
    return f'{BASE_URL}{path}?{query}'


def thread_url(post_id, comment_id, sort=COMMENT_SORT, limit=COMMENT_PAGE_SIZE):
    """One comment and its replies ("continue this thread")."""
    query = urllib.parse.urlencode([('limit', limit), ('sort', sort)])
    return f'{BASE_URL}/comments/{urllib.parse.quote(post_id)}/_/{urllib.parse.quote(comment_id)}/?{query}'


def page_kind(url):
    return 'search' if urllib.parse.urlsplit(url).path.rstrip('/').endswith('/search') else 'comments'


# ------------------------------------------------------------------ reading pages (run inside the page)
_HELPERS = r"""
    const num = (value) => {
        const found = String(value === undefined || value === null ? '' : value).replace(/,/g, '').match(/-?\d+(\.\d+)?\s*[km]?/i);
        if (!found) return null;
        let number = parseFloat(found[0]);
        if (/k/i.test(found[0])) number *= 1000;
        if (/m/i.test(found[0])) number *= 1000000;
        return Math.round(number);
    };
    const when = (element) => {
        const stamp = element ? Date.parse(element.getAttribute('datetime') || '') : NaN;
        return isNaN(stamp) ? null : stamp / 1000;
    };
    const words = (element) => element ? element.innerText.trim() : '';
    const path = (href) => { try { return href ? new URL(href, location.href).pathname : ''; } catch (e) { return ''; } };
"""

SEARCH_SCRIPT = '() => {' + _HELPERS + r"""
    const children = [...document.querySelectorAll('div.search-result-link')].map(result => {
        const fullname = result.getAttribute('data-fullname') || '';
        const title = result.querySelector('a.search-title');
        const comments = result.querySelector('a.search-comments');
        const author = result.querySelector('.search-author a.author');
        const community = result.querySelector('a.search-subreddit-link');
        const link = result.querySelector('.search-result-footer a.search-link');
        const flair = result.querySelector('.linkflairlabel');
        const body = result.querySelector('.search-result-body .md, .search-expando .md');
        const score = result.querySelector('span.search-score');
        const prefixed = words(community);
        return {kind: 't3', data: {
            id: fullname.replace(/^t3_/, ''), title: words(title),
            created_utc: when(result.querySelector('.search-time time[datetime]') || result.querySelector('time[datetime]')),
            score: score ? num(score.textContent) : null, num_comments: comments ? (num(comments.textContent) || 0) : 0,
            author: words(author), subreddit_name_prefixed: prefixed, subreddit: prefixed.replace(/^r\//, ''),
            permalink: path(comments ? comments.getAttribute('href') : (title ? title.getAttribute('href') : '')),
            url: link ? link.href : '', is_self: !link, selftext: words(body),
            link_flair_text: flair ? (flair.getAttribute('title') || words(flair)) : '',
            over_18: result.classList.contains('over18') || !!result.querySelector('.nsfw-stamp'),
        }};
    });
    let after = null;
    for (const anchor of document.querySelectorAll('a[rel~="next"]')) {
        try {
            const cursor = new URL(anchor.href).searchParams.get('after');
            if (cursor && cursor.startsWith('t3_')) { after = cursor; break; }
        } catch (e) {}
    }
    return {kind: 'Listing', data: {children: children, after: after}};
}"""

COMMENTS_SCRIPT = '() => {' + _HELPERS + r"""
    const post = document.querySelector('#siteTable > div.thing.link') || document.querySelector('div.sitetable.linklisting div.thing.link');
    if (!post) return null;
    const p = post.dataset;
    const postName = p.fullname || '';
    const flair = post.querySelector('.linkflairlabel');
    const postThing = {kind: 't3', data: {
        id: postName.replace(/^t3_/, ''), title: words(post.querySelector('a.title')), author: p.author || '',
        subreddit: p.subreddit || '', subreddit_name_prefixed: p.subredditPrefixed || '',
        created_utc: p.timestamp ? Number(p.timestamp) / 1000 : null,
        score: p.score !== undefined ? num(p.score) : null, num_comments: p.commentsCount !== undefined ? num(p.commentsCount) : null,
        permalink: p.permalink || '', url: p.url || '', domain: p.domain || '', over_18: p.nsfw === 'true',
        is_self: post.classList.contains('self'),
        selftext: words(post.querySelector('.expando .usertext-body .md') || post.querySelector('.expando div.md')),
        link_flair_text: flair ? (flair.getAttribute('title') || words(flair)) : '',
    }};
    // A deleted comment that still has replies has no data-fullname (seen live); its permalink ends with its id.
    const nameOf = (d) => d.fullname || (d.permalink ? 't1_' + d.permalink.replace(/\/+$/, '').split('/').pop() : '');
    // Images and GIFs in a comment (an image-only comment has no text at all): the link around each, else its source.
    const mediaOf = (body) => body ? [...body.querySelectorAll('img[src]')].map(image => {
        const link = image.closest('a[href]');
        return link ? link.href : image.src;
    }).filter((value, index, all) => value && all.indexOf(value) === index) : [];
    const read = (box, parent, level) => {
        const things = [];
        if (!box) return things;
        for (const element of box.children) {
            if (!element.classList || !element.classList.contains('thing')) continue;
            const d = element.dataset;
            if (element.classList.contains('comment')) {
                const entry = element.querySelector(':scope > .entry');
                const tagline = entry ? entry.querySelector(':scope > p.tagline') : null;
                const author = tagline ? tagline.querySelector('a.author') : null;
                const score = tagline ? tagline.querySelector('span.score.unvoted') : null;
                const hidden = tagline ? tagline.querySelector('span.score-hidden') : null;
                const edited = tagline ? tagline.querySelector('time.edited-timestamp') : null;
                const created = tagline ? tagline.querySelector('time:not(.edited-timestamp)') : null;
                const body = entry ? (entry.querySelector(':scope > form .usertext-body .md') || entry.querySelector(':scope > form .md')) : null;
                const replies = element.querySelector(':scope > div.child > div.sitetable');
                const name = nameOf(d);
                const deleted = element.classList.contains('deleted');
                things.push({kind: 't1', data: {
                    id: name.replace(/^t1_/, ''), name: name, parent_id: parent, depth: level, media: mediaOf(body),
                    author: d.author || (author ? words(author) : '[deleted]'),
                    body: body ? body.innerText.trim() : (deleted ? '[deleted]' : ''),
                    created_utc: when(created), edited: edited ? when(edited) : false,
                    score: hidden || !score ? null : num(score.getAttribute('title') || score.textContent),
                    permalink: d.permalink || '', subreddit: d.subreddit || '',
                    distinguished: author && author.classList.contains('moderator') ? 'moderator'
                                 : (author && author.classList.contains('admin') ? 'admin' : null),
                    stickied: element.classList.contains('stickied') || !!(tagline && tagline.querySelector('.stickied-tagline')),
                    is_submitter: !!(author && author.classList.contains('submitter')),
                    replies: replies ? {kind: 'Listing', data: {children: read(replies, name, level + 1)}} : '',
                }});
            } else if (element.classList.contains('morechildren')) {
                const link = element.querySelector('span.morecomments a');
                const args = ((link && link.getAttribute('onclick')) || '').match(/'[^']*'/g) || [];
                const ids = args.length >= 3 ? args[2].slice(1, -1).split(',')
                    .map(item => item.trim().replace(/^d\d+:/, '').replace(/^t1_/, '')).filter(Boolean) : [];
                things.push({kind: 'more', data: {id: ids[0] || '_', parent_id: parent, children: ids.length ? ids : ['unknown'], count: ids.length}});
            } else if (element.classList.contains('morerecursion')) {
                things.push({kind: 'more', data: {id: '_', parent_id: parent, children: [], count: 0}});
            }
        }
        return things;
    };
    const area = document.querySelector('div.commentarea > div.sitetable');
    return [{kind: 'Listing', data: {children: [postThing], after: null}},
            {kind: 'Listing', data: {children: read(area, postName, 0), after: null}}];
}"""

PAGE_TEXT_SCRIPT = f'() => (document.body ? document.body.innerText : "").slice(0, {TEXT_CHARS})'


# ------------------------------------------------------------------ answers
def classify(result):
    """One answer -> (kind, short message for the log). `result` is {"status", "data", "text"?, "error"?}."""
    status = result.get('status') or 0
    data = result.get('data')
    reason, message = '', ''
    if isinstance(data, dict):
        reason = str(data.get('reason') or '').lower()
        message = str(data.get('message') or data.get('reason') or '')
    hints = f'{result.get("text") or ""} {result.get("error") or ""} {message}'.lower()

    if status == 200 and data is not None:
        return OK, ''
    if any(hint in hints for hint in BLOCK_HINTS):
        return BLOCKED, 'blocked by network security'
    if status == 429 or any(hint in hints for hint in RATE_LIMIT_HINTS):
        return RATE_LIMITED, message or 'too many requests'
    if reason in GONE_REASONS:
        return GONE, reason
    if any(hint in hints for hint in AGE_HINTS):
        return RESTRICTED, 'behind an over-18 or quarantine gate (sign in with an account that allows it to include it)'
    if status == 404 and data is None:
        # A plain "Not Found" (no page data) is how old.reddit.com answers a signed-out browser; a deleted post or
        # banned community is a real page (it comes back as data). Never record the plain one as "gone".
        return LOGIN, 'Reddit refused a signed-out request (404 Not Found)'
    if status in (404, 410, 451):
        return GONE, message or f'HTTP {status}'
    if status == 401:
        return LOGIN, message or 'HTTP 401'
    if status == 403:
        # A 403 with data but no known reason can be Reddit refusing every signed-out request, not this one item:
        # treat it as a sign-in request (never as "gone", which would be recorded for good). A 403 page without
        # data: the whole site refuses this browser.
        return (LOGIN, message or 'HTTP 403') if isinstance(data, dict) else (BLOCKED, 'HTTP 403 page')
    if status:
        return ERROR, message or f'HTTP {status}' + (' (nothing readable on the page)' if data is None else '')
    return ERROR, str(result.get('error') or 'no answer')


def listing_children(data):
    """The children of a Listing ({"kind": "Listing", "data": {"children": [...]}}), [] for anything else."""
    if isinstance(data, dict):
        inner = data.get('data')
        if isinstance(inner, dict) and isinstance(inner.get('children'), list):
            return inner['children']
    return []


def listing_after(data):
    """The cursor of the next page of a Listing, or None at the end."""
    inner = data.get('data') if isinstance(data, dict) else None
    after = inner.get('after') if isinstance(inner, dict) else None
    return str(after) if after else None


def first_line(error):
    return (str(error).strip().splitlines() or [''])[0][:200]


# ------------------------------------------------------------------ the client
class ApiClient:
    """Reads old.reddit.com pages in the browser, one at a time, and turns every answer into (kind, data, message):
    OK with data, GONE (never retry), RESTRICTED (skip for now) or ERROR after retries. Waits are announced."""

    def __init__(self, page, session, progress, log, *, pacer=None, timeout_ms=TIMEOUT_MS, max_errors=MAX_ERRORS,
                 max_rate_waits=MAX_RATE_WAITS, error_wait=15):
        self.page = page
        self.session = session
        self.progress = progress
        self.log = log
        self.pacer = pacer or AdaptivePacer(1, base_pause=BASE_PAUSE)
        self.timeout_ms = timeout_ms
        self.max_errors = max(1, max_errors)
        self.max_rate_waits = max(1, max_rate_waits)
        self.error_wait = error_wait
        self.requests = 0
        self.budget_remaining = None    # Reddit's x-ratelimit-remaining, as last seen
        self.budget_reset_at = None     # progress.clock() time when Reddit refills the budget
        self.signed_in_for = set()      # kinds (blocked/login) a sign-in was already tried for

    def get(self, url, expand_limit=None):
        """One raw answer for one page (counted as a request)."""
        self.requests += 1
        return self.load(url, expand_limit)

    def load(self, url, expand_limit=None):
        """Open one page and read it: {"status", "data", "text"?, "headers"?, "error"?}. Sign-in and age gates are
        recognised by where the page landed; comment pages get their "load more comments" links clicked first
        (until `expand_limit` comments show; 0: all); a page that broke gives an error answer; a closed browser
        raises (nothing can be retried then)."""
        page = self.page
        try:
            response = page.goto(url, wait_until='domcontentloaded', timeout=self.timeout_ms)
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            return {'status': 0, 'data': None, 'error': f'page error: {first_line(error)}'}
        status = response.status if response else 0
        headers = {}
        if response:
            try:
                headers = {name: value for name, value in response.headers.items() if name.lower() in RATE_HEADERS}
            except PlaywrightError:
                headers = {}
        landed = urllib.parse.urlsplit(page.url).path.rstrip('/')
        if landed.endswith('/login'):
            return {'status': 401, 'data': None, 'text': 'Reddit showed its sign-in page instead', 'headers': headers}
        if landed.endswith(('/over18', '/quarantine')):
            return {'status': 200, 'data': None, 'text': 'over18 or quarantine gate', 'headers': headers}
        kind = page_kind(url)
        try:
            if status == 200:
                if kind == 'comments' and expand_limit is not None:
                    self._expand(expand_limit)
                data = page.evaluate(SEARCH_SCRIPT if kind == 'search' else COMMENTS_SCRIPT)
                if data is not None:
                    return {'status': 200, 'data': data, 'headers': headers}
            text = page.evaluate(PAGE_TEXT_SCRIPT)
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            return {'status': 0, 'data': None, 'error': f'page error: {first_line(error)}', 'headers': headers}
        lowered = text.lower()
        refused = any(hint in lowered for hint in BLOCK_HINTS)
        if status == 404 and not refused:
            return {'status': 404, 'data': {'message': 'page not found'}, 'text': text, 'headers': headers}
        if status == 403 and 'private' in lowered and not refused:
            return {'status': 403, 'data': {'reason': 'private'}, 'text': text, 'headers': headers}
        return {'status': status, 'data': None, 'text': text, 'headers': headers}

    def _expand(self, limit):
        """Click "load more comments" until none is left, `limit` comments show (0: no limit), or clicks stop
        loading anything. Links that failed are marked and left: the page is then read as it is, and its leftover
        stubs make the post count as unfinished."""
        page, clicks, failures = self.page, 0, 0
        while clicks < MAX_EXPAND_CLICKS and failures < MAX_EXPAND_FAILURES:
            self.progress.check_stop()
            if limit and page.locator(COMMENT_SELECTOR).count() >= limit:
                return
            stubs = page.locator(MORE_SELECTOR)
            if not stubs.count():
                return
            self.progress.pause(self.pacer.pause_seconds())
            handle = stubs.first.element_handle(timeout=5000)
            clicks += 1
            self.requests += 1
            try:
                handle.click(timeout=5000)
                handle.wait_for_element_state('hidden', timeout=EXPAND_WAIT_MS)   # the stub goes once the comments are in
            except PlaywrightError as error:
                if is_closed_error(error):
                    raise
                failures += 1
                self.log.debug(f'"load more comments" loaded nothing ({first_line(error)})')
                try:
                    handle.evaluate("element => element.setAttribute('data-tributary-failed', '1')")
                except PlaywrightError:
                    pass
                continue
            if clicks % 10 == 0:
                self.log.info(f'... loading more comments: {page.locator(COMMENT_SELECTOR).count():,} on the page '
                              f'({clicks} clicks)')

    def request(self, url, what='request', expand_limit=None):
        """(kind, data, message) for one page, kind being OK, GONE, RESTRICTED or ERROR. Rate limits are waited out,
        errors retried with backoff, a sign-in page or block handled once; raises RedditBlockedError when signed in
        and still blocked, StopRequested when the pipeline asks to stop."""
        errors = rate_waits = 0
        while True:
            self.progress.check_stop()
            self._respect_budget()
            answer = self.get(url, expand_limit)
            kind, message = classify(answer)
            self._note_budget(answer.get('headers'))
            self.log.debug(f'GET {url} -> {answer.get("status", 0)} [{kind}]' + (f' ({message})' if message else ''))

            if kind in (OK, GONE, RESTRICTED):
                if kind == OK:
                    self.pacer.success()   # long runs without a rate limit shorten the pauses a little
                self.progress.pause(self.pacer.pause_seconds())
                return kind, answer.get('data') if kind == OK else None, message
            if kind == RATE_LIMITED:
                rate_waits += 1
                if rate_waits > self.max_rate_waits:
                    return ERROR, None, f'still rate-limited after {self.max_rate_waits} waits'
                seconds = max(self.pacer.rate_limited(), self._server_wait(answer.get('headers')))
                self.progress.wait(seconds, f'Reddit is rate-limiting requests ({what}, hit #{self.pacer.rate_hits}). '
                                            f'Pauses are now x{self.pacer.factor:.1f}.')
                continue
            if kind == LOGIN and LOGIN not in self.signed_in_for:
                # Reddit showed its sign-in page (or refused as signed out): the session is missing or expired,
                # whatever cookie the browser still holds. Ask for a sign-in once per run.
                self.signed_in_for.add(LOGIN)
                self.session.sign_in(self.page, reason='Reddit wants a signed-in user for this')
                continue
            if kind == BLOCKED:
                if BLOCKED not in self.signed_in_for and not self.session.signed_in():
                    self.signed_in_for.add(BLOCKED)
                    self.session.sign_in(self.page, reason='Reddit blocks requests from this browser while signed out')
                    continue
                raise RedditBlockedError(message, signed_in=self.session.signed_in())
            if kind == LOGIN:
                return ERROR, None, message   # signed in again and still refused: give up on this item for now
            errors += 1
            if errors >= self.max_errors:
                return ERROR, None, message
            self.progress.wait(self.error_wait * 2 ** (errors - 1),
                               f'Reddit {what} failed ({message}); retry {errors}/{self.max_errors - 1}.',
                               level=logging.WARNING)

    # ------------------------------------------------------------------ Reddit's published budget
    def _note_budget(self, headers):
        if not headers:
            return
        remaining = headers.get('x-ratelimit-remaining')
        reset = headers.get('x-ratelimit-reset')
        if remaining is not None:
            self.budget_remaining = to_float(remaining, default=None)
        if reset is not None:
            seconds = to_float(reset, default=None)
            self.budget_reset_at = self.progress.clock() + seconds if seconds is not None and seconds >= 0 else None

    def _respect_budget(self):
        if self.budget_remaining is None or self.budget_remaining > BUDGET_RESERVE or self.budget_reset_at is None:
            return
        seconds = self.budget_reset_at - self.progress.clock()
        self.budget_remaining = None   # the reset refills it; the next answer reports the new value
        if seconds > 0:
            self.progress.wait(seconds + 1, "Reddit's request budget for this period is used up; it refills soon.",
                               level=logging.INFO)

    @staticmethod
    def _server_wait(headers):
        """Seconds Reddit asked us to wait (Retry-After or the budget reset), 0 if it did not say."""
        headers = headers or {}
        for name in ('retry-after', 'x-ratelimit-reset'):
            seconds = to_float(headers.get(name), default=0.0)
            if seconds > 0:
                return min(seconds, 900)
        return 0
