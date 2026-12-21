"""What the collector reads off X's pages besides the posts: sign-in state, X's own error card, its rate limits,
and the "Show more" link of long posts.

Rate limits. X allows about 50 search-page requests per account every 15 minutes, and each results page loaded
while scrolling uses one. X publishes the budget in the x-rate-limit-* headers of its SearchTimeline answers; the
collector watches them (and any HTTP 429 on searches or threads) and, when the budget is used up, waits for the
reset (at most 16 minutes each time) instead of ending the topic. The wait is announced to the pipeline.

The error card. "Something went wrong. Try reloading." with a Retry button appears instead of results, below
them while scrolling, or in a thread, when the request behind it failed without a rate-limit answer (a short
search restriction after heavy use, or an X-side problem). Clicking Retry repeats that request in place, so the
scroll position and the timeline cursor are kept.
"""

import re
import time
from urllib.parse import urlsplit

from playwright.sync_api import Error as PlaywrightError

CARD = 'article[data-testid="tweet"], main article:has(a[href*="/status/"])'
EMPTY_SEARCH = '[data-testid="emptyState"]'
ERROR_TEXT = re.compile(r'something went wrong', re.I)
RETRY_LABEL = re.compile(r'^\s*retry\s*$', re.I)
SEARCH_BACKOFF_SECONDS = (10, 30, 60, 120, 240)   # about 8 minutes in all before a search gives up
THREAD_BACKOFF_SECONDS = (5, 15, 30)              # a stuck thread is tried again later anyway
SETTLE_MS = 1500

RATE_WINDOW_SECONDS = 15 * 60
MAX_RATE_WAIT_SECONDS = 16 * 60
MAX_RATE_WAITS = 100       # a long run needs one wait per 15-minute window
RESET_PADDING_SECONDS = 5
BUDGET_RESERVE = 1         # wait while this many search requests are left, before X answers 429
LIMITED_OPERATIONS = ('SearchTimeline', 'TweetDetail', 'TweetResultByRestId')

PASSWORD_INPUT = 'input[type="password"]'
IDENTIFIER_INPUT = 'input[autocomplete~="username"], input[name="username_or_email"]'
LOGIN_LIMITED = re.compile(r"we['’]ve temporarily limited your login", re.I)
WRONG_PASSWORD = re.compile(r'^wrong password', re.I)
# Signed-out, sign-in or account-check states: collection cannot go on in them.
ACCESS_STATES = ('login_limited', 'verification', 'closed', 'identifier', 'password')


class RateLimited(RuntimeError):
    """X answered HTTP 429 and its reset is further away than the collector waits."""


def is_auth_page(page):
    return urlsplit(page.url).path.startswith(('/i/flow/', '/i/jf/onboarding', '/account/access', '/login'))


def visible(page, selector):
    try:
        return page.locator(selector).first.is_visible()
    except PlaywrightError:
        return False


def has_session_cookie(page):
    try:
        return any(cookie.get('name') == 'auth_token' and cookie.get('value')
                   and str(cookie.get('domain', '')).lstrip('.').lower() in
                   ('x.com', 'www.x.com', 'twitter.com', 'www.twitter.com')
                   for cookie in page.context.cookies())
    except (AttributeError, PlaywrightError, TypeError):
        return False


def has_timeline_post(page):
    return visible(page, CARD) or visible(page, 'main article a[href*="/status/"]')


def signed_in(page):
    """X's signed-in navigation is on screen (a guest shell or a sign-in dialog shows it without the account
    controls, so both are needed)."""
    if page.is_closed() or is_auth_page(page) or visible(page, f'{PASSWORD_INPUT}, {IDENTIFIER_INPUT}'):
        return False
    if visible(page, '[data-testid="AppTabBar_Home_Link"]') and visible(
        page, '[data-testid="SideNav_AccountSwitcher_Button"], [data-testid="AppTabBar_Profile_Link"]'):
        return True
    # X can change its navigation test IDs or redirect Home while keeping the authenticated timeline available.
    host = (urlsplit(page.url).hostname or '').lower()
    return host in ('x.com', 'www.x.com', 'twitter.com', 'www.twitter.com') \
        and has_session_cookie(page) and has_timeline_post(page)


def login_state(page):
    """signed_in, password, identifier, verification, login_limited, wrong_password, closed or login_or_loading.
    Only the page's structure is read, never what is typed in it."""
    if page.is_closed():
        return 'closed'
    try:
        if page.get_by_text(LOGIN_LIMITED).first.is_visible():
            return 'login_limited'
        if page.get_by_text(WRONG_PASSWORD).first.is_visible():
            return 'wrong_password'
    except PlaywrightError:
        return 'closed' if page.is_closed() else 'login_or_loading'
    if signed_in(page):
        return 'signed_in'
    if visible(page, PASSWORD_INPUT):
        return 'password'
    if visible(page, IDENTIFIER_INPUT):
        return 'identifier'
    if urlsplit(page.url).path.startswith('/account/access'):
        return 'verification'
    return 'login_or_loading'


def retry_button(page):
    return page.get_by_role('button', name=RETRY_LABEL)


def showing_error(page):
    """True while X shows its error card: the message and its Retry button are both visible."""
    try:
        return retry_button(page).first.is_visible() and page.get_by_text(ERROR_TEXT).first.is_visible()
    except PlaywrightError:
        return False


class ErrorCardRetrier:
    """Clicks Retry on X's error card after growing pauses until they run out; reset() once content loads."""

    def __init__(self, progress, kind='search'):
        self.progress = progress
        self.backoff = SEARCH_BACKOFF_SECONDS if kind == 'search' else THREAD_BACKOFF_SECONDS
        self.attempts = 0

    @property
    def budget_label(self):
        total = sum(self.backoff)
        return f'{total} s' if total < 90 else f'{round(total / 60)} min'

    def reset(self):
        self.attempts = 0

    def retry(self, page, stage):
        """Pause, then click Retry. Returns the seconds spent, or None when every retry is used up."""
        if self.attempts >= len(self.backoff):
            return None
        pause = self.backoff[self.attempts]
        self.attempts += 1
        started = time.monotonic()
        self.progress.wait(pause, f'X showed "Something went wrong" during {stage}; clicking Retry '
                                  f'(retry {self.attempts}/{len(self.backoff)}).')
        try:
            button = retry_button(page).first
            if button.is_visible():
                button.click(timeout=5000)
        except PlaywrightError:
            pass   # the card may have gone by itself; the caller looks at the page again either way
        page.wait_for_timeout(SETTLE_MS)
        return time.monotonic() - started


def rate_wait_seconds(headers, now=None):
    """Seconds until X's published reset, from x-rate-limit-reset or retry-after (one window when neither)."""
    now = time.time() if now is None else now

    def number(name):
        try:
            return int(headers.get(name) or 0)
        except (TypeError, ValueError):
            return 0
    reset, retry_after = number('x-rate-limit-reset'), number('retry-after')
    if reset > now:
        return reset - now + RESET_PADDING_SECONDS
    if retry_after > 0:
        return retry_after + RESET_PADDING_SECONDS
    return RESET_PADDING_SECONDS if reset else RATE_WINDOW_SECONDS + RESET_PADDING_SECONDS


class RateLimitWatch:
    """Listens to X's answers on every page it is attached to: the search budget and HTTP 429s."""

    def __init__(self, progress, log, clock=time.time):
        self.progress, self.log, self.clock = progress, log, clock
        self.budget = None        # {'remaining': n, 'reset': unix} from the latest SearchTimeline answer
        self.limited = []         # headers of 429 answers not waited for yet
        self.waits = 0

    def attach(self, page):
        page.on('response', self._response)

    def _response(self, response):
        try:
            url = urlsplit(response.url)
            if not (url.hostname or '').endswith(('x.com', 'twitter.com')):
                return
            operation = url.path.rsplit('/', 1)[-1]
            headers = {name: response.headers.get(name) for name in
                       ('x-rate-limit-limit', 'x-rate-limit-remaining', 'x-rate-limit-reset', 'retry-after')
                       if response.headers.get(name)}
            if operation == 'SearchTimeline' and 'x-rate-limit-remaining' in headers:
                self.budget = {'remaining': int(headers['x-rate-limit-remaining']),
                               'reset': int(headers.get('x-rate-limit-reset') or 0)}
            if response.status == 429 and (operation in LIMITED_OPERATIONS or response.request.resource_type == 'document'):
                self.limited.append(headers)
        except Exception:   # a listener must never raise into Playwright
            return

    def pending_seconds(self, proactive=True):
        """Seconds to wait now (None: no wait due). Raises RateLimited for a 429 whose reset is too far away."""
        if self.limited:
            wait = rate_wait_seconds(self.limited[-1], self.clock())
        elif proactive and self.budget and self.budget['remaining'] <= BUDGET_RESERVE and self.budget['reset'] > self.clock():
            wait = rate_wait_seconds({'x-rate-limit-reset': self.budget['reset']}, self.clock())
        else:
            return None
        if wait > MAX_RATE_WAIT_SECONDS or self.waits >= MAX_RATE_WAITS:
            if self.limited:
                raise RateLimited(f'X returned HTTP 429 (rate limit) and its reset is {round(wait / 60)} min away; '
                                  'stopped before another request. The topic is retried later.')
            return None
        return wait

    def wait_if_needed(self, stage, proactive=True):
        """Wait for X's reset when its budget is used up (or it answered 429). True when the collector waited."""
        wait = self.pending_seconds(proactive)
        if wait is None:
            return False
        self.waits += 1
        resume = time.strftime('%H:%M:%S', time.localtime(self.clock() + wait))
        self.progress.wait(wait, f'X rate limit reached during {stage} (wait {self.waits}): continuing at {resume}.')
        self.limited.clear()
        self.budget = None
        return True


def expand_truncated(page, cards, wanted, max_clicks=12):
    """Click "Show more" on visible long posts among `wanted` ids so their whole text is on the card. Never opens
    the post. Returns the ids expanded."""
    candidates = {str(card.get('post_id')) for card in cards if card.get('truncated') and card.get('post_id') in wanted}
    expanded = []
    if not candidates:
        return expanded
    for article in page.locator(CARD).all():
        if len(expanded) >= max_clicks:
            break
        try:
            if not article.is_visible():
                continue
            stamp = article.locator('a[href*="/status/"] time').first
            if not stamp.count():
                continue
            found = re.search(r'/status/(\d+)', stamp.locator('..').get_attribute('href') or '')
            if not found or found.group(1) not in candidates:
                continue
            more = article.locator('[data-testid="tweet-text-show-more-link"]').first
            if more.is_visible():
                more.click(timeout=2500)
                expanded.append(found.group(1))
                page.wait_for_timeout(100)
        except PlaywrightError:
            continue
    return expanded


def scroll_down(page):
    page.evaluate('window.scrollBy(0, Math.round(innerHeight * 0.75))')


def at_bottom(page):
    return page.evaluate('window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 4')


def loading(page):
    return visible(page, '[role="progressbar"]')
