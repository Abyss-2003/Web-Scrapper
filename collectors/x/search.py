"""Finding posts: X's Latest search for the topic, scrolled `scrolls` times in all.

One Latest timeline stops serving older posts after a few thousand results. When no new post has appeared for 20
seconds, the search is opened again limited to posts older than the oldest one seen (until_time), and the scrolls
go on there, until they are used up or X has nothing older inside the date window.

Every screen's new posts are handed to `on_new(posts)` at once (the run saves posts.csv and reads their threads in
the other tab), then the search scrolls on. Rate-limit waits and X's error card are handled in place
(collectors/x/xpage.py), so the timeline keeps its position.
"""

from dataclasses import dataclass
import time
from urllib.parse import urlencode

from playwright.sync_api import Error as PlaywrightError

from collectors.common.browser import is_closed_error
from collectors.common.state import utc_now
from collectors.common.textutil import iso_to_utc, unix_to_utc
from collectors.x import xpage
from collectors.x.cards import EXTRACT_SCRIPT, card_id, merge_post, post_from_card, search_skip_reason
from collectors.x.comments import SessionEnded
from collectors.x.settings import search_query

IDLE_SECONDS = 20             # no new post for this long ends a timeline (then it continues further back)
SCROLL_PAUSE_SECONDS = 2
RESULTS_TIMEOUT_MS = 20000


class SearchBlocked(RuntimeError):
    """X kept answering the search with its error card and nothing was found: the account's search is restricted
    for a while (common after heavy use)."""


@dataclass
class SearchReport:
    new_posts: int = 0
    scrolls: int = 0
    segments: int = 0
    outside_window: int = 0
    stop: str = ''

    @property
    def complete(self):
        return self.stop in ('scrolls_done', 'exhausted', 'no_results')


class LatestSearch:
    def __init__(self, page, settings, watch, progress, log, posts, on_new):
        self.page, self.settings, self.watch = page, settings, watch
        self.progress, self.log = progress, log
        self.posts = posts              # {post_id: record}, earlier runs on this folder included
        self.on_new = on_new
        self.report = SearchReport()

    def run(self):
        self.progress.stage('search', total=self.settings.scrolls)
        until = None
        while True:
            self.report.segments += 1
            stop, oldest = self.segment(until)
            if stop != 'idle':
                self.report.stop = stop
                break
            window = self.settings.window
            if not oldest or (until and oldest >= until) or (window.start and oldest <= window.start):
                self.report.stop = 'exhausted'
                break
            until = oldest
            self.log.info(f'Search reached its depth limit. Continuing with posts older than {utc_from(oldest)} UTC.')
        self.log.info(f'Search stopped: {self.report.stop.replace("_", " ")} after {self.report.scrolls} scrolls '
                      f'({self.report.new_posts} new posts).')
        return self.report

    # ------------------------------------------------------------------ one timeline

    def open(self, until):
        query = search_query(self.settings.topic, self.settings.window, until)
        self.watch.wait_if_needed('search navigation')
        self.log.info(f'Opening the Latest search: {query}')
        self.page.goto('https://x.com/search?' + urlencode({'q': query, 'src': 'typed_query', 'f': 'live'}),
                       wait_until='domcontentloaded', timeout=45000)
        self.progress.pause(1.5)

    def wait_for_results(self, until):
        """'cards' once results show; otherwise why the timeline has none."""
        retrier = xpage.ErrorCardRetrier(self.progress, 'search')
        page = self.page
        while True:
            try:
                page.locator(f'{xpage.CARD}, {xpage.EMPTY_SEARCH}').or_(xpage.retry_button(page)).first.wait_for(
                    timeout=RESULTS_TIMEOUT_MS)
            except PlaywrightError as error:
                if is_closed_error(error):
                    raise
                self.check_access()
                if self.watch.wait_if_needed('search result loading', proactive=False):
                    self.open(until)
                    continue
                if xpage.showing_error(page):
                    if retrier.retry(page, 'search result loading') is not None:
                        continue
                    return self.give_up(retrier)
                if self.report.segments == 1 and not self.posts:
                    self.log.error('No post cards appeared before the search wait expired.')
                    self.log.warning(f'Search DOM signals: {self._dom_signals()}')
                    return 'no_cards'
                return 'exhausted'
            if page.locator(xpage.CARD).count():
                return 'cards'
            if self.watch.wait_if_needed('search result loading', proactive=False):
                self.open(until)
                continue
            if page.locator(xpage.EMPTY_SEARCH).count():
                if self.report.segments == 1:
                    self.log.info('X showed "No results" for this search. Nothing to collect.')
                    return 'no_results'
                return 'exhausted'
            if retrier.retry(page, 'search result loading') is None:
                return self.give_up(retrier)

    def _dom_signals(self):
        try:
            return self.page.evaluate("""() => ({
              path: location.pathname,
              tweetCards: document.querySelectorAll('article[data-testid="tweet"]').length,
              statusArticles: document.querySelectorAll('main article a[href*="/status/"]').length,
              emptySearch: !!document.querySelector('[data-testid="emptyState"]'),
              retryButton: Array.from(document.querySelectorAll('button')).some(
                button => /^\\s*retry\\s*$/i.test(button.innerText || '')
              ),
              errorMessage: /something went wrong/i.test(document.body.innerText || ''),
              loginForm: !!document.querySelector('input[type="password"], input[autocomplete~="username"]')
            })""")
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            return f'unavailable ({type(error).__name__})'

    def give_up(self, retrier):
        summary = (f'X kept answering with "Something went wrong. Try reloading." after {len(retrier.backoff)} '
                   f'retries over about {retrier.budget_label}')
        if not self.posts and not self.report.new_posts:
            raise SearchBlocked(f'X search error page: {summary}. The account\'s search is probably restricted for a '
                                'while; try again later.')
        self.log.warning(f'X search error page: {summary}. The search stops here; the posts found so far are kept.')
        return 'x_error_page'

    def segment(self, until):
        """Read and scroll one timeline. Returns (stop, oldest post time seen, Unix seconds)."""
        self.open(until)
        found = self.wait_for_results(until)
        if found != 'cards':
            return found, None
        oldest = None
        last_new = time.monotonic()
        retrier = xpage.ErrorCardRetrier(self.progress, 'search')
        budget = self.settings.scrolls
        while True:
            self.check_access()
            if self.watch.wait_if_needed('post collection'):
                last_new = time.monotonic()
                self.resume_after_wait(until)
            cards = self.read_screen()
            for card in cards:
                unix = to_unix(card)
                if unix and (oldest is None or unix < oldest):
                    oldest = unix
            new = self.take(cards)
            if self.report.scrolls:
                self.log.info(f'Scroll {self.report.scrolls}/{budget}: {len(self.posts)} posts so far.')
            self.progress.update(done=self.report.scrolls, total=budget)
            if new:
                self.on_new(new)        # saved, and their threads read in the other tab
                last_new = time.monotonic()
                retrier.reset()
            elif xpage.showing_error(self.page):
                # X put its error card below the loaded posts; Retry keeps the timeline cursor.
                if retrier.retry(self.page, 'post collection') is None:
                    return self.give_up(retrier), oldest
                last_new = time.monotonic()
                continue
            elif time.monotonic() - last_new >= IDLE_SECONDS:
                return 'idle', oldest
            if self.report.scrolls >= budget:
                return 'scrolls_done', oldest
            xpage.scroll_down(self.page)
            self.progress.pause(SCROLL_PAUSE_SECONDS)
            self.report.scrolls += 1

    def read_screen(self):
        cards = self.page.evaluate(EXTRACT_SCRIPT)
        unseen = {card_id(card) for card in cards} - set(self.posts)
        if xpage.expand_truncated(self.page, cards, unseen):
            cards = self.page.evaluate(EXTRACT_SCRIPT)
        return cards

    def take(self, cards):
        """The new posts among the cards (seen ones get their newer counts)."""
        collected_at, new = utc_now(), []
        for card in cards:
            if search_skip_reason(card):
                continue
            post = post_from_card(card, collected_at)
            if not self.settings.window.contains(post['posted_unix']):
                self.report.outside_window += 1
                continue
            if post['post_id'] in self.posts:
                merge_post(self.posts[post['post_id']], post)
                continue
            self.posts[post['post_id']] = post
            new.append(post)
        self.report.new_posts += len(new)
        return new

    def resume_after_wait(self, until):
        """After a rate-limit wait: X's Retry keeps the timeline cursor; a page without cards reopens the search."""
        try:
            retry = xpage.retry_button(self.page).first
            if retry.is_visible():
                retry.click()
                self.progress.pause(1.5)
            elif not self.page.locator(xpage.CARD).count():
                self.open(until)
        except PlaywrightError as error:
            if is_closed_error(error):
                raise

    def check_access(self):
        state = xpage.login_state(self.page)
        if state in xpage.ACCESS_STATES:
            raise SessionEnded(f'X signed the browser out during the search (state: {state}).')


def to_unix(card):
    return iso_to_utc(card.get('posted_at'))[0]


def utc_from(unix):
    return unix_to_utc(unix)[1]
