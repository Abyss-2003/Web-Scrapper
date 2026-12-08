"""Comments: the direct replies (depth 1) on each post's page, read in a second browser tab.

The search tab keeps its place while threads open in the other tab: X's Latest timeline keeps its scroll position
and cursor only while its page stays open. So each post's replies are read as soon as the search finds it
(fetch_now), and a closing pass after the search (fetch) takes the threads still unfinished: failed, paused, or
from an earlier run on the same folder.

A thread is read by scrolling its page, clicking "Show more replies", and stopping at the comment limit, at the
bottom of the replies, at X's "Discover more" section (recommended posts, not replies) or after 20 seconds without
a new reply. Rows reach comments.csv after every screen. Finished and deleted/unavailable threads are recorded
in comments_state.json, so a rerun skips them; a thread that failed (X's error card, a page that did not load) is
tried again.
"""

from dataclasses import dataclass, field
import re
import time

from playwright.sync_api import Error as PlaywrightError

from collectors.common.browser import is_closed_error
from collectors.common.state import utc_now
from collectors.common.store import RowBuffer
from collectors.x import xpage
from collectors.x.cards import EXTRACT_SCRIPT, card_id, comment_from_card, merge_post, post_from_card, replies_of

MORE_REPLIES = re.compile(r'^show (more|additional) replies$', re.I)
DELETED = re.compile(r'this post (was|has been) deleted', re.I)
UNAVAILABLE = re.compile(r'this post is unavailable|post unavailable|this page doesn.t exist|these posts are protected', re.I)
DONE_REASONS = ('cap_reached', 'thread_exhausted', 'no_new_comments')
GONE_REASONS = ('deleted', 'unavailable')
EXHAUSTED_ROUNDS = 3          # rounds at the bottom with nothing loading and nothing new: the thread is read
IDLE_SECONDS = 20             # no new reply for this long: the thread is read
SCROLL_PAUSE_SECONDS = 2
LOAD_TIMEOUT_MS = 15000
ERROR_STREAK = 3              # X's error card on this many threads in a row: X refuses threads for now


class SessionEnded(RuntimeError):
    """X signed the browser out (or asks for a check) in the middle of the run."""


@dataclass
class CommentReport:
    new_comments: int = 0
    finished: list = field(default_factory=list)
    unavailable: list = field(default_factory=list)
    incomplete: list = field(default_factory=list)
    during_search: int = 0
    stop: str = 'finished'


class CommentFetcher:
    def __init__(self, context, store, watch, progress, log, *, limit=0, min_replies=1, window=None,
                 search_page=None):
        self.context, self.store, self.watch = context, store, watch
        self.progress, self.log = progress, log
        self.limit, self.min_replies, self.window = limit, min_replies, window
        self.search_page = search_page
        self.page = None
        self.visited = set()          # threads opened during this run (each once during the search)
        self.paused = None            # why threads stopped opening during the search
        self.error_streak = 0
        self.report = CommentReport()

    # ------------------------------------------------------------------ which threads

    def wanted(self, posts):
        """Threads worth opening: enough replies shown and not finished; most replies first."""
        chosen = [post for post in posts if replies_of(post) >= self.min_replies and not self.store.is_finished(post['post_id'])]
        return sorted(chosen, key=replies_of, reverse=True)

    def fetch_now(self, posts):
        """The threads of posts the search just found, once each. Returns the seconds spent (the search leaves
        them out of its idle timer)."""
        queue = [] if self.paused else [post for post in self.wanted(posts) if post['post_id'] not in self.visited]
        if not queue:
            return 0.0
        started = time.monotonic()
        try:
            self._tab().bring_to_front()
            for post in queue:
                self.visited.add(post['post_id'])
                self.report.during_search += 1
                self.visit(post, f'live {self.report.during_search}')
                if self.error_streak >= ERROR_STREAK:
                    self.paused = 'x_error_page'
                    self.log.warning(f'Comments: X showed "Something went wrong" on {ERROR_STREAK} threads in a row. '
                                     'Threads are no longer opened during the search; they are tried after it.')
                    break
        finally:
            self._show_search()
        return time.monotonic() - started

    def fetch(self, posts):
        """The closing pass: every thread still unfinished. Returns the run's CommentReport."""
        queue = self.wanted(posts)
        self.progress.stage('comments', total=len(queue))
        self.log.info(f'Collecting comments for {len(queue)} posts ({len(self.visited)} threads were opened during '
                      'the search).')
        self.error_streak = 0   # X's error cards often clear while the search goes on
        try:
            if queue:
                self._tab().bring_to_front()
            for index, post in enumerate(queue, 1):
                self.visit(post, f'{index}/{len(queue)}')
                self.progress.update(done=index, total=len(queue), items=self.store.total)
                if self.error_streak >= ERROR_STREAK:
                    self.report.stop = 'x_error_page'
                    self.report.incomplete += [item['post_id'] for item in queue[index:]]
                    self.log.warning(f'Comments: X showed "Something went wrong" on {ERROR_STREAK} threads in a row; '
                                     'the remaining threads are tried again on the next run.')
                    break
        finally:
            self.close()
        return self.report

    # ------------------------------------------------------------------ one thread

    def visit(self, post, place):
        pid = post['post_id']
        before = self.store.total
        buffer = RowBuffer(pid, self.limit, lambda rows: self.store.save(rows) is not None,
                           keep=(lambda row: self.window.contains(row.get('posted_unix'))) if self.window else None)
        try:
            reason = self.read_thread(post, buffer)
        except (SessionEnded, xpage.RateLimited, KeyboardInterrupt):
            buffer.flush()
            raise
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            reason = 'failed'
            self.log.warning(f'Comments: thread {pid} failed ({str(error).splitlines()[0][:200]}); tried again later.')
        buffer.flush()
        if reason in DONE_REASONS and buffer.all_saved:
            self.store.mark_done(pid, comments=len(buffer.rows), reason=reason)
            self.report.finished.append(pid)
        elif reason in GONE_REASONS:
            self.store.mark_unavailable(pid, reason)
            self.report.unavailable.append(pid)
        elif pid not in self.report.incomplete:
            self.report.incomplete.append(pid)
        if pid in self.report.incomplete and (pid in self.report.finished or pid in self.report.unavailable):
            self.report.incomplete.remove(pid)   # failed during the search, finished in the closing pass
        self.error_streak = self.error_streak + 1 if reason == 'x_error_page' else 0
        added = self.store.total - before
        self.report.new_comments += added
        self.log.info(f'Comments: thread {pid} | {place} | new={added} | total={self.store.total} | stop={reason}')
        self.progress.update(items=self.store.total)
        return reason

    def read_thread(self, post, buffer):
        reason = self.open_thread(post)
        last_new, stale = time.monotonic(), 0
        retrier = xpage.ErrorCardRetrier(self.progress, 'thread')
        while reason is None:
            self.check_access()
            if self.watch.wait_if_needed('comment collection', proactive=False):
                reason = self.open_thread(post)
                last_new = time.monotonic()
                continue
            seen_before = len(buffer.seen)
            discover = self.harvest(post, buffer)
            new = len(buffer.seen) - seen_before
            if buffer.page_done() and buffer.rows:
                self.log.debug(f'thread {post["post_id"]}: {len(buffer.rows)} replies so far')
            if buffer.full:
                return 'cap_reached'
            if discover:
                return 'thread_exhausted'
            if new:
                retrier.reset()
                last_new, stale = time.monotonic(), 0
            elif xpage.showing_error(self.page):
                if retrier.retry(self.page, 'comment collection') is None:
                    return 'x_error_page'
                last_new, stale = time.monotonic(), 0
                continue
            if self.click_more_replies():
                stale = 0
            elif not new:
                stale = stale + 1 if xpage.at_bottom(self.page) and not xpage.loading(self.page) else 0
                if stale >= EXHAUSTED_ROUNDS:
                    return 'thread_exhausted'
                if time.monotonic() - last_new >= IDLE_SECONDS:
                    return 'no_new_comments'
            xpage.scroll_down(self.page)
            self.progress.pause(SCROLL_PAUSE_SECONDS)
        return reason

    def harvest(self, post, buffer):
        """Add the replies on screen to the buffer. Returns True once X's "Discover more" section is on screen
        (everything after it is recommendations, so the replies end there)."""
        cards = self.page.evaluate(EXTRACT_SCRIPT)
        wanted = {card_id(card) for card in cards} - buffer.seen - {post['post_id']}
        if xpage.expand_truncated(self.page, cards, wanted):
            cards = self.page.evaluate(EXTRACT_SCRIPT)
        collected_at = utc_now()
        discover = False
        for card in cards:
            if card.get('after_discover_more'):
                discover = True
                continue
            if card_id(card) == post['post_id']:
                # The post itself, on its own page: its whole text (search results cut long posts) and fresh counts.
                merge_post(post, post_from_card(card, post.get('collected_at_utc') or collected_at))
                continue
            if not card_id(card) or card.get('is_promoted'):
                continue
            buffer.add(comment_from_card(card, post, collected_at))
            if buffer.full:
                break
        return discover

    def open_thread(self, post):
        """Load the post's page. None when its replies are there to read; otherwise why not."""
        url = post.get('post_url') or f'https://x.com/i/status/{post["post_id"]}'
        page = self._tab()
        for attempt in range(3):
            try:
                page.goto(url, wait_until='domcontentloaded', timeout=25000)
                break
            except PlaywrightError as error:
                if is_closed_error(error) or attempt == 2 or 'interrupted by another navigation' not in str(error):
                    raise
                page.wait_for_timeout(500)
        self.check_access()
        marker = page.get_by_text(DELETED).or_(page.get_by_text(UNAVAILABLE))
        retrier = xpage.ErrorCardRetrier(self.progress, 'thread')
        while True:
            try:
                page.locator(xpage.CARD).or_(marker).or_(xpage.retry_button(page)).first.wait_for(timeout=LOAD_TIMEOUT_MS)
            except PlaywrightError as error:
                if is_closed_error(error):
                    raise
                self.check_access()
                if self.watch.wait_if_needed('comment thread loading', proactive=False):
                    return self.open_thread(post)
                return 'not_loaded'
            if page.locator(xpage.CARD).count() or not xpage.retry_button(page).first.is_visible():
                break
            if retrier.retry(page, 'comment thread loading') is None:
                return 'x_error_page'
        if page.get_by_text(DELETED).first.is_visible():
            return 'deleted'
        if not page.locator(xpage.CARD).count() or page.get_by_text(UNAVAILABLE).first.is_visible():
            return 'unavailable'
        return None

    def check_access(self):
        state = xpage.login_state(self.page)
        if state in xpage.ACCESS_STATES:
            raise SessionEnded(f'X signed the browser out during comment collection (state: {state}).')

    def click_more_replies(self):
        button = self.page.get_by_role('button', name=MORE_REPLIES).first
        try:
            if not button.is_visible():
                return False
            button.click(timeout=2500)
            self.progress.pause(SCROLL_PAUSE_SECONDS)
            return True
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            return False

    # ------------------------------------------------------------------ the tab

    def _tab(self):
        if self.page is None or self.page.is_closed():
            self.page = self.context.new_page()
            self.page.set_default_timeout(15000)
            self.watch.attach(self.page)
        return self.page

    def _show_search(self):
        try:
            if self.search_page is not None:
                self.search_page.bring_to_front()
        except PlaywrightError:
            pass

    def close(self):
        page, self.page = self.page, None
        if page is not None:
            try:
                page.close()
            except PlaywrightError:
                pass
