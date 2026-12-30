"""Comments: rows for comments.csv, and the fetcher that pages through the comments of many posts.

Only top-level comments are collected, each with its reply_count; replies to comments are never fetched. A post's
comments are paged until `limit` comments are kept (0: all), or until Instagram has no more. A few posts are paged
in parallel under an AdaptivePacer that slows down when Instagram asks.

Rows reach comments.csv after every API page, so a crash or Ctrl+C loses nothing already fetched. Posts that fail
are retried in extra rounds; finished and unavailable posts are recorded, so a rerun skips them.
"""

from collections import deque
from dataclasses import dataclass, field
import time
import urllib.parse

from collectors.common.logs import log_exception
from collectors.common.pacing import AdaptivePacer
from collectors.common.state import utc_now
from collectors.common.store import RowBuffer
from collectors.common.textutil import format_duration, is_mention_only, one_line, to_int, unix_to_utc
from collectors.instagram import api
from collectors.instagram.api import InstagramBlockedError
from collectors.instagram.posts import media_id_of, shows_no_comments

# comments.csv columns. The first 12 are the original collector's, in its order; new columns come after them.
COMMENT_FIELDS = [
    'post_shortcode', 'post_id', 'comment_id', 'parent_comment_id', 'username', 'user_id', 'is_verified',
    'date_utc', 'timestamp_unix', 'likes', 'reply_count', 'text',
    'post_url', 'comment_url', 'depth', 'collected_at_utc',
]
COMMENT_TEXT_FIELDS = ('username', 'text')

POST_URL = 'https://www.instagram.com/p/{}/'
PARALLEL_POSTS = 2     # posts whose comment pages are requested together (the pacer lowers it on rate limits)
RETRY_ROUNDS = 2       # extra rounds for posts whose comments failed
RETRY_DELAY_SECONDS = 60   # wait before retry round 1; round N waits N times this
MAX_ERRORS = 4         # failed requests in a row before a post is given up for this round
MAX_EMPTY_PAGES = 3    # pages in a row without a new comment before a post counts as finished
PROGRESS_EVERY = 10    # a progress line every this many pages of one post
SIGN_IN_RETRIES = 2    # sign-in checks per round of parallel fetching
REFETCH_GROWTH = (10, 0.10)  # a finished post is fetched again once it shows this many (and this share) more comments
MAX_REPLY_REQUESTS_PER_POST = 5


def should_refetch(post, details):
    """A finished post is worth fetching again when it now shows clearly more comments than when it finished."""
    if not details or details.get('status') != 'done':
        return False
    before = to_int(details.get('post_shows'))
    if before <= 0:
        return False
    now = to_int(post.get('comments'))
    minimum, share = REFETCH_GROWTH
    return now - before >= max(minimum, before * share)



def comment_row(comment, shortcode, media_id, parent_id='', collected_at=''):
    """One comments.csv row from a comment (or reply) object of Instagram's API."""
    user = comment.get('user') if isinstance(comment.get('user'), dict) else {}
    timestamp, date = unix_to_utc(comment.get('created_at') or comment.get('created_at_utc'))
    comment_id = str(comment.get('pk') or comment.get('id') or '')
    parent = str(comment.get('parent_comment_id') or parent_id or '')
    post_url = POST_URL.format(shortcode)
    comment_url = ''
    if comment_id:
        comment_url = f'{post_url}c/{parent}/r/{comment_id}/' if parent else f'{post_url}c/{comment_id}/'
    return {
        'post_shortcode': shortcode, 'post_id': media_id, 'comment_id': comment_id, 'parent_comment_id': parent,
        'username': user.get('username') or '', 'user_id': str(user.get('pk') or user.get('pk_id') or user.get('id') or ''),
        'is_verified': bool(user.get('is_verified', False)), 'date_utc': date, 'timestamp_unix': timestamp,
        'likes': max(0, to_int(comment.get('comment_like_count'))), 'reply_count': max(0, to_int(comment.get('child_comment_count'))),
        'text': one_line(comment.get('text')), 'post_url': post_url, 'comment_url': comment_url,
        'depth': 2 if parent else 1, 'collected_at_utc': collected_at,
    }


def next_page_query(data, used_cursors, keys=(('next_min_id', 'min_id'), ('next_max_id', 'max_id'))):
    """The query string for the next page of comments, or None when there is none (or the cursor repeats)."""
    for key, param in keys:
        cursor = data.get(key)
        if cursor:
            if cursor in used_cursors:
                return None
            used_cursors.add(cursor)
            return f'{param}={urllib.parse.quote(str(cursor))}'
    return None


def CommentBuffer(shortcode, limit, save, window=None):
    """One post's comments while they are fetched (collectors.common.store.RowBuffer): de-duplicated by
    comment_id, capped at `limit` (0: no cap), handed to `save(rows) -> bool` after every page. With a date
    `window` (collectors.common.window.TimeWindow), comments posted outside it are left out."""
    keep = (lambda row: window.contains(row.get('timestamp_unix'))) if window is not None and window.limited else None
    return RowBuffer(shortcode, limit, save, id_field='comment_id', progress_every=PROGRESS_EVERY, keep=keep)


class CommentStream:
    """One post's place in its top-level comment pages, so several posts can be paged in parallel."""

    def __init__(self, post, label, buffer, *, collect_replies=False, max_reply_requests=MAX_REPLY_REQUESTS_PER_POST):
        self.post = post
        self.code = post['shortcode']
        self.label = label
        self.buffer = buffer
        self.media_id = media_id_of(post)
        self.query = ''
        self.used_cursors = set()
        self.errors = 0
        self.empty_pages = 0
        self.saved = 0
        self.started = None
        self.collect_replies = collect_replies
        self.max_reply_requests = max(0, max_reply_requests)
        self.reply_requests = 0
        self.reply_queue = deque()   # (parent_comment_id, next_query, used_cursors)
        self.current_reply = None

    def url(self):
        if self.current_reply is not None:
            parent_id, query, _ = self.current_reply
            return api.replies_url(self.media_id, parent_id, query)
        return api.comments_url(self.media_id, self.query)

    def advance(self, data, collected_at=''):
        """Take in one page. Returns True when the post is finished."""
        self.errors = 0
        if data.get('comments_disabled'):
            return True
        is_reply_page = self.current_reply is not None
        parent_id = self.current_reply[0] if is_reply_page else ''
        items = (data.get('child_comments') or data.get('comments') or []) if is_reply_page else (data.get('comments') or [])
        added, left_out, filtered = 0, self.buffer.left_out, 0
        for comment in items:
            row = comment_row(comment, self.code, self.media_id, parent_id=parent_id, collected_at=collected_at)
            if is_mention_only(row.get('text')):
                filtered += 1
                continue
            if self.buffer.add(row):
                added += 1
                if (self.collect_replies and not is_reply_page and row['comment_id'] and row['reply_count'] > 0
                        and self.reply_requests + len(self.reply_queue) < self.max_reply_requests):
                    self.reply_queue.append((row['comment_id'], '', set()))
            elif self.buffer.full:
                break
        added += (self.buffer.left_out - left_out) + filtered
        self.buffer.page_done()
        if self.buffer.full:
            return True
        if is_reply_page:
            _, _, used = self.current_reply
            reply_query = next_page_query(data, used, keys=(('next_max_id', 'max_id'), ('next_min_id', 'min_id')))
            if reply_query and self.reply_requests < self.max_reply_requests:
                self.current_reply = (parent_id, reply_query, used)
                self.reply_requests += 1
                return False
            self.current_reply = None
        else:
            # A page can come back empty while later pages still hold comments (Instagram filters some), so only
            # several empty pages in a row end the post. A repeated cursor ends it at once.
            self.empty_pages = 0 if added else self.empty_pages + 1
            query = next_page_query(data, self.used_cursors)
            if query is not None and self.empty_pages < MAX_EMPTY_PAGES:
                self.query = query
                return False
            self.query = None
        if self.reply_queue and self.reply_requests < self.max_reply_requests:
            next_parent, next_query, used = self.reply_queue.popleft()
            self.current_reply = (next_parent, next_query, used)
            self.reply_requests += 1
            return False
        return self.query is None and self.current_reply is None


@dataclass
class FetchReport:
    planned: int = 0                 # posts that needed comments when the fetch started
    already_done: int = 0
    zero_comments: int = 0           # skipped: the post shows 0 comments
    finished: list = field(default_factory=list)
    unavailable: list = field(default_factory=list)
    incomplete: list = field(default_factory=list)
    new_comments: int = 0
    requests: int = 0
    seconds: float = 0.0


class CommentFetcher:
    """Fetches the top-level comments of many posts. `limit` is the only setting a run chooses; parallel posts,
    retry rounds and their delay are fixed (the keyword arguments exist for tests).

    Two ways in, one report for the whole run:
        fetch_now(posts)   the comments of posts the search just found, right away and in one round, so comments
                           arrive from the first scroll on (the search goes on afterwards)
        fetch(posts)       the closing pass over every post: whatever is not finished yet gets fetched, with retry
                           rounds; posts handled during the search are left alone"""

    def __init__(self, client, store, progress, log, *, limit=0, workers=PARALLEL_POSTS, retries=RETRY_ROUNDS,
                 retry_delay=RETRY_DELAY_SECONDS, pacer=None, window=None, collect_replies=False,
                 max_reply_requests=MAX_REPLY_REQUESTS_PER_POST):
        self.client = client
        self.store = store
        self.progress = progress
        self.log = log
        self.limit = max(0, limit)
        self.window = window          # comments posted outside it are left out (None: every date)
        self.collect_replies = collect_replies
        self.max_reply_requests = max_reply_requests
        self.workers = max(1, workers)
        self.retries = max(0, retries)
        self.retry_delay = max(0, retry_delay)
        self.pacer = pacer or AdaptivePacer(self.workers)
        self.report = FetchReport()
        self.quiet = False            # True between scrolls: progress reports comment totals only, no stage
        self._pass_done = self._pass_total = 0
        self._state_warned = False
        self._started = time.monotonic()
        self._saved_at_start = store.total
        self._requests_at_start = client.requests if client is not None else 0

    def _handled_this_run(self, shortcode):
        return shortcode in self.report.finished or shortcode in self.report.unavailable

    def _needs_fetch(self, post):
        code = post['shortcode']
        if not self.store.is_finished(code):
            return True
        return should_refetch(post, self.store.details(code))

    # ------------------------------------------------------------------ right after the search found them
    def fetch_now(self, posts):
        """The comments of posts the search just found, at once and in one round (no retry rounds: a post that does
        not finish is left for fetch() at the end of the run). Returns how many posts finished."""
        pending = [post for post in posts if not self._handled_this_run(post['shortcode'])
                   and self._needs_fetch(post) and not shows_no_comments(post)]
        if not pending:
            return 0
        self.quiet = True
        try:
            failed = self._run_parallel(pending, '[now] ')
        finally:
            self.quiet = False
            self._update_totals()
        return len(pending) - len(failed)

    # ------------------------------------------------------------------ the closing pass
    def fetch(self, posts):
        report = self.report
        pending = []
        for post in posts:
            if self._handled_this_run(post['shortcode']):
                continue
            if self.store.is_finished(post['shortcode']) and not should_refetch(post, self.store.details(post['shortcode'])):
                report.already_done += 1
            elif shows_no_comments(post):
                report.zero_comments += 1
            else:
                pending.append(post)
        report.planned += len(pending)
        handled_now = len(report.finished) + len(report.unavailable)
        if not pending:
            self.log.info(f'No comments left to fetch: {handled_now} posts handled during the search, '
                          f'{report.already_done} finished in an earlier run, {report.zero_comments} show 0 comments.')
            self._update_totals()
            return report
        expected = sum(min(to_int(post.get('comments')), self.limit) if self.limit else to_int(post.get('comments'))
                       for post in pending)
        self.log.info(f'Fetching comments for {len(pending)} posts: about {expected:,} comments expected (limit '
                      f'{self.limit or "none"} per post, top-level comments only, up to {self.pacer.workers} posts '
                      f'in parallel). {handled_now} handled during the search, {report.already_done} already done, '
                      f'{report.zero_comments} show 0 comments and are skipped.')
        self._pass_done, self._pass_total = 0, len(pending)
        self.progress.stage('comments', total=len(pending))

        try:
            for round_no in range(self.retries + 1):
                if round_no:
                    self.progress.wait(self.retry_delay * round_no,
                                       f'Comment retry {round_no}/{self.retries}: {len(pending)} posts failed.')
                prefix = f'[retry {round_no}] ' if round_no else ''
                pending = self._run_parallel(pending, prefix)
                if not pending:
                    break
        finally:
            if self._state_warned and not self.store.save_state():
                self.log.error(f'{self.store.state.path.name} still cannot be written: a rerun fetches this run\'s '
                               'finished posts again (their comments are not saved twice).')
            report.incomplete = [post['shortcode'] for post in pending]
            self._update_totals()

        self.log.info(f'Comment fetch finished: {report.new_comments:,} new comments in {format_duration(report.seconds)} '
                      f'({report.new_comments / report.seconds * 60:,.0f} per minute, {report.requests:,} requests).')
        if pending:
            self.log.warning(f'Comments are still incomplete for {len(pending)} posts after {self.retries} retries: '
                             f'{", ".join(report.incomplete)}. Run again on the same folder to finish them.')
        return report

    def _report_progress(self):
        if self.quiet:   # between scrolls the search owns the stage; only the comment total moves
            self.progress.update(items=self.store.total)
        else:
            self.progress.update(done=self._pass_done, total=self._pass_total, items=self.store.total)

    def _update_totals(self):
        report = self.report
        report.seconds = max(1.0, time.monotonic() - self._started)
        report.new_comments = self.store.total - self._saved_at_start
        report.requests = (self.client.requests if self.client is not None else 0) - self._requests_at_start

    def _buffer(self, post, counter):
        """A CommentBuffer whose rows are appended to comments.csv; counter.saved counts the new ones."""
        def save(rows):
            written = self.store.save(rows)
            if written is None:
                return False
            counter.saved += written
            return True
        return CommentBuffer(post['shortcode'], self.limit, save, self.window)

    def _close(self, post, label, buffer, saved, started, complete):
        """Log a post's result and record it when finished. Returns True when the post is finished."""
        code = post['shortcode']
        if not buffer.all_saved:
            complete = False   # rows that could not be written: fetch the post again so none are missing
        status = 'done' if complete else 'INCOMPLETE'
        (self.log.info if complete else self.log.warning)(
            f'{label} {code}: {len(buffer.rows):,} comments captured, {saved:,} new (post shows '
            f'{to_int(post.get("comments")):,}) [{status}] in {format_duration(time.monotonic() - (started or time.monotonic()))}')
        if complete:
            self._state_saved(self.store.mark_done(code, captured=len(buffer.rows), post_shows=to_int(post.get('comments'))))
            self.report.finished.append(code)
            self._pass_done += 1
        self._report_progress()
        return complete

    def _unavailable(self, post, reason):
        self.log.warning(f'{post["shortcode"]}: comments unavailable ({reason}); not retried.')
        self._state_saved(self.store.mark_unavailable(post['shortcode'], reason))
        self.report.unavailable.append(post['shortcode'])
        self._pass_done += 1
        self._report_progress()

    def _state_saved(self, ok):
        if not ok and not self._state_warned:
            self._state_warned = True
            self.log.warning(f'Could not write {self.store.state.path.name} (locked by OneDrive or antivirus?). '
                             'Finished posts are remembered for this run and saved again at the end.')

    # ------------------------------------------------------------------ reply-count mode: posts in parallel
    def _run_parallel(self, posts, prefix):
        """Pages up to pacer.workers posts at once: each batch sends one request per active post, then pauses.
        A finished post's slot is refilled at once. Returns the posts that could not be finished."""
        queue = deque()
        for index, post in enumerate(posts, 1):
            stream = CommentStream(post, f'{prefix}[{index}/{len(posts)}]', None,
                                   collect_replies=self.collect_replies,
                                   max_reply_requests=self.max_reply_requests)
            stream.buffer = self._buffer(post, stream)
            queue.append(stream)
        active, failed = [], []
        sign_ins = 0

        def close(stream, complete):
            if not self._close(stream.post, stream.label, stream.buffer, stream.saved, stream.started, complete):
                failed.append(stream.post)

        while queue or active:
            self.progress.check_stop()
            while len(active) > self.pacer.workers:      # after a slow-down, extra streams wait in line
                queue.appendleft(active.pop())
            while queue and len(active) < self.pacer.workers:
                stream = queue.popleft()
                if not stream.media_id:
                    self._unavailable(stream.post, 'no media id')
                    continue
                if stream.started is None:
                    stream.started = time.monotonic()
                    self.log.debug(f'{stream.label} {stream.code}: fetching comments (post shows '
                                   f'{to_int(stream.post.get("comments")):,})')
                active.append(stream)
            if not active:
                continue

            urls = [stream.url() for stream in active]
            answers = self.client.get_many(urls)
            collected_at = utc_now()
            kinds, still_active = [], []
            for stream, url, answer in zip(active, urls, answers):
                kind, message = api.classify(answer)
                kinds.append(kind)
                self.client.log_answer(url, answer, kind, message)
                if kind == api.OK:
                    try:
                        finished = stream.advance(answer['data'], collected_at)
                    except (AttributeError, KeyError, TypeError, ValueError) as error:   # an unexpected page shape
                        log_exception(self.log, f'{stream.label} {stream.code}: could not read a comment page: {error}')
                        close(stream, False)
                        continue
                    if stream.buffer.pages % PROGRESS_EVERY == 0 and not finished:
                        self.log.info(f'... {stream.code}: {len(stream.buffer.rows):,} comments so far '
                                      f'({stream.buffer.pages} requests)')
                    if finished:
                        close(stream, True)
                    else:
                        still_active.append(stream)
                elif kind == api.BLOCKED:
                    raise InstagramBlockedError(message)
                elif kind == api.GONE and not stream.query:
                    if stream.current_reply is not None:
                        # A deleted/hidden reply thread shouldn't fail the whole post; move to next reply/finish.
                        stream.current_reply = None
                        if stream.reply_queue and stream.reply_requests < stream.max_reply_requests:
                            next_parent, next_query, used = stream.reply_queue.popleft()
                            stream.current_reply = (next_parent, next_query, used)
                            stream.reply_requests += 1
                            still_active.append(stream)
                        else:
                            close(stream, True)
                        continue
                    # 400/404 on the first page: the post is deleted or not visible. Never retried.
                    self._unavailable(stream.post, f'HTTP {answer.get("status")}{": " + message if message else ""}')
                elif kind == api.GONE:
                    # On a later page it is the cursor that failed (expired), not the post: retry it later.
                    self.log.warning(f'{stream.label} {stream.code}: Instagram refused the next comment page '
                                     f'(HTTP {answer.get("status")}); the post is fetched again later.')
                    close(stream, False)
                else:
                    stream.errors += 1
                    if stream.errors >= MAX_ERRORS:
                        self.log.error(f'{stream.label} {stream.code}: {stream.errors} failed requests in a row '
                                       f'({message or kind}).')
                        close(stream, False)
                    else:
                        still_active.append(stream)
            active = still_active
            self._report_progress()   # comments saved so far, after every batch (not only when a post ends)

            if api.LOGIN in kinds and sign_ins < SIGN_IN_RETRIES:
                sign_ins += 1
                self.client.sign_in_again()
            if api.RATE_LIMITED in kinds:
                seconds = self.pacer.rate_limited()
                self.progress.wait(seconds, f'Instagram is rate-limiting requests (hit #{self.pacer.rate_hits}). '
                                            f'Slowing down to {self.pacer.workers} parallel posts, pauses '
                                            f'x{self.pacer.factor:.1f}.')
                continue
            if api.ERROR in kinds or api.LOGIN in kinds:
                if active or queue:
                    worst = max((stream.errors for stream in active), default=1)
                    self.progress.wait(15 * max(1, worst), f'{len(kinds) - kinds.count(api.OK)} of {len(kinds)} '
                                                           'comment requests failed.')
            elif api.OK in kinds and self.pacer.success():
                self.log.info(f'No rate limits lately: back up to {self.pacer.workers} parallel posts.')
            if active or queue:
                self.progress.pause(self.pacer.pause_seconds())
        return failed
