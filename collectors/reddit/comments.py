"""Comments: rows for comments.csv, the walk through Reddit's comment tree, and the fetcher that loads every
comment of many posts.

A post's page on old.reddit.com shows up to 500 comments, replies included, plus two kinds of stubs for the rest:
"load more comments" (clicked in the page before it is read, until `limit` comments show; 0: no limit) and
"continue this thread" (a reply chain too deep for the page, opened as that comment's own page). A stub that will
not load leaves the post unfinished, so it is tried again later.

Rows reach comments.csv after every page, so a crash, a stop or Ctrl+C loses nothing already fetched. Posts
that fail get one more round later; finished and unavailable posts are recorded, so a rerun skips them, unless a
finished post has gathered many new comments since (then it is fetched again; saved comments are not repeated).
"""

from collections import deque
from dataclasses import dataclass, field
import json
import re
import time

from collectors.common.logs import log_exception
from collectors.common.state import utc_now
from collectors.common.store import RowBuffer
from collectors.common.textutil import format_duration, to_int, unix_to_utc
from collectors.reddit import api
from collectors.reddit.posts import clean_text, merge_post, permalink_url, post_from_listing

# comments.csv columns. The first 2 are the original collector's, in its order; new columns come after them.
COMMENT_FIELDS = [
    'post_url', 'comment',
    'comment_id', 'parent_comment_id', 'post_id', 'subreddit', 'author', 'created_at', 'created_unix', 'score',
    'depth', 'is_submitter', 'distinguished', 'stickied', 'edited_at', 'comment_url', 'media', 'collected_at_utc',
]
COMMENT_TEXT_FIELDS = ('comment', 'author')
COMMENT_ID = re.compile(r'^[a-z0-9]{1,20}$')   # base-36; comment ids are 13 characters now (seen live), and growing

RETRY_ROUNDS = 1             # extra rounds for posts whose comments failed
RETRY_DELAY_SECONDS = 60     # wait before retry round 1; round N waits N times this
PROGRESS_EVERY = 10          # a progress line every this many requests of one post
REFETCH_GROWTH = (10, 0.10)  # a finished post is fetched again once it shows this many (and this share) more comments
NOISE_BODIES = frozenset(('[deleted]', '[removed]'))
NOISE_AUTHORS = frozenset(('automoderator', 'remindmebot', 'savevideo', 'savevideobot'))


def comment_row(data, post, depth=0, collected_at=''):
    """One comments.csv row from a comment object of Reddit's JSON; `depth` is Reddit's (0 = top level), the row's
    is one more (1 = a comment on the post, 2 = a reply to it), like the other platforms' rows."""
    comment_id = str(data.get('id') or '').strip().lower()
    parent = str(data.get('parent_id') or '')
    created, created_at = unix_to_utc(data.get('created_utc'))
    edited = data.get('edited')
    edited_at = unix_to_utc(edited)[1] if edited and not isinstance(edited, bool) else ''
    post_url = post.get('post_url') or f'{api.WEB_URL}/comments/{post["post_id"]}/'
    subreddit = post.get('subreddit') or (f'r/{data["subreddit"]}' if data.get('subreddit') else '')
    score = data.get('score')   # None: hidden ("[score hidden]" on new and stickied comments), so not 0
    media = [str(item) for item in data.get('media') or [] if item] if isinstance(data.get('media'), list) else []
    return {
        'post_url': post_url,
        'comment': clean_text(data.get('body')),
        'comment_id': comment_id,
        'parent_comment_id': parent[3:].lower() if parent.startswith('t1_') else '',
        'post_id': post['post_id'],
        'subreddit': subreddit,
        'author': str(data.get('author') or ''),
        'created_at': created_at,
        'created_unix': created,
        'score': '' if score in (None, '') else to_int(score),
        'depth': max(0, to_int(depth)) + 1,
        'is_submitter': bool(data.get('is_submitter')),
        'distinguished': str(data.get('distinguished') or ''),
        'stickied': bool(data.get('stickied')),
        'edited_at': edited_at,
        'comment_url': permalink_url(data.get('permalink'), f'{post_url.rstrip("/")}/{comment_id}/'),
        'media': json.dumps(media, ensure_ascii=False) if media else '',
        'collected_at_utc': collected_at,
    }


def walk(children, depths=None):
    """Everything in a list of Reddit "things" (a comment listing's children, or /api/morechildren's flat list):

        comments   [(comment data, depth)] depth-first, every reply after its parent
        more_ids   comment ids behind "load more comments"
        threads    comment ids whose deeper replies sit behind "continue this thread"

    `depths` ({comment id: depth}, shared across one post's requests) gives replies loaded later their true depth:
    a "continue this thread" page counts levels from its own first comment."""
    depths = {} if depths is None else depths
    comments, more_ids, threads = [], [], []
    stack = [(child, 0) for child in reversed(children or [])]
    while stack:
        child, level = stack.pop()
        if not isinstance(child, dict) or not isinstance(child.get('data'), dict):
            continue
        kind, data = child.get('kind'), child['data']
        if kind == 't1':
            comment_id = str(data.get('id') or '').strip().lower()
            parent = str(data.get('parent_id') or '')
            if parent.startswith('t1_') and parent[3:].lower() in depths:
                depth = depths[parent[3:].lower()] + 1
            elif parent.startswith('t3_'):
                depth = 0
            elif isinstance(data.get('depth'), int) and not isinstance(data.get('depth'), bool):
                depth = data['depth']
            else:
                depth = level
            if comment_id:
                depths.setdefault(comment_id, depth)
            comments.append((data, depth))
            replies = data.get('replies')
            if isinstance(replies, dict):
                kids = api.listing_children(replies)
                stack.extend((kid, depth + 1) for kid in reversed(kids))
        elif kind == 'more':
            ids = [str(item).strip().lower() for item in data.get('children') or [] if str(item).strip()]
            if ids:
                more_ids.extend(ids)
            else:
                parent = str(data.get('parent_id') or '')
                if parent.startswith('t1_'):
                    threads.append(parent[3:].lower())
    return comments, more_ids, threads


def should_refetch(post, details):
    """A finished post is worth fetching again when it now shows clearly more comments than when it finished."""
    if details.get('status') != 'done':
        return False
    before = to_int(details.get('post_shows'))
    now = to_int(post.get('num_comments'))
    minimum, share = REFETCH_GROWTH
    return now - before >= max(minimum, before * share)


@dataclass
class FetchReport:
    planned: int = 0                 # posts that needed comments when the fetch started
    already_done: int = 0
    refetched: int = 0               # finished earlier, fetched again because they gathered new comments
    zero_comments: int = 0           # skipped: the post shows 0 comments
    finished: list = field(default_factory=list)
    unavailable: list = field(default_factory=list)
    restricted: list = field(default_factory=list)   # hidden from this session (mature content): not recorded
    incomplete: list = field(default_factory=list)
    new_comments: int = 0
    requests: int = 0
    seconds: float = 0.0


class Counter:
    saved = 0


class CommentFetcher:
    """Loads the comments of many posts, one request at a time (the client paces and retries each request).

    Two ways in, one report for the whole run:
        fetch_now(posts)   the comments of posts the search just found, right away and once each, so comments arrive
                           from the first search page on (the search goes on afterwards)
        fetch(posts)       the closing pass over every post: whatever is not finished yet (failed earlier, posts of an
                           earlier run, threads that grew) gets fetched, with retry rounds
    `limit` is the only setting a run chooses; the retry round and its delay are fixed (keyword args for tests)."""

    def __init__(self, client, store, progress, log, *, limit=0, retries=RETRY_ROUNDS, retry_delay=RETRY_DELAY_SECONDS,
                 window=None, filter_noise=False):
        self.client = client
        self.store = store
        self.progress = progress
        self.log = log
        self.limit = max(0, limit)
        self.window = window          # comments posted outside it are left out (None: every date)
        self.filter_noise = filter_noise
        self.retries = max(0, retries)
        self.retry_delay = max(0, retry_delay)
        self.report = FetchReport()
        self.quiet = False            # True between search pages: progress reports comment totals only, no stage
        self.immediate = 0            # posts fetched right after the search found them
        self._pass_done = self._pass_total = 0
        self._state_warned = False
        self._started = time.monotonic()
        self._saved_at_start = store.total
        self._requests_at_start = client.requests

    # ------------------------------------------------------------------ what to do with a post
    def _handled_this_run(self, post_id):
        report = self.report
        return post_id in report.finished or post_id in report.unavailable or post_id in report.restricted

    def _plan(self, post):
        """'skip' (handled earlier in this run), 'done' (finished in an earlier run), 'zero' (shows no comments),
        'refetch' (finished, but has gathered many new comments) or 'fetch'."""
        post_id = post['post_id']
        if self._handled_this_run(post_id):
            return 'skip'
        if self.store.is_finished(post_id):
            return 'refetch' if should_refetch(post, self.store.details(post_id)) else 'done'
        return 'zero' if to_int(post.get('num_comments')) <= 0 else 'fetch'

    # ------------------------------------------------------------------ right after the search found them
    def fetch_now(self, posts):
        """The comments of posts the search just found, once each and at once. A post that does not finish is left
        for fetch() at the end of the run (its retry rounds). Returns how many posts finished."""
        self.quiet = True
        finished = 0
        for post in posts:
            self.progress.check_stop()
            plan = self._plan(post)
            if plan not in ('fetch', 'refetch'):
                continue
            if plan == 'refetch':
                self.report.refetched += 1
            self.immediate += 1
            finished += bool(self._fetch_post(post, f'[{self.immediate}]'))
        self._update_totals()
        return finished

    # ------------------------------------------------------------------ the closing pass
    def fetch(self, posts):
        report = self.report
        self.quiet = False
        pending = []
        for post in posts:
            plan = self._plan(post)
            if plan == 'done':
                report.already_done += 1
            elif plan == 'zero':
                report.zero_comments += 1
            elif plan in ('fetch', 'refetch'):
                report.refetched += plan == 'refetch'
                pending.append(post)
        report.planned += len(pending)
        handled_now = len(report.finished) + len(report.unavailable) + len(report.restricted)
        if not pending:
            self.log.info(f'No comments left to fetch: {handled_now} posts handled during the search, '
                          f'{report.already_done} finished in an earlier run, {report.zero_comments} show 0 comments.')
            self._update_totals()
            return report
        expected = sum(min(to_int(post.get('num_comments')), self.limit) if self.limit else to_int(post.get('num_comments'))
                       for post in pending)
        self.log.info(f'Fetching comments for {len(pending)} posts: about {expected:,} comments expected (limit '
                      f'{self.limit or "none"} per post, replies included). {handled_now} handled during the search, '
                      f'{report.already_done} finished earlier'
                      + (f', {report.refetched} fetched again for their new comments' if report.refetched else '')
                      + f', {report.zero_comments} show 0 comments and are skipped.')
        self._pass_done, self._pass_total = 0, len(pending)
        self.progress.stage('comments', total=len(pending))

        try:
            for round_no in range(self.retries + 1):
                if round_no:
                    self.progress.wait(self.retry_delay * round_no,
                                       f'Comment retry {round_no}/{self.retries}: {len(pending)} posts unfinished.')
                prefix = f'[retry {round_no}] ' if round_no else ''
                failed = []
                for index, post in enumerate(pending, 1):
                    self.progress.check_stop()
                    if not self._fetch_post(post, f'{prefix}[{index}/{len(pending)}]'):
                        failed.append(post)
                pending = failed
                if not pending:
                    break
        finally:
            if self._state_warned and not self.store.save_state():
                self.log.error(f'{self.store.state.path.name} still cannot be written: a rerun fetches this run\'s '
                               'finished posts again (their comments are not saved twice).')
            report.incomplete = [post['post_id'] for post in pending]
            self._update_totals()

        self.log.info(f'Comment fetch finished: {report.new_comments:,} new comments in {format_duration(report.seconds)} '
                      f'({report.new_comments / report.seconds * 60:,.0f} per minute, {report.requests:,} requests).')
        if pending:
            self.log.warning(f'Comments are still incomplete for {len(pending)} posts after {self.retries} retries: '
                             f'{", ".join(report.incomplete)}. Run again on the same folder to finish them.')
        return report

    # ------------------------------------------------------------------ one post
    def _fetch_post(self, post, label):
        """Every comment of one post, or as many as `limit` allows. Returns True when the post is finished
        (or unavailable), False when it should be tried again."""
        post_id = post['post_id']
        started = time.monotonic()
        counter = Counter()
        keep = ((lambda row: self.window.contains(row.get('created_unix')))
                if self.window is not None and self.window.limited else None)
        buffer = RowBuffer(post_id, self.limit, self._saver(counter), id_field='comment_id', progress_every=PROGRESS_EVERY,
                           keep=keep)
        depths = {}
        self.log.debug(f'{label} {post_id}: fetching comments (post shows {to_int(post.get("num_comments")):,})')

        kind, data, message = self.client.request(api.comments_url(post_id, post.get('post_url')),
                                                  what=f'comment page of {post_id}', expand_limit=self.limit)
        if kind == api.GONE:
            self._unavailable(post, message)
            return True
        if kind == api.RESTRICTED:
            # Hidden from this session only: skipped now, not recorded, so a signed-in run still collects it.
            self.log.warning(f'{label} {post_id}: comments hidden from this session ({message}); skipped for now.')
            self.report.restricted.append(post_id)
            self._pass_done += 1
            self._report_progress()
            return True
        if kind != api.OK:
            return self._close(post, label, buffer, counter, started, complete=False,
                               reason=f'the comment page could not be loaded: {message}')
        try:
            if not isinstance(data, list) or len(data) < 2:
                raise ValueError(f'expected [post, comments], got {type(data).__name__}')
            self._refresh_post(post, data[0])
            comments, more_ids, threads = walk(api.listing_children(data[1]), depths)
        except (AttributeError, KeyError, TypeError, ValueError) as error:   # an unexpected page shape
            log_exception(self.log, f'{label} {post_id}: could not read the comment page: {error}')
            return self._close(post, label, buffer, counter, started, complete=False)
        self._keep(buffer, comments, post)
        buffer.page_done()

        # "load more comments" was clicked in the page before it was read: stubs still there did not load.
        complete, failure = True, ''
        if more_ids:
            complete, failure = False, f'{len(more_ids)} comments behind "load more comments" did not load'
        deeper, asked = deque(threads), set()
        while deeper and not buffer.full:
            self.progress.check_stop()
            comment_id = deeper.popleft()
            if comment_id in asked:
                continue
            asked.add(comment_id)
            what = f'reply thread {comment_id} of {post_id}'
            kind, data, message = self.client.request(api.thread_url(post_id, comment_id), what=what,
                                                      expand_limit=self.limit)
            if kind in (api.GONE, api.RESTRICTED):
                continue          # those comments were deleted in the meantime, or are hidden from this session
            if kind != api.OK:
                complete, failure = False, f'{what} could not be loaded: {message}'
                break
            try:
                things = api.listing_children(data[1]) if isinstance(data, list) and len(data) > 1 else []
                comments, more_ids, threads = walk(things, depths)
            except (AttributeError, KeyError, TypeError, ValueError) as error:
                log_exception(self.log, f'{label} {post_id}: could not read {what}: {error}')
                complete = False
                break
            self._keep(buffer, comments, post)
            deeper.extend(threads)
            if more_ids:
                complete, failure = False, f'comments behind "load more comments" in {what} did not load'
            if buffer.page_done():
                self.log.info(f'... {post_id}: {len(buffer.rows):,} comments so far ({buffer.pages} pages)')
                self._report_progress()
        return self._close(post, label, buffer, counter, started, complete or buffer.full, reason=failure)

    def _keep(self, buffer, comments, post):
        collected_at = utc_now()
        for data, depth in comments:
            row = comment_row(data, post, depth, collected_at)
            if self.filter_noise:
                body = row['comment'].strip().casefold()
                author = row['author'].strip().casefold()
                if (not body and not row['media']) or body in NOISE_BODIES or author in NOISE_AUTHORS:
                    continue
            if COMMENT_ID.match(row['comment_id']):
                buffer.add(row)
            if buffer.full:
                break

    def _refresh_post(self, post, listing):
        """The comment page starts with the post itself: take Reddit's current numbers from it."""
        for child in api.listing_children(listing):
            fresh = post_from_listing(child)
            if fresh and fresh['post_id'] == post['post_id']:
                merge_post(post, {**fresh, 'search_query': '', 'collected_at_utc': ''})
                return

    def _saver(self, counter):
        def save(rows):
            written = self.store.save(rows)
            if written is None:
                return False
            counter.saved += written
            return True
        return save

    def _close(self, post, label, buffer, counter, started, complete, reason=''):
        """Log a post's result (one line, with the reason when unfinished) and record it when finished. Returns
        True when the post is finished."""
        post_id = post['post_id']
        if not buffer.all_saved:
            complete = False   # rows that could not be written: fetch the post again so none are missing
            reason = reason or 'comments.csv could not be written'
        status = 'done' if complete else 'INCOMPLETE'
        (self.log.info if complete else self.log.warning)(
            f'{label} {post_id}: {len(buffer.rows):,} comments captured, {counter.saved:,} new (post shows '
            f'{to_int(post.get("num_comments")):,}) [{status}] in {format_duration(time.monotonic() - started)}'
            + (f' ({reason})' if reason and not complete else ''))
        if complete:
            self._state_saved(self.store.mark_done(post_id, captured=len(buffer.rows),
                                                   post_shows=to_int(post.get('num_comments'))))
            self.report.finished.append(post_id)
            self._pass_done += 1
        self._report_progress()
        return complete

    def _unavailable(self, post, reason):
        self.log.warning(f'{post["post_id"]}: comments unavailable ({reason}); not retried.')
        self._state_saved(self.store.mark_unavailable(post['post_id'], reason))
        self.report.unavailable.append(post['post_id'])
        self._pass_done += 1
        self._report_progress()

    def _report_progress(self):
        if self.quiet:   # between search pages the search owns the stage; only the comment total moves
            self.progress.update(items=self.store.total)
        else:
            self.progress.update(done=self._pass_done, total=self._pass_total, items=self.store.total)

    def _update_totals(self):
        report = self.report
        report.seconds = max(1.0, time.monotonic() - self._started)
        report.new_comments = self.store.total - self._saved_at_start
        report.requests = self.client.requests - self._requests_at_start

    def _state_saved(self, ok):
        if not ok and not self._state_warned:
            self._state_warned = True
            self.log.warning(f'Could not write {self.store.state.path.name} (locked by OneDrive or antivirus?). '
                             'Finished posts are remembered for this run and saved again at the end.')

