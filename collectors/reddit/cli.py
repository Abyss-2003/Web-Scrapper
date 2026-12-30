"""Command line and the flow of one run:

    browser on old.reddit.com -> search the topic (unless --comments-only) -> save posts.csv -> fetch comments
    -> summary -> exit

Exit codes (collectors.common.runtime.ExitCode): 0 done (also when Reddit has no posts for the topic: its search is
exact, so trying again would not help), 1 failed, 2 bad arguments, 3 partial (some posts' comments or a search
order unfinished: run again on the same folder), 4 needs a person, 130 Ctrl+C.
"""

import argparse
from datetime import datetime
import logging
import os
from pathlib import Path
import time

from playwright.sync_api import sync_playwright

from collectors.common.accounts import AccountsError, adopt_legacy_session, credentials
from collectors.common.csvio import FileLockedError
from collectors.common.env import load_dotenv
from collectors.common.logs import log_exception, setup_logging
from collectors.common.runtime import ExitCode, Progress, StopRequested
from collectors.common.state import utc_now
from collectors.common.textutil import folder_name, format_duration, mask_identity
from collectors.common.window import add_window_arguments, resolve_window
from collectors.reddit.api import ApiClient, RedditBlockedError
from collectors.reddit.comments import CommentFetcher
from collectors.reddit.posts import by_comments, merge_post
from collectors.reddit.search import PostSearch
from collectors.reddit.session import LoginError, close_browser, open_browser
from collectors.reddit.settings import (BROWSER_CHANNELS, TIME_FILTERS, Settings, default_auth_file, parse_sorts,
                                        search_queries)
from collectors.reddit.store import CommentStore, PostsFile

LOGGER_NAME = 'collectors.reddit'


def build_parser():
    parser = argparse.ArgumentParser(
        prog='python -m collectors.reddit', allow_abbrev=False,   # '--to' must never silently mean '--topic'
        description='Collect the Reddit posts for one topic and every comment on them (replies included). Run it '
                    'from the project folder. A rerun on the same --output-dir continues where the last '
                    'run stopped.')
    parser.add_argument('--topic', '-t', default=os.environ.get('PIPELINE_TOPIC', ''),
                        help='what to search for; several words are searched as an exact phrase and as plain words')
    parser.add_argument('--output-dir', '-o', help='folder for posts.csv and comments.csv (default: output/reddit/<topic>)')
    parser.add_argument('--pages', '-p', type=int, default=3,
                        help='search result pages per sort order, 100 posts each (default 3; Reddit lists at most 10)')
    parser.add_argument('--comments-limit', type=int, default=0,
                        help="stop collecting a post's comments at this many (default 0: all of them, replies included)")
    parser.add_argument('--sort', default='new',
                        help='search order(s), comma-separated: new, relevance, top, comments, hot (default new)')
    parser.add_argument('--time', dest='time_filter', choices=TIME_FILTERS, default='auto',
                        help="Reddit's time window for the search (default auto: the smallest one covering the dates)")
    add_window_arguments(parser)
    parser.add_argument('--keep-noise', action='store_true',
                        help='keep [deleted]/[removed] comments and AutoModerator/bot rows')
    parser.add_argument('--no-comments', action='store_true', help='posts only (much faster)')
    parser.add_argument('--comments-only', action='store_true',
                        help='skip the search: fetch comments for the posts already in posts.csv')
    parser.add_argument('--login-only', action='store_true', help='sign in, save the session and exit')
    parser.add_argument('--auth-file', type=Path,
                        help='saved session file (default: REDDIT_AUTH_FILE, or auth\\reddit_auth.json next to accounts.json)')
    parser.add_argument('--browser', dest='browser_channel', choices=BROWSER_CHANNELS,
                        default=os.environ.get('REDDIT_BROWSER_CHANNEL') or 'chrome',
                        help="installed Chrome (default), Edge, or Playwright's own Chromium")
    parser.add_argument('--log-file', type=Path, help='debug log (default: <output-dir>/logs/reddit_<date>_<time>.log)')
    return parser


def default_output_dir(topic):
    return Path('output') / 'reddit' / folder_name(topic)


def settings_from_args(args):
    """Settings from parsed arguments, accounts.json and the environment. ValueError for unusable dates or an
    unusable accounts.json."""
    topic = ' '.join((args.topic or '').split())
    output_dir = args.output_dir or os.environ.get('PIPELINE_OUTPUT_DIR') or default_output_dir(topic)
    account = credentials('reddit')
    return Settings(
        topic=topic, output_dir=Path(output_dir), pages=args.pages, comments_limit=args.comments_limit,
        sorts=parse_sorts(args.sort), time_filter=args.time_filter,
        window=resolve_window(args.date_from, args.date_to, args.days),
        collect_comments=not args.no_comments,
        filter_noise=not getattr(args, 'keep_noise', False),
        comments_only=args.comments_only,
        login_only=args.login_only, auth_file=args.auth_file or default_auth_file(),
        browser_channel=args.browser_channel, log_file=args.log_file,
        username=account['username'], password=account['password'])


def main(argv=None):
    load_dotenv()
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        settings = settings_from_args(args)
    except (AccountsError, ValueError) as error:
        parser.error(str(error))
    problems = settings.problems()
    if problems:
        parser.error(' '.join(problems))
    return Run(settings).execute()


class Run:
    """One collector run. `browser_factory` replaces Playwright in tests."""

    def __init__(self, settings, browser_factory=sync_playwright):
        self.settings = settings
        self.browser_factory = browser_factory
        self.log_file = settings.log_file
        if self.log_file is None and not settings.login_only:
            self.log_file = settings.output_dir / 'logs' / f'reddit_{datetime.now():%Y%m%d_%H%M%S}.log'
        # The password is masked word for word in every log line (the username is only ever logged masked).
        self.log = setup_logging(LOGGER_NAME, self.log_file, secrets=(settings.password,))
        self.progress = Progress(self.log)
        self.started = time.monotonic()

    def execute(self):
        settings, log = self.settings, self.log
        if settings.login_only:
            log.info('Reddit collector: signing in only.')
        else:
            log.info(f"Reddit collector | topic '{settings.topic}' | output '{settings.output_dir}'")
            log.info(f'Options: {settings.pages} search pages per order ({", ".join(settings.sorts)}; time {settings.search_time_filter()}; '
                     f'posts from {settings.window_label}) | comments: {settings.comment_mode_label} (replies included)')
        log.info('Sign-in: saved session; when it is missing or expired, ' +
                 (f'automatic as {mask_identity(settings.username)}' if settings.username else 'by hand in the browser window'))
        code = ExitCode.FAILED
        try:
            code = self._collect()
        except (RedditBlockedError, LoginError) as error:
            log.error(f'Collection stopped: {error}')
            code = ExitCode.NEEDS_HUMAN
        except StopRequested:
            log.warning('Stopped because the pipeline asked; everything collected so far is saved.')
            code = ExitCode.SUCCESS
        except KeyboardInterrupt:
            log.warning('Interrupted (Ctrl+C). Run the same command again to continue where this run stopped.')
            code = ExitCode.INTERRUPTED
        except FileLockedError as error:
            log.error(f'Collection stopped: PermissionError: {error} (close it in Excel; the next attempt continues)')
        except Exception as error:
            log_exception(log, f'Collection stopped by an unexpected error: {type(error).__name__}: {error}')
            self.progress.error(error, fatal=True)
        finally:
            log.info(f'Run ended after {format_duration(time.monotonic() - self.started)} (exit code {int(code)}).'
                     + (f' Debug log: {self.log_file}' if self.log_file else ''))
            for handler in list(log.handlers):
                handler.flush()
                if isinstance(handler, logging.FileHandler):
                    log.removeHandler(handler)
                    handler.close()
        return int(code)

    def _collect(self):
        settings, log = self.settings, self.log
        posts_file = store = None
        saved_posts = {}
        if not settings.login_only:
            settings.output_dir.mkdir(parents=True, exist_ok=True)
            posts_file = PostsFile(settings.output_dir)
            saved_posts = posts_file.load()
            if saved_posts:
                log.info(f'Continuing an earlier run: {len(saved_posts)} posts already in {posts_file.path}.')
            if settings.comments_only and not saved_posts:
                log.error(f'--comments-only needs the posts.csv of an earlier run in {settings.output_dir}; there is none.')
                return ExitCode.FAILED
            if settings.collect_comments:
                store = CommentStore(settings.output_dir)
                if store.state.recovered:
                    log.warning(f'comments_state.json was unreadable; it was moved to {store.state.recovered.name} '
                                'and finished posts are fetched again (saved comments are not duplicated).')

        adopt_legacy_session('reddit', settings.auth_file, log)
        with self.browser_factory() as playwright:
            opened = open_browser(playwright, settings, self.progress, log)
            try:
                if settings.login_only:
                    if opened.session.save():
                        log.info(f'Signed in. The session is saved in {settings.auth_file} (keep that file private).')
                        return ExitCode.SUCCESS
                    log.error('Reddit sign-in did not leave a session to save.')
                    return ExitCode.NEEDS_HUMAN
                return self._collect_with(opened, posts_file, store, saved_posts)
            finally:
                try:
                    close_browser(opened, log)
                except Exception as error:   # never hide the reason the run is ending
                    log.debug(f'Closing the browser failed: {error}')
                self.progress.use_sleep(None)

    def _collect_with(self, opened, posts_file, store, posts):
        settings, log = self.settings, self.log
        client = ApiClient(opened.page, opened.session, self.progress, log)
        fetcher = (CommentFetcher(client, store, self.progress, log, limit=settings.comments_limit,
                                  window=settings.window) if settings.collect_comments else None)
        if fetcher is not None:
            fetcher.filter_noise = settings.filter_noise
        searched = None
        try:
            if not settings.comments_only:
                def on_posts(found):
                    # A result page's new posts: saved, and their comments fetched at once; then the next page.
                    self._add_found_posts(posts, {post['post_id']: post for post in found}, posts_file)
                    if fetcher:
                        fetcher.fetch_now([posts[post['post_id']] for post in found])

                # Each page's posts were saved as they came (and a post found again was merged into its record);
                # posts.csv is written once more at the end with the numbers the comment pages refreshed.
                searched = PostSearch(client, settings, self.progress, log, on_posts=on_posts).run(settings.topic)
                if not posts:
                    if searched.failed:
                        log.error(f"Reddit search failed for '{settings.topic}': {'; '.join(searched.failed)}")
                        return ExitCode.FAILED
                    tried = ' and '.join(search_queries(settings.topic))
                    log.warning(f"Reddit search found no posts for '{settings.topic}' (searched {tried}"
                                + (f'; {searched.outside_window} were outside the dates' if searched.outside_window else '')
                                + '). Nothing to collect.')
                    self._summary(posts, searched, None, store)
                    return ExitCode.SUCCESS
            search_partial = searched is not None and not searched.complete
            if not fetcher:
                self._summary(posts, searched, None, store)
                return ExitCode.PARTIAL if search_partial else ExitCode.SUCCESS
            # The closing pass: posts whose comments failed during the search, posts of an earlier run on this
            # folder, and finished threads that grew a lot since.
            # Posts of an earlier run on this folder may come from other dates. With dates given, only those in
            # the window get comments; with the rolling default, earlier runs' posts still get their unfinished ones.
            report = fetcher.fetch(by_comments([post for post in posts.values() if not settings.window.explicit
                                                or settings.window.contains(post.get('created_unix'))]))
        finally:
            if posts:
                self._save_posts(posts, posts_file)   # the comment pages refreshed the posts' numbers
        self._summary(posts, searched, report, store)
        return ExitCode.PARTIAL if report.incomplete or search_partial else ExitCode.SUCCESS

    def _add_found_posts(self, posts, found, posts_file):
        if not found:
            return
        now, new = utc_now(), 0
        for post_id, post in found.items():
            post['collected_at_utc'] = post['collected_at_utc'] or now
            if post_id in posts:
                if posts[post_id] is not post:
                    merge_post(posts[post_id], post)
            else:
                posts[post_id] = post
                new += 1
        posts_file.save(posts)
        self.log.info(f'Saved {len(posts)} posts ({new} new) to {posts_file.path}')

    def _save_posts(self, posts, posts_file):
        try:
            posts_file.save(posts)
        except FileLockedError as error:
            self.log.warning(f'posts.csv could not be updated with the latest numbers ({error}); its posts are all there.')

    def _summary(self, posts, searched, report, store):
        parts = [f"Topic summary: '{self.settings.topic}'", f'{len(posts)} posts'
                 + (f' (searched as {searched.query}, {searched.pages} pages)' if searched else '')]
        if report is not None:
            parts.append(f'{report.new_comments:,} new comments, {store.total:,} in comments.csv')
            parts.append(f'comments finished for {len(report.finished) + report.already_done} posts, '
                         f'{len(report.unavailable)} unavailable, {len(report.incomplete)} incomplete, '
                         f'{report.zero_comments} show none'
                         + (f', {len(report.restricted)} hidden from this session (sign in to include them)'
                            if report.restricted else ''))
        if searched is not None and searched.failed:
            parts.append(f'search incomplete ({"; ".join(searched.failed)})')
        parts.append(format_duration(time.monotonic() - self.started))
        self.log.info(' | '.join(parts))
