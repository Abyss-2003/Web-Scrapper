"""Command line and the flow of one run:

    browser with the saved session -> Latest search, each new post's replies read right away in a second tab
    -> closing pass over unfinished threads -> posts.csv / comments.csv -> summary -> exit

Exit codes (collectors.common.runtime.ExitCode): 0 done (also when X has no posts for the topic), 1 failed,
2 bad arguments, 3 partial (some threads unfinished or the search stopped early: run again on the same folder),
4 needs a person (sign-in), 130 Ctrl+C.
"""

import argparse
from datetime import datetime
import logging
import os
from pathlib import Path
import time

from playwright.sync_api import Error as PlaywrightError, sync_playwright

from collectors.common.accounts import AccountsError, credentials
from collectors.common.browser import is_closed_error
from collectors.common.csvio import FileLockedError
from collectors.common.env import load_dotenv
from collectors.common.logs import log_exception, setup_logging
from collectors.common.runtime import ExitCode, Progress, StopRequested
from collectors.common.textutil import folder_name, format_duration, mask_identity
from collectors.common.window import add_window_arguments, resolve_window
from collectors.x.comments import CommentFetcher, SessionEnded
from collectors.x.search import LatestSearch, SearchBlocked
from collectors.x.session import LoginError, XPageStalled, close_browser, open_browser
from collectors.x.settings import BROWSER_CHANNELS, Settings, default_auth_file
from collectors.x.store import CommentStore, PostsFile
from collectors.x.xpage import RateLimitWatch, RateLimited

LOGGER_NAME = 'collectors.x'


def build_parser():
    parser = argparse.ArgumentParser(
        prog='python -m collectors.x', allow_abbrev=False,
        description='Collect the replies (comments) on X posts about one topic: X\'s Latest search finds the posts, '
                    'and each post\'s replies are read as soon as it is found. Run it from the project folder. A '
                    'rerun on the same --output-dir continues where the last run stopped.')
    parser.add_argument('--topic', '-t', default=os.environ.get('PIPELINE_TOPIC', ''),
                        help='what to search for (hashtags are searched as written)')
    parser.add_argument('--output-dir', '-o', help='folder for posts.csv and comments.csv (default: output/x/<topic>)')
    parser.add_argument('--scrolls', type=int, default=12,
                        help='scrolls of the Latest search in all (default 12; 0: the first screen only)')
    parser.add_argument('--comments-limit', type=int, default=500,
                        help='most replies kept per post (default 500; 0: every reply X shows)')
    parser.add_argument('--min-replies', type=int, default=1,
                        help='open only posts showing at least this many replies (default 1)')
    add_window_arguments(parser)
    parser.add_argument('--login-only', action='store_true', help='sign in, save the session and exit')
    parser.add_argument('--auth-file', type=Path,
                        help='saved session file (default: X_AUTH_FILE, or auth\\x_auth.json next to accounts.json)')
    parser.add_argument('--browser', dest='browser_channel', choices=BROWSER_CHANNELS,
                        default=os.environ.get('X_BROWSER_CHANNEL') or 'chrome',
                        help="installed Chrome (default), Edge, or Playwright's own Chromium")
    parser.add_argument('--log-file', type=Path, help='debug log (default: <output-dir>/logs/x_<date>_<time>.log)')
    return parser


def default_output_dir(topic):
    return Path('output') / 'x' / folder_name(topic)


def settings_from_args(args):
    """Settings from parsed arguments, accounts.json and the environment. ValueError for unusable dates or an
    unusable accounts.json."""
    topic = ' '.join((args.topic or '').split())
    output_dir = args.output_dir or os.environ.get('PIPELINE_OUTPUT_DIR') or default_output_dir(topic)
    account = credentials('x')
    return Settings(
        topic=topic, output_dir=Path(output_dir), scrolls=args.scrolls, comments_limit=args.comments_limit,
        min_replies=args.min_replies, window=resolve_window(args.date_from, args.date_to, args.days),
        login_only=args.login_only, auth_file=args.auth_file or default_auth_file(),
        browser_channel=args.browser_channel, log_file=args.log_file,
        username=account['username'], password=account['password'],
        email=account.get('email', ''), phone=account.get('phone', ''))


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
            self.log_file = settings.output_dir / 'logs' / f'x_{datetime.now():%Y%m%d_%H%M%S}.log'
        self.log = setup_logging(LOGGER_NAME, self.log_file, secrets=(settings.password,))
        self.progress = Progress(self.log)
        self.started = time.monotonic()

    def execute(self):
        settings, log = self.settings, self.log
        if settings.login_only:
            log.info('X collector: signing in only.')
        else:
            log.info(f"X collector | topic '{settings.topic}' | output '{settings.output_dir}'")
            log.info(f'Options: {settings.scrolls} scrolls of the Latest search | posts and comments from '
                     f'{settings.window.label} | comments: {settings.comment_mode_label} (direct replies of posts '
                     f'with at least {settings.min_replies} replies)')
        log.info('Sign-in: saved session in ' + str(settings.auth_file) + '; when it is missing or ended, '
                 + (f'automatic as {mask_identity(settings.username)}' if settings.username else 'by hand in the browser window'))
        code = ExitCode.FAILED
        try:
            code = self._collect()
        except LoginError as error:
            log.error(f'Collection stopped: {error}')
            code = ExitCode.NEEDS_HUMAN
        except (SearchBlocked, RateLimited, SessionEnded, XPageStalled) as error:
            log.error(f'Collection stopped: {error}')
        except StopRequested:
            log.warning('Stopped because the pipeline asked; everything collected so far is saved.')
            code = ExitCode.SUCCESS
        except KeyboardInterrupt:
            log.warning('Interrupted (Ctrl+C). Run the same command again to continue where this run stopped.')
            code = ExitCode.INTERRUPTED
        except FileLockedError as error:
            log.error(f'Collection stopped: PermissionError: {error} (close it in Excel; the next attempt continues)')
        except PlaywrightError as error:
            if is_closed_error(error):
                log.error("Collection stopped: the collector's browser window was closed (Target closed).")
            else:
                log_exception(log, f'Collection stopped by a browser error: {str(error).splitlines()[0][:300]}')
                self.progress.error(error, fatal=True)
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
        posts = {}
        if not settings.login_only:
            settings.output_dir.mkdir(parents=True, exist_ok=True)
            posts_file = PostsFile(settings.output_dir)
            posts = posts_file.load()
            if posts:
                log.info(f'Continuing an earlier run: {len(posts)} posts already in {posts_file.path}.')
            store = CommentStore(settings.output_dir)
            if store.state.recovered:
                log.warning(f'comments_state.json was unreadable; it was moved to {store.state.recovered.name} and '
                            'finished threads are read again (saved comments are not duplicated).')
        with self.browser_factory() as playwright:
            opened = open_browser(playwright, settings, self.progress, log)
            try:
                if settings.login_only:
                    if opened.session.save():
                        log.info(f'Signed in. The session is saved in {settings.auth_file} (keep that file private).')
                        return ExitCode.SUCCESS
                    log.error('X sign-in did not leave a session to save.')
                    return ExitCode.NEEDS_HUMAN
                return self._collect_with(opened, posts_file, store, posts)
            finally:
                try:
                    close_browser(opened, log)
                except Exception as error:   # never hide the reason the run is ending
                    log.debug(f'Closing the browser failed: {error}')
                self.progress.use_sleep(None)

    def _collect_with(self, opened, posts_file, store, posts):
        settings, log = self.settings, self.log
        watch = RateLimitWatch(self.progress, log)
        watch.attach(opened.page)
        fetcher = CommentFetcher(opened.context, store, watch, self.progress, log, limit=settings.comments_limit,
                                 min_replies=settings.min_replies, window=settings.window, search_page=opened.page)
        earlier = list(posts.values())

        def on_new(found):
            # posts.csv first: the pipeline merges comments.csv while the search goes on, and each comment's post
            # must already be in posts.csv.
            self._save_posts(posts, posts_file)
            fetcher.fetch_now(found)

        search = LatestSearch(opened.page, settings, watch, self.progress, log, posts, on_new)
        try:
            searched = search.run()
            log.info(f'Saved {len(posts)} posts ({searched.new_posts} new) to {posts_file.path}')
            if not posts and searched.stop == 'no_cards':
                return ExitCode.FAILED
            # Posts of an earlier run on this folder may come from other dates: with dates given, only those in
            # the window get comments; with the rolling default, their unfinished threads are read too.
            candidates = [post for post in posts.values() if not settings.window.explicit
                          or settings.window.contains(post.get('posted_unix'))]
            report = fetcher.fetch(candidates)
        finally:
            fetcher.close()
            if posts:
                self._save_posts(posts, posts_file, final=True)
        self._summary(posts, earlier, searched, report, store)
        return ExitCode.PARTIAL if report.incomplete or not searched.complete else ExitCode.SUCCESS

    def _save_posts(self, posts, posts_file, final=False):
        try:
            posts_file.save(posts)
        except FileLockedError as error:
            if not final:
                raise
            self.log.warning(f'posts.csv could not be updated with the latest numbers ({error}); its posts are all there.')

    def _summary(self, posts, earlier, searched, report, store):
        parts = [f"Topic summary: '{self.settings.topic}'",
                 f'{len(posts)} posts ({searched.new_posts} new, {searched.scrolls} scrolls, stop: {searched.stop})',
                 f'{report.new_comments:,} new comments, {store.total:,} in comments.csv',
                 f'threads finished {len(report.finished)}, unavailable {len(report.unavailable)}, '
                 f'unfinished {len(report.incomplete)}' + (f' ({report.stop})' if report.stop != 'finished' else ''),
                 format_duration(time.monotonic() - self.started)]
        if searched.outside_window:
            parts.insert(2, f'{searched.outside_window} results outside the dates left out')
        self.log.info(' | '.join(parts))
