"""Command line and the flow of one run:

    sign in -> search the topic (unless --comments-only) -> save posts.csv -> fetch comments -> summary -> exit

Exit codes (collectors.common.runtime.ExitCode): 0 done, 1 failed or nothing found, 2 bad arguments,
3 partial (some posts' comments unfinished: run again on the same folder), 4 needs a person, 130 Ctrl+C.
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
from collectors.common.textutil import folder_name, format_duration, mask_identity, to_int
from collectors.common.window import add_window_arguments, resolve_window
from collectors.instagram.api import ApiClient, InstagramBlockedError
from collectors.instagram.comments import CommentFetcher
from collectors.instagram.posts import merge_post, sort_by_engagement
from collectors.instagram.search import PostSearch
from collectors.instagram.session import LoginError, close_browser, open_api_page, open_browser
from collectors.instagram.settings import BROWSER_CHANNELS, MODES, Settings, default_auth_file, query_for
from collectors.instagram.store import CommentStore, PostsFile

LOGGER_NAME = 'collectors.instagram'


def build_parser():
    parser = argparse.ArgumentParser(
        prog='python -m collectors.instagram', allow_abbrev=False,   # '--to' must never silently mean '--topic'
        description='Collect the Instagram posts for one topic (keyword search or a profile) and their comments. '
                    'Run it from the project folder. A rerun on the same --output-dir continues where '
                    'the last run stopped.')
    parser.add_argument('--topic', '-t', default=os.environ.get('PIPELINE_TOPIC', ''),
                        help='keyword to search (a username with --mode profile)')
    parser.add_argument('--output-dir', '-o', help='folder for posts.csv and comments.csv '
                                                   '(default: output/instagram/<topic>)')
    parser.add_argument('--mode', '-m', choices=MODES, default='keyword', help="'keyword' search or a 'profile' grid")
    parser.add_argument('--scrolls', '-s', type=int, default=12,
                        help='stop finding posts after this many scrolls of the search page (default 12; 0: first '
                             'page only). Fewer only if Instagram has no more posts.')
    parser.add_argument('--comments-limit', type=int, default=0,
                        help="stop fetching a post's comments at this many (default 0: all of them). "
                             'Top-level comments only; replies to comments are never fetched.')
    add_window_arguments(parser)
    parser.add_argument('--replies', action='store_true',
                        default=os.environ.get('IG_COLLECT_REPLIES', '').strip().lower() in ('1', 'true', 'yes'),
                        help='also fetch replies to top-level comments (up to a small per-post cap)')
    parser.add_argument('--no-comments', action='store_true', help='posts only (much faster)')
    parser.add_argument('--comments-only', action='store_true',
                        help='skip the search: fetch comments for the posts already in posts.csv')
    parser.add_argument('--login-only', action='store_true', help='sign in, save the session and exit')
    parser.add_argument('--auth-file', type=Path,
                        help='saved session file (default: IG_AUTH_FILE, or auth\\instagram_auth.json next to accounts.json)')
    parser.add_argument('--browser', dest='browser_channel', choices=BROWSER_CHANNELS,
                        default=os.environ.get('IG_BROWSER_CHANNEL') or 'chrome',
                        help='installed Chrome (default), Edge, or Playwright\'s own Chromium')
    parser.add_argument('--log-file', type=Path,
                        help='debug log (default: <output-dir>/logs/instagram_<date>_<time>.log)')
    return parser


def default_output_dir(topic):
    return Path('output') / 'instagram' / folder_name(topic)


def settings_from_args(args):
    """Settings from parsed arguments, accounts.json and the environment. ValueError for unusable dates or an
    unusable accounts.json."""
    topic = ' '.join((args.topic or '').split())
    output_dir = args.output_dir or os.environ.get('PIPELINE_OUTPUT_DIR') or default_output_dir(topic)
    account = credentials('instagram')
    return Settings(
        topic=topic, output_dir=Path(output_dir), scrolls=args.scrolls, comments_limit=args.comments_limit,
        mode=args.mode, collect_comments=not args.no_comments,
        collect_replies=getattr(args, 'replies', False),
        comments_only=args.comments_only,
        login_only=args.login_only, auth_file=args.auth_file or default_auth_file(),
        browser_channel=args.browser_channel, log_file=args.log_file,
        window=resolve_window(args.date_from, args.date_to, args.days),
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
            self.log_file = settings.output_dir / 'logs' / f'instagram_{datetime.now():%Y%m%d_%H%M%S}.log'
        # Only the password is masked word for word: the username is logged masked anyway, and masking it
        # everywhere would also blank topics and post owners that happen to contain it.
        self.log = setup_logging(LOGGER_NAME, self.log_file, secrets=(settings.password,))
        self.progress = Progress(self.log)
        self.started = time.monotonic()

    def execute(self):
        settings, log = self.settings, self.log
        if settings.login_only:
            log.info('Instagram collector: signing in only.')
        else:
            log.info(f"Instagram collector | topic '{settings.topic}' | mode {settings.mode} | output '{settings.output_dir}'")
            log.info(f'Options: posts from {settings.scrolls} scrolls | dates: {settings.window.label} | comments: '
                     f'{settings.comment_mode_label} ({settings.reply_mode_label})')
        log.info('Sign-in: ' + (f'automatic as {mask_identity(settings.username)}' if settings.username
                                else 'saved session, or by hand in the browser window'))
        code = ExitCode.FAILED
        try:
            code = self._collect()
        except (InstagramBlockedError, LoginError) as error:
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

        adopt_legacy_session('instagram', settings.auth_file, log)
        with self.browser_factory() as playwright:
            opened = open_browser(playwright, settings, self.progress, log)
            try:
                if settings.login_only:
                    opened.session.save()
                    log.info(f'Signed in. The session is saved in {settings.auth_file} (keep that file private).')
                    return ExitCode.SUCCESS
                return self._collect_with(opened, posts_file, store, saved_posts)
            finally:
                try:
                    close_browser(opened, log)
                except Exception as error:   # never hide the reason the run is ending
                    log.debug(f'Closing the browser failed: {error}')
                self.progress.use_sleep(None)

    def _collect_with(self, opened, posts_file, store, posts):
        settings, log = self.settings, self.log
        fetcher = None
        if settings.collect_comments:
            client = ApiClient(open_api_page(opened, log), opened.session, self.progress, log)
            kwargs = {'limit': settings.comments_limit, 'window': settings.window}
            if settings.collect_replies:
                kwargs['collect_replies'] = True
            fetcher = CommentFetcher(client, store, self.progress, log, **kwargs)
        searched = None
        window = settings.window
        outside = set()   # shortcodes of posts found outside the date window
        if not settings.comments_only:
            def on_posts(found):
                # Posts the last scroll revealed: saved, and their comments fetched at once; then the next scroll.
                # Posts outside the dates are left out; posts whose date is not known yet wait for their details.
                dated = {}
                for post in found:
                    if not window.contains(post.get('timestamp_unix')):
                        outside.add(post['shortcode'])
                    elif to_int(post.get('timestamp_unix')) or not window.limited:
                        dated[post['shortcode']] = post
                self._add_found_posts(posts, dated, posts_file)
                if fetcher and dated:
                    fetcher.fetch_now([posts[code] for code in dated])

            searched = PostSearch(opened.context, opened.page, opened.session, settings, self.progress, log,
                                  on_posts=on_posts).run(settings.topic)
            kept = {}
            for code, post in searched.posts.items():   # every post, with the details opened after the search
                if window.contains(post.get('timestamp_unix')):
                    kept[code] = post
                    outside.discard(code)
                else:
                    outside.add(code)
            self._add_found_posts(posts, kept, posts_file)
            if outside:
                log.info(f'{len(outside)} posts were posted outside {window.label} and were left out.')
            if not posts:
                query = query_for(settings.topic)
                tried = f" (also searched as '{''.join(query.split())}')" if ' ' in query else ''
                if searched.posts and window.limited:
                    log.warning(f"Instagram search found {len(searched.posts)} posts for '{settings.topic}'{tried}, "
                                f'none of them from {window.label}. Nothing to collect.')
                    self._summary(posts, searched, None, store)
                    return ExitCode.SUCCESS
                log.error(f"Instagram search found no posts for '{settings.topic}'{tried}.")
                return ExitCode.FAILED
        if not fetcher:
            self._summary(posts, searched, None, store)
            return ExitCode.SUCCESS

        # The closing pass: posts whose comments failed during the search (with retry rounds), posts that only got
        # their details at the end, and posts of an earlier run on this folder.
        # Posts of an earlier run on this folder may come from other dates. With dates given, only those in the
        # window get comments; with the rolling default, posts saved by an earlier run (now older than the last
        # days) still get their unfinished comments.
        report = fetcher.fetch(sort_by_engagement([post for post in posts.values() if not window.explicit
                                                   or window.contains(post.get('timestamp_unix'))]))
        self._summary(posts, searched, report, store)
        return ExitCode.PARTIAL if report.incomplete else ExitCode.SUCCESS

    def _add_found_posts(self, posts, found, posts_file):
        if not found:
            return
        now, new = utc_now(), 0
        for code, post in found.items():
            post['collected_at_utc'] = post['collected_at_utc'] or now
            if code in posts:
                if posts[code] is not post:
                    merge_post(posts[code], post)
            else:
                posts[code] = post
                new += 1
        posts_file.save(posts)
        self.log.info(f'Saved {len(posts)} posts ({new} new) to {posts_file.path}')

    def _summary(self, posts, searched, report, store):
        parts = [f"Topic summary: '{self.settings.topic}'", f'{len(posts)} posts'
                 + (f" (searched as '{searched.query}')" if searched else '')]
        if report is not None:
            parts.append(f'{report.new_comments:,} new comments, {store.total:,} in comments.csv')
            parts.append(f'comments finished for {len(report.finished) + report.already_done} posts, '
                         f'{len(report.unavailable)} unavailable, {len(report.incomplete)} incomplete, '
                         f'{report.zero_comments} show none')
        parts.append(format_duration(time.monotonic() - self.started))
        self.log.info(' | '.join(parts))
