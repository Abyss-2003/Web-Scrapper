"""Everything one Reddit run needs to know, in one frozen object.

Two numbers limit a run:
    pages            search result pages per sort order (up to 100 posts a page; Reddit lists at most 10 pages)
    comments_limit   comments kept per post, replies included (0: every comment Reddit shows)

Which posts are searched for:
    sorts            Reddit's search orders to go through, e.g. ('new',) or ('new', 'top'); each finds other posts
    time_filter      Reddit's time window for the search (hour, day, week, month, year, all), or 'auto' (default):
                     the smallest one that covers the date window
    window           the posts and comments kept (collectors.common.window: IST days, by default the last 2 days);
                     with 'new' the search stops as soon as its posts are older than the window

Machine-specific settings come from the environment (which includes the repository's .env):
    REDDIT_AUTH_FILE         where the saved session lives (default %LOCALAPPDATA%\\Tributary\\reddit\\auth.json)
    REDDIT_BROWSER_CHANNEL   chrome (default, the installed Google Chrome), msedge, or chromium (Playwright's own)
    REDDIT_USERNAME, REDDIT_PASSWORD   optional automatic sign-in when the saved session is missing or expired
                             (otherwise: sign in once in the window, or --login-only)
"""

from dataclasses import dataclass, field
from pathlib import Path
import time

from collectors.common.accounts import auth_file
from collectors.common.textutil import collapse_spaces, condense_topic, strip_invisible
from collectors.common.window import TimeWindow

SORTS = ('new', 'relevance', 'top', 'comments', 'hot')
TIME_FILTERS = ('auto', 'hour', 'day', 'week', 'month', 'year', 'all')
# Reddit's own windows, smallest first, with how far back each reaches (seconds; a little less, to be safe).
REDDIT_WINDOWS = (('hour', 3000), ('day', 23 * 3600), ('week', 6 * 86400 + 20 * 3600), ('month', 29 * 86400),
                  ('year', 364 * 86400))
BROWSER_CHANNELS = ('chrome', 'msedge', 'chromium')
MAX_PAGES = 10   # Reddit's search lists at most 1,000 posts (10 pages of 100) per query and sort


def search_words(topic):
    """The topic as Reddit search words: '#', '@', double quotes and invisible characters removed, spaces
    collapsed. '#NEETPaperLeak' -> 'NEETPaperLeak', '#NEET #protest' -> 'NEET protest'."""
    text = strip_invisible(topic)
    for char in '#@"':
        text = text.replace(char, ' ')
    return collapse_spaces(text)


def search_queries(topic):
    """The queries searched, in order. A topic of several words is searched as an exact phrase (precise) and as plain
    words (also posts that use the words apart or in another order); long topics also add a condensed 4-word query."""
    words = search_words(topic)
    if not words:
        return []
    queries = [f'"{words}"', words] if ' ' in words else [words]
    short = condense_topic(words, max_words=4)
    if short and short.casefold() != words.casefold():
        queries.append(short)
    return queries


def parse_sorts(text):
    """'new, top,new' -> ('new', 'top'): lower-case, de-duplicated, in the order given."""
    sorts = []
    for part in str(text or '').replace(';', ',').split(','):
        part = part.strip().lower()
        if part and part not in sorts:
            sorts.append(part)
    return tuple(sorts)


def default_auth_file():
    return auth_file('reddit')


def reddit_time_filter(window, now):
    """The smallest of Reddit's search windows that reaches back to the window's start ('all' when it has none)."""
    if not window.start:
        return 'all'
    age = now - window.start
    for name, reach in REDDIT_WINDOWS:
        if age <= reach:
            return name
    return 'all'


@dataclass(frozen=True)
class Settings:
    topic: str
    output_dir: Path
    pages: int = 3                  # search result pages per sort (100 posts each)
    comments_limit: int = 0         # most comments per post; 0: every comment Reddit shows
    sorts: tuple = ('new',)
    time_filter: str = 'auto'
    window: TimeWindow = field(default_factory=TimeWindow)   # posts and comments outside it are left out (CLI: last 2 days)
    collect_comments: bool = True
    filter_noise: bool = True
    comments_only: bool = False     # skip the search: fetch comments for the posts already in posts.csv
    login_only: bool = False        # sign in, save the session, exit
    auth_file: Path = field(default_factory=default_auth_file)
    browser_channel: str = 'chrome'
    log_file: Path = None
    username: str = field(default='', repr=False)
    password: str = field(default='', repr=False)

    def problems(self):
        """Every invalid combination, as messages for the person running the command (empty when fine)."""
        found = []
        if not self.login_only and not self.topic.strip():
            found.append('--topic is required.')
        elif not self.login_only and not self.comments_only and not search_queries(self.topic):
            found.append(f'The topic {self.topic!r} has nothing left to search once #, @, quotes and invisible '
                         'characters are removed.')
        if self.pages < 1:
            found.append('--pages must be 1 or more (each page is up to 100 posts).')
        if self.comments_limit < 0:
            found.append('--comments-limit cannot be negative.')
        if not self.sorts:
            found.append(f'--sort needs at least one of {", ".join(SORTS)}.')
        unknown = [sort for sort in self.sorts if sort not in SORTS]
        if unknown:
            found.append(f'--sort must be one or more of {", ".join(SORTS)} (comma-separated), not {", ".join(unknown)}.')
        if self.time_filter not in TIME_FILTERS:
            found.append(f'--time must be one of {", ".join(TIME_FILTERS)}.')
        if self.comments_only and not self.collect_comments:
            found.append('--comments-only and --no-comments contradict each other.')
        if self.browser_channel not in BROWSER_CHANNELS:
            found.append(f'The browser must be one of {", ".join(BROWSER_CHANNELS)} (--browser or '
                         f'REDDIT_BROWSER_CHANNEL), not {self.browser_channel!r}.')
        if bool(self.username) != bool(self.password):
            found.append('Set both the Reddit username and password for automatic sign-in (accounts.json "reddit", '
                         'or REDDIT_USERNAME and REDDIT_PASSWORD), or neither.')
        return found

    def search_time_filter(self, now=None):
        """The t= of Reddit's search: as set, or with 'auto' the smallest window covering the dates."""
        if self.time_filter != 'auto':
            return self.time_filter
        return reddit_time_filter(self.window, now if now is not None else time.time())

    @property
    def comment_mode_label(self):
        if not self.collect_comments:
            return 'off'
        return f'up to {self.comments_limit:,} per post' if self.comments_limit else 'all of them'

    @property
    def window_label(self):
        return self.window.label
