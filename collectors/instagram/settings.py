"""Everything one Instagram run needs to know, in one frozen object.

Two numbers limit a run:
    scrolls          post finding stops after this many scrolls of the search page
    comments_limit   comment fetching for a post stops at this many comments (0: all of them)
Only top-level comments are collected (each with its reply count), never the replies themselves.

Which posts and comments are kept: those posted in the date window (collectors.common.window; IST days, by
default the last 2 days). Instagram's search has no date filter and is not in date order, so the search reads all
its scrolls and leaves out what falls outside the window.

Credentials and the saved session (collectors.common.accounts):
    accounts.json "instagram"  username and password for an automatic sign-in when the saved session is missing or
                               expired (IG_USERNAME / IG_PASSWORD in .env also work); otherwise sign in once by hand
    session file               auth/instagram_auth.json next to accounts.json (IG_AUTH_FILE overrides it)
    IG_BROWSER_CHANNEL         chrome (default, the installed Google Chrome), msedge, or chromium (Playwright's own)
"""

from dataclasses import dataclass, field
from pathlib import Path

from collectors.common.accounts import auth_file
from collectors.common.textutil import collapse_spaces, strip_invisible
from collectors.common.window import TimeWindow

MODES = ('keyword', 'profile')
BROWSER_CHANNELS = ('chrome', 'msedge', 'chromium')


def query_for(topic):
    """What is typed into Instagram's search: the topic without '@', '#' and invisible characters (the keyword
    search matches words; '#NEETPaperLeak' is searched as 'NEETPaperLeak'), spaces collapsed."""
    return collapse_spaces(strip_invisible(topic).replace('@', '').replace('#', ''))


def default_auth_file():
    return auth_file('instagram')


@dataclass(frozen=True)
class Settings:
    topic: str
    output_dir: Path
    scrolls: int = 12               # scrolls of the search page (each shows roughly 24 more posts)
    comments_limit: int = 0         # most comments per post; 0: every comment Instagram shows
    mode: str = 'keyword'
    collect_comments: bool = True
    collect_replies: bool = False
    comments_only: bool = False     # skip the search: fetch comments for the posts already in posts.csv
    login_only: bool = False        # sign in, save the session, exit
    auth_file: Path = field(default_factory=default_auth_file)
    browser_channel: str = 'chrome'
    log_file: Path = None
    window: TimeWindow = field(default_factory=TimeWindow)   # posts and comments outside it are left out (CLI: last 2 days)
    username: str = field(default='', repr=False)
    password: str = field(default='', repr=False)

    def problems(self):
        """Every invalid combination, as messages for the person running the command (empty when fine)."""
        found = []
        if not self.login_only and not self.topic.strip():
            found.append('--topic is required (a keyword, or a username with --mode profile).')
        elif not self.login_only and not self.comments_only and not query_for(self.topic):
            found.append(f'The topic {self.topic!r} has nothing left to search once @, # and invisible characters '
                         'are removed.')
        if self.mode not in MODES:
            found.append(f'--mode must be one of {", ".join(MODES)}.')
        if self.scrolls < 0:
            found.append('--scrolls cannot be negative.')
        if self.comments_limit < 0:
            found.append('--comments-limit cannot be negative.')
        if self.comments_only and not self.collect_comments:
            found.append('--comments-only and --no-comments contradict each other.')
        if self.browser_channel not in BROWSER_CHANNELS:
            found.append(f'The browser must be one of {", ".join(BROWSER_CHANNELS)} (--browser or IG_BROWSER_CHANNEL), '
                         f'not {self.browser_channel!r}.')
        if bool(self.username) != bool(self.password):
            found.append('Set both the Instagram username and password for automatic sign-in (accounts.json '
                         '"instagram", or IG_USERNAME and IG_PASSWORD), or neither.')
        return found

    @property
    def comment_mode_label(self):
        if not self.collect_comments:
            return 'off'
        return f'up to {self.comments_limit:,} per post' if self.comments_limit else 'all of them'

    @property
    def reply_mode_label(self):
        return 'top-level + replies' if self.collect_replies else 'top-level comments only, no replies'
