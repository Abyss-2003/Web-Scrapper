"""Everything one X run needs to know, in one frozen object.

Two numbers limit a run:
    scrolls          scrolls of X's Latest search (0: the first screen only); each new post's thread is read as
                     soon as the search finds it
    comments_limit   direct replies kept per post (0: every reply X shows)

    min_replies      posts showing fewer replies than this are not opened (default 1: a post without replies has
                     no comments to read)
    window           the posts and comments kept (collectors.common.window: IST days, by default the last 2 days);
                     the search itself asks X for that window (since_time/until_time)

Sign-in: the saved session file auth\\x_auth.json (X_AUTH_FILE overrides it), a Playwright cookie file that
travels with the project folder. When it is missing or X ended the session, the collector signs in with the "x"
account of accounts.json (or X_USERNAME/X_PASSWORD), or waits for a person to sign in in its window.
"""

from dataclasses import dataclass, field
from pathlib import Path

from collectors.common.accounts import auth_file
from collectors.common.textutil import collapse_spaces, strip_invisible
from collectors.common.window import TimeWindow

BROWSER_CHANNELS = ('chrome', 'msedge', 'chromium')


def default_auth_file():
    return auth_file('x')


def search_text(topic):
    """The topic as typed into X's search: invisible characters removed, spaces collapsed (hashtags stay)."""
    return collapse_spaces(strip_invisible(topic))


def search_query(topic, window, until=None):
    """X's Latest search for the topic inside the date window. `until` (Unix seconds) continues the search below
    the oldest post already seen. Replies and reposts are left out: replies are collected as comments of their
    own post, and a repost repeats a post the search finds on its own."""
    parts = [search_text(topic)]
    if window.start:
        parts.append(f'since_time:{int(window.start)}')
    end = int(window.end) + 1 if window.end else 0   # until_time is exclusive; the window's last second is not
    if until and end:
        end = min(end, int(until))
    elif until:
        end = int(until)
    if end:
        parts.append(f'until_time:{end}')
    parts += ['-filter:replies', '-filter:retweets']
    return ' '.join(parts)


@dataclass(frozen=True)
class Settings:
    topic: str
    output_dir: Path
    scrolls: int = 12
    comments_limit: int = 500
    min_replies: int = 1
    window: TimeWindow = field(default_factory=TimeWindow)
    login_only: bool = False
    auth_file: Path = field(default_factory=default_auth_file)
    browser_channel: str = 'chrome'
    log_file: Path = None
    username: str = field(default='', repr=False)
    password: str = field(default='', repr=False)
    email: str = field(default='', repr=False)
    phone: str = field(default='', repr=False)

    def problems(self):
        """Every invalid combination, as messages for the person running the command (empty when fine)."""
        found = []
        if not self.login_only and not search_text(self.topic):
            found.append('--topic is required.')
        if self.scrolls < 0:
            found.append('--scrolls cannot be negative (0: the first screen of results only).')
        if self.comments_limit < 0:
            found.append('--comments-limit cannot be negative (0: every reply).')
        if self.min_replies < 0:
            found.append('--min-replies cannot be negative.')
        if self.browser_channel not in BROWSER_CHANNELS:
            found.append(f'The browser must be one of {", ".join(BROWSER_CHANNELS)} (--browser or X_BROWSER_CHANNEL), '
                         f'not {self.browser_channel!r}.')
        if bool(self.username) != bool(self.password):
            found.append('Set both the X username and password for automatic sign-in (accounts.json "x", or '
                         'X_USERNAME and X_PASSWORD), or neither.')
        return found

    @property
    def credentials(self):
        return {key: value for key, value in (('username', self.username), ('password', self.password),
                                              ('email', self.email), ('phone', self.phone)) if value}

    @property
    def comment_mode_label(self):
        return f'up to {self.comments_limit:,} per post' if self.comments_limit else 'every reply'
