"""The browser and the Reddit session.

Reddit needs a signed-in session: old.reddit.com sends signed-out visitors to its sign-in page
(/login/?reason=lor2) and answers their JSON requests with a plain "Not Found", and www.reddit.com refuses
them with a 403 page (both seen live on 2026-11-28; the original collector also used a signed-in profile). So a
run starts with the saved session (REDDIT_AUTH_FILE). When there is none, or it expired, the collector opens Reddit's
sign-in page in its window: with a username and password in accounts.json (or REDDIT_USERNAME/REDDIT_PASSWORD) it
fills in the form itself,
otherwise it waits for a person to sign in. A code, a captcha or any other check is always left to the person. The
session is then saved in auth/reddit_auth.json (it travels with the project folder), saved again every 30 minutes and when the run ends (Reddit
refreshes its cookies), and reused by later runs.
"""

from dataclasses import dataclass
import random
import re
import time
import urllib.parse

from playwright.sync_api import Error as PlaywrightError

from collectors.common.browser import (close_quietly, enable_resource_filter, fetch_json_many, is_closed_error,
                                       launch_chromium, new_context_with_session, save_storage_state,
                                       with_sign_in_resources)
from collectors.common.textutil import mask_identity
from collectors.reddit.api import BASE_URL

HOME_URL = f'{BASE_URL}/'
LOGIN_URL = 'https://www.reddit.com/login/'
ME_URL = '/api/me.json'          # {"data": {"name": ...}} when signed in, {} when not
SESSION_COOKIE = 'reddit_session'
ME_CHECK_EVERY = 5               # while waiting for a sign-in, ask Reddit who is signed in every 5th check (~10 s)
SIGN_IN_MINUTES = 5
LOGIN_ONLY_MINUTES = 10          # --login-only: a person started it on purpose and may need longer (2FA, captcha)
SAVE_EVERY_SECONDS = 30 * 60     # the session is saved again this often during a run, and when it ends
# The sign-in form, found by its field names or, in another layout, by the fields' labels. Playwright's CSS
# selectors also look inside the form's web components (shadow DOM).
USERNAME_FIELD = 'input[name="username"], input[autocomplete="username"]'
PASSWORD_FIELD = 'input[name="password"], input[type="password"]'
USERNAME_LABEL = re.compile(r'^\s*(email or username|username)', re.IGNORECASE)
PASSWORD_LABEL = re.compile(r'^\s*password', re.IGNORECASE)
WRONG_PASSWORD = re.compile(r'(invalid|incorrect) (username|email)[^.]{0,20}password', re.IGNORECASE)
HUMAN_AFTER_CHECKS = 20          # ~40 s after the form was sent without a session: a code or check needs a person
FORM_TIMEOUT_MS = 20000          # how long the sign-in form may take to appear
# At most one automatic sign-in this often per computer (pipeline retries and topics included): if Reddit keeps
# showing its sign-in page after one, typing the password again and again would look like an attack on the account.
AUTO_SIGN_IN_GAP_SECONDS = 30 * 60
NAVIGATION_TIMEOUT_MS = 30000
VIEWPORT = {'width': 1280, 'height': 800}


class LoginError(RuntimeError):
    """Signing in failed in a way only a person can fix (wrong password, sign-in not completed in time)."""


class RedditSession:
    def __init__(self, context, auth_file, progress, log, username='', password=''):
        self.context = context
        self.auth_file = auth_file
        self.progress = progress
        self.log = log
        self.username = username
        self.password = password
        self.confirmed = False   # Reddit itself said a user is signed in (in case its cookie has another name)
        self.closed = False      # set when the browser closes: a periodic save after that has nothing to save

    def session_cookie(self):
        for cookie in self.context.cookies():
            if cookie.get('name') == SESSION_COOKIE and cookie.get('value') and 'reddit.com' in cookie.get('domain', ''):
                return cookie['value']
        return ''

    def signed_in(self):
        return self.confirmed or bool(self.session_cookie())

    def account_name(self, page):
        """The signed-in user's name as Reddit reports it, '' when signed out (or the answer is unreadable)."""
        try:
            answer = fetch_json_many(page, [ME_URL], {'Accept': 'application/json'}, timeout_ms=10000, stagger_ms=(0, 0))[0]
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            return ''
        data = answer.get('data') if answer.get('status') == 200 else None
        if isinstance(data, dict):
            inner = data.get('data') if isinstance(data.get('data'), dict) else data
            return str(inner.get('name') or '')
        return ''

    @staticmethod
    def refused(page):
        """True when Reddit sent the page to its sign-in form instead of showing it (a missing or expired session)."""
        return urllib.parse.urlsplit(page.url).path.rstrip('/').endswith('/login')

    def open_home(self, page, attempts=1):
        """old.reddit.com: every JSON request is sent from this page, so it shares its cookies and origin."""
        for attempt in range(1, attempts + 1):
            try:
                page.goto(HOME_URL, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
                break
            except PlaywrightError as error:
                if is_closed_error(error) or attempt == attempts:
                    raise
                self.log.warning(f'old.reddit.com did not load ({str(error).splitlines()[0]}); trying again.')
                self.progress.pause(5)
        self.progress.pause(random.uniform(1.5, 3.0))

    @with_sign_in_resources
    def sign_in(self, page, reason='', minutes=SIGN_IN_MINUTES):
        """Sign in on Reddit's sign-in page: the configured username and password are filled in, or a person signs
        in in the collector's window. Done when a new session cookie appears (or Reddit names the signed-in user);
        then the session is saved and the page goes back to old.reddit.com. Raises LoginError when Reddit rejects
        the configured password (never retried: repeated wrong passwords get accounts locked) or when the sign-in
        does not finish within `minutes`."""
        stale = self.session_cookie()   # an expired cookie can linger in the jar: success means a new one
        page.goto(LOGIN_URL, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
        typed = bool(self.username and self.password) and self._may_type() and self._submit_credentials(page)
        if typed:
            self.log.info((f'{reason}. ' if reason else '') + f'Submitted the sign-in for '
                          f'{mask_identity(self.username)}. Waiting for Reddit...')
        else:
            self._ask_person(reason, minutes)
        clock = self.progress.clock
        deadline = clock() + minutes * 60
        checks = 0
        asked = not typed
        while clock() < deadline:
            self.progress.pause(2)
            checks += 1
            current = self.session_cookie()
            if current and current != stale:
                break
            if checks % ME_CHECK_EVERY == 0 and self.account_name(page):
                self.confirmed = True
                break
            # Only a password the collector typed itself ends the attempt: a person signing in by hand who
            # mistypes simply tries again in the window.
            if typed and self._password_rejected(page):
                raise LoginError('Reddit rejected the configured password. Correct the Reddit password in accounts.json; no further '
                                 'automatic sign-in attempts were made.')
            if not asked and checks >= HUMAN_AFTER_CHECKS:
                self.progress.needs_human(
                    'Reddit did not finish the automatic sign-in (it may ask for a code or a check). Complete it in '
                    "the collector's browser window; collection continues by itself.",
                    seconds=max(60, int(deadline - clock())))
                asked = True
        else:
            raise LoginError(f'Reddit sign-in did not finish within {minutes} minutes. Sign in once by hand: '
                             'python -m collectors.reddit --login-only (from the project folder).')
        self.progress.pause(random.uniform(2.0, 3.0))
        self.save()
        self.progress.running()
        self.log.info('Signed in to Reddit; session saved.')
        self.open_home(page, attempts=3)   # a slow load right after signing in must not end the run
        if self.refused(page):
            self.log.warning('old.reddit.com still shows its sign-in page after signing in; requests may be refused.')

    def save(self):
        """Store the session (Reddit refreshes cookies during a run). Skipped while signed out, so a run that never
        signed in does not overwrite a saved session with an empty one."""
        if self.closed or not self.signed_in():
            return False
        try:
            save_storage_state(self.context, self.auth_file)
        except (PlaywrightError, OSError) as error:
            self.log.warning(f'Could not save the Reddit session: {error}')
            return False
        self.log.debug('Reddit session saved.')
        return True

    def _ask_person(self, reason, minutes):
        self.progress.needs_human(
            (f'{reason}. ' if reason else '') + "Sign in to Reddit in the collector's browser window (waiting up to "
            f'{minutes} minutes) with a username and password (Google sign-in is often refused in an automated '
            'browser). The session is saved, so this is needed only once per computer; with the Reddit username '
            'and password in accounts.json the collector signs in by itself next time.', seconds=minutes * 60)

    @property
    def _typed_marker(self):
        return self.auth_file.with_name(f'{self.auth_file.name}.last-auto-sign-in')

    def _may_type(self):
        """False when an automatic sign-in was made less than AUTO_SIGN_IN_GAP_SECONDS ago (by any run)."""
        try:
            last = float(self._typed_marker.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return True
        if time.time() - last >= AUTO_SIGN_IN_GAP_SECONDS:
            return True
        self.log.warning('Reddit asks for a sign-in again less than 30 minutes after an automatic one, so the '
                         'password is not typed again; this sign-in is left to you.')
        return False

    def _submit_credentials(self, page):
        """Type the configured username and password into Reddit's sign-in form and send it. False when the form
        is not recognised (another layout): a person then signs in in the window."""
        user_box = page.locator(USERNAME_FIELD).or_(page.get_by_label(USERNAME_LABEL)).first
        password_box = page.locator(PASSWORD_FIELD).or_(page.get_by_label(PASSWORD_LABEL)).first
        try:
            user_box.wait_for(state='visible', timeout=FORM_TIMEOUT_MS)
            user_box.click()
            user_box.press_sequentially(self.username, delay=random.randint(60, 120))
            password_box.click()
            password_box.press_sequentially(self.password, delay=random.randint(60, 120))
            self.progress.pause(random.uniform(0.5, 1.0))
            try:
                self._typed_marker.parent.mkdir(parents=True, exist_ok=True)
                self._typed_marker.write_text(str(time.time()), encoding='utf-8')
            except OSError:
                pass   # the gap is a safeguard; a run that cannot note the time still signs in
            password_box.press('Enter')
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            self.log.warning("Reddit's sign-in form was not recognised, so it is left to you "
                             f'({str(error).splitlines()[0][:200]}).')
            return False
        return True

    @staticmethod
    def _password_rejected(page):
        try:
            return page.get_by_text(WRONG_PASSWORD).first.is_visible()
        except PlaywrightError:
            return False


@dataclass
class Browser:
    browser: object
    context: object
    page: object
    session: RedditSession


def open_browser(playwright, settings, progress, log):
    """Start the browser with the saved session on old.reddit.com. When Reddit shows its sign-in page instead (no
    session yet, or it expired), or with --login-only, wait for a person to sign in first."""
    saved = settings.auth_file.exists()
    log.info(f'Starting the browser (saved Reddit session: {"found" if saved else "none yet"}).')
    browser, launched = launch_chromium(playwright, settings.browser_channel)
    try:
        context = new_context_with_session(browser, settings.auth_file, log, 'Reddit', viewport=VIEWPORT)
        page = context.new_page()
        progress.use_sleep(lambda seconds: page.wait_for_timeout(seconds * 1000))
        session = RedditSession(context, settings.auth_file, progress, log, settings.username, settings.password)
        progress.stage('login')
        session.open_home(page)
        minutes = LOGIN_ONLY_MINUTES if settings.login_only else SIGN_IN_MINUTES
        if session.refused(page):
            session.sign_in(page, reason=('The saved Reddit session has expired' if saved else
                                          'Reddit only lets signed-in users read it'), minutes=minutes)
        elif settings.login_only and not session.signed_in():
            session.sign_in(page, reason='Signing in only (--login-only)', minutes=minutes)
        session.save()   # the cookies Reddit refreshed while opening: saved even if the run is killed later
        progress.every(SAVE_EVERY_SECONDS, session.save, 'Saving the Reddit session')
        if not settings.login_only:
            enable_resource_filter(context, log)
    except BaseException:
        progress.use_sleep(None)
        close_quietly(browser)
        raise
    log.info(f'Browser ready ({launched}); Reddit: '
             + ('signed in.' if session.signed_in() else 'no sign-in needed so far (asked for if Reddit refuses).'))
    return Browser(browser, context, page, session)


def close_browser(opened, log):
    """Save the (refreshed) session, then close the browser."""
    opened.session.save()
    opened.session.closed = True
    close_quietly(opened.browser)
    log.info('Browser closed.')
