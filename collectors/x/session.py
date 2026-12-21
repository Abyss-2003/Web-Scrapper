"""The browser and the X sign-in.

The sign-in lives in one file: auth\\x_auth.json (X_AUTH_FILE overrides it), the Playwright session file
(cookies) that every run starts its browser with. No Chrome profile is involved, so the file works on any computer
that has the project folder. A run that finds no session, or one X ended, opens X's sign-in page in its window:
with the "x" account of accounts.json (or X_USERNAME/X_PASSWORD) the collector fills in the form itself, otherwise
it waits for a person to sign in. A code or any other check X asks for is always left to the person. The session
is saved after signing in, every 30 minutes and when the run ends (X refreshes its cookies), and only while
signed in, so a failed sign-in never replaces a saved session with an empty one.

The sign-in form is filled in at most once per 30 minutes per computer (any run): if X keeps asking after that,
typing it again and again could get the account locked. When X answers "We've temporarily limited your login", no
sign-in is attempted at all (the sign-in page is not even opened) for LOGIN_LIMIT_HOURS: every new attempt while X
limits the account keeps the limit going. A successful sign-in clears it.
"""

from dataclasses import dataclass
import random
import re
import time
from urllib.parse import urlsplit

from playwright.sync_api import Error as PlaywrightError

from collectors.common.browser import (close_quietly, enable_resource_filter, is_closed_error, launch_chromium,
                                       new_context_with_session, save_storage_state)
from collectors.common.textutil import mask_identity
from collectors.x import xpage

HOME_URL = 'https://x.com/home'
LOGIN_URL = 'https://x.com/i/flow/login'
SESSION_COOKIE = 'auth_token'
X_DOMAINS = ('x.com', 'twitter.com')
SIGN_IN_MINUTES = 5
LOGIN_ONLY_MINUTES = 10
SAVE_EVERY_SECONDS = 30 * 60
AUTO_SIGN_IN_GAP_SECONDS = 30 * 60
LOGIN_LIMIT_HOURS = 12        # after X limited sign-ins: no attempt (automatic or by hand) for this long
HOME_WAIT_SECONDS = 25        # X's app shell: how long it may take to show the signed-in page or a sign-in form
NAVIGATION_TIMEOUT_MS = 45000

CHALLENGE_INPUT = 'input[data-testid="ocfEnterTextTextInput"]'
IDENTIFIER_INPUTS = (f'input[autocomplete~="username"], input[name="username_or_email"], input[name="text"], '
                     f'{CHALLENGE_INPUT}, input[type="text"], input[type="email"], input[type="tel"]')
NEXT_BUTTON = re.compile(r'^(next|continue)$', re.I)
LOGIN_BUTTON = re.compile(r'^(log in|sign in)$', re.I)
CODE_PROMPT = re.compile(r'\bcode\b|check your (email|phone)', re.I)
TRANSPARENT = '''element => {
  for (let node = element; node; node = node.parentElement)
    if (parseFloat(getComputedStyle(node).opacity) === 0) return true;
  return false;
}'''


class LoginError(RuntimeError):
    """Signing in failed in a way only a person can fix (wrong password, login limited, not finished in time)."""


class XPageStalled(RuntimeError):
    """X's app never showed a signed-in page or a sign-in form (a slow load or a Cloudflare check)."""


def is_x_cookie(cookie):
    domain = str(cookie.get('domain', '')).lstrip('.').lower()
    return any(domain == name or domain.endswith('.' + name) for name in X_DOMAINS)


class XSession:
    def __init__(self, context, auth_file, progress, log, credentials=None):
        self.context = context
        self.auth_file = auth_file
        self.progress = progress
        self.log = log
        self.credentials = dict(credentials or {})
        self.closed = False

    def session_token(self):
        for cookie in self.context.cookies():
            if cookie.get('name') == SESSION_COOKIE and cookie.get('value') and is_x_cookie(cookie):
                return cookie['value']
        return ''

    def save(self):
        """Store the session; skipped while signed out (and after the browser closed). True when written."""
        if self.closed or not self.session_token():
            return False
        try:
            save_storage_state(self.context, self.auth_file)
        except (PlaywrightError, OSError) as error:
            self.log.warning(f'Could not save the X session to {self.auth_file}: {type(error).__name__}')
            return False
        self.log.debug('X session saved.')
        return True

    # ------------------------------------------------------------------ opening X

    def open_home(self, page):
        """Open X Home and wait until it shows the signed-in page or a sign-in step. Returns the login state."""
        try:
            page.goto(HOME_URL, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            raise XPageStalled(f'X Home did not load ({str(error).splitlines()[0][:200]}).') from None
        deadline = self.progress.clock() + HOME_WAIT_SECONDS
        state = xpage.login_state(page)
        while self.progress.clock() < deadline:
            state = xpage.login_state(page)
            if state != 'login_or_loading' or xpage.is_auth_page(page):
                return state
            self.progress.pause(0.5)
        return state

    def ensure_signed_in(self, page, minutes=SIGN_IN_MINUTES, force=False):
        """Make sure X is signed in: the saved session, an automatic sign-in, or a person in the window."""
        state = self.open_home(page)
        if state == 'signed_in' and not force:
            self.log.info('Signed in to X with the saved session.')
            return
        path = urlsplit(page.url).path or '/'
        self.log.warning(
            f'X Home was not recognized as signed in (state={state}, path={path}, '
            f'timeline_post_visible={xpage.has_timeline_post(page)}, '
            f'session_cookie={xpage.has_session_cookie(page)}).')
        if state == 'login_limited':
            raise self._limited('nothing was typed')
        waiting = self._limit_remaining()
        if waiting:
            raise LoginError(self._limit_message(waiting))
        if state == 'login_or_loading' and not xpage.is_auth_page(page):
            # The app shell sometimes stays on its splash screen; its sign-in page usually loads.
            self.log.info('X Home showed neither the signed-in page nor a sign-in form; opening the sign-in page.')
        reason = 'The saved X session has ended' if self.auth_file.exists() else 'No saved X session yet'
        self.sign_in(page, reason if not force else 'Signing in only (--login-only)', minutes)

    def sign_in(self, page, reason, minutes):
        if not xpage.is_auth_page(page) and xpage.login_state(page) not in ('identifier', 'password'):
            try:
                page.goto(LOGIN_URL, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
            except PlaywrightError as error:
                if is_closed_error(error):
                    raise
                raise XPageStalled('The X sign-in page did not load.') from None
            self.progress.pause(1.5)
        typed = False
        if self.credentials.get('username') and self.credentials.get('password') and self._may_type():
            self.log.info(f'{reason}. Signing in automatically as {mask_identity(self.credentials["username"])}.')
            typed = self._fill_form(page)
            if typed:
                self.log.info('Credentials submitted. Waiting for X to finish signing in; enter any code X asks '
                              "for in the collector's browser window.")
        if not typed:
            self.progress.needs_human(
                f"{reason}. Sign in to X in the collector's browser window (waiting up to {minutes} minutes). The "
                'session is saved in auth\\x_auth.json, so this is needed once; with the X username and password in '
                'accounts.json the collector signs in by itself next time.', seconds=minutes * 60)
        started = self.progress.clock()
        deadline = started + minutes * 60
        previous = None
        asked = not typed
        while self.progress.clock() < deadline:
            state = xpage.login_state(page)
            if state != previous:
                self.log.debug(f'Sign-in state: {state}')
                previous = state
            if state == 'closed':
                raise LoginError("The collector's browser window was closed before the X sign-in finished.")
            if state == 'login_limited':
                raise self._limited('the sign-in stopped there')
            if state == 'wrong_password' and typed:
                raise LoginError('X rejected the configured password. Correct the X password in accounts.json; no '
                                 'further automatic sign-in attempts were made.')
            if state == 'signed_in':
                self.progress.pause(1.5)   # a passing shell can look signed in for a moment
                if xpage.signed_in(page):
                    break
            # Still on a sign-in step well after the password went in: X wants a code or a check.
            if (typed and not asked and state in ('verification', 'identifier', 'password', 'login_or_loading')
                    and self.progress.clock() - started >= 25):
                self.progress.needs_human('X asks for another sign-in step (a code or a check). Complete it in the '
                                          "collector's browser window; collection continues by itself.",
                                          seconds=max(60, int(deadline - self.progress.clock())))
                asked = True
            self.progress.pause(1)
        else:
            raise LoginError(f'X sign-in did not finish within {minutes} minutes (last state: {previous}). Sign in '
                             'once by hand: python -m collectors.x --login-only')
        self.progress.running()
        self._clear_limit()
        if self.save():
            self.log.info(f'Signed in to X; session saved in {self.auth_file}.')
        else:
            self.log.warning('Signed in to X, but X set no session cookie to save.')

    # ------------------------------------------------------------------ the sign-in form

    # ------------------------------------------------------------------ X's sign-in limit

    @property
    def _limit_marker(self):
        return self.auth_file.with_name(f'{self.auth_file.name}.login-limited')

    def _limit_remaining(self):
        """Seconds left before a sign-in may be tried again after X limited sign-ins (0: not limited)."""
        try:
            since = float(self._limit_marker.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return 0
        return max(0, since + LOGIN_LIMIT_HOURS * 3600 - time.time())

    def _limit_message(self, remaining):
        when = time.strftime('%d %b %H:%M', time.localtime(time.time() + remaining))
        return (f'X limited sign-ins on this account, so no sign-in is attempted until {when} (every attempt while X '
                f'limits the account keeps the limit going). Click Resume after that time. To try sooner, delete '
                f'{self._limit_marker.name} in {self._limit_marker.parent}.')

    def _limited(self, detail):
        """X answered "We've temporarily limited your login": remember when, and stop signing in for a while."""
        try:
            self._limit_marker.parent.mkdir(parents=True, exist_ok=True)
            self._limit_marker.write_text(str(time.time()), encoding='utf-8')
        except OSError:
            pass
        self.log.warning(f'X showed "We\'ve temporarily limited your login" ({detail}).')
        return LoginError(self._limit_message(LOGIN_LIMIT_HOURS * 3600))

    def _clear_limit(self):
        try:
            self._limit_marker.unlink(missing_ok=True)
        except OSError:
            pass

    @property
    def _typed_marker(self):
        return self.auth_file.with_name(f'{self.auth_file.name}.last-auto-sign-in')

    def _may_type(self):
        try:
            last = float(self._typed_marker.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return True
        if time.time() - last >= AUTO_SIGN_IN_GAP_SECONDS:
            return True
        self.log.warning('X asks for a sign-in again less than 30 minutes after an automatic one, so the password '
                         'is not typed again; this sign-in is left to you.')
        return False

    def _note_typed(self):
        try:
            self._typed_marker.parent.mkdir(parents=True, exist_ok=True)
            self._typed_marker.write_text(str(time.time()), encoding='utf-8')
        except OSError:
            pass

    @staticmethod
    def _usable(page, selector, empty=False):
        """The first field a person could see and type in. X keeps the confirmed username visible but disabled,
        and lays a transparent password box over the username box for password managers; neither is a step."""
        for field in page.locator(selector).all():
            try:
                if not (field.is_visible() and field.is_enabled()) or field.get_attribute('type') == 'hidden':
                    continue
                if selector != xpage.PASSWORD_INPUT and field.get_attribute('type') == 'password':
                    continue
                if field.evaluate(TRANSPARENT):
                    continue
                if empty and field.input_value().strip():
                    continue
                return field
            except PlaywrightError:
                continue
        return None

    @staticmethod
    def _click_step(page, field, label):
        """Click Next/Log in; X draws them as plain text boxes, so fall back to the text, then Enter."""
        for candidates in (page.get_by_role('button', name=label), page.get_by_text(label)):
            for element in candidates.all():
                try:
                    if element.is_visible():
                        element.click()
                        return
                except PlaywrightError:
                    continue
        field.press('Enter')

    @staticmethod
    def _type(field, value):
        field.click()
        field.press_sequentially(value, delay=random.randint(50, 110))
        if field.input_value() != value:
            raise PlaywrightError('An X sign-in field did not keep the full value; nothing was submitted.')

    def _challenge_answer(self, page):
        """The account detail X asks to confirm (username, email or phone); a code is left to the person."""
        dialog = page.locator('[role="dialog"]').first
        prompt = (dialog.inner_text() if dialog.count() else page.locator('body').inner_text()).casefold()
        if CODE_PROMPT.search(prompt):
            return None
        for key in ('username', 'email', 'phone'):
            if key in prompt and self.credentials.get(key):
                return self.credentials[key]
        return None

    def _fill_form(self, page):
        """Fill X's sign-in steps from the configured account. True once the password was submitted."""
        sent = 0
        deadline = self.progress.clock() + 40
        try:
            while self.progress.clock() < deadline:
                if xpage.login_state(page) == 'login_limited':
                    raise self._limited('after the username; the password was not typed' if sent
                                        else 'nothing was typed')
                field = self._usable(page, IDENTIFIER_INPUTS, empty=True)
                # The username before the password: a password box counts once no username box is waiting.
                password_box = None if (field and not sent) else self._usable(page, xpage.PASSWORD_INPUT)
                if password_box:
                    self._note_typed()
                    self._type(password_box, self.credentials['password'])
                    self._click_step(page, password_box, LOGIN_BUTTON)
                    return True
                if field:
                    if sent >= 3:
                        break
                    value = self.credentials['username'] if not sent else self._challenge_answer(page)
                    if not value:
                        self.log.warning('X asked for a sign-in step the collector cannot answer.')
                        return False
                    if not sent:
                        self._note_typed()   # the username starts an attempt too: no new one within 30 minutes
                    self._type(field, value)
                    self._click_step(page, field, NEXT_BUTTON)
                    sent += 1
                self.progress.pause(0.7)
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            self.log.warning(f"X's sign-in form could not be filled in ({str(error).splitlines()[0][:160]}).")
        return False


@dataclass
class Browser:
    browser: object
    context: object
    page: object
    session: XSession


def open_browser(playwright, settings, progress, log):
    """Start the browser with the saved X session and make sure it is signed in."""
    saved = settings.auth_file.exists()
    log.info(f'Starting the browser (saved X session: {"found" if saved else "none yet"}).')
    browser, launched = launch_chromium(playwright, settings.browser_channel)
    try:
        context = new_context_with_session(browser, settings.auth_file, log, 'X', no_viewport=True)
        page = context.new_page()
        page.set_default_timeout(15000)
        progress.use_sleep(lambda seconds: page.wait_for_timeout(seconds * 1000))
        session = XSession(context, settings.auth_file, progress, log, settings.credentials)
        progress.stage('login')
        session.ensure_signed_in(page, LOGIN_ONLY_MINUTES if settings.login_only else SIGN_IN_MINUTES,
                                 force=settings.login_only and not saved)
        session.save()   # the cookies X refreshed while opening: saved even if the run is killed later
        progress.every(SAVE_EVERY_SECONDS, session.save, 'Saving the X session')
        if not settings.login_only:
            enable_resource_filter(context, log)
    except BaseException:
        progress.use_sleep(None)
        close_quietly(browser)
        raise
    log.info(f'Browser ready ({launched}).')
    return Browser(browser, context, page, session)


def close_browser(opened, log):
    """Save the (refreshed) session, then close the browser."""
    opened.session.save()
    opened.session.closed = True
    close_quietly(opened.browser)
    log.info('Browser closed.')
