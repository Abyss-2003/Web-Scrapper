"""The browser and the Instagram session.

The saved session (cookies, IG_AUTH_FILE) is reused while it is valid. Otherwise the collector signs in with
the username and password in accounts.json (or IG_USERNAME / IG_PASSWORD), or, without them, waits for a person to sign in in its window. A security check or
2FA code is always left to the person. The fresh session is saved again in auth/instagram_auth.json,
which travels with the project folder.
"""

from dataclasses import dataclass
import random
import re

from playwright.sync_api import Error as PlaywrightError

from collectors.common.browser import (close_quietly, enable_resource_filter, is_storage_state_error,  # noqa: F401
                                       launch_chromium, new_context_with_session, save_storage_state,
                                       with_sign_in_resources)
from collectors.common.textutil import mask_identity

HOME_URL = 'https://www.instagram.com/'
LOGIN_URL = 'https://www.instagram.com/accounts/login/'
USERNAME_FIELD = 'input[name="username"], input[name="email"], input[autocomplete="username"]'
PASSWORD_FIELD = 'input[name="password"], input[name="pass"], input[type="password"]'
VERIFICATION_URL_PARTS = ('challenge', 'two_factor', 'auth_platform')
WRONG_PASSWORD_TEXT = ('password was incorrect', 'password you entered is incorrect')
# Cookie banners: only the choices that refuse optional cookies are clicked.
ESSENTIAL_COOKIE_BUTTONS = ('Only allow essential cookies', 'Decline optional cookies')
COOKIE_BUTTON_TEXT = re.compile(r'cookie', re.IGNORECASE)   # any cookie-banner button still showing
COOKIE_BANNER_MINUTES = 2
SIGN_IN_MINUTES = 5
# Saved again this often during a run (and when it ends): Instagram may refresh its cookies, and a refreshed
# session is what keeps the sign-in alive for later runs.
SAVE_EVERY_SECONDS = 30 * 60
NAVIGATION_TIMEOUT_MS = 30000
VIEWPORT = {'width': 1280, 'height': 800}


class LoginError(RuntimeError):
    """Signing in failed in a way only a person can fix (wrong password, sign-in not completed in time)."""


class InstagramSession:
    def __init__(self, context, auth_file, progress, log, username='', password=''):
        self.context = context
        self.auth_file = auth_file
        self.progress = progress
        self.log = log
        self.username = username
        self.password = password
        self.closed = False   # set when the browser closes: a periodic save after that has nothing to save

    def session_cookie(self):
        for cookie in self.context.cookies():
            if cookie.get('name') == 'sessionid' and cookie.get('value') and 'instagram.com' in cookie.get('domain', ''):
                return cookie['value']
        return ''

    def is_login_page(self, page):
        if '/accounts/login' in page.url or not self.session_cookie():
            return True
        try:
            return page.locator(PASSWORD_FIELD).count() > 0
        except PlaywrightError:
            return False

    def ensure_logged_in(self, page):
        page.goto(HOME_URL, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
        self.progress.pause(random.uniform(3.0, 4.5))
        if not self.is_login_page(page):
            self.log.debug('Instagram session is valid.')
            return
        self.log.warning('The saved Instagram session is missing or expired. Signing in...')
        self.login(page)

    @with_sign_in_resources
    def login(self, page, minutes=SIGN_IN_MINUTES):
        stale = self.session_cookie()   # an expired sessionid can linger in the jar: success means a new one
        page.goto(LOGIN_URL, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
        self.progress.pause(random.uniform(2.5, 4.0))
        self._refuse_optional_cookies(page)
        submitted = bool(self.username and self.password)
        if submitted:
            self._submit_credentials(page)
            self.log.info(f'Submitted the sign-in for {mask_identity(self.username)}. Waiting for Instagram...')
        else:
            self.progress.needs_human(
                f"Sign in to Instagram in the collector's browser window (waiting up to {minutes} minutes). "
                'To sign in automatically next time, put the Instagram username and password in accounts.json.', seconds=minutes * 60)

        clock = self.progress.clock
        deadline = clock() + minutes * 60
        asked_for_check = False
        while clock() < deadline:
            self.progress.pause(2)
            current = self.session_cookie()
            if current and current != stale:
                break
            if not asked_for_check and any(part in page.url for part in VERIFICATION_URL_PARTS):
                self.progress.needs_human(
                    "Instagram asks for verification (a code or a security check). Complete it in the collector's "
                    'browser window; collection continues by itself.', seconds=max(60, int(deadline - clock())))
                asked_for_check = True
            # Only a password the collector typed itself ends the attempt: a person signing in by hand who
            # mistypes simply tries again in the window.
            if submitted and self._password_rejected(page):
                raise LoginError('Instagram rejected the configured password. Correct the Instagram password in accounts.json; no '
                                 'further automatic sign-in attempts were made.')
        else:
            raise LoginError(f'Instagram sign-in did not finish within {minutes} minutes. Sign in once by hand: '
                             'python -m collectors.instagram --login-only (from the project folder).')
        self.progress.pause(random.uniform(3.0, 5.0))
        self.save()
        self.progress.running()
        self.log.info('Signed in to Instagram; session saved.')

    def save(self):
        """Store the session (Instagram refreshes cookies during a run). Skipped while signed out, so a failed
        sign-in never overwrites a saved session with an empty one."""
        if self.closed or not self.session_cookie():
            return False
        try:
            save_storage_state(self.context, self.auth_file)
        except (PlaywrightError, OSError) as error:
            self.log.warning(f'Could not save the Instagram session: {error}')
            return False
        self.log.debug('Instagram session saved.')
        return True

    def _refuse_optional_cookies(self, page, minutes=COOKIE_BANNER_MINUTES):
        """Click a refuse-optional-cookies button. A banner without one (other wording or language) is left to
        the person: announced, and waited for, so typing the sign-in never runs into it."""
        for label in ESSENTIAL_COOKIE_BUTTONS:
            try:
                button = page.get_by_role('button', name=label)
                if button.count():
                    button.first.click(timeout=2000)
                    return
            except PlaywrightError:
                continue
        if not self._cookie_banner_visible(page):
            return
        self.progress.needs_human("Instagram shows a cookie banner. Choose an option in the collector's browser window "
                                  "(the collector only clicks 'essential cookies only' choices itself).",
                                  seconds=minutes * 60)
        clock = self.progress.clock
        deadline = clock() + minutes * 60
        while clock() < deadline and self._cookie_banner_visible(page):
            self.progress.pause(2)
        self.progress.running()

    @staticmethod
    def _cookie_banner_visible(page):
        try:
            buttons = page.get_by_role('button', name=COOKIE_BUTTON_TEXT)
            return buttons.count() > 0 and buttons.first.is_visible()
        except PlaywrightError:
            return False

    def _submit_credentials(self, page):
        user_box = page.locator(USERNAME_FIELD).first
        user_box.wait_for(state='visible', timeout=20000)
        user_box.click()
        user_box.press_sequentially(self.username, delay=random.randint(60, 120))
        password_box = page.locator(PASSWORD_FIELD).first
        password_box.click()
        password_box.press_sequentially(self.password, delay=random.randint(60, 120))
        self.progress.pause(random.uniform(0.5, 1.0))
        password_box.press('Enter')

    @staticmethod
    def _password_rejected(page):
        try:
            text = page.locator('body').inner_text(timeout=1000).lower()
        except PlaywrightError:
            return False
        return any(phrase in text for phrase in WRONG_PASSWORD_TEXT)


@dataclass
class Browser:
    browser: object
    context: object
    page: object
    session: InstagramSession


def open_browser(playwright, settings, progress, log):
    """Start the browser with the saved session and make sure it is signed in."""
    saved = settings.auth_file.exists()
    log.info(f'Starting the browser (saved Instagram session: {"found" if saved else "none yet"}).')
    browser, launched = launch_chromium(playwright, settings.browser_channel)
    try:
        context = new_context_with_session(browser, settings.auth_file, log, 'Instagram', viewport=VIEWPORT)
        page = context.new_page()
        progress.use_sleep(lambda seconds: page.wait_for_timeout(seconds * 1000))
        session = InstagramSession(context, settings.auth_file, progress, log, settings.username, settings.password)
        progress.stage('login')
        session.ensure_logged_in(page)
        session.save()   # the cookies Instagram refreshed while opening: saved even if the run is killed later
        progress.every(SAVE_EVERY_SECONDS, session.save, 'Saving the Instagram session')
        if not settings.login_only:
            enable_resource_filter(context, log)
    except BaseException:
        progress.use_sleep(None)
        close_quietly(browser)
        raise
    log.info(f'Browser ready ({launched}) and signed in to Instagram.')
    return Browser(browser, context, page, session)


def open_api_page(opened, log):
    """A second tab on instagram.com for the comment requests. The search tab keeps scrolling while comments are
    fetched, and a sign-in check (which navigates) can never move it off its results."""
    page = opened.context.new_page()
    page.goto(HOME_URL, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
    opened.page.bring_to_front()
    log.debug('Opened a second tab for comment requests.')
    return page


def close_browser(opened, log):
    """Save the (refreshed) session, then close the browser."""
    opened.session.save()
    opened.session.closed = True
    close_quietly(opened.browser)
    log.info('Browser closed.')
