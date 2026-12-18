"""Playwright helpers shared by browser-based collectors."""

import os
from functools import wraps
from pathlib import Path
from urllib.parse import urlsplit
from weakref import WeakSet

from playwright.sync_api import Error as PlaywrightError

# Raised when the page, its context or the whole browser is gone (window closed, browser crashed).
CLOSED_MARKERS = ('has been closed', 'target closed', 'browser has been closed', 'connection closed')

TEXT_SNIPPET_CHARS = 600   # how much of a non-JSON answer (an HTML block page) is returned for classification

TRACKING_SCRIPT_DOMAINS = ('doubleclick.net', 'google-analytics.com', 'googlesyndication.com', 'googletagmanager.com')
VIDEO_DOMAINS = ('video.twimg.com', 'cdninstagram.com', 'fbcdn.net', 'v.redd.it')
VIDEO_FILE_EXTENSIONS = ('.mp4', '.m4s', '.webm', '.ts')
_sign_in_pages = WeakSet()

FETCH_JSON_SCRIPT = """async ([urls, headers, csrfCookie, csrfHeader, timeoutMs, stagger, exposeHeaders, snippetChars]) => {
    const jar = {};
    for (const part of document.cookie.split(';')) {
        const at = part.indexOf('=');
        if (at > 0) jar[part.slice(0, at).trim()] = part.slice(at + 1).trim();
    }
    const sendHeaders = Object.assign({}, headers);
    if (csrfCookie && csrfHeader && jar[csrfCookie]) sendHeaders[csrfHeader] = jar[csrfCookie];
    const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
    const one = async (url, delay) => {
        if (delay > 0) await sleep(delay);
        const ctrl = new AbortController();
        const timer = setTimeout(() => ctrl.abort(), timeoutMs);
        try {
            const response = await fetch(url, {credentials: 'include', signal: ctrl.signal, headers: sendHeaders});
            const text = await response.text();
            let data = null;
            try { data = JSON.parse(text); } catch (e) {}
            const result = {status: response.status, data: data};
            if (data === null && snippetChars) result.text = text.slice(0, snippetChars);
            if (exposeHeaders && exposeHeaders.length) {
                result.headers = {};
                for (const name of exposeHeaders) {
                    const value = response.headers.get(name);
                    if (value !== null) result.headers[name.toLowerCase()] = value;
                }
            }
            return result;
        } catch (e) {
            const message = e && e.name === 'AbortError' ? `timed out after ${timeoutMs / 1000}s` : String(e);
            return {status: 0, data: null, error: message};
        } finally {
            clearTimeout(timer);
        }
    };
    let delay = 0;
    return Promise.all(urls.map((url, i) => {
        if (i > 0) delay += stagger[0] + Math.random() * (stagger[1] - stagger[0]);
        return one(url, delay);
    }));
}"""


def is_closed_error(error):
    """True when Playwright says the page or browser no longer exists (retrying cannot help)."""
    return isinstance(error, PlaywrightError) and any(marker in str(error).lower() for marker in CLOSED_MARKERS)


def launch_chromium(playwright, channel='chrome', headless=None):
    """Launch installed Google Chrome by default (nothing extra to download); fall back to Playwright's own
    Chromium when that browser is not installed. Returns (browser, what was launched).

    headless: True or False, or None to follow SCRAPER_HEADLESS (1 = no window; the default 0 shows the window).
    On a server without a screen (Google Cloud) set SCRAPER_HEADLESS=1, or run under a virtual display."""
    if headless is None:
        headless = os.environ.get('SCRAPER_HEADLESS', '0') == '1'
    if channel and channel != 'chromium':
        try:
            return playwright.chromium.launch(channel=channel, headless=headless), channel
        except PlaywrightError as error:
            text = str(error).lower()
            if 'is not found' not in text and "doesn't exist" not in text and 'not installed' not in text:
                raise
    return playwright.chromium.launch(headless=headless), 'chromium'


def is_storage_state_error(error, auth_file):
    """Playwright could not read the saved session file itself (damaged, not JSON), as opposed to other failures."""
    text = str(error).lower()
    return 'storage state' in text or 'storagestate' in text or str(auth_file).lower() in text


def new_context_with_session(browser, auth_file, log, platform, **options):
    """A browser context with the saved session (cookies) when `auth_file` exists. A damaged file is reported
    and skipped (a fresh, signed-out context is returned) instead of ending the run."""
    auth_file = Path(auth_file)
    if not auth_file.exists():
        return browser.new_context(**options)
    try:
        return browser.new_context(storage_state=str(auth_file), **options)
    except PlaywrightError as error:
        if not is_storage_state_error(error, auth_file):
            raise
        log.warning(f'The saved {platform} session file could not be read ({error}); continuing without it.')
        return browser.new_context(**options)


def _matches_domain(host, domains):
    return any(host == domain or host.endswith('.' + domain) for domain in domains)


def _is_optional_request(request):
    kind = request.resource_type
    if kind == 'image':
        return True
    if kind not in ('media', 'script', 'fetch', 'xhr'):
        return False
    url = urlsplit(request.url)
    path = url.path.lower()
    if kind == 'media':
        return not path.endswith(('.m3u8', '.mpd'))   # keep player manifests and their metadata
    host = url.hostname or ''
    if kind == 'script':
        return _matches_domain(host, TRACKING_SCRIPT_DOMAINS)
    # Players can fetch segments via JavaScript. Keep manifests and metadata/API responses available.
    return path.endswith(VIDEO_FILE_EXTENSIONS) and _matches_domain(host, VIDEO_DOMAINS)


def _filter_page_resource(route):
    request = route.request
    if _is_optional_request(request):
        try:
            page = request.frame.page
        except PlaywrightError:
            # A service worker request may have no frame. Leave it available to the site.
            pass
        else:
            if page not in _sign_in_pages:
                return route.abort('blockedbyclient')
    return route.fallback()


def enable_resource_filter(context, log):
    """Skip asset downloads in every collector tab after the initial sign-in."""
    if os.environ.get('SCRAPER_BLOCK_RESOURCES', '1') == '0':
        return
    context.route('**/*', _filter_page_resource)
    log.info('Skipping image and video downloads and known ad and analytics scripts during collection.')


def with_sign_in_resources(method):
    """Keep all resources available on a tab while it signs in again during collection."""
    @wraps(method)
    def sign_in(session, page, *args, **kwargs):
        if page in _sign_in_pages:
            return method(session, page, *args, **kwargs)
        _sign_in_pages.add(page)
        try:
            return method(session, page, *args, **kwargs)
        finally:
            _sign_in_pages.discard(page)
    return sign_in


def close_quietly(browser):
    """Close the browser; one that is already gone is fine."""
    try:
        browser.close()
    except PlaywrightError:
        pass


def save_storage_state(context, path):
    """Write the browser's cookies and local storage atomically. The file works like a password: keep it private."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f'.{path.name}.tmp')
    context.storage_state(path=str(temp))
    os.replace(temp, path)


def fetch_json_many(page, urls, headers=None, csrf_cookie=None, csrf_header=None, timeout_ms=30000,
                    stagger_ms=(150, 450), expose_headers=(), text_snippet=False):
    """GET several JSON URLs from inside the signed-in page, so its cookies and origin are used. Starts are
    staggered by a random 150-450 ms, like a person's browser. Each request is cut off after timeout_ms, so a
    dropped connection cannot hang the run. Returns one {"status", "data", "error"?} dict per URL, in order.

    expose_headers: response headers to return as "headers" ({lower-case name: value}, missing ones left out),
    e.g. a platform's rate-limit budget. text_snippet: when an answer is not JSON (a block or error page), also
    return its first TEXT_SNIPPET_CHARS characters as "text", so the caller can tell what the page said."""
    if not urls:
        return []
    return page.evaluate(FETCH_JSON_SCRIPT, [list(urls), dict(headers or {}), csrf_cookie, csrf_header,
                                             int(timeout_ms), list(stagger_ms), [str(name) for name in expose_headers],
                                             TEXT_SNIPPET_CHARS if text_snippet else 0])
