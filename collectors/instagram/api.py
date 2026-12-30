"""Instagram's web API, called from inside the signed-in page (the browser's own cookies are used), and the
sorting of every answer into one of six kinds the collector knows how to handle:

    ok            data arrived
    login         Instagram wants a sign-in            -> check the session, sign in again once
    rate_limited  Instagram asks to slow down          -> long, announced wait
    blocked       security check (checkpoint)          -> stop at once (InstagramBlockedError)
    gone          400/404: deleted or invalid item     -> record it, never retry
    error         timeout, 5xx, unreadable answer      -> back off and retry
"""


from playwright.sync_api import Error as PlaywrightError

from collectors.common.browser import fetch_json_many, is_closed_error

IG_APP_ID = '936619743392459'   # the public app id Instagram's web client sends with every /api/v1/ request
API_HEADERS = {'X-IG-App-ID': IG_APP_ID, 'X-Requested-With': 'XMLHttpRequest', 'Accept': 'application/json'}
TIMEOUT_MS = 30000

OK, LOGIN, RATE_LIMITED, BLOCKED, GONE, ERROR = 'ok', 'login', 'rate_limited', 'blocked', 'gone', 'error'

RATE_LIMIT_HINTS = ('please wait', 'few minutes', 'rate limit', 'too many', 'spam', 'feedback_required',
                    'try again later')
BLOCK_HINTS = ('checkpoint_required', 'challenge_required', 'checkpoint', 'consent_required')


class InstagramBlockedError(RuntimeError):
    """Instagram flagged the account (security check). Continuing would risk a longer block."""

    def __init__(self, detail=''):
        super().__init__(
            f'Instagram flagged this account and wants a security check ({detail or "checkpoint"}). Open instagram.com '
            'in a normal browser, complete the check and leave the account alone for a few hours. Everything '
            'collected so far is saved; a rerun continues where this one stopped.')


def comments_url(media_id, query=''):
    """Top-level comments of a post (each with its reply count)."""
    url = f'/api/v1/media/{media_id}/comments/?can_support_threading=true&permalink_enabled=false'
    return f'{url}&{query}' if query else url


def replies_url(media_id, comment_id, query=''):
    """Replies to one top-level comment."""
    url = f'/api/v1/media/{media_id}/comments/{comment_id}/child_comments/?'
    return f'{url}{query}' if query else url.rstrip('?')


def classify(result):
    """One answer -> (kind, short message for the log). `result` is {"status", "data", "error"?}."""
    status = result.get('status') or 0
    data = result.get('data')
    message, hints = '', ''
    if isinstance(data, dict):
        message = str(data.get('message') or '')
        hints = ' '.join(str(data.get(key) or '') for key in ('message', 'error_type', 'feedback_title', 'feedback_message'))
    hints = f'{hints} {result.get("error") or ""}'.lower()
    message = message or str(result.get('error') or '')

    if status == 200 and isinstance(data, dict) and data.get('status', 'ok') == 'ok':
        return OK, message
    if any(hint in hints for hint in BLOCK_HINTS) or (isinstance(data, dict) and data.get('checkpoint_url')):
        return BLOCKED, message
    if 'login_required' in hints or (isinstance(data, dict) and data.get('require_login')):
        return LOGIN, message
    if status == 429 or any(hint in hints for hint in RATE_LIMIT_HINTS):
        return RATE_LIMITED, message
    # A bare 401/403 almost always means the session was dropped: check it once rather than back off blindly.
    if status in (401, 403):
        return LOGIN, message
    if status in (400, 404):
        return GONE, message
    return ERROR, message   # timeouts (status 0), 5xx, a web page instead of JSON


class ApiClient:
    """GETs Instagram web API URLs from inside the signed-in page."""

    def __init__(self, page, session, progress, log, timeout_ms=TIMEOUT_MS):
        self.page = page
        self.session = session
        self.progress = progress
        self.log = log
        self.timeout_ms = timeout_ms
        self.requests = 0

    def get_many(self, urls):
        """One answer per URL, sent together. If the page broke mid-request (a navigation, a reload) every answer
        is an error, so the caller backs off. A closed browser raises: no retry can help with that."""
        self.requests += len(urls)
        try:
            return fetch_json_many(self.page, urls, API_HEADERS, 'csrftoken', 'X-CSRFToken', self.timeout_ms)
        except PlaywrightError as error:
            if is_closed_error(error):
                raise
            return [{'status': 0, 'data': None, 'error': f'page error: {error}'} for _ in urls]

    def log_answer(self, url, result, kind, message):
        self.log.debug(f'API GET {url} -> {result.get("status", 0)} [{kind}]' + (f' ({message})' if message else ''))

    def sign_in_again(self):
        self.log.warning('Instagram says sign-in is required. Checking the session...')
        self.session.ensure_logged_in(self.page)
