"""How long each platform's saved sign-in lasts on this machine.

A manifest's optional "session" block says where its collector keeps the sign-in and which cookie carries it:

    "session": {"storage_state": ["%IG_AUTH_FILE%", "%LOCALAPPDATA%\\Tributary\\instagram\\auth.json"],
                "cookie": "sessionid", "domain": "instagram.com", "credentials_env": ["IG_USERNAME", "IG_PASSWORD"]}

"storage_state" lists Playwright session files (the first that exists counts). %NAME% is filled from the
environment, .env included; a path naming an unset variable is skipped. Only each cookie's name, domain and expiry date are used: its value is
never read out, shown or stored. The platform itself sets the expiry when someone signs in; every collector run
saves the refreshed session again, so a platform that extends it keeps the later date.
"""

from datetime import datetime, timezone
import json
from pathlib import Path
import re

WARN_DAYS = 30


def expand_paths(templates, env):
    """Paths from templates like "%LOCALAPPDATA%\\Tributary\\x.json"; one naming an unset variable is skipped."""
    if isinstance(templates, str):
        templates = [templates]
    paths = []
    for template in templates or []:
        names = re.findall(r'%([^%]+)%', template)
        if any(not env.get(name) for name in names):
            continue
        paths.append(Path(re.sub(r'%([^%]+)%', lambda found: env[found.group(1)], template)).expanduser())
    return paths


def _later(current, moment):
    """The later of two expiries; a datetime beats 'session' (a cookie without an expiry date)."""
    if not isinstance(moment, datetime):
        return current or moment
    return moment if not isinstance(current, datetime) or moment > current else current


def storage_state_expiry(path, cookie, domain):
    """Latest expiry (aware datetime) of `cookie` for `domain` in a Playwright storage-state file: 'session' when
    the cookie has no expiry date, None when it is not there. ValueError for an unreadable file."""
    try:
        state = json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError) as error:
        raise ValueError(f'{path} is unreadable ({type(error).__name__})') from error
    cookies = state.get('cookies') if isinstance(state, dict) else None
    found = None
    for item in cookies if isinstance(cookies, list) else []:
        if not isinstance(item, dict) or item.get('name') != cookie or not item.get('value'):
            continue
        if domain not in str(item.get('domain', '')):
            continue
        expires = item.get('expires')
        if isinstance(expires, bool) or not isinstance(expires, (int, float)) or expires <= 0:
            found = _later(found, 'session')
            continue
        try:
            found = _later(found, datetime.fromtimestamp(expires, timezone.utc))
        except (OverflowError, OSError, ValueError):
            continue
    return found


def session_status(manifest, env, now=None):
    """What the platform's saved sign-in looks like, or None when its manifest has no "session" block (or it runs
    on another machine). A dict with:
        state      ok | expiring (under WARN_DAYS left) | expired | missing | unreadable
        expires    'YYYY-MM-DD' or None          days_left  whole days, or None
        automatic  True when the credentials for an automatic sign-in are set (credentials_env)
        message    one line for people, e.g. 'signed in until 2027-11-27 (364 days left)'"""
    block = manifest.get('session')
    if not isinstance(block, dict) or manifest.get('mode') == 'remote':
        return None
    now = now or datetime.now(timezone.utc)
    cookie, domain = block.get('cookie', ''), block.get('domain', '')
    credentials = list(block.get('credentials_env') or [])
    status = {'platform': manifest.get('platform'), 'label': manifest.get('display_name') or manifest.get('platform'),
              'state': 'missing', 'expires': None, 'days_left': None, 'credentials_env': credentials,
              'automatic': bool(credentials) and all((env.get(name) or '').strip() for name in credentials),
              'renew': manifest.get('login_help') or ''}
    try:
        expiry = None
        for path in expand_paths(block.get('storage_state'), env):
            if path.is_file():
                expiry = storage_state_expiry(path, cookie, domain)
                break
    except ValueError as error:
        status.update(state='unreadable', message=f'saved sign-in could not be checked: {error}')
        return status
    if expiry is None:
        status['message'] = 'not signed in on this machine yet'
    elif expiry == 'session':
        status.update(state='ok', message='signed in (the sign-in has no end date)')
    else:
        days = (expiry - now).total_seconds() / 86400
        status.update(expires=expiry.date().isoformat(), days_left=max(0, int(days)))
        if days <= 0:
            status.update(state='expired', message=f'sign-in ended on {status["expires"]}')
        elif days < WARN_DAYS:
            status.update(state='expiring', message=f'sign-in ends on {status["expires"]} '
                                                    f'(in {status["days_left"]} days)')
        else:
            status.update(state='ok', message=f'signed in until {status["expires"]} ({status["days_left"]} days left)')
    return status


def all_statuses(manifests, env, now=None):
    return [status for manifest in manifests.values() if (status := session_status(manifest, env, now))]
