"""accounts.json: the sign-in details and the saved sessions of all three platforms, in one place.

    {
      "auth_dir": "auth",
      "x":         {"username": "...", "password": "...", "email": ""},
      "instagram": {"username": "...", "password": "..."},
      "reddit":    {"username": "...", "password": "..."}
    }

- The saved sessions (Playwright cookie files) live in `auth_dir`: auth/x_auth.json, auth/instagram_auth.json and
  auth/reddit_auth.json. A relative auth_dir is relative to the folder of accounts.json (the project folder), so
  copying or syncing the project folder carries the sign-ins to another computer: sign in by hand once, and every
  machine reuses that session.
- When a session file is missing (or the platform ended the session), the collector signs in by itself with the
  username and password from this file; without them it waits for a person to sign in in its window.

Both files work like passwords: accounts.json and auth/ are git-ignored. Keep them out of anything shared.
Where a value comes from, first match wins:
    credentials   accounts.json, then the environment (.env): X_USERNAME/X_PASSWORD, IG_*, REDDIT_*
    session file  IG_AUTH_FILE / REDDIT_AUTH_FILE / X_AUTH_FILE when set, then <auth_dir>/<platform>_auth.json
TRIBUTARY_ACCOUNTS names another accounts.json (the pipeline sets it for every collector it starts).
"""

import json
import os
from pathlib import Path
import shutil

from collectors.common.env import REPO_ROOT, private_dir

ACCOUNTS_ENV = 'TRIBUTARY_ACCOUNTS'
DEFAULT_AUTH_DIR = 'auth'
PLATFORMS = {
    # platform: (session file name, session file variable, {accounts.json key: environment variable})
    'x': ('x_auth.json', 'X_AUTH_FILE',
          {'username': 'X_USERNAME', 'password': 'X_PASSWORD', 'email': 'X_EMAIL', 'phone': 'X_PHONE'}),
    'instagram': ('instagram_auth.json', 'IG_AUTH_FILE', {'username': 'IG_USERNAME', 'password': 'IG_PASSWORD'}),
    'reddit': ('reddit_auth.json', 'REDDIT_AUTH_FILE',
               {'username': 'REDDIT_USERNAME', 'password': 'REDDIT_PASSWORD'}),
}


class AccountsError(ValueError):
    """accounts.json exists but cannot be used (not JSON, wrong shape)."""


def accounts_path(env=None):
    env = os.environ if env is None else env
    return Path(env.get(ACCOUNTS_ENV) or REPO_ROOT / 'accounts.json')


def load_accounts(path=None):
    """The accounts.json content ({} when there is none). AccountsError for a file that cannot be used."""
    path = Path(path) if path else accounts_path()
    try:
        raw = json.loads(path.read_text(encoding='utf-8-sig'))
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError) as error:
        raise AccountsError(f'{path} could not be read ({type(error).__name__}).') from None
    except json.JSONDecodeError as error:
        raise AccountsError(f'{path} is not valid JSON: line {error.lineno}, column {error.colno}: {error.msg}') from None
    if not isinstance(raw, dict):
        raise AccountsError(f'{path} must hold a JSON object like {{"instagram": {{"username": "...", ...}}}}.')
    for platform in PLATFORMS:
        block = raw.get(platform)
        if block is not None and not isinstance(block, dict):
            raise AccountsError(f'{path}: "{platform}" must be an object with "username" and "password".')
        for key, value in (block or {}).items():
            if not isinstance(value, str):
                raise AccountsError(f'{path}: {platform}.{key} must be text (in quotes).')
    if raw.get('auth_dir') is not None and not isinstance(raw.get('auth_dir'), str):
        raise AccountsError(f'{path}: "auth_dir" must be a folder path (text).')
    return raw


def auth_dir(accounts=None, path=None):
    """The folder holding the saved sessions (absolute)."""
    path = Path(path) if path else accounts_path()
    accounts = load_accounts(path) if accounts is None else accounts
    folder = Path(os.path.expandvars(accounts.get('auth_dir') or DEFAULT_AUTH_DIR)).expanduser()
    return folder if folder.is_absolute() else (path.parent / folder).resolve()


def auth_file(platform, accounts=None, path=None, env=None):
    """The session file of a platform: its *_AUTH_FILE variable when set, else <auth_dir>/<platform>_auth.json."""
    env = os.environ if env is None else env
    name, variable, _ = PLATFORMS[platform]
    if (env.get(variable) or '').strip():
        return Path(env[variable].strip()).expanduser()
    return auth_dir(accounts, path) / name


def credentials(platform, accounts=None, env=None):
    """{'username': ..., 'password': ..., ...} for the platform: accounts.json first, then the environment.
    Each field is taken separately, but a username and password always come from the same place."""
    env = os.environ if env is None else env
    accounts = load_accounts() if accounts is None else accounts
    block = accounts.get(platform) or {}
    fields = PLATFORMS[platform][2]
    from_file = {key: block.get(key, '') for key in fields}
    from_env = {key: env.get(variable, '') for key, variable in fields.items()}
    source = from_file if (from_file.get('username', '').strip() or from_file.get('password')) else from_env
    found = {}
    for key in fields:
        value = source.get(key) or ''
        found[key] = value if key == 'password' else value.strip()
    return found


def account_env(accounts=None, path=None, env=None):
    """Environment variables for the collectors from accounts.json: the credentials it names, every platform's
    session file (unless already set) and the accounts.json path itself. Values are secrets: never log them."""
    env = os.environ if env is None else env
    path = Path(path) if path else accounts_path(env)
    accounts = load_accounts(path) if accounts is None else accounts
    result = {ACCOUNTS_ENV: str(path.resolve()), 'TRIBUTARY_AUTH_DIR': str(auth_dir(accounts, path))}
    for platform, (_, variable, fields) in PLATFORMS.items():
        if not (env.get(variable) or '').strip():
            result[variable] = str(auth_dir(accounts, path) / PLATFORMS[platform][0])
        block = accounts.get(platform) or {}
        if (block.get('username') or '').strip() or block.get('password'):
            for key, name in fields.items():
                result[name] = block.get(key, '') if key == 'password' else (block.get(key) or '').strip()
    return result


def adopt_legacy_session(platform, target, log=None):
    """Copy the session an earlier version saved in %LOCALAPPDATA%\\Tributary\\<platform>\\auth.json into the
    portable session file when that file does not exist yet, so nobody signs in again after the move. Returns True
    when a session was copied."""
    target = Path(target)
    legacy = private_dir(platform) / 'auth.json'
    if target.exists() or not legacy.is_file():
        return False
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(legacy, target)
    except OSError as error:
        if log:
            log.warning(f'The earlier saved {platform} session ({legacy}) could not be copied to {target}: {error}')
        return False
    if log:
        log.info(f'Moved the saved {platform} session to {target} (it now travels with the project folder).')
    return True
