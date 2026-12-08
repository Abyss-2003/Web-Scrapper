"""Where collectors find their secrets.

- The repository's .env file (git-ignored): passwords and settings as KEY=VALUE lines. The pipeline's workers
  already pass these to collectors; load_dotenv() gives a collector started by hand the same values.
- A private folder outside the project for saved logins (browser sessions). The project folder is synced to
  OneDrive, and a saved session works like a password, so it must not live there.
"""

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]   # the project folder (repository root)


def load_dotenv(path=None, override=False):
    """Copy KEY=VALUE lines from the repository's .env into os.environ. Real environment variables win
    unless override is set. Returns the names that were set (never the values: they are secrets)."""
    path = Path(path) if path else REPO_ROOT / '.env'
    try:
        lines = path.read_text(encoding='utf-8-sig').splitlines()
    except FileNotFoundError:
        return []
    loaded = []
    for line in lines:
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        key, value = line.split('=', 1)
        key = key.strip().removeprefix('export ').strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in '"\'':
            value = value[1:-1]
        if key and (override or key not in os.environ):
            os.environ[key] = value
            loaded.append(key)
    return loaded


def private_dir(platform):
    """%LOCALAPPDATA%\\Tributary\\<platform> on Windows (~/.local/share/Tributary/<platform> elsewhere)."""
    base = os.environ.get('LOCALAPPDATA') or str(Path.home() / '.local' / 'share')
    return Path(base) / 'Tributary' / platform
