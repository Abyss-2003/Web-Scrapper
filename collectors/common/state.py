"""Resume state: one small JSON file recording which items (posts, threads) are finished.

    {"version": 1, "items": {"Df1-VeCPfcS": {"status": "done", "comments": 100, "updated_at_utc": "..."}}}

A rerun on the same folder (a pipeline retry, or the same command again) reads it and skips finished items.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time


def utc_now():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


class ItemState:
    VERSION = 1

    def __init__(self, path):
        self.path = Path(path)
        self.items = {}
        self.recovered = None   # where an unreadable state file was moved, if that happened
        try:
            data = json.loads(self.path.read_text(encoding='utf-8'))
        except FileNotFoundError:
            return
        except (ValueError, UnicodeDecodeError):
            data = None
        if isinstance(data, dict) and isinstance(data.get('items'), dict):
            self.items = data['items']
            return
        # Damaged (half-written by an old version, edited by hand): keep it for inspection, start clean.
        aside = self.path.with_name(f'{self.path.stem}.unreadable-{int(time.time())}{self.path.suffix}')
        try:
            os.replace(self.path, aside)
            self.recovered = aside
        except OSError:
            pass

    def status(self, item_id):
        entry = self.items.get(str(item_id))
        return entry.get('status') if isinstance(entry, dict) else None

    def ids(self, *statuses):
        return {key for key, entry in self.items.items() if isinstance(entry, dict) and entry.get('status') in statuses}

    def mark(self, item_id, status, **details):
        """Record an item's status (and details) and save. Returns False if the file could not be written;
        the state is still kept in memory for this run."""
        self.items[str(item_id)] = {'status': status, **details, 'updated_at_utc': utc_now()}
        return self.save()

    def save(self):
        payload = json.dumps({'version': self.VERSION, 'items': self.items}, ensure_ascii=False, indent=1)
        temp = self.path.with_name(f'.{self.path.name}.tmp')
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temp.write_text(payload, encoding='utf-8')
            for pause in (0.2, 0.5, 1.0, None):
                try:
                    os.replace(temp, self.path)
                    return True
                except PermissionError:
                    if pause is None:
                        raise
                    time.sleep(pause)
        except OSError:
            try:
                temp.unlink(missing_ok=True)
            except OSError:
                pass
        return False
