"""Private, run-local YouTube snapshots and versioned analysis results."""

from contextlib import contextmanager, closing
import hashlib
import json
import sqlite3

from pipeline.util import atomic_write_json, read_json, topic_slug, utc_now_iso


def fingerprint(*parts):
    data = json.dumps(parts, ensure_ascii=True, separators=(',', ':'))
    return hashlib.sha256(data.encode()).hexdigest()


class Cache:
    def __init__(self, db, refresh):
        self.db, self.refresh = db, refresh

    def get(self, key):
        if self.refresh:
            return None
        row = self.db.execute('SELECT value FROM results WHERE key=?', (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def put(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO results VALUES (?, ?)', (key, json.dumps(value, allow_nan=False)))

    def save(self):
        self.db.commit()


@contextmanager
def open_cache(run_dir, refresh):
    path = run_dir / 'analysis' / 'cache.sqlite3'
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with closing(sqlite3.connect(path)) as db:
            db.execute('CREATE TABLE IF NOT EXISTS results (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
            cache = Cache(db, refresh)
            yield cache
            cache.save()
    except sqlite3.Error as error:
        raise ValueError(f'Cannot use analysis cache {path}: {error}') from None


def _read_snapshot(path, warnings):
    try:
        saved = read_json(path)
        if saved is None:
            return {}
        if (isinstance(saved, dict) and isinstance(saved.get('comments'), list)
                and all(isinstance(r, dict) and isinstance(r.get('text'), str) for r in saved['comments'])
                and isinstance(saved.get('limits'), list) and isinstance(saved.get('complete'), bool)
                and isinstance(saved.get('warnings'), list) and all(isinstance(w, str) for w in saved['warnings'])):
            return saved
    except (ValueError, RecursionError):
        pass
    warnings.append('Invalid saved YouTube snapshot ignored.')
    return {}


def youtube_records(run_dir, topic, window, client, refresh, warnings, *, incremental=False):
    """Reuse only the matching collection window. A failed refresh keeps the last good snapshot."""
    path = run_dir / 'raw' / 'youtube' / topic_slug(topic) / 'comments.json'
    saved = _read_snapshot(path, warnings)
    dates = [window.start, window.end]
    previous = saved.get('window')
    # A running collection's upper bound advances between YouTube polls.
    compatible = (isinstance(previous, list) and len(previous) == 2 and previous[0] == dates[0]
                  and type(previous[1]) is int and 0 < previous[1] <= dates[1])
    if saved.get('topic') != topic or (previous != dates and not (compatible and (incremental or client is None))):
        saved = {}
    if client is None:
        warnings.extend(saved.get('warnings', []))
        return saved.get('comments', []), 'saved' if saved else 'offline'
    limits = [client.max_videos, client.max_comments, client.per_video, client.max_seconds, client.max_requests]
    if saved and saved['limits'] != limits:
        saved = {}
    if saved and not refresh and (not client.key or saved['complete']):
        warnings.extend(saved['warnings'])
        return saved['comments'], 'saved'
    result = client.fetch(topic, window)
    warnings.extend(result.warnings)
    complete = all(w in ('YouTube video or thread unavailable', 'YouTube reply thread unavailable')
                   for w in result.warnings)
    if not complete and saved and (saved['complete'] or len(saved['comments']) >= len(result.records)):
        warnings.append('YouTube refresh incomplete. Reusing saved comments.')
        return saved['comments'], 'saved'
    if complete or result.records:
        atomic_write_json(path, dict(topic=topic, window=dates, limits=limits, fetchedAt=utc_now_iso(),
                                     comments=result.records, complete=complete, warnings=result.warnings))
    return result.records, 'fetched' if complete else 'partial'
