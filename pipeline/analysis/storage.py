"""Private, run-local YouTube snapshots and versioned analysis results."""

from contextlib import contextmanager, closing
import hashlib
import json
import sqlite3
import time

from pipeline.util import atomic_write_json, iso_to_ts, read_json, topic_slug, utc_now_iso
from .corpus import text_key

NON_FATAL_WARNINGS = frozenset(('YouTube video or thread unavailable', 'YouTube reply thread unavailable'))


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


def _merge_records(new_records, saved_records, window, limit):
    merged, ids, seen = [], set(), set()
    for record in (*new_records, *saved_records):
        text = record.get('text')
        if not isinstance(text, str) or not text.strip():
            continue
        if not window.contains(iso_to_ts(record.get('publishedAt'))):
            continue
        comment_id = record.get('commentId')
        if isinstance(comment_id, str) and comment_id:
            if comment_id in ids:
                continue
            ids.add(comment_id)
        key = text_key(text)
        if key in seen:
            continue
        seen.add(key)
        merged.append(record)
        if len(merged) >= limit:
            break
    return merged


def youtube_records(run_dir, topic, window, client, refresh, warnings, *, incremental=False, related_topics=()):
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
    limits = [
        client.max_videos, client.max_comments, client.per_video, client.max_seconds, client.max_requests,
        client.query_target, client.max_reply_requests, client.search_lookback_days, client.search_pages,
        client.search_seconds, client.max_query_variants, client.comment_order,
        client.ollama_url, client.ollama_model,
    ]
    if saved and saved['limits'] != limits:
        saved = {}
    if saved and not refresh and (not client.key or saved['complete']):
        warnings.extend(saved['warnings'])
        return saved['comments'], 'saved'
    related = list(related_topics or ())
    known_videos = [v for v in (saved.get('videoIds') or ()) if isinstance(v, str) and v]
    now = int(time.time())
    search_at = saved.get('searchAt') if isinstance(saved.get('searchAt'), int) else 0
    reuse_videos = (
        incremental and bool(saved.get('complete')) and bool(known_videos)
        and saved.get('relatedTopics', []) == related
        and client.search_seconds > 0 and now - search_at < client.search_seconds
    )
    result = client.fetch(topic, window, related_topics=related,
                          known_videos=known_videos if reuse_videos else (),
                          search_videos=not reuse_videos)
    warnings.extend(result.warnings)
    complete = all(w in NON_FATAL_WARNINGS for w in result.warnings)
    records = _merge_records(result.records, saved.get('comments', []), window, client.max_comments) if (incremental and saved) else result.records
    if not complete and saved and (saved['complete'] or len(saved['comments']) >= len(records)):
        warnings.append('YouTube refresh incomplete. Reusing saved comments.')
        return saved['comments'], 'saved'
    if complete or records:
        atomic_write_json(path, dict(
            topic=topic, window=dates, limits=limits, fetchedAt=utc_now_iso(),
            searchAt=search_at if reuse_videos else now,
            videoIds=result.video_ids or known_videos,
            relatedTopics=related,
            comments=records, complete=complete, warnings=result.warnings,
        ))
    return records, 'fetched' if complete else 'partial'
