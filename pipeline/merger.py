"""Merge the per-platform CSVs into one dataset with one schema.

Two layers, so nothing is lost and nothing is coupled:
  raw/<platform>/<topic>/comments.csv     exactly what each collector wrote, its own columns (never modified)
  unified/comments_all.csv                all platforms and topics, common columns + platform_extra (JSON)
  unified/posts_all.csv                   the same for posts, when collectors provide them
  unified/merge_manifest.json             rows per platform and topic, column mapping used, warnings, gaps
  topics/<topic>/comments.csv, posts.csv  one topic's rows from every platform (same columns as unified/)

Column mapping per platform: the manifest's "column_map" first, then well-known aliases (likes, score,
upvotes -> like_count, ...). Every source column that is not mapped goes into platform_extra.

Live merging: a task whose collector may still be writing (running, queued, waiting to retry) is read from a
snapshot, unified/.live/<task>.<kind>.csv, copied in one quick read and cut after its last complete record.
On Windows a collector cannot replace a file while anyone has it open, so the original is held open only for
that copy (milliseconds); the collectors retry a replace that collides with it.
"""

import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time

from pipeline.contract import TERMINAL_STATES, UNIFIED_COMMENT_COLUMNS, UNIFIED_POST_COLUMNS
from pipeline.util import atomic_write_bytes, atomic_write_json, topic_slug, utc_now_iso

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))

SNAPSHOT_RETRY_PAUSES = (0.05, 0.1, 0.2, 0.4, 0.8)
REPLACE_PAUSES = (0.25, 0.5, 0.75, 1.0, 1.25, 1.5)   # a file Excel holds open: wait this long between tries


def replace_or_fallback(temp, target):
    """Move a finished temp file onto `target`. If another program (Excel) holds `target` open, write a timestamped
    copy next to it instead. Returns (path written, warning or None)."""
    for pause in REPLACE_PAUSES:
        try:
            os.replace(temp, target)
            return target, None
        except PermissionError:
            time.sleep(pause)
    fallback = target.with_name(f'{target.stem}.{datetime.now().strftime("%H%M%S")}{target.suffix}')
    os.replace(temp, fallback)
    return fallback, (f'{target.name} is open in another program (Excel?); wrote {fallback.name} instead. '
                      f'Close it and the next merge updates {target.name}.')


def file_topic(task):
    """The topic whose topics/<slug>/ files a task's rows go to: a keyword's topic, else the task's own topic."""
    return task.get('csv_topic') or task['topic']


class TopicFiles:
    """The merged rows of each topic also go to topics/<slug>/<kind>.csv, so every topic has a folder with its
    rows from all platforms. Rows arrive grouped by topic, so one file is open at a time. A topic whose source files
    did not change since the last merge keeps its file; a file that cannot be written is reported, never fatal."""

    def __init__(self, root, kind, columns, slugs, rewrite, signatures=None):
        self.root, self.kind, self.columns = Path(root), kind, columns
        self.slugs, self.rewrite = slugs, rewrite   # topic -> folder name; topics whose files are written this time
        self.signatures = signatures or {}          # topic -> its sources' sizes and times, remembered once written
        self.current = self.handle = self.writer = self.temp = None
        self.counts, self.paths, self.warnings, self.written = {}, {}, [], set()
        self.seen = set()   # record ids in the open topic file: a topic and its keywords often find the same post
        self.platform_counts = {}   # topic -> {platform: rows in its file}

    def add(self, topic, values, record_id=None, platform=None):
        if topic != self.current:
            self._finish()
            self.current = topic
            self.seen = set()
            self.counts.setdefault(topic, 0)
            target = self.root / self.slugs[topic] / f'{self.kind}.csv'
            self.paths[topic] = str(target)
            if topic in self.rewrite:
                try:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    self.temp = target.with_name(f'.{target.name}.tmp')
                    self.handle = open(self.temp, 'w', encoding='utf-8-sig', newline='')
                    self.writer = csv.writer(self.handle)
                    self.writer.writerow(self.columns)
                except OSError as error:
                    self._fail(error)
        if record_id is not None:
            if record_id in self.seen:
                return
            self.seen.add(record_id)
        self.counts[topic] += 1
        if platform:
            per = self.platform_counts.setdefault(topic, {})
            per[platform] = per.get(platform, 0) + 1
        if self.writer is not None:
            try:
                self.writer.writerow(values)
            except OSError as error:
                self._fail(error)

    def close(self, discard=False):
        """Finish the open topic file; with discard=True (the merge broke off) drop it, keeping the previous one."""
        if discard and self.handle is not None:
            self._fail(None)
        self._finish()

    def _finish(self):
        if self.handle is None:
            return
        handle, temp, topic = self.handle, self.temp, self.current
        self.handle = self.writer = self.temp = None
        try:
            handle.close()
            written, warning = replace_or_fallback(temp, temp.with_name(f'{self.kind}.csv'))
        except OSError as error:
            self.warnings.append(f'topics/{self.slugs[topic]}/{self.kind}.csv could not be written: {error}')
            return
        self.paths[topic] = str(written)
        self.written.add(topic)
        if warning:
            self.warnings.append(f'topics/{self.slugs[topic]}: {warning}')

    def _fail(self, error):
        if error is not None:
            self.warnings.append(f'topics/{self.slugs[self.current]}/{self.kind}.csv could not be written: {error}')
        handle, temp = self.handle, self.temp
        self.handle = self.writer = self.temp = None
        try:
            if handle:
                handle.close()
            if temp:
                temp.unlink(missing_ok=True)
        except OSError:
            pass


def complete_records(data):
    """`data` (CSV bytes) cut after its last complete record: the last newline outside a quoted field.
    A collector appending or rewriting while we copy can leave half a row at the end; it is left out here
    and picked up whole by the next merge."""
    end = position = 0
    inside = False
    for line in data.split(b'\n')[:-1]:      # whatever follows the last newline is unfinished
        position += len(line) + 1
        if line.count(b'"') % 2:
            inside = not inside
        if not inside:
            end = position
    return data[:end]


def snapshot_file(source, target, pauses=SNAPSHOT_RETRY_PAUSES):
    """Copy `source` to `target` with one short read, keeping only complete records. Returns False if the
    file is missing or stayed locked (it is merged next time)."""
    for pause in (*pauses, None):
        try:
            with open(source, 'rb') as handle:
                data = handle.read()
            break
        except FileNotFoundError:
            return False
        except PermissionError:   # the collector is replacing it right now
            if pause is None:
                return False
            time.sleep(pause)
    atomic_write_bytes(target, complete_records(data))
    return True

COMMENT_ALIASES = {
    'comment_id': ['comment_id', 'commentid', 'reply_id', 'comment_pk', 'pk', 'id', 'name'],
    'comment_url': ['comment_url', 'permalink', 'comment_link', 'url', 'link'],
    'parent_post_id': ['parent_post_id', 'post_id', 'postid', 'submission_id', 'media_id', 'shortcode', 'tweet_id', 'link_id'],
    'parent_post_url': ['parent_post_url', 'post_url', 'submission_url', 'post_link', 'post_permalink'],
    'parent_comment_id': ['parent_comment_id', 'parent_id', 'in_reply_to_id', 'in_reply_to', 'reply_to'],
    'depth': ['depth', 'level', 'nesting_level'],
    'author': ['author', 'username', 'user_name', 'user', 'owner_username', 'handle', 'screen_name', 'commenter', 'author_name'],
    'text': ['text', 'comment_text', 'comment', 'body', 'content', 'message'],
    'created_at_utc': ['created_at_utc', 'posted_at_utc', 'created_utc', 'created_at', 'posted_at', 'timestamp',
                       'created_time', 'datetime', 'created', 'date', 'time'],
    'collected_at_utc': ['collected_at_utc', 'collected_at', 'scraped_at', 'fetched_at'],
    'like_count': ['like_count', 'likes_count', 'likes', 'comment_like_count', 'score', 'upvotes', 'ups', 'favorite_count'],
    'reply_count': ['reply_count', 'replies_count', 'replies', 'num_replies', 'child_comment_count'],
    'share_count': ['share_count', 'reposts_count', 'retweet_count', 'retweets', 'reposts', 'shares'],
    'view_count': ['view_count', 'views_count', 'views', 'impressions', 'play_count'],
    'language': ['language', 'lang', 'platform_language'],
    'hashtags': ['hashtags', 'tags'],
    'mentions': ['mentions', 'user_mentions'],
    'media': ['media', 'media_urls', 'images', 'attachments'],
}
POST_ALIASES = {
    'post_id': ['post_id', 'postid', 'submission_id', 'media_id', 'shortcode', 'tweet_id', 'pk', 'id', 'name'],
    'post_url': ['post_url', 'permalink', 'url', 'link', 'post_link'],
    'author': ['author', 'username', 'user_name', 'owner_username', 'user', 'handle', 'screen_name'],
    'title': ['title', 'headline'],
    'text': ['text', 'caption', 'selftext', 'body', 'content', 'description'],
    'created_at_utc': ['created_at_utc', 'posted_at_utc', 'created_utc', 'created_at', 'posted_at', 'timestamp', 'taken_at', 'date'],
    'collected_at_utc': ['collected_at_utc', 'collected_at', 'first_seen_at_utc', 'scraped_at', 'fetched_at'],
    'like_count': ['like_count', 'likes_count', 'likes', 'score', 'upvotes', 'ups', 'favorite_count'],
    'reply_count': ['reply_count', 'replies_count', 'comments_count', 'comment_count', 'num_comments', 'replies'],
    'share_count': ['share_count', 'reposts_count', 'retweet_count', 'shares', 'reposts'],
    'view_count': ['view_count', 'views_count', 'views', 'play_count', 'video_view_count'],
    'language': ['language', 'lang', 'platform_language'],
    'hashtags': ['hashtags', 'tags'],
    'mentions': ['mentions', 'user_mentions'],
    'media': ['media', 'media_urls', 'images', 'display_url'],
    'community': ['community', 'subreddit', 'channel', 'group'],
}
TIME_COLUMNS = {'created_at_utc', 'collected_at_utc'}
COUNT_COLUMNS = {'like_count', 'reply_count', 'share_count', 'view_count', 'depth'}
LIST_COLUMNS = {'hashtags', 'mentions', 'media'}
PROVENANCE = {'record_id', 'platform', 'topic', 'parent_topic', 'platform_extra', 'run_id', 'task_id', 'source_file', 'csv_escaped_fields'}
_MULTIPLIER = {'k': 1e3, 'm': 1e6, 'b': 1e9}


def _norm(name):
    return re.sub(r'[^a-z0-9]', '', str(name).lower())


def to_iso(value):
    text = (value or '').strip()
    if not text:
        return ''
    try:
        if re.fullmatch(r'\d{9,10}(\.\d+)?', text):
            moment = datetime.fromtimestamp(float(text), timezone.utc)
        elif re.fullmatch(r'\d{12,13}', text):
            moment = datetime.fromtimestamp(int(text) / 1000, timezone.utc)
        else:
            moment = datetime.fromisoformat(text.replace('Z', '+00:00'))
            if moment.tzinfo is None:
                moment = moment.replace(tzinfo=timezone.utc)
        return moment.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    except (ValueError, OverflowError, OSError):
        for pattern in ('%d/%m/%Y %H:%M', '%d/%m/%Y', '%b %d, %Y', '%d %b %Y'):
            try:
                return datetime.strptime(text, pattern).replace(tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
            except ValueError:
                continue
    return text


def to_count(value):
    text = (value or '').strip().replace(',', '').replace('_', '')
    if not text:
        return ''
    found = re.match(r'^(-?\d+(?:\.\d+)?)\s*([kmb])?\b', text, re.I)
    if not found:
        return text
    number = float(found.group(1)) * _MULTIPLIER.get((found.group(2) or '').lower(), 1)
    return str(int(round(number)))


def to_list(value):
    text = (value or '').strip()
    if not text:
        return ''
    if text.startswith('['):
        try:
            items = json.loads(text)
            return json.dumps(items, ensure_ascii=False) if isinstance(items, list) else text
        except ValueError:
            return text
    if '#' in text or '@' in text:
        items = re.findall(r'[#@][^\s#@,;]+', text)
    else:
        items = [part.strip() for part in re.split(r'[,;|]', text) if part.strip()]
    return json.dumps(items, ensure_ascii=False)


def needs_formula_escape(text):
    stripped = text.lstrip()
    return bool(stripped) and stripped[0] in '=+-@\t\r' and not re.fullmatch(r'-?\d+(\.\d+)?', stripped)


def resolve_mapping(header, explicit, aliases, columns):
    mapping, used, warnings = {}, set(), []
    by_norm = {}
    for name in header:
        by_norm.setdefault(_norm(name), name)
    for unified, source in (explicit or {}).items():
        if unified not in columns:
            warnings.append(f'column_map key "{unified}" is not a unified column; ignored')
            continue
        actual = source if source in header else by_norm.get(_norm(source or ''))
        if actual:
            mapping[unified] = actual
            used.add(actual)
        else:
            warnings.append(f'column_map {unified} -> "{source}" but the file has no such column')
    for unified in columns:
        if unified in mapping or unified in PROVENANCE:
            continue
        for candidate in aliases.get(unified, []):
            actual = by_norm.get(_norm(candidate))
            if actual and actual not in used:
                mapping[unified] = actual
                used.add(actual)
                break
    extras = [name for name in header if name not in used and name != 'csv_escaped_fields']
    return mapping, extras, warnings


class Merger:
    def __init__(self, run_dir, manifests, log=None):
        self.run_dir = Path(run_dir)
        self.out_dir = self.run_dir / 'unified'
        self.topics_dir = self.run_dir / 'topics'
        self.manifests = manifests
        self.log = log
        self._topic_sources = {}   # (kind, topic) -> its source files' sizes and times when its file was written

    def _note(self, msg, level='info', **data):
        if self.log:
            self.log.emit(msg, component='merger', level=level, kind='merge', data=data or None)

    def _read(self, path, platform, kind, columns, aliases, task, run_id, null_tokens, stats, source=None):
        """Yield unified rows from one platform file (`source`: the original file when `path` is its snapshot)."""
        source_file = os.path.relpath(source or path, self.run_dir)
        manifest = self.manifests.get(platform, {})
        explicit = (manifest.get('column_map') or {}).get(kind, {})
        with open(path, encoding='utf-8-sig', newline='', errors='replace') as handle:
            reader = csv.DictReader(handle)
            header = reader.fieldnames or []
            mapping, extras, warnings = resolve_mapping(header, explicit, aliases, columns)
            stats['mapping'] = mapping
            stats['unmapped'] = extras
            stats['warnings'].extend(f'{platform}/{task["topic"]}: {warning}' for warning in warnings)
            id_column = 'comment_id' if kind == 'comments' else 'post_id'
            if id_column not in mapping:
                stats['warnings'].append(f'{platform}/{task["topic"]}: no {id_column} column found; rows are '
                                         f'de-duplicated by content hash. Add it to column_map in {manifest.get("_path", "the manifest")}.')
            for raw in reader:
                escaped = set()
                if raw.get('csv_escaped_fields'):
                    try:
                        escaped = set(json.loads(raw['csv_escaped_fields']))
                    except ValueError:
                        escaped = set()
                def cell(name):
                    value = raw.get(name)
                    if value is None:
                        return ''
                    if name in escaped and value.startswith("'"):
                        return value[1:]
                    return '' if value in null_tokens else value
                row = {column: '' for column in columns}
                for unified, source in mapping.items():
                    value = cell(source)
                    if unified in TIME_COLUMNS:
                        value = to_iso(value)
                    elif unified in COUNT_COLUMNS:
                        value = to_count(value)
                    elif unified in LIST_COLUMNS:
                        value = to_list(value)
                    row[unified] = value
                extra = {name: cell(name) for name in extras if cell(name) != ''}
                row['platform_extra'] = json.dumps(extra, ensure_ascii=False) if extra else ''
                item_id = row.get(id_column) or 'h' + hashlib.sha1('|'.join(
                    row.get(key, '') for key in ('author', 'text', 'created_at_utc', 'parent_post_id', 'post_url')
                ).encode('utf-8')).hexdigest()[:16]
                row.update(record_id=f'{platform}:{item_id}', platform=platform, topic=task['topic'],
                           parent_topic=task.get('parent_topic') or task['topic'], run_id=run_id,
                           task_id=task['task_id'], source_file=source_file)
                row['_file_topic'] = file_topic(task)
                yield row

    def _write(self, name, columns, rows_iter, topics=None):
        """Stream rows to unified/<name> (and each topic's rows to its own file through `topics`, a TopicFiles);
        if Excel holds the file open, write a timestamped copy instead."""
        self.out_dir.mkdir(parents=True, exist_ok=True)
        target = self.out_dir / name
        temp = self.out_dir / f'.{name}.tmp'
        count = 0
        completed = False
        try:
            with open(temp, 'w', encoding='utf-8-sig', newline='') as handle:
                writer = csv.writer(handle)
                writer.writerow(columns)
                for row in rows_iter:
                    escaped = []
                    for column in columns:
                        value = row.get(column, '')
                        if column not in PROVENANCE and column not in COUNT_COLUMNS and isinstance(value, str) \
                                and needs_formula_escape(value):
                            row[column] = "'" + value
                            escaped.append(column)
                    row['csv_escaped_fields'] = json.dumps(escaped) if escaped else ''
                    values = [row.get(column, '') for column in columns]
                    writer.writerow(values)
                    if topics is not None:
                        topics.add(row['_file_topic'], values, row.get('record_id'), row.get('platform'))
                    count += 1
            completed = True
        finally:
            if topics is not None:
                topics.close(discard=not completed)
        written, warning = replace_or_fallback(temp, target)
        return written, count, warning

    def _topic_files(self, kind, columns, sources):
        """TopicFiles for this merge: topics whose sources changed since their file was written (or that have no
        file yet) are rewritten; the others keep theirs."""
        slugs, signatures = {}, {}
        for task, _, _, original in sources:
            topic = file_topic(task)
            slugs.setdefault(topic, task.get('csv_slug') or task.get('topic_slug') or topic_slug(topic))
            try:
                stat = original.stat()
                signatures.setdefault(topic, []).append((str(original), stat.st_size, stat.st_mtime_ns))
            except OSError:
                signatures.setdefault(topic, []).append((str(original), None, None))
        signatures = {topic: sorted(signature) for topic, signature in signatures.items()}
        rewrite = {topic for topic, signature in signatures.items()
                   if self._topic_sources.get((kind, topic)) != signature
                   or not (self.topics_dir / slugs[topic] / f'{kind}.csv').is_file()}
        return TopicFiles(self.topics_dir, kind, columns, slugs, rewrite, signatures)

    def _remember_topic_files(self, kind, files, summary, read_failures):
        for topic in files.written - read_failures:   # a source that failed to read: rewrite the topic next time
            self._topic_sources[(kind, topic)] = files.signatures[topic]
        for topic in read_failures:
            self._topic_sources.pop((kind, topic), None)
        for topic, path in files.paths.items():
            entry = summary['topics'].setdefault(topic, {'folder': str(Path(path).parent)})
            entry[kind] = files.counts.get(topic, 0)
            entry[f'{kind}_by_platform'] = dict(files.platform_counts.get(topic, {}))
        summary['warnings'].extend(files.warnings)

    def _write_families(self, kind, columns, sources, files, summary):
        """A topic with related topics also gets topics/<topic>/<kind>_with_related.csv: its rows and its related
        topics' rows, each post or comment once (the same post is often found by several of the searches).
        Rewritten when one of the member topics' files was."""
        families = {}
        for task, *_ in sources:
            parent = task.get('parent_topic')
            if parent and parent != task['topic'] and not task.get('csv_topic'):   # keywords are in the topic's own file
                families.setdefault(parent, [parent])
                if task['topic'] not in families[parent]:
                    families[parent].append(task['topic'])
        for parent, members in families.items():
            folder = self.topics_dir / (files.slugs.get(parent) or topic_slug(parent))
            target = folder / f'{kind}_with_related.csv'
            if target.is_file() and not (set(members) & files.written):
                continue
            seen, count = set(), 0
            try:
                folder.mkdir(parents=True, exist_ok=True)
                temp = folder / f'.{target.name}.tmp'
                with open(temp, 'w', encoding='utf-8-sig', newline='') as out:
                    writer = csv.writer(out)
                    writer.writerow(columns)
                    for member in members:
                        path = files.paths.get(member)
                        if not path or not Path(path).is_file():
                            continue
                        with open(path, encoding='utf-8-sig', newline='', errors='replace') as handle:
                            for row in csv.DictReader(handle):
                                if row.get('record_id') in seen:
                                    continue
                                seen.add(row.get('record_id'))
                                writer.writerow([row.get(column, '') for column in columns])
                                count += 1
                written, warning = replace_or_fallback(temp, target)
            except OSError as error:
                summary['warnings'].append(f'{target.name} for "{parent}" could not be written: {error}')
                continue
            if warning:
                summary['warnings'].append(f'topics/{folder.name}: {warning}')
            summary['topics'].setdefault(parent, {'folder': str(folder)})[f'{kind}_with_related'] = count

    def merge(self, tasks, run_id):
        """Rebuild the unified files from every task that has written data so far, finished or not."""
        started = time.monotonic()
        summary = {'merged_at': utc_now_iso(), 'run_id': run_id, 'outputs': {}, 'platforms': {}, 'missing': [],
                   'warnings': [], 'rows': {}, 'live_tasks': [], 'topics': {}}
        live_dir = self.out_dir / '.live'
        for kind, columns, aliases in (('comments', UNIFIED_COMMENT_COLUMNS, COMMENT_ALIASES),
                                       ('posts', UNIFIED_POST_COLUMNS, POST_ALIASES)):
            sources = []
            for task in tasks:
                manifest = self.manifests.get(task['platform'])
                if not manifest or kind not in manifest['output']:
                    continue
                path = Path(task['output_dir']) / manifest['output'][kind]
                read_path = path
                if path.exists() and task['state'] not in TERMINAL_STATES:
                    # A collector may be writing it (now, or as soon as a worker claims the task): use a snapshot.
                    read_path = live_dir / f'{task["task_id"]}.{kind}.csv'
                    if not snapshot_file(path, read_path):
                        summary['warnings'].append(f'{task["platform"]}/{task["topic"]}: {path.name} was busy; '
                                                   f'it is merged next time')
                        continue
                    if task['task_id'] not in summary['live_tasks']:
                        summary['live_tasks'].append(task['task_id'])
                if not path.exists():
                    if kind == 'comments':
                        summary['missing'].append({'platform': task['platform'], 'topic': task['topic'],
                                                   'state': task['state'], 'task_id': task['task_id']})
                    continue
                sources.append((task, manifest, read_path, path))
            if not sources:
                continue
            # Grouped by topic file (in the order topics first appear in the queue, a topic's keywords with it), so
            # each topic's own file is written in one go.
            first_seen = {}
            for task, *_ in sources:
                first_seen.setdefault(file_topic(task), len(first_seen))
            sources.sort(key=lambda source: first_seen[file_topic(source[0])])
            seen = set()
            read_failures = set()

            def rows():
                for task, manifest, path, original in sources:
                    platform = task['platform']
                    stats = summary['platforms'].setdefault(platform, {'rows': {}, 'topics': {}, 'files': [],
                                                                       'mapping': {}, 'unmapped': {}, 'warnings': []})
                    file_stats = {'warnings': [], 'mapping': {}, 'unmapped': []}
                    kept = duplicates = 0
                    try:
                        for row in self._read(path, platform, kind, columns, aliases, task, run_id,
                                              set(manifest.get('null_tokens') or []), file_stats, source=original):
                            key = (row['topic'], row['record_id'])
                            if key in seen:
                                duplicates += 1
                                continue
                            seen.add(key)
                            kept += 1
                            yield row
                    except (OSError, csv.Error, UnicodeError) as error:
                        read_failures.add(file_topic(task))
                        summary['warnings'].append(f'{platform}/{task["topic"]}: could not read {original.name}: {error}')
                    stats['files'].append(os.path.relpath(original, self.run_dir))
                    stats['rows'][kind] = stats['rows'].get(kind, 0) + kept
                    if kind == 'comments':
                        stats['topics'][task['topic']] = stats['topics'].get(task['topic'], 0) + kept
                    stats['mapping'][kind] = file_stats['mapping']
                    stats['unmapped'][kind] = file_stats['unmapped']
                    if duplicates:
                        file_stats['warnings'].append(f'{platform}/{task["topic"]}: {duplicates} duplicate rows dropped')
                    summary['warnings'].extend(file_stats['warnings'])

            name = f'{kind}_all.csv'
            topic_files = self._topic_files(kind, columns, sources)
            target, count, warning = self._write(name, columns, rows(), topics=topic_files)
            self._remember_topic_files(kind, topic_files, summary, read_failures)
            self._write_families(kind, columns, sources, topic_files, summary)
            summary['outputs'][kind] = str(target)
            summary['rows'][kind] = count
            if warning:
                summary['warnings'].append(warning)
        summary['warnings'] = list(dict.fromkeys(summary['warnings']))
        summary['duration_seconds'] = round(time.monotonic() - started, 2)
        if summary['outputs']:
            atomic_write_json(self.out_dir / 'merge_manifest.json', summary)
            summary['outputs']['manifest'] = str(self.out_dir / 'merge_manifest.json')
        return summary
