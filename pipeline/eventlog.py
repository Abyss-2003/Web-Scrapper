"""Central structured log: every activity of every component, as JSON lines plus a readable text log.

Files written per run (data/runs/<run_id>/logs/):
  pipeline.jsonl        one JSON object per event (machine readable, append-only, the source of truth)
  pipeline.log          the same events as readable text, one line each, in the collectors' own layout:
                          2026-11-28 20:04:01 | INFO    | agent:instagram  | [instagram/t0002] Scroll 3/30 | ...
                        Times there are local (the first line of each session names the UTC offset); the JSON
                        keeps UTC. Each session opens with a run header and closes with a summary block.
  incidents.jsonl       every diagnosed error, with root cause, fix and the action taken
  agents/<platform>/<task_id>.log   the raw output of each collector process, line by line

Live subscribers (the dashboard's SSE stream) receive each event as it is written.
"""

from collections import deque
from datetime import datetime
import json
import os
from pathlib import Path
import queue
import re
import sys
import threading

from pipeline.util import iso_to_ts, redact, redact_obj, utc_now_iso

RULE = '=' * 42
# A collector's console line already starts with its own 'HH:MM:SS | LEVEL   | '; pipeline.log has both columns.
_COLLECTOR_PREFIX = re.compile(r'^\d{2}:\d{2}:\d{2} \| (?:DEBUG|INFO|WARNING|ERROR|CRITICAL)\s*\| ')


def local_stamp(iso=None):
    """'2026-11-28 20:04:01' in this computer's local time, from a UTC ISO timestamp (now when None)."""
    ts = iso_to_ts(iso) if iso else None
    return datetime.fromtimestamp(ts) if ts is not None else datetime.now()


def utc_offset_label():
    offset = datetime.now().astimezone().utcoffset()
    minutes = int(offset.total_seconds() // 60) if offset else 0
    sign, minutes = ('+' if minutes >= 0 else '-'), abs(minutes)
    return f'UTC{sign}{minutes // 60:02d}:{minutes % 60:02d}'

LEVELS = {'debug': 10, 'info': 20, 'warning': 30, 'error': 40, 'critical': 50}
MAX_FILE_BYTES = 50_000_000
MAX_LINE_CHARS = 4000
# Also print the collectors' raw output lines to the console (they always go to the log files). '0' turns it off.
ECHO_AGENT_LINES = os.environ.get('PIPELINE_ECHO_AGENT_LINES', '1') == '1'
# Google Cloud (Cloud Run, GKE, a VM with the Ops Agent) reads the console, not files, and understands one JSON object
# per line with 'severity' and 'message'. 'gcp' prints that; 'text' prints plain lines. By default it switches itself
# on when running on Cloud Run (K_SERVICE), Cloud Run jobs (CLOUD_RUN_JOB) or GKE (KUBERNETES_SERVICE_HOST).
CONSOLE_FORMAT = os.environ.get('PIPELINE_LOG_FORMAT') or (
    'gcp' if any(os.environ.get(name) for name in ('K_SERVICE', 'CLOUD_RUN_JOB', 'KUBERNETES_SERVICE_HOST')) else 'text')
_GCP_SEVERITY = {'debug': 'DEBUG', 'info': 'INFO', 'warning': 'WARNING', 'error': 'ERROR', 'critical': 'CRITICAL'}

_ERRORISH = re.compile(r'(?i)\b(traceback|exception|error|fatal|critical|failed|crash(ed)?)\b')
_WARNISH = re.compile(r'(?i)\b(warn(ing)?|retry(ing)?|rate[- ]?limit(ed)?|timeout|timed out|waiting|stalled|429)\b')
_LOG_LEVEL = re.compile(r'\b(DEBUG|INFO|WARNING|WARN|ERROR|CRITICAL)\b')


def infer_level(line, stream='stdout'):
    """Best-effort level for a raw collector line (structured SDK events carry their own)."""
    match = _LOG_LEVEL.search(line[:120])
    if match:
        word = match.group(1).lower()
        return 'warning' if word == 'warn' else word
    if _ERRORISH.search(line):
        return 'error'
    if _WARNISH.search(line):
        return 'warning'
    return 'warning' if stream == 'stderr' and line.strip() else 'info'


class EventLog:
    def __init__(self, log_dir, run_id, *, ring_size=4000, console=True, console_level='info'):
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        (self.log_dir / 'agents').mkdir(exist_ok=True)
        self.run_id = run_id
        self.console = console
        self.console_level = LEVELS.get(console_level, 20)
        self.write_errors = 0
        self.last_write_error = None
        self._lock = threading.RLock()
        self._ring = deque(maxlen=ring_size)
        self._subscribers = []
        self._agent_files = {}
        self._writes = 0
        self._seq = self._last_seq()
        self._jsonl = self._open('pipeline.jsonl')
        self._text = self._open('pipeline.log')
        self._incidents = self._open('incidents.jsonl')
        self._reload_ring()
        self.text_block([f'Logging to {self.log_dir / "pipeline.log"} (log timestamps are local time, '
                         f'{utc_offset_label()}; pipeline.jsonl keeps UTC)'], rule_before=False, rule_after=False)

    # ------------------------------------------------------------ files

    def _open(self, name):
        try:
            return open(self.log_dir / name, 'a', encoding='utf-8', newline='\n')
        except OSError as error:
            self._note_error(error)
            return None

    def _last_seq(self):
        path = self.log_dir / 'pipeline.jsonl'
        try:
            with open(path, 'rb') as handle:
                handle.seek(0, os.SEEK_END)
                size = handle.tell()
                handle.seek(max(0, size - 65536))
                lines = handle.read().splitlines()
            for line in reversed(lines):
                try:
                    return int(json.loads(line)['seq'])
                except (ValueError, KeyError, TypeError):
                    continue
        except OSError:
            pass
        return 0

    def _reload_ring(self):
        """After a restart, show the previous events on the dashboard again."""
        path = self.log_dir / 'pipeline.jsonl'
        try:
            with open(path, 'rb') as handle:
                handle.seek(0, os.SEEK_END)
                size = handle.tell()
                handle.seek(max(0, size - 2_000_000))
                chunk = handle.read().splitlines()
        except OSError:
            return
        for line in chunk[-self._ring.maxlen:]:
            try:
                self._ring.append(json.loads(line))
            except ValueError:
                continue

    def _note_error(self, error):
        self.write_errors += 1
        self.last_write_error = f'{type(error).__name__}: {error}'

    def _write(self, handle, text):
        if handle is None:
            return
        try:
            handle.write(text)
            handle.flush()
        except (OSError, ValueError) as error:
            self._note_error(error)

    def _rotate_if_needed(self):
        self._writes += 1
        if self._writes % 500:
            return
        for attr, name in (('_jsonl', 'pipeline.jsonl'), ('_text', 'pipeline.log')):
            path = self.log_dir / name
            try:
                if path.stat().st_size < MAX_FILE_BYTES:
                    continue
                getattr(self, attr).close()
                index = 1
                while (self.log_dir / f'{path.stem}.{index}{path.suffix}').exists():
                    index += 1
                path.rename(self.log_dir / f'{path.stem}.{index}{path.suffix}')
                setattr(self, attr, self._open(name))
            except OSError as error:
                self._note_error(error)

    # ------------------------------------------------------------ events

    def emit(self, msg, *, component='control', level='info', kind='log', platform=None, task_id=None,
             topic=None, data=None, ts=None):
        level = level if level in LEVELS else 'info'
        msg = redact(str(msg))[:MAX_LINE_CHARS]
        with self._lock:
            self._seq += 1
            event = {'seq': self._seq, 'ts': ts or utc_now_iso(), 'run_id': self.run_id, 'level': level,
                     'kind': kind, 'component': component, 'platform': platform, 'task_id': task_id,
                     'topic': topic, 'msg': msg}
            if data:
                event['data'] = redact_obj(data)
            self._ring.append(event)
            line = json.dumps(event, ensure_ascii=False, default=str)
            self._write(self._jsonl, line + '\n')
            self._write(self._text, self._text_line(event) + '\n')
            if kind == 'incident':
                self._write(self._incidents, line + '\n')
            self._rotate_if_needed()
            for subscriber in list(self._subscribers):
                try:
                    subscriber.put_nowait(event)
                except queue.Full:
                    pass  # a slow dashboard tab misses log lines; it still gets full state snapshots
        if self.console and LEVELS[level] >= self.console_level and (kind != 'agent_line' or ECHO_AGENT_LINES):
            self._print(event)
        return event

    @staticmethod
    def _text_line(event):
        """One pipeline.log line: local time | LEVEL | component | [platform/task] message."""
        where = '/'.join(part for part in (event.get('platform'), event.get('task_id')) if part)
        msg = event['msg']
        if event.get('kind') == 'agent_line':
            msg = _COLLECTOR_PREFIX.sub('', msg, count=1)
        return (f'{local_stamp(event.get("ts")):%Y-%m-%d %H:%M:%S} | {event["level"].upper():<7} | '
                f'{event.get("component") or "":<16} | {("[" + where + "] ") if where else ""}{msg}')

    def text_block(self, lines, *, level='info', component='control', rule_before=True, rule_after=True):
        """Header or summary lines for pipeline.log (and the console) only, framed by '=====' rules.
        They restate what the events already hold, so they stay out of pipeline.jsonl and the dashboard."""
        stamp = f'{local_stamp():%Y-%m-%d %H:%M:%S} | {level.upper():<7} | {component:<16} | '
        body = ([RULE] if rule_before else []) + [redact(str(line)) for line in lines] + ([RULE] if rule_after else [])
        with self._lock:
            self._write(self._text, ''.join(stamp + line + '\n' for line in body))
        if self.console and LEVELS.get(level, 20) >= self.console_level:
            for line in body:
                if CONSOLE_FORMAT == 'gcp':
                    if line != RULE:
                        self._print_text(json.dumps({'severity': _GCP_SEVERITY.get(level, 'INFO'), 'message': line,
                                                     'run_id': self.run_id}, ensure_ascii=False))
                    continue
                self._print_text(f'{local_stamp():%H:%M:%S} | {level.upper():<7} | {line}')

    def _print(self, event):
        where = f'[{event["platform"]}] ' if event.get('platform') else ''
        msg = event['msg']
        if event.get('kind') == 'agent_line':   # the collector's own 'HH:MM:SS | LEVEL | ' prefix would repeat
            msg = _COLLECTOR_PREFIX.sub('', msg, count=1)
        if CONSOLE_FORMAT == 'gcp':
            labels = {key: str(event[key]) for key in ('platform', 'task_id', 'component', 'kind') if event.get(key)}
            entry = {'severity': _GCP_SEVERITY.get(event['level'], 'INFO'), 'message': f'{where}{msg}',
                     'run_id': event.get('run_id'), 'seq': event.get('seq'), 'topic': event.get('topic'),
                     'logging.googleapis.com/labels': labels}
            return self._print_text(json.dumps({k: v for k, v in entry.items() if v not in (None, '')},
                                               ensure_ascii=False, default=str))
        self._print_text(f'{local_stamp(event.get("ts")):%H:%M:%S} | {event["level"].upper():<7} | {where}{msg}')

    @staticmethod
    def _print_text(text):
        try:
            print(text, flush=True)
        except (OSError, ValueError, UnicodeEncodeError):
            try:
                sys.stdout.buffer.write((text + '\n').encode('utf-8', 'replace'))
                sys.stdout.flush()
            except (OSError, ValueError, AttributeError):
                pass

    def agent_line(self, platform, task_id, line, *, stream='stdout', level=None, topic=None, ts=None):
        """One raw line from a collector: to its own log file and to the central stream."""
        line = line.rstrip('\r\n')
        if not line.strip():
            return None
        level = level or infer_level(line, stream)
        with self._lock:
            handle = self._agent_files.get(task_id)
            if handle is None:
                folder = self.log_dir / 'agents' / platform
                folder.mkdir(parents=True, exist_ok=True)
                try:
                    handle = open(folder / f'{task_id}.log', 'a', encoding='utf-8', newline='\n')
                except OSError as error:
                    self._note_error(error)
                    handle = None
                if len(self._agent_files) > 64:  # keep file handles bounded on long topic lists
                    for key in list(self._agent_files)[:16]:
                        try:
                            self._agent_files.pop(key).close()
                        except (OSError, AttributeError):
                            pass
                self._agent_files[task_id] = handle
            self._write(handle, f'{ts or utc_now_iso()} {stream[:3]} {redact(line)}\n')
        return self.emit(line, component=f'agent:{platform}', level=level, kind='agent_line',
                         platform=platform, task_id=task_id, topic=topic, ts=ts, data={'stream': stream})

    # ------------------------------------------------------------ readers

    def subscribe(self, maxsize=2000):
        subscriber = queue.Queue(maxsize=maxsize)
        with self._lock:
            self._subscribers.append(subscriber)
        return subscriber

    def unsubscribe(self, subscriber):
        with self._lock:
            if subscriber in self._subscribers:
                self._subscribers.remove(subscriber)

    def recent(self, limit=500, *, platform=None, task_id=None, min_level=None, kinds=None, since_seq=None):
        threshold = LEVELS.get(min_level, 0)
        with self._lock:
            events = list(self._ring)
        selected = [event for event in events
                    if (platform is None or event.get('platform') == platform)
                    and (task_id is None or event.get('task_id') == task_id)
                    and LEVELS.get(event.get('level'), 20) >= threshold
                    and (kinds is None or event.get('kind') in kinds)
                    and (since_seq is None or event['seq'] > since_seq)]
        return selected[-limit:]

    def task_tail(self, platform, task_id, lines=80):
        """The last raw lines a collector printed (read from its log file, so it survives restarts)."""
        path = self.log_dir / 'agents' / platform / f'{task_id}.log'
        try:
            with open(path, 'rb') as handle:
                handle.seek(0, os.SEEK_END)
                size = handle.tell()
                handle.seek(max(0, size - 200_000))
                text = handle.read().decode('utf-8', 'replace')
        except OSError:
            return []
        return text.splitlines()[-lines:]

    @property
    def seq(self):
        return self._seq

    def close(self):
        with self._lock:
            for handle in [self._jsonl, self._text, self._incidents, *self._agent_files.values()]:
                try:
                    if handle:
                        handle.close()
                except OSError:
                    pass
            self._agent_files.clear()
