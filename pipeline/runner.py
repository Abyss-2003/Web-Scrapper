"""Run one task attempt: start the collector, watch it, stop it when it hangs, and report what happened.

The runner never reads a collector's CSV while the collector runs (on Windows an open handle would make
the collector's atomic file replace fail); it only stats files for liveness and counts rows after exit.
"""

import csv
from collections import deque
import glob
import json
import os
from pathlib import Path
import queue
import re
import shutil
import subprocess
import sys
import threading
import time

from pipeline import contract
from pipeline.contract import Outcome
from pipeline.diagnosis.engine import parse_traceback
from pipeline.eventlog import infer_level
from pipeline.parsers import LineParser, ProgressTracker
from pipeline.util import ProcessJob, SafeFormat, kill_tree, popen_group_kwargs, utc_now_iso

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))
PLACEHOLDER = re.compile(r'\{[A-Za-z_][A-Za-z0-9_]*\}')


def count_csv_rows(path):
    try:
        with open(path, encoding='utf-8-sig', newline='', errors='replace') as handle:
            reader = csv.reader(handle)
            next(reader, None)
            return sum(1 for row in reader if row)
    except FileNotFoundError:
        return None
    except (OSError, csv.Error):
        return None


class LogFileTailer:
    """Follows a collector's own log files (the manifest's "log_files") from their current end."""

    def __init__(self, cwd, patterns):
        self.cwd = Path(cwd)
        self.patterns = patterns
        self.offsets = {}
        self._last_glob = 0
        self._discover(initial=True)

    def _discover(self, initial=False):
        for pattern in self.patterns:
            full = pattern if os.path.isabs(pattern) else str(self.cwd / pattern)
            for name in glob.glob(full):
                if name not in self.offsets:
                    try:
                        self.offsets[name] = os.path.getsize(name) if initial else 0
                    except OSError:
                        continue
        self._last_glob = time.monotonic()

    def poll(self):
        if time.monotonic() - self._last_glob > 10:
            self._discover()
        lines = []
        for name, offset in list(self.offsets.items()):
            try:
                size = os.path.getsize(name)
                if size < offset:      # rotated or truncated
                    offset = 0
                if size == offset:
                    continue
                # Open, read, close: holding the file would block the collector's log rotation.
                with open(name, 'rb') as handle:
                    handle.seek(offset)
                    chunk = handle.read(min(size - offset, 2_000_000))
                last_newline = chunk.rfind(b'\n')
                if last_newline < 0:
                    continue
                self.offsets[name] = offset + last_newline + 1
                lines.extend(chunk[:last_newline].decode('utf-8', 'replace').splitlines())
            except OSError:
                continue
        return lines


class AgentRun:
    def __init__(self, manifest, task, *, emit, env_base=None, stop_event=None, poll_seconds=0.5,
                 clock=time.time):
        """emit(event_dict) sends an event toward the control plane (the worker buffers and batches)."""
        self.manifest = manifest
        self.task = task
        self.emit = emit
        self.env_base = env_base or {}
        self.stop_event = stop_event or threading.Event()
        self.poll_seconds = poll_seconds
        self.clock = clock
        self.tracker = ProgressTracker(manifest['progress']['stages'], clock=clock)
        self.parser = LineParser(manifest, self.tracker, clock=clock)
        self.tail = deque(maxlen=200)
        # Lines the manifest did not recognise as normal progress: the ones worth diagnosing. A handled
        # "rate limit, waiting..." line from an hour ago must not explain a crash now.
        self.diag_tail = deque(maxlen=60)
        self.error_lines = deque(maxlen=30)
        self.tracebacks = []
        self.pid = None
        self.started = None
        self.last_activity = None
        self.first_output = None
        self.stop_reason = None
        self.output_dir = Path(task['output_dir'])
        self._lines = queue.Queue()
        self._progress_dirty = True
        self._file_marks = {}

    # ------------------------------------------------------------ events

    def _event(self, kind, msg='', level='info', **data):
        event = {'kind': kind, 'msg': msg, 'level': level, 'ts': utc_now_iso(), 'task_id': self.task['task_id'],
                 'attempt_id': self.task.get('attempt_id'), 'platform': self.task['platform'], 'topic': self.task['topic']}
        if data:
            event['data'] = data
        self.emit(event)

    def progress(self):
        snap = self.tracker.snapshot()
        snap.update(pid=self.pid, last_activity_at=self.last_activity, started_at=self.started,
                    attempt=self.task.get('attempt'))
        return snap

    # ------------------------------------------------------------ setup

    def _values(self):
        values = {key: str(value) for key, value in (self.task.get('params') or {}).items()}
        values.update(topic=self.task['topic'], topic_slug=self.task['topic_slug'], output_dir=str(self.output_dir),
                      run_id=self.task['run_id'], task_id=self.task['task_id'], attempt=str(self.task.get('attempt', 1)),
                      platform=self.task['platform'], python=sys.executable)
        return values

    def build_command(self):
        values = SafeFormat(self._values())
        command = [part.format_map(values) for part in self.manifest['command']]
        missing = [part for part in command if PLACEHOLDER.search(part)]
        if missing:
            raise ValueError(f'command still has unknown placeholders {missing}; define them under '
                             f'platforms.{self.task["platform"]}.params in pipeline.json')
        cwd = Path(self.manifest['cwd'])
        if not cwd.is_dir():
            raise FileNotFoundError(f'working folder {cwd} does not exist')
        executable = command[0]
        candidate = Path(executable)
        if not candidate.is_absolute() and (cwd / candidate).exists():
            command[0] = str((cwd / candidate).resolve())
        elif not candidate.is_absolute():
            found = shutil.which(executable)
            if not found:
                raise FileNotFoundError(f'executable "{executable}" not found (relative to {cwd} or on PATH)')
            command[0] = found
        elif not candidate.exists():
            raise FileNotFoundError(f'executable "{executable}" does not exist')
        return command, cwd

    def build_env(self):
        env = dict(os.environ)
        env.update(self.env_base)
        values = SafeFormat(self._values())
        env.update({key: value.format_map(values) for key, value in self.manifest.get('env', {}).items()})
        env.update({
            contract.ENV_RUN_ID: self.task['run_id'], contract.ENV_TASK_ID: self.task['task_id'],
            contract.ENV_TOPIC: self.task['topic'], contract.ENV_PLATFORM: self.task['platform'],
            contract.ENV_OUTPUT_DIR: str(self.output_dir), contract.ENV_ATTEMPT: str(self.task.get('attempt', 1)),
            contract.ENV_STOP_FILE: str(self.stop_file), contract.ENV_PARAMS: json.dumps(self.task.get('params') or {}),
            'PYTHONUNBUFFERED': '1', 'PYTHONIOENCODING': 'utf-8', 'PYTHONUTF8': '1',
        })
        env.pop('SCRAPER_API_TOKEN', None)
        env.pop('PIPELINE_MONGODB_URI', None)
        env.pop('PIPELINE_TOKEN', None)  # the worker's credential is not the collector's business
        return env

    @property
    def stop_file(self):
        return self.output_dir / '.pipeline_stop'

    # ------------------------------------------------------------ reading output

    def _reader(self, stream, name):
        try:
            for raw in iter(stream.readline, b''):
                self._lines.put((name, raw.decode('utf-8', 'replace'), utc_now_iso()))
        except (OSError, ValueError):
            pass
        finally:
            self._lines.put((name, None, None))

    def _handle_line(self, stream, line, ts):
        line = line.rstrip('\r\n')
        if not line.strip():
            return
        now = self.clock()
        self.last_activity = now
        if self.first_output is None:
            self.first_output = now
        parsed = self.parser.feed(line, stream)
        self._progress_dirty = True
        if parsed['sdk'] is not None:
            self._handle_sdk(parsed['sdk'], ts)
            return
        level = parsed['level'] or infer_level(line, stream)
        self.tail.append(line)
        if not parsed['matched'] or level in ('error', 'critical'):
            self.diag_tail.append(line)
        if level in ('error', 'critical'):
            self.error_lines.append(line)
        self._event('agent_line', line, level, stream=stream, at=ts)
        if parsed['event']:
            self._event('agent_note', parsed['message'] or line, 'warning' if parsed['event'] == 'self_heal' else 'info',
                        note=parsed['event'])
        if parsed['traceback']:
            self._traceback(parsed['traceback'], stream)

    def _handle_sdk(self, payload, ts):
        kind = payload.get('type')
        level = payload.get('level') or ('error' if kind == 'error' else 'warning' if kind in ('waiting', 'needs_human') else 'info')
        message = payload.get('message') or payload.get('reason') or ''
        if kind == 'log' or (kind in ('waiting', 'needs_human', 'stage', 'error', 'done') and message):
            self.tail.append(message)
            if kind in ('log', 'error'):
                self.diag_tail.append(message)
            self._event('agent_line', message, level, stream='sdk', at=ts, sdk=kind)
        if kind == 'error':
            self.error_lines.append(message)
            if payload.get('traceback'):
                self._traceback(payload['traceback'], 'sdk', fatal=bool(payload.get('fatal')))
            else:
                self._event('agent_error', message, 'error', traceback='', source='sdk', fatal=bool(payload.get('fatal')))
        elif kind == 'needs_human':
            self._event('agent_note', message or 'Collector needs a person', 'warning', note='needs_human')

    def _traceback(self, text, source, fatal=False):
        self.tracebacks.append(text)
        self.tracebacks = self.tracebacks[-5:]
        exception = parse_traceback(text)['exception']
        first = exception.splitlines()[0] if exception else (text.strip().splitlines() or ['traceback'])[-1]
        self._event('agent_error', first, 'error', traceback=text[-8000:], source=source, fatal=fatal)

    def _check_files(self):
        changed = False
        for name in self.manifest['output'].values():
            path = self.output_dir / name
            try:
                stat = path.stat()
            except OSError:
                continue
            mark = (stat.st_size, stat.st_mtime_ns)
            if self._file_marks.get(name) != mark:
                self._file_marks[name] = mark
                changed = True
                self.tracker.counters[f'{Path(name).stem}_bytes'] = stat.st_size
        if changed:
            self.last_activity = self.clock()
            self._progress_dirty = True

    # ------------------------------------------------------------ stopping

    def _stop(self, proc, job, reason, grace=6):
        self.stop_reason = reason
        self.tracker.status = 'stopping'
        try:
            self.stop_file.write_text(reason, encoding='utf-8')
        except OSError:
            pass
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline and proc.poll() is None:
            time.sleep(0.2)
        if proc.poll() is None:
            job.terminate()
            kill_tree(proc.pid)

    # ------------------------------------------------------------ main

    def run(self):
        task, manifest = self.task, self.manifest
        timeouts = manifest['timeouts']
        stall_seconds = float(timeouts.get('stall_seconds', 300))
        startup_seconds = float(timeouts.get('startup_seconds', 180))
        max_seconds = float(timeouts.get('max_task_minutes', 720)) * 60
        self.output_dir.mkdir(parents=True, exist_ok=True)
        try:
            self.stop_file.unlink()
        except OSError:
            pass
        self.started = self.clock()
        self.last_activity = self.started
        try:
            command, cwd = self.build_command()
            env = self.build_env()
        except (ValueError, FileNotFoundError, OSError) as error:
            return self._result(Outcome.SPAWN_ERROR, None, marker=f'SPAWN_ERROR: {error}')
        job = ProcessJob()
        try:
            proc = subprocess.Popen(command, cwd=str(cwd), env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, bufsize=0, **popen_group_kwargs())
        except OSError as error:
            job.close()
            return self._result(Outcome.SPAWN_ERROR, None, marker=f'SPAWN_ERROR: {type(error).__name__}: {error}')
        job.assign(proc)
        self.pid = proc.pid
        self.tracker.status = 'starting'
        self._event('agent_started', f'Started {manifest["display_name"]} collector (pid {proc.pid}) for "{task["topic"]}"',
                    'info', pid=proc.pid, command=[Path(command[0]).name, *command[1:]], cwd=str(cwd))
        readers = [threading.Thread(target=self._reader, args=(proc.stdout, 'stdout'), daemon=True),
                   threading.Thread(target=self._reader, args=(proc.stderr, 'stderr'), daemon=True)]
        for reader in readers:
            reader.start()
        tailer = LogFileTailer(cwd, manifest.get('log_files') or [])
        log_assembler = LineParser({'progress': {'patterns': []}}, ProgressTracker([]), clock=self.clock)
        open_streams = 2
        outcome = None
        marker = None
        last_tail_poll = last_file_poll = 0.0
        try:
            while True:
                deadline = time.monotonic() + self.poll_seconds
                while time.monotonic() < deadline:
                    try:
                        stream, line, ts = self._lines.get(timeout=max(0.01, deadline - time.monotonic()))
                    except queue.Empty:
                        break
                    if line is None:
                        open_streams -= 1
                        continue
                    self._handle_line(stream, line, ts)
                now = self.clock()
                if time.monotonic() - last_tail_poll >= 2:
                    last_tail_poll = time.monotonic()
                    for line in tailer.poll():
                        finished = log_assembler.tracebacks.feed(line)
                        level = infer_level(line, 'log')
                        if level in ('warning', 'error', 'critical') and not line.startswith((' ', '\t')):
                            self.tail.append(line)
                            self.diag_tail.append(line)
                            if level != 'warning':
                                self.error_lines.append(line)
                            self._event('agent_line', line, level, stream='log')
                        if finished:
                            self._traceback(finished, 'log')
                if time.monotonic() - last_file_poll >= 5:
                    last_file_poll = time.monotonic()
                    self._check_files()
                if proc.poll() is not None and open_streams <= 0:
                    break
                if proc.poll() is not None and self._lines.empty():
                    # Grandchildren may still hold the pipes open; give the readers a moment, then move on.
                    for reader in readers:
                        reader.join(timeout=2)
                    if self._lines.empty():
                        break
                if self.stop_event.is_set() and outcome is None:
                    outcome = Outcome.CANCELLED
                    self._stop(proc, job, getattr(self.stop_event, 'reason', None) or 'stopped by the control plane')
                    continue
                quiet_until = self.tracker.quiet_until
                limit = stall_seconds if self.first_output else max(stall_seconds, startup_seconds)
                idle = now - (self.last_activity or now)
                if outcome is None and idle > limit and not (quiet_until and now < quiet_until):
                    outcome = Outcome.STALLED
                    marker = f'STALL: no output or progress for {int(idle)} s (stage: {self.tracker.stage})'
                    self.tracker.status = 'stalled'
                    self._event('agent_stalled', marker, 'warning', idle_seconds=int(idle))
                    self._stop(proc, job, 'stalled', grace=3)
                    continue
                if outcome is None and now - self.started > max_seconds:
                    outcome = Outcome.TIMEOUT
                    marker = f'TASK_TIMEOUT: exceeded {int(max_seconds // 60)} minutes'
                    self._event('agent_timeout', marker, 'warning')
                    self._stop(proc, job, 'time limit', grace=10)
                    continue
                if self.tracker.quiet_until and now >= self.tracker.quiet_until and self.tracker.status == 'waiting':
                    self.tracker.status = 'running'
                    self.tracker.quiet_until = None
        finally:
            if proc.poll() is None:
                job.terminate()
                kill_tree(proc.pid)
            job.close()   # also ends any Chrome the collector left behind
            for stream in (proc.stdout, proc.stderr):
                try:
                    stream.close()
                except OSError:
                    pass
        while not self._lines.empty():
            stream, line, ts = self._lines.get_nowait()
            if line is not None:
                self._handle_line(stream, line, ts)
        leftover = self.parser.flush()
        if leftover:
            self._traceback(leftover, 'stdout')
        return self._finish(proc.returncode, outcome, marker)

    def _finish(self, exit_code, outcome, marker):
        manifest = self.manifest
        self._collect_files()
        rows = {kind: count_csv_rows(self.output_dir / name) for kind, name in manifest['output'].items()}
        meaning = manifest['exit_codes'].get(str(exit_code), 'success' if exit_code == 0 else 'failed')
        if outcome is None:
            if meaning in ('success', 'partial'):
                outcome = Outcome.SUCCESS if meaning == 'success' else Outcome.PARTIAL
                if rows.get('comments') is None:
                    outcome = Outcome.FAILED
                    marker = f'OUTPUT_MISSING: {self.output_dir / manifest["output"]["comments"]} was not written'
                elif rows.get('comments') == 0 and self.error_lines:
                    # Nothing collected and errors printed: the platform refused or broke, the topic is not
                    # empty. Treat it as a failed attempt so it is diagnosed and retried.
                    outcome = Outcome.FAILED
                elif rows.get('comments') == 0:
                    marker = f'NO_DATA: {manifest["output"]["comments"]} has a header but no rows'
            elif meaning == 'interrupted':
                outcome = Outcome.FAILED
                marker = marker or f'KeyboardInterrupt (exit code {exit_code})'
            else:
                outcome = Outcome.FAILED
        if outcome == Outcome.TIMEOUT and (rows.get('comments') or 0) > 0:
            outcome = Outcome.PARTIAL
        return self._result(outcome, exit_code, marker=marker, rows=rows)

    def _collect_files(self):
        """Copy outputs from fixed locations for collectors that cannot write where they are told."""
        values = SafeFormat(self._values())
        for kind, template in (self.manifest.get('collect_from') or {}).items():
            pattern = template.format_map(values)
            if not os.path.isabs(pattern):
                pattern = str(Path(self.manifest['cwd']) / pattern)
            matches = sorted(glob.glob(pattern), key=lambda name: os.path.getmtime(name))
            if matches:
                target = self.output_dir / self.manifest['output'].get(kind, f'{kind}.csv')
                try:
                    shutil.copy2(matches[-1], target)
                except OSError as error:
                    self._event('agent_line', f'Could not copy {matches[-1]}: {error}', 'warning', stream='worker')

    def _result(self, outcome, exit_code, marker=None, rows=None):
        rows = rows if rows is not None else {kind: count_csv_rows(self.output_dir / name)
                                              for kind, name in self.manifest['output'].items()}
        if rows.get('comments'):
            self.tracker.items = max(self.tracker.items, rows['comments'])
        snap = self.progress()
        return {
            'outcome': outcome, 'exit_code': exit_code, 'marker': marker, 'rows': rows,
            'items': rows.get('comments') or self.tracker.items, 'duration_seconds': round(self.clock() - (self.started or self.clock()), 1),
            'files': {kind: str(self.output_dir / name) for kind, name in self.manifest['output'].items()
                      if (self.output_dir / name).exists()},
            'tail': list(self.tail)[-120:], 'diag_tail': list(self.diag_tail)[-40:], 'error_lines': list(self.error_lines),
            'traceback': self.tracebacks[-1] if self.tracebacks else '', 'stage': self.tracker.stage,
            'progress': snap, 'stop_reason': self.stop_reason, 'pid': self.pid,
        }
