"""A worker runs the collector of one platform, on this machine or a teammate's, and reports to the control plane.

Loop: claim a task -> run the collector (runner.AgentRun) -> stream events and heartbeats -> upload the CSVs
(remote workers) -> report the result. If the control plane is unreachable, the worker keeps the collector
running, buffers events, and delivers everything once it is back (store and forward).
"""

from collections import deque
import json
import os
from pathlib import Path
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from pipeline.config import environment, load_manifest
from pipeline.runner import AgentRun
from pipeline.util import atomic_write_json, hostname, pid_alive, read_json, utc_now_iso

MAX_OUTBOX = 20000
BATCH = 400


class ControlPlaneUnreachable(RuntimeError):
    pass


class Client:
    def __init__(self, server, token, timeout=15):
        self.server = server.rstrip('/')
        self.token = token
        self.timeout = timeout

    def _request(self, method, path, body=None, headers=None, raw=None):
        data = raw if raw is not None else (json.dumps(body).encode('utf-8') if body is not None else None)
        request = urllib.request.Request(self.server + path, data=data, method=method)
        request.add_header('Authorization', f'Bearer {self.token}')
        request.add_header('Content-Type', 'application/octet-stream' if raw is not None else 'application/json')
        for key, value in (headers or {}).items():
            request.add_header(key, value)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                payload = response.read()
                return json.loads(payload) if payload else {}
        except urllib.error.HTTPError as error:
            detail = error.read().decode('utf-8', 'replace')[:300]
            if error.code in (401, 403):
                raise PermissionError(f'control plane rejected the token ({error.code}): {detail}') from None
            raise ControlPlaneUnreachable(f'HTTP {error.code}: {detail}') from None
        except (urllib.error.URLError, OSError, ValueError) as error:
            raise ControlPlaneUnreachable(f'{type(error).__name__}: {error}') from None

    def post(self, path, body):
        return self._request('POST', path, body)

    def upload(self, path, file_path):
        with open(file_path, 'rb') as handle:
            data = handle.read()
        return self._request('PUT', path, raw=data)


class Worker:
    def __init__(self, platform, server, token, *, manifest=None, worker_id=None, local=False, data_dir=None,
                 poll_seconds=2.0, parent_pid=None, root=None):
        self.platform = platform
        self.client = Client(server, token)
        self.root = Path(root) if root else Path(__file__).resolve().parent.parent
        self.env = environment(self.root)
        self.manifest = manifest or load_manifest(f'agents/{platform}/agent.json', platform, self.env, self.root)
        self.worker_id = worker_id or f'{platform}@{hostname()}'
        self.local = local
        self.data_dir = Path(data_dir or self.root / 'data' / 'worker')
        self.poll_seconds = poll_seconds
        self.parent_pid = parent_pid
        self.outbox = deque()
        self.outbox_lock = threading.Lock()
        self.dropped = 0
        self.current = None           # (task, AgentRun, stop_event)
        self.stopping = threading.Event()
        self.last_contact = time.monotonic()
        self.connected = None
        self.pending_path = self.data_dir / f'pending_{self.worker_id.replace("@", "_")}.json'

    # ------------------------------------------------------------ outbox

    def emit(self, event):
        with self.outbox_lock:
            if len(self.outbox) >= MAX_OUTBOX:
                # Keep errors and state changes; drop the oldest plain output line.
                for index, old in enumerate(self.outbox):
                    if old.get('kind') == 'agent_line' and old.get('level') in ('debug', 'info'):
                        del self.outbox[index]
                        break
                else:
                    self.outbox.popleft()
                self.dropped += 1
            self.outbox.append(event)

    def _take_batch(self):
        with self.outbox_lock:
            return [self.outbox.popleft() for _ in range(min(BATCH, len(self.outbox)))]

    def _return_batch(self, batch):
        with self.outbox_lock:
            self.outbox.extendleft(reversed(batch))

    def say(self, msg, level='info', **data):
        self.emit({'kind': 'worker', 'msg': msg, 'level': level, 'ts': utc_now_iso(), 'platform': self.platform,
                   'data': data or None})
        print(f'[{self.worker_id}] {msg}', flush=True)

    # ------------------------------------------------------------ talking to the control plane

    def _status_payload(self):
        payload = {'worker_id': self.worker_id, 'platform': self.platform, 'host': hostname(), 'pid': os.getpid(),
                   'local': self.local, 'dropped_events': self.dropped}
        if self.current:
            task, run, _ = self.current
            payload['task'] = {'task_id': task['task_id'], 'attempt_id': task['attempt_id'], 'progress': run.progress()}
        return payload

    def heartbeat(self):
        batch = self._take_batch()
        payload = self._status_payload()
        payload['events'] = batch
        try:
            response = self.client.post('/api/worker/heartbeat', payload)
        except ControlPlaneUnreachable as error:
            self._return_batch(batch)
            self._lost_contact(error)
            return None
        self._contact()
        for command in response.get('commands', []):
            self._command(command)
        return response

    def _contact(self):
        if self.connected is False:
            print(f'[{self.worker_id}] control plane reachable again; delivering buffered events', flush=True)
        self.connected = True
        self.last_contact = time.monotonic()

    def _lost_contact(self, error):
        if self.connected is not False:
            print(f'[{self.worker_id}] control plane unreachable ({error}); collector keeps running, events are buffered',
                  flush=True)
        self.connected = False

    def _command(self, command):
        kind = command.get('type')
        if kind == 'cancel' and self.current:
            task, _, stop_event = self.current
            if command.get('task_id') in (None, task['task_id']):
                stop_event.reason = command.get('reason') or 'cancelled'
                stop_event.set()
        elif kind == 'shutdown':
            self.stopping.set()
            if self.current:
                self.current[2].reason = 'worker shutdown'
                self.current[2].set()

    def _heartbeat_loop(self):
        while not self.stopping.is_set():
            self.heartbeat()
            # Drain a big backlog quickly after a reconnect.
            backlog = len(self.outbox) > BATCH and self.connected
            self.stopping.wait(0.2 if backlog else self.poll_seconds)
            self._check_orphaned()

    def _check_orphaned(self):
        """A local worker whose control plane died and never came back stops after a while."""
        if not self.local or not self.parent_pid or self.connected is not False:
            return
        if time.monotonic() - self.last_contact > 600 and not pid_alive(self.parent_pid):
            print(f'[{self.worker_id}] control plane gone for 10 minutes; stopping', flush=True)
            self.stopping.set()
            if self.current:
                self.current[2].reason = 'control plane gone'
                self.current[2].set()

    # ------------------------------------------------------------ tasks

    def claim(self):
        try:
            response = self.client.post('/api/worker/claim', self._status_payload())
        except ControlPlaneUnreachable as error:
            self._lost_contact(error)
            return None
        self._contact()
        for command in response.get('commands', []):
            self._command(command)
        return response.get('task')

    def deliver_pending(self):
        """A result that could not be delivered before a restart is sent first."""
        pending = read_json(self.pending_path)
        if not pending:
            return True
        try:
            self.client.post('/api/worker/complete', pending)
        except ControlPlaneUnreachable:
            return False
        try:
            self.pending_path.unlink()
        except OSError:
            pass
        return True

    def run_task(self, task):
        local = self.local and task.get('output_dir_local', True)
        if not local:
            staging = self.data_dir / task['run_id'] / self.platform / task['topic_slug']
            task = {**task, 'output_dir': str(staging)}
        stop_event = threading.Event()
        stop_event.reason = None
        run = AgentRun(self.manifest, task, emit=self.emit, env_base=self.env, stop_event=stop_event)
        self.current = (task, run, stop_event)
        try:
            result = run.run()
        except Exception as error:  # a worker bug must not lose the task: report it as a failed attempt
            import traceback
            result = {'outcome': 'failed', 'exit_code': None, 'marker': f'WORKER_ERROR: {type(error).__name__}: {error}',
                      'rows': {}, 'items': 0, 'files': {}, 'tail': [], 'error_lines': [], 'stage': None,
                      'traceback': traceback.format_exc(), 'progress': run.progress(), 'stop_reason': None, 'pid': run.pid,
                      'duration_seconds': 0}
        finally:
            self.current = None
        result['stop_reason'] = result.get('stop_reason') or stop_event.reason
        if not local:
            result['uploaded'] = self.upload(task, result)
        completion = {'worker_id': self.worker_id, 'task_id': task['task_id'], 'attempt_id': task['attempt_id'],
                      'result': result}
        self.flush_events()
        delivered = False
        for attempt in range(30):
            try:
                self.client.post('/api/worker/complete', completion)
                delivered = True
                break
            except ControlPlaneUnreachable as error:
                self._lost_contact(error)
                if attempt == 0:
                    atomic_write_json(self.pending_path, completion)
                if self.stopping.wait(min(30, 2 ** attempt)):
                    break
        if delivered:
            try:
                self.pending_path.unlink()
            except OSError:
                pass

    def upload(self, task, result):
        uploaded = {}
        for kind, path in (result.get('files') or {}).items():
            query = urllib.parse.urlencode({'task_id': task['task_id'], 'attempt_id': task['attempt_id'], 'kind': kind,
                                            'worker_id': self.worker_id})
            for attempt in range(6):
                try:
                    self.client.upload(f'/api/worker/upload?{query}', path)
                    uploaded[kind] = True
                    break
                except ControlPlaneUnreachable as error:
                    self._lost_contact(error)
                    time.sleep(min(30, 2 ** attempt))
            else:
                uploaded[kind] = False
        return uploaded

    def flush_events(self):
        for _ in range(50):
            if not self.outbox:
                return
            if self.heartbeat() is None:
                return

    # ------------------------------------------------------------ main loop

    def serve(self):
        self.data_dir.mkdir(parents=True, exist_ok=True)
        print(f'[{self.worker_id}] worker for {self.manifest["display_name"]} -> {self.client.server}', flush=True)
        heartbeats = threading.Thread(target=self._heartbeat_loop, name='heartbeat', daemon=True)
        heartbeats.start()
        idle_note = 0
        try:
            while not self.stopping.is_set():
                if not self.deliver_pending():
                    self.stopping.wait(self.poll_seconds)
                    continue
                task = self.claim()
                if not task:
                    if time.monotonic() - idle_note > 300:
                        idle_note = time.monotonic()
                    self.stopping.wait(self.poll_seconds)
                    continue
                self.say(f'Claimed {task["task_id"]} "{task["topic"]}" (attempt {task.get("attempt")})',
                         task_id=task['task_id'])
                self.run_task(task)
        except KeyboardInterrupt:
            self.stopping.set()
        except PermissionError as error:
            print(f'[{self.worker_id}] {error}', file=sys.stderr, flush=True)
            return 2
        finally:
            self.stopping.set()
            self.flush_events()
        return 0
