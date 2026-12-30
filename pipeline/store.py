"""Run state (tasks, platforms, workers, incidents, merge results), persisted atomically to state.json.

The control plane can crash or be stopped at any moment: on restart with --resume it reloads this file
and carries on; finished tasks are never redone.
"""

import json
import threading
import time

from pipeline.util import atomic_write_bytes, read_json, utc_now_iso

STATE_VERSION = 1


class RunStore:
    def __init__(self, path):
        self.path = path
        self.lock = threading.RLock()
        self._write_lock = threading.Lock()
        self.state = None
        self._dirty = False
        self._stop = threading.Event()
        self._flusher = None
        self.save_errors = 0
        self.last_save_error = None

    def create(self, run_id, name, topics, platforms, config_summary):
        with self.lock:
            self.state = {
                'version': STATE_VERSION, 'run_id': run_id, 'name': name, 'created_at': utc_now_iso(),
                'created_ts': time.time(), 'active_seconds': 0.0, 'status': 'running', 'finished_at': None, 'topics': list(topics),
                'tasks': {}, 'task_order': [], 'next_task_number': 1,
                'platforms': {name: self._platform_state() for name in platforms},
                'workers': {}, 'incidents': {}, 'incident_order': [], 'next_incident_number': 1,
                'merge': {'status': 'idle', 'last_at': None, 'outputs': {}, 'rows': 0, 'platform_rows': {},
                          'warnings': [], 'error': None, 'runs': 0},
                'config': config_summary, 'restarts': 0,
            }
            self.save(force=True)

    @staticmethod
    def _platform_state():
        return {'paused': False, 'paused_reason': None, 'blocked_reason': None, 'blocked_incident': None,
                'circuit': 'closed', 'reopen_at': None, 'consecutive_failures': 0, 'items_by_minute': {},
                'last_activity_at': None}

    def load(self):
        with self.lock:
            state = read_json(self.path)
            if not state or state.get('version') != STATE_VERSION:
                raise ValueError(f'{self.path} is missing or from another version; cannot resume this run.')
            self.state = state
            state['restarts'] = state.get('restarts', 0) + 1
            return state

    def ensure_platforms(self, names):
        with self.lock:
            for name in names:
                self.state['platforms'].setdefault(name, self._platform_state())

    # ------------------------------------------------------------ persistence

    def mark_dirty(self):
        self._dirty = True

    def save(self, force=False):
        if not force and not self._dirty:
            return
        with self.lock:
            self._dirty = False
            data = json.dumps(self.state, indent=1, ensure_ascii=False, default=str).encode('utf-8')
        with self._write_lock:   # serialise under the state lock, write outside it
            try:
                atomic_write_bytes(self.path, data)
                self.last_save_error = None
            except OSError as error:
                self._dirty = True
                self.save_errors += 1
                self.last_save_error = f'{type(error).__name__}: {error}'

    def start_flusher(self, interval=0.5):
        def loop():
            while not self._stop.wait(interval):
                self.save()
        self._flusher = threading.Thread(target=loop, name='state-flusher', daemon=True)
        self._flusher.start()

    def close(self):
        self._stop.set()
        self.save(force=True)

    # ------------------------------------------------------------ ids

    def new_task_id(self):
        with self.lock:
            number = self.state['next_task_number']
            self.state['next_task_number'] = number + 1
            return f't{number:04d}'

    def new_incident_id(self):
        with self.lock:
            number = self.state['next_incident_number']
            self.state['next_incident_number'] = number + 1
            return f'i{number:04d}'
