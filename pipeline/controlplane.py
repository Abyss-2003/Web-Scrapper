"""The control plane: plans tasks, hands them to workers, heals failures, merges data, feeds the dashboard.

Agents (one per platform) never talk to each other; they talk to this through workers. State lives in
state.json, so the control plane itself can be restarted (`--resume`) without losing or redoing work.

Healing loop, every second:
  - a worker that stops heart-beating loses its task back to the queue (lease expiry)
  - failed attempts are diagnosed and remediated (retry with backoff, fresh browser, wait for the rate
    limit or the network, cool the platform down, or pause it for a person) - the other platforms go on
  - a platform that keeps failing trips its circuit breaker, then is probed with one task
  - local workers that die are restarted; collected data is merged into one dataset while it arrives
    (every live_merge_seconds) and once more when tasks finish or the run is stopped

Continuous runs (--continuous) repeat within the run limits: a topic that finishes rests continuous_pause_seconds
and starts its next pass, picking up new posts and comments, until someone clicks Stop & save (or presses
Ctrl+C). Stopping lets the collectors save, then merges everything one last time.
"""

from collections import defaultdict
from datetime import datetime
from functools import partial
import os
from pathlib import Path
import random
import secrets
import subprocess
import sys
import threading
import time
import uuid

from pipeline import __version__
from pipeline.config import environment, public_manifest, within_active_hours
from pipeline.contract import ACTIVE_STATES, TERMINAL_STATES, Outcome, TaskState
from pipeline.diagnosis import Diagnoser, build_context
from pipeline.diagnosis.engine import fingerprint
from pipeline.diagnosis.llm import ClaudeDiagnoser
from pipeline.eventlog import EventLog
from pipeline.health import HealthProbes
from pipeline.merger import Merger
from pipeline.related import Finder, pick, read_rows
from pipeline.report import render_report
from pipeline.sessions import all_statuses
from pipeline.store import RunStore
from pipeline.util import (atomic_write_bytes, human_duration, iso_to_ts, kill_tree, pid_alive, popen_group_kwargs,
                           read_json, topic_slug, utc_now_iso)

SEVERITY_RANK = {'info': 0, 'warning': 1, 'error': 2, 'critical': 3}
SESSION_REFRESH_SECONDS = 600   # how often the dashboard's sign-in dates are read again


def make_run_id(topics, name=None):
    """The run's folder name: its start time, plus the run name only when one was given (never a topic: a run
    holds many topics, each with its own CSV)."""
    stamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    slug = topic_slug(name, max_length=28).rsplit('-', 1)[0] if name else ''
    return f'{stamp}-{slug}' if slug else stamp


def find_run(data_dir, run):
    runs = Path(data_dir) / 'runs'
    if run in (None, '', 'latest'):
        candidates = sorted((path for path in runs.glob('*/state.json')), key=lambda path: path.stat().st_mtime)
        if not candidates:
            raise ValueError(f'No previous run found in {runs}.')
        return candidates[-1].parent
    path = runs / run
    if not (path / 'state.json').exists():
        raise ValueError(f'Run {run} not found in {runs}.')
    return path


def find_stopped_runs(data_dir):
    """Return run IDs in data_dir/runs that were stopped or interrupted before finishing, oldest first."""
    from pipeline.store import STATE_VERSION
    runs = Path(data_dir) / 'runs'
    found = []
    for path in runs.glob('*/state.json'):
        state = read_json(path)
        if not isinstance(state, dict) or state.get('version') != STATE_VERSION:
            continue
        if state.get('limit_reached'):
            continue
        status = state.get('status')
        tasks = (state.get('tasks') or {}).values()
        unfinished = any((t.get('state') in ACTIVE_STATES or t.get('state') == TaskState.BLOCKED)
                         and not t.get('closed') for t in tasks)
        is_stopped = (status in ('stopped', 'running', 'waiting_for_human', 'on_hold')
                      or (status == 'completed' and bool(state.get('stop_requested')) and unfinished))
        if is_stopped:
            found.append((float(state.get('created_ts') or 0.0), path.parent.name))
    return [run_id for _, run_id in sorted(found)]


class LocalWorkers:
    """Starts one worker process per local platform and restarts it when it dies (a supervision tree)."""

    def __init__(self, cp):
        self.cp = cp
        self.procs = {}
        self.restarts = defaultdict(int)
        self.next_spawn_at = {}
        self.started = time.time()
        self.log_dir = cp.run_dir / 'logs' / 'workers'

    def platforms(self):
        return [name for name, manifest in self.cp.manifests.items() if manifest.get('mode', 'local') == 'local']

    def tick(self):
        if not self.cp.policies.get('spawn_local_workers', True) or self.cp.stopping.is_set():
            return
        if self.cp.resumed and time.time() - self.started < 8:
            return  # give workers that survived a control-plane restart time to reconnect first
        now = time.time()
        for platform in self.platforms():
            proc = self.procs.get(platform)
            if proc is not None and proc.poll() is None:
                continue
            if proc is not None:
                self.procs.pop(platform, None)
                self.restarts[platform] += 1
                delay = min(60, 2 ** min(self.restarts[platform], 6))
                self.next_spawn_at[platform] = now + delay
                self.cp.worker_process_died(platform, proc.returncode, self._log_tail(platform), delay)
            if self.cp.has_live_worker(platform, local_only=True):
                continue
            if now < self.next_spawn_at.get(platform, 0) or not self.cp.platform_has_work(platform):
                continue
            self.spawn(platform)

    def _log_tail(self, platform, lines=60):
        try:
            text = (self.log_dir / f'{platform}.log').read_text(encoding='utf-8', errors='replace')
        except OSError:
            return []
        return text.splitlines()[-lines:]

    def spawn(self, platform):
        self.log_dir.mkdir(parents=True, exist_ok=True)
        command = [sys.executable, '-m', 'pipeline', 'worker', '--platform', platform, '--server', self.cp.local_url,
                   '--local', '--run-id', self.cp.run_id, '--parent-pid', str(os.getpid()),
                   '--config', self.cp.config['_path']]
        code_root = str(Path(__file__).resolve().parent.parent)
        env = dict(os.environ, PIPELINE_TOKEN=self.cp.token, PYTHONUNBUFFERED='1', PYTHONUTF8='1',
                   PYTHONIOENCODING='utf-8', PYTHONPATH=os.pathsep.join(filter(None, [code_root, os.environ.get('PYTHONPATH')])))
        handle = open(self.log_dir / f'{platform}.log', 'a', encoding='utf-8')
        handle.write(f'\n===== {utc_now_iso()} starting worker =====\n')
        handle.flush()
        try:
            proc = subprocess.Popen(command, cwd=code_root, env=env, stdin=subprocess.DEVNULL, stdout=handle,
                                    stderr=subprocess.STDOUT, **popen_group_kwargs())
        except OSError as error:
            self.cp.log.emit(f'Could not start the local worker for {platform}: {error}', component='supervisor',
                             level='error', platform=platform)
            self.next_spawn_at[platform] = time.time() + 30
            return
        finally:
            handle.close()
        self.procs[platform] = proc
        self.cp.log.emit(f'Started local worker for {self.cp.display(platform)} (pid {proc.pid})', component='supervisor',
                         kind='worker', platform=platform, data={'pid': proc.pid})

    def stop_all(self, timeout=25):
        for platform, proc in self.procs.items():
            if proc.poll() is None:
                self.cp.queue_command_for_platform(platform, {'type': 'shutdown'})
        deadline = time.time() + timeout
        while time.time() < deadline and any(proc.poll() is None for proc in self.procs.values()):
            time.sleep(0.3)
        for proc in self.procs.values():
            if proc.poll() is None:
                kill_tree(proc.pid)


class ControlPlane:
    def __init__(self, config, manifests, *, topics=None, resume=None, resume_all=False, run_name=None,
                 console=True, env=None, window=None):
        self.config = config
        self.root = Path(config['_root'])
        data_dir = Path(config['data_dir'])
        self.data_dir = (data_dir if data_dir.is_absolute() else self.root / data_dir).resolve()
        self.manifests = manifests
        self.policies = config['policies']
        self.env = env or environment(self.root)
        self.stopping = threading.Event()
        self.exit_requested = threading.Event()   # set when the program should stop (the dashboard was closed)
        self.exit_reason = None
        self._dashboards = 0                      # open dashboard pages (live streams)
        self._dashboard_seen = False
        self._dashboard_left_at = None
        self.lock = threading.RLock()
        self.commands = defaultdict(list)
        self.resumed = resume is not None
        self._resume_all = bool(resume_all)
        self._snapshot_cache = (0, None)
        self._sessions_cache = (0, {})
        self._merge_requested_at = None
        self._merge_thread = None
        self._final_merge_done = False
        self._live_signature = None
        self._live_checked_at = 0.0
        topics = list(topics if topics is not None else config['topics'])
        if self.resumed:
            self.run_dir = find_run(self.data_dir, resume)
            self.run_id = self.run_dir.name
            self.store = RunStore(self.run_dir / 'state.json')
            self.store.load()
        else:
            self.run_id = make_run_id(topics, run_name or config.get('run_name'))
            base, n = self.run_id, 1
            while (self.data_dir / 'runs' / self.run_id).exists():
                n += 1
                self.run_id = f'{base}-{n}'
            self.run_dir = self.data_dir / 'runs' / self.run_id
            self.run_dir.mkdir(parents=True, exist_ok=True)
            self.store = RunStore(self.run_dir / 'state.json')
            self.store.create(self.run_id, run_name or config.get('run_name') or '', [], list(manifests),
                              {'platforms': {name: public_manifest(m) for name, m in manifests.items()}})
        self.lock = self.store.lock
        self.state = self.store.state
        self.store.ensure_platforms(manifests)
        # A continuous run stays continuous across --resume; --continuous on a resume turns it on.
        if self.policies.get('continuous') or self.state.get('continuous'):
            self.policies['continuous'] = self.state['continuous'] = True
        self.state.setdefault('stop_requested', False)
        self.state.setdefault('active_seconds', 0.0)
        if not self.resumed and window is not None:
            self.state['window'] = dict(window)
        self.state.setdefault('topic_parents', {})   # related topic -> the topic it was found for
        self.state.setdefault('related', {})         # topic -> what the last search for related topics found
        self.state.setdefault('keywords', {})        # topic -> keywords added by hand; their rows go to the topic's CSV
        for task in self.state['tasks'].values():
            # Subtopics (keywords, related topics) are appended to their topic's CSV, also in runs made before that.
            parent = task.get('parent_topic')
            if parent and parent != task['topic'] and not task.get('csv_topic'):
                task.update(csv_topic=parent, csv_slug=topic_slug(parent))
        self.related_settings = config.get('related_topics') or {}
        self.finder = Finder(self.related_settings, env=self.env)
        self.log = EventLog(self.run_dir / 'logs', self.run_id, console=console)
        # The token survives --resume, so remote workers and open dashboards reconnect after a restart.
        self.token = (config['server'].get('token') or self.env.get('PIPELINE_TOKEN') or self.state.get('token')
                      or secrets.token_urlsafe(18))
        self.state['token'] = self.token
        host, port = config['server']['host'], config['server']['port']
        self.local_url = f'http://127.0.0.1:{port}' if host in ('0.0.0.0', '::', '') else f'http://{host}:{port}'
        llm_config = config['diagnosis']['llm']
        llm = ClaudeDiagnoser(model=llm_config.get('model', 'claude-opus-5-5'), effort=llm_config.get('effort', 'high'),
                              max_calls=int(llm_config.get('max_calls_per_run', 20)),
                              timeout=float(llm_config.get('timeout_seconds', 90))) if llm_config.get('enabled') else None
        self.diagnoser = Diagnoser(llm=llm, cache_path=self.data_dir / 'diagnosis_cache.json', log=self.log)
        self.merger = Merger(self.run_dir, manifests, log=self.log)
        self.probes = HealthProbes(self.data_dir, internet=self.policies.get('internet_probe'),
                                   min_free_gb=self.policies.get('min_free_disk_gb', 1.0))
        self.probes.on_change(self._probe_changed)
        self.workers = LocalWorkers(self)
        self.started_ts = time.time()
        self._active_checkpoint_ts = self.started_ts
        self._active_dirty_ts = self.started_ts
        self._limit_reached = False
        self.log.text_block(self._header_lines(topics))
        if self.resumed:
            self._on_resume()
        else:
            self.log.emit(f'New run {self.run_id} with platforms: {", ".join(self.display(p) for p in manifests)}',
                          kind='run', data={'version': __version__, 'run_dir': str(self.run_dir)})
        if topics:
            self.add_topics(topics, source='config' if not self.resumed else 'resume')

    # ------------------------------------------------------------ helpers

    def _header_lines(self, topics):
        """The run header of pipeline.log: how it was started and with which options."""
        args = ' '.join(f'"{arg}"' if ' ' in arg else arg for arg in sys.argv[1:])
        policies = self.policies
        lines = [f'[*] {"Resumed" if self.resumed else "Run started"}: python -m pipeline {args}'.rstrip(),
                 f'[*] Run {self.run_id} | Web Scraping Pipeline {__version__} | data: {self.run_dir}',
                 f'[*] Options: continuous={bool(policies.get("continuous"))}'
                 + (f' (rest {human_duration(policies.get("continuous_pause_seconds", 300))} between passes)'
                    if policies.get('continuous') else '')
                 + f' | exit_when_done={bool(policies.get("exit_when_done"))}'
                 + f' | related_topics={(self.config.get("related_topics") or {}).get("auto_add", True)}']
        for name, manifest in self.manifests.items():
            params = ' '.join(f'{key}={value}' for key, value in (manifest.get('params') or {}).items() if value != '')
            platform = self.config['platforms'].get(name) or {}
            pacing = ''.join([f' | rest {human_duration(self._pass_pause(name))} between passes'
                              if platform.get('pass_pause_minutes') is not None and policies.get('continuous') else '',
                              f' | active {platform["active_hours"]}' if platform.get('active_hours') else ''])
            lines.append(f'[*] {manifest["display_name"]}: {params or "defaults"}{pacing}'
                         + (' (remote worker)' if manifest.get('mode') == 'remote' else ''))
        if topics:
            lines.append(f'[*] {len(topics)} topic(s): ' + ', '.join(f"'{topic}'" for topic in topics))
        return lines

    def _summary_lines(self):
        """The closing summary of pipeline.log: what was collected, what is left, and where it went."""
        tasks = self._task_list()
        states = defaultdict(int)
        per_platform = defaultdict(int)
        for task in tasks:
            states[task['state']] += 1
            per_platform[task['platform']] += int((task.get('rows') or {}).get('comments') or 0)
        merge = self.state.get('merge') or {}
        incidents = list((self.state.get('incidents') or {}).values())
        still_open = sum(1 for incident in incidents if incident.get('status') == 'open')
        unified = (merge.get('outputs') or {}).get('comments') or str(self.run_dir / 'unified' / 'comments_all.csv')
        lines = [f'[DONE] Run Summary ({self.state.get("status")}):',
                 f'  - Tasks                     : {len(tasks)} (' + ', '.join(f'{count} {state}' for state, count
                                                                            in sorted(states.items())) + ')',
                 '  - Comments per platform     : ' + (', '.join(f'{self.display(name)} {count:,}' for name, count
                                                                in per_platform.items()) or 'none'),
                 f'  - Unified comments CSV      : {unified}'
                 + (f' ({merge["rows"]:,} comments)' if isinstance(merge.get('rows'), int) else ''),
                 f'  - Incidents                 : {len(incidents)} ({still_open} still open)',
                 f'  - Report                    : {self.run_dir / "report.md"}',
                 f'  - Log files                 : {self.run_dir / "logs"}']
        blocked = sorted({self.display(task['platform']) for task in tasks if task['state'] == 'blocked'})
        if blocked:
            lines.append(f'  - Waiting for you          : {", ".join(blocked)} (see Incidents in report.md)')
        lines.append(f'[*] Session ended after {human_duration(time.time() - self.started_ts)}.')
        return lines

    def display(self, platform):
        manifest = self.manifests.get(platform)
        return manifest['display_name'] if manifest else platform

    @property
    def tasks(self):
        return self.state['tasks']

    def _task_list(self, platform=None, states=None):
        result = []
        for task_id in self.state['task_order']:
            task = self.state['tasks'][task_id]
            if (platform is None or task['platform'] == platform) and (states is None or task['state'] in states):
                result.append(task)
        return result

    def _set_state(self, task, new_state, reason=None, level='info'):
        old = task['state']
        task['state'] = new_state
        task['state_reason'] = reason
        task['state_changed_at'] = utc_now_iso()
        if new_state in TERMINAL_STATES:
            task['finished_at'] = utc_now_iso()
        self.store.mark_dirty()
        if old != new_state:
            self.log.emit(f'"{task["topic"]}" {old} -> {new_state}' + (f': {reason}' if reason else ''), component='control',
                          level=level, kind='task_state', platform=task['platform'], task_id=task['task_id'],
                          topic=task['topic'], data={'from': old, 'to': new_state})

    def queue_command_for_platform(self, platform, command):
        with self.lock:
            for worker in self.state['workers'].values():
                if worker['platform'] == platform and worker['status'] != 'offline':
                    self.commands[worker['worker_id']].append(command)

    def _queue_cancel(self, task, reason):
        if task.get('worker_id'):
            self.commands[task['worker_id']].append({'type': 'cancel', 'task_id': task['task_id'], 'reason': reason})

    # ------------------------------------------------------------ planning

    def add_topics(self, topics, source='dashboard', parent=None, dates=None):
        """Plan every platform's task for each topic. `parent`: the topic a related topic was found for. `dates`
        ({'date_from', 'date_to', 'days'}) replaces the run's date window for these topics' new tasks."""
        created = []
        with self.lock:
            known = {topic.casefold(): topic for topic in self.state['topics']}
            existing = {(task['topic'].casefold(), task['platform']) for task in self.tasks.values()}
            keyword_names = self._keyword_names()
            for topic in topics:
                topic = (topic or '').strip()
                if not topic or topic.casefold() in keyword_names:   # already a keyword of another topic
                    continue
                if topic.casefold() not in known:
                    self.state['topics'].append(topic)
                    known[topic.casefold()] = topic
                    if parent and parent.casefold() != topic.casefold():
                        self.state['topic_parents'][topic] = parent
                topic = known[topic.casefold()]   # topics match regardless of case: keep the run's own spelling
                for platform, manifest in self.manifests.items():
                    if (topic.casefold(), platform) in existing:
                        continue
                    parent_topic = self.state['topic_parents'].get(topic)
                    task = self._new_task(topic, platform, manifest, dates, parent_topic=parent_topic, csv_topic=parent_topic)
                    self.state['task_order'].append(task['task_id'])
                    existing.add((topic.casefold(), platform))
                    created.append(task['task_id'])
                self._make_folder(self.topic_folder(self.owner_topic(topic) or topic))
            self._work_added(created)
        if created:
            self.log.emit(f'Planned {len(created)} task(s): {len(topics)} topic(s) x {len(self.manifests)} platform(s) '
                          f'[{source}]', kind='plan', data={'topics': topics, 'tasks': created})
        return created

    def _new_task(self, topic, platform, manifest, dates, parent_topic=None, csv_topic=None):
        task_id = self.store.new_task_id()
        slug = topic_slug(topic)
        task = {
            'task_id': task_id, 'topic': topic, 'topic_slug': slug, 'platform': platform,
            'state': TaskState.QUEUED, 'state_reason': None, 'created_at': utc_now_iso(),
            'state_changed_at': utc_now_iso(), 'claims': 0, 'failures': 0, 'free_retries': 0,
            'infra_retries': 0, 'max_attempts': manifest['retry']['max_attempts'], 'attempt_id': None,
            'worker_id': None, 'lease_expires': None, 'started_at': None, 'attempt_started_at': None,
            'finished_at': None, 'next_attempt_at': None, 'wait_for_network': False,
            'output_dir': str(self.run_dir / 'raw' / platform / slug), 'progress': {}, 'agent': {},
            'rows': {}, 'items': 0, 'items_base': 0, 'last_fingerprint': None, 'repeat_count': 0,
            'incident_id': None, 'history': [], 'cancel_intent': None, 'blocked_reason': None,
            'params': {**(manifest.get('params') or {}), **(dates or {})},
            'parent_topic': parent_topic,
        }
        if csv_topic:
            # A subtopic (keyword or related topic): searched on its own, but its rows are appended to its topic's
            # topics/<slug>/<kind>.csv.
            task.update(csv_topic=csv_topic, csv_slug=topic_slug(csv_topic))
        self.tasks[task_id] = task
        self._make_folder(Path(task['output_dir']))
        return task

    def _work_added(self, created):
        if created:
            self.state['stop_requested'] = False   # new topics after a Stop & save start a new stretch of work
        if created and self.state['status'] in ('completed', 'waiting_for_human', 'on_hold'):
            self.state['status'] = 'running'
            self.state['finished_at'] = None
            self._final_merge_done = False
        self.store.mark_dirty()

    def _keyword_names(self):
        return {keyword.casefold() for keywords in self.state['keywords'].values() for keyword in keywords}

    def add_keywords(self, topic, keywords, dates=None, source='dashboard'):
        """Extra searches for a topic: each keyword gets its own task per platform, queued right after the topic's
        tasks, and its rows are merged into the topic's own CSV (topics/<topic>/comments.csv). Returns
        (created task ids, keywords added, keywords skipped)."""
        created, added, skipped = [], [], []
        with self.lock:
            topic = self.known_topic(topic)
            if topic is None:
                raise KeyError('topic')
            taken = {t.casefold() for t in self.state['topics']} | self._keyword_names()
            existing = {(task['topic'].casefold(), task['platform']) for task in self.tasks.values()}
            mine = self.state['keywords'].setdefault(topic, [])
            new_ids = []
            for keyword in keywords:
                keyword = (keyword or '').strip()
                if not keyword:
                    continue
                if keyword.casefold() in taken:
                    skipped.append(keyword)
                    continue
                taken.add(keyword.casefold())
                mine.append(keyword)
                added.append(keyword)
                for platform, manifest in self.manifests.items():
                    if (keyword.casefold(), platform) in existing:
                        continue
                    task = self._new_task(keyword, platform, manifest, dates, parent_topic=topic, csv_topic=topic)
                    task['keyword'] = True
                    new_ids.append(task['task_id'])
            if new_ids and topic in self.held_groups():
                for tid in new_ids:
                    self.tasks[tid]['held'] = True   # a keyword of a topic on hold waits with it
            if new_ids:
                # Keep the topic and its keywords together in the queue: insert after the last of their tasks.
                order = self.state['task_order']
                group = {tid for tid in order if self.tasks[tid]['topic'] == topic
                         or (self.tasks[tid].get('keyword') and self.tasks[tid].get('csv_topic') == topic)}
                last = max((i for i, tid in enumerate(order) if tid in group), default=len(order) - 1)
                order[last + 1:last + 1] = new_ids
                created = new_ids
            self._work_added(created)
        if created:
            self.log.emit(f'Planned {len(created)} task(s): {len(added)} keyword(s) for "{topic}" x '
                          f'{len(self.manifests)} platform(s) [{source}]', kind='plan',
                          data={'topic': topic, 'keywords': added, 'tasks': created})
        return created, added, skipped

    def _queue_group(self, task):
        """The top-level topic a task belongs to in the queue: a keyword's topic, a related topic's parent, or its own."""
        topic = task.get('csv_topic') or task['topic']
        return self.state['topic_parents'].get(topic) or topic

    def active_group(self):
        """The topic being collected: the one with a running (or resting, between continuous passes) task, else the
        first topic in the queue with work left. Work held only by a paused or blocked platform does not hold the
        queue."""
        # closed: saving, on its way out; held: paused with the header's Pause until Resume
        tasks = [task for task in self._task_list() if not task.get('closed') and not task.get('held')]
        for task in tasks:
            if task['state'] in (TaskState.RUNNING, TaskState.RETRY_WAIT):
                return self._queue_group(task)
        allowed = self.state.get('after_hold') if self.held_groups() else None
        for task in tasks:
            if task['state'] == TaskState.QUEUED and not self._halted(task['platform']):
                group = self._queue_group(task)
                if self.held_groups() and group != allowed:
                    continue   # while a topic is on hold, only the topic that took its place runs
                return group
        return None

    def held_groups(self):
        """Topics put on hold with Pause, in queue order."""
        held = {self._queue_group(task) for task in self.tasks.values() if task.get('held')}
        return [topic for topic in self.state['topics'] if topic in held]

    def hold_current(self):
        """Pause: the running topic's collectors stop and save, the topic waits on hold (its CSV keeps what was
        merged), and the next topic in the queue runs with its own CSV. Returns (held topic, next topic)."""
        topic = self.active_group()
        if topic is None or self.state.get('stop_requested'):
            return None, None
        for task in self._task_list():
            if self._queue_group(task) != topic or task['state'] in TERMINAL_STATES or task.get('closed'):
                continue
            task['held'] = True
            if task['state'] == TaskState.RUNNING:
                task['cancel_intent'] = 'hold'
                self._queue_cancel(task, 'topic put on hold')
            elif task['state'] in (TaskState.RETRY_WAIT, TaskState.BLOCKED):
                task['next_attempt_at'] = None
                self._set_state(task, TaskState.QUEUED, 'on hold (Pause); continues on Resume')
        upcoming = next((q['topic'] for q in self.queue_view() if q['section'] == 'next'), None)
        self.state['after_hold'] = upcoming
        self.store.mark_dirty()
        return topic, upcoming

    def resume_held(self, topic):
        """Resume a topic on hold: it goes back to the front of the queue and runs (once nothing else is running),
        and the dashboard shows its numbers and CSV again."""
        topic = self.owner_topic(topic)
        if topic not in self.held_groups():
            raise KeyError('topic')
        running = {self._queue_group(task) for task in self._task_list(states={TaskState.RUNNING, TaskState.RETRY_WAIT})
                   if not task.get('closed') and not task.get('held')}
        if running:
            return False, f'"{", ".join(sorted(running))}" is running: Resume once it is finished, or after Stop & save'
        for task in self.tasks.values():
            if task.get('held') and self._queue_group(task) == topic:
                task['held'] = False
                if task['state'] == TaskState.QUEUED:
                    task['state_reason'] = 'resumed'
                elif task['state'] == TaskState.RETRY_WAIT:
                    task['next_attempt_at'] = time.time()   # continue now, not after the rest between passes
        self.state['after_hold'] = None
        self.state['stop_requested'] = False
        if self.state['status'] in ('completed', 'waiting_for_human', 'on_hold'):
            self.state['status'] = 'running'
            self.state['finished_at'] = None
            self._final_merge_done = False
        self.reorder_topics([topic])
        self.store.mark_dirty()
        return True, f'Resumed "{topic}": it continues where it stopped, into the same CSV'

    def queue_view(self):
        """The topics in queue order: the running one, then those up next, then the finished ones."""
        parents = self.state['topic_parents']
        groups = {}
        for task in self._task_list():
            group = groups.setdefault(self._queue_group(task), {'states': [], 'closed': set()})
            if task.get('closed'):
                group['closed'].add(task['closed'])
            else:
                group['states'].append(task['state'])
        active = None if self.state.get('stop_requested') else self.active_group()
        held = set(self.held_groups())
        view = {'running': [], 'held': [], 'next': [], 'finished': []}
        for topic in self.state['topics']:
            if topic in parents:
                continue
            info = groups.get(topic, {'states': [], 'closed': set()})
            if topic in held:
                section = 'held'
            elif topic == active:
                section = 'running'
            elif any(state in ACTIVE_STATES or state == TaskState.BLOCKED for state in info['states']):
                section = 'next'
            else:
                section = 'finished'
            view[section].append({'topic': topic, 'removed': section == 'finished' and 'removed' in info['closed']})
        return [dict(item, section=name) for name in ('running', 'held', 'next', 'finished') for item in view[name]]

    def close_group(self, topic, reason, kind='finished'):
        """Take a topic (with its keywords and related topics) out of the queue: running collectors are asked to stop
        and save, the rest is cancelled. What was collected stays in its CSV. Returns how many were running."""
        running = 0
        for task in self._task_list():
            if self._queue_group(task) != topic or task['state'] in TERMINAL_STATES:
                continue
            task['closed'] = kind
            if task['state'] == TaskState.RUNNING:
                task['cancel_intent'] = 'stop'
                self._queue_cancel(task, reason)
                running += 1
            else:
                self._set_state(task, TaskState.CANCELLED, reason)
        self.store.mark_dirty()
        return running

    def reorder_topics(self, order):
        """Put the top-level topics in this order (missing ones keep their relative order after them). Each topic's
        keywords and related topics move with it; workers always take the first queued task, so the topic on top is
        collected next, and the merge writes comments_all.csv in this order too."""
        with self.lock:
            parents = self.state['topic_parents']
            top = [t for t in self.state['topics'] if t not in parents]
            wanted = [self.known_topic(t) for t in order]
            wanted = list(dict.fromkeys(t for t in wanted if t in top))
            new_top = wanted + [t for t in top if t not in wanted]
            active = self.active_group()
            busy = any(self._queue_group(task) == active for task in
                       self._task_list(states={TaskState.RUNNING, TaskState.RETRY_WAIT}))
            if busy and active in new_top and not self.state.get('stop_requested'):
                new_top.remove(active)   # the topic being collected stays first; the order is what comes next
                new_top.insert(0, active)
            rank = {t: i for i, t in enumerate(new_top)}
            topics = self.state['topics']
            topics.sort(key=lambda t: (rank.get(parents.get(t) or t, len(rank)), 0 if t not in parents else 1))
            position = {tid: i for i, tid in enumerate(self.state['task_order'])}
            self.state['task_order'].sort(key=lambda tid: (rank.get(self._queue_group(self.tasks[tid]), len(rank)),
                                                            position[tid]))
            self.store.mark_dirty()
        return new_top

    def topic_folder(self, topic):
        """A topic's own folder in the run: topics/<slug>/ holds its merged comments.csv and posts.csv (all
        platforms); each platform's raw files are in raw/<platform>/<slug>/."""
        return self.run_dir / 'topics' / topic_slug(topic)

    def _make_folder(self, path):
        """Folders exist as soon as a topic is planned, not only once its collector starts (which can be much later
        while other topics run). A folder that cannot be made is created again when the collector starts."""
        try:
            path.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            self.log.emit(f'Could not create {path}: {error}', level='warning', kind='plan')

    def session_views(self, max_age=SESSION_REFRESH_SECONDS):
        """Each platform's saved sign-in (until when, renews itself or not), read again every 10 minutes: the
        dashboard shows it on the platform's card. Only dates and states, never cookie values or file paths."""
        checked_at, views = self._sessions_cache
        if time.time() - checked_at < max_age:
            return views
        views = {}
        for status in all_statuses(self.manifests, self.env):
            views[status['platform']] = {key: status[key] for key in ('state', 'expires', 'days_left', 'automatic',
                                                                      'message', 'renew')}
        self._sessions_cache = (time.time(), views)
        return views

    def owner_topic(self, name):
        """The top-level topic whose CSV a topic, keyword or related topic is in (the run's spelling), or None."""
        wanted = str(name or '').strip().casefold()
        with self.lock:
            for owner, words in self.state['keywords'].items():
                if any(word.casefold() == wanted for word in words):
                    return owner
            topic = self.known_topic(name)
            return self.state['topic_parents'].get(topic) or topic if topic else None

    def known_topic(self, name):
        """The run's own spelling of a topic (topics match regardless of case), or None."""
        wanted = str(name or '').strip().casefold()
        with self.lock:
            return next((topic for topic in self.state['topics'] if topic.casefold() == wanted), None)

    def folder_to_show(self, topic=None):
        """What the dashboard's 📂 buttons open: the unified comments file (selected in its folder) once it exists,
        else the run folder; for a topic, its merged comments file or its folder. None for an unknown topic."""
        if topic is None:
            outputs = self.outputs()
            comments = Path(outputs['comments']) if outputs.get('comments') else None
            if comments and comments.is_file():
                return comments
            return comments.parent if comments and comments.parent.is_dir() else self.run_dir
        known = self.owner_topic(topic)   # a subtopic's rows are in its topic's folder
        if known is None:
            return None
        folder = self.topic_folder(known)
        self._make_folder(folder)
        merged = folder / 'comments.csv'
        return merged if merged.is_file() else folder

    def _on_resume(self):
        now = time.time()
        lease = float(self.policies['lease_seconds'])
        with self.lock:
            if self._resume_all and self.state.get('stop_requested'):
                self.state['stop_requested'] = False
                self.state['finished_at'] = None
                if self.state['status'] == 'completed':
                    self.state['status'] = 'running'
            if self.state.get('limit_reached') and not self._run_limit(now):
                self.state['limit_reached'] = False
            if self.state['status'] != 'completed':
                self.state['status'] = 'running'
            for worker in self.state['workers'].values():
                worker['status'] = 'offline'
            running = 0
            for task in self.tasks.values():
                if task['platform'] not in self.manifests and task['state'] not in TERMINAL_STATES:
                    task['state'] = TaskState.CANCELLED
                    task['state_reason'] = 'platform is disabled in pipeline.json (enable it and click Retry failed)'
                    continue
                if task['state'] not in TERMINAL_STATES:
                    m_params = self.manifests[task['platform']].get('params') or {}
                    t_params = task.setdefault('params', {})
                    if not t_params.get('date_from') and not t_params.get('date_to') and m_params.get('date_from'):
                        t_params.update({k: m_params[k] for k in ('date_from', 'date_to', 'days') if k in m_params})
                if task['state'] == TaskState.RUNNING:
                    task['lease_expires'] = now + lease + 30   # time for surviving workers to reconnect
                    running += 1
            done = sum(1 for task in self.tasks.values() if task['state'] in TERMINAL_STATES)
            self.store.mark_dirty()
        self.log.emit(f'Resumed run {self.run_id} (restart #{self.state["restarts"]}): {done} task(s) finished, '
                      f'{running} were running, {len(self.tasks) - done - running} pending', kind='run', level='warning')

    # ------------------------------------------------------------ dispatch rules

    def _dispatchable(self, platform):
        platform_state = self.state['platforms'][platform]
        now = time.time()
        if self.stopping.is_set():
            return False, 'shutting down'
        if self.state.get('stop_requested'):
            return False, 'stopped (Stop & save)'
        if platform_state['paused']:
            return False, 'paused'
        if platform_state['blocked_reason']:
            return False, f'needs a person: {platform_state["blocked_reason"]}'
        if platform_state['circuit'] == 'open':
            if (platform_state['reopen_at'] or 0) > now:
                return False, 'cooling down'
            platform_state['circuit'] = 'half_open'
        if platform_state['circuit'] == 'half_open' and self._task_list(platform, {TaskState.RUNNING}):
            return False, 'probe task in flight'
        if self.probes.disk_low:
            return False, f'disk almost full ({self.probes.disk_free_gb:.1f} GB free)'
        if not self.probes.internet_up:
            return False, 'internet down'
        resting = self._outside_active_hours(platform)
        if resting:
            return False, resting
        return True, None

    def _outside_active_hours(self, platform, moment=None):
        """pipeline.json platforms.<name>.active_hours ("08:00-23:00", local time): outside it the platform starts
        nothing new (a collector already running finishes its pass). The reason, or None inside the hours."""
        hours = (self.config['platforms'].get(platform) or {}).get('active_hours')
        if not hours or within_active_hours(hours, moment or datetime.now()):
            return None
        return f'outside its active hours ({hours}); starts again at {hours.split("-")[0].strip()}'

    def _pass_pause(self, platform):
        """Rest between two passes of a topic in continuous runs: the platform's pass_pause_minutes, else the run's."""
        minutes = (self.config['platforms'].get(platform) or {}).get('pass_pause_minutes')
        if minutes is not None:
            return float(minutes) * 60
        return float(self.policies.get('continuous_pause_seconds', 300))

    def platform_has_work(self, platform):
        with self.lock:
            return any(task['state'] in (*ACTIVE_STATES, TaskState.BLOCKED) for task in self._task_list(platform))

    def has_live_worker(self, platform, local_only=False):
        lease = float(self.policies['lease_seconds'])
        now = time.time()
        with self.lock:
            return any(worker['platform'] == platform and now - worker['last_seen_ts'] < min(lease, 20)
                       and (worker.get('local') or not local_only) for worker in self.state['workers'].values())

    # ------------------------------------------------------------ worker API

    def _register_worker(self, payload):
        worker_id = str(payload.get('worker_id') or 'unknown')
        now = time.time()
        with self.lock:
            worker = self.state['workers'].get(worker_id)
            if worker is None:
                worker = self.state['workers'][worker_id] = {'worker_id': worker_id, 'connected_at': utc_now_iso(),
                                                             'status': 'idle', 'task_id': None}
                self.log.emit(f'Worker {worker_id} connected ({"local" if payload.get("local") else "remote"}, '
                              f'pid {payload.get("pid")})', component='control', kind='worker',
                              platform=payload.get('platform'))
            elif worker['status'] == 'offline':
                self.log.emit(f'Worker {worker_id} is back online', component='control', kind='worker',
                              level='warning', platform=payload.get('platform'))
                worker['status'] = 'idle'
            worker.update(platform=payload.get('platform'), host=payload.get('host'), pid=payload.get('pid'),
                          local=bool(payload.get('local')), last_seen_ts=now, last_seen=utc_now_iso(),
                          dropped_events=payload.get('dropped_events', 0))
            self.store.mark_dirty()
            return worker

    def _pop_commands(self, worker_id):
        with self.lock:
            return self.commands.pop(worker_id, [])

    def worker_claim(self, payload):
        worker = self._register_worker(payload)
        platform = payload.get('platform')
        if platform not in self.manifests:
            return {'task': None, 'reason': f'platform {platform} is not enabled in this run'}
        lease = float(self.policies['lease_seconds'])
        with self.lock:
            limit = self._run_limit(time.time())
            if limit:
                return {'task': None, 'reason': limit}
            for task in self._task_list(platform, {TaskState.RUNNING}):
                if task['worker_id'] == worker['worker_id']:
                    self._attempt_lost(task, f'worker {worker["worker_id"]} restarted during the task')
            ok, reason = self._dispatchable(platform)
            commands = self._pop_commands(worker['worker_id'])
            if not ok:
                return {'task': None, 'reason': reason, 'commands': commands}
            concurrency = int(self.config['platforms'].get(platform, {}).get('concurrency', 1))
            if len(self._task_list(platform, {TaskState.RUNNING})) >= concurrency:
                return {'task': None, 'reason': 'busy', 'commands': commands}
            queued = self._task_list(platform, {TaskState.QUEUED})
            if queued and self.policies.get('one_topic_at_a_time', True):
                # One topic (with its subtopics) at a time: the next topic starts once this one is finished.
                active = self.active_group()
                queued = [task for task in queued if self._queue_group(task) == active]
                if not queued:
                    reason = f'waiting for "{active}" to finish' if active else 'a topic is on hold: waiting for Resume'
                    return {'task': None, 'reason': reason, 'commands': commands}
            if not queued:
                return {'task': None, 'reason': 'no work', 'commands': commands}
            task = queued[0]
            task['claims'] += 1
            task['attempt_id'] = uuid.uuid4().hex[:10]
            task['worker_id'] = worker['worker_id']
            task['lease_expires'] = time.time() + lease
            task['started_at'] = task['started_at'] or utc_now_iso()
            task['attempt_started_at'] = utc_now_iso()
            task['progress'] = {'status': 'starting', 'items': 0, 'fraction': (task.get('progress') or {}).get('fraction', 0)}
            task['agent'] = {'status': 'starting'}
            task['cancel_intent'] = None
            task['history'].append({'attempt': task['claims'], 'attempt_id': task['attempt_id'],
                                    'worker_id': worker['worker_id'], 'started_at': utc_now_iso(),
                                    'pass': (task.get('passes') or 0) + 1})
            del task['history'][:-50]   # continuous runs make many attempts; keep state.json small
            worker['status'], worker['task_id'] = 'busy', task['task_id']
            self._set_state(task, TaskState.RUNNING, f'attempt {task["claims"]} on {worker["worker_id"]}')
            spec = {key: task[key] for key in ('task_id', 'attempt_id', 'topic', 'topic_slug', 'platform', 'output_dir', 'params')}
            spec.update(run_id=self.run_id, attempt=task['claims'], max_attempts=task['max_attempts'],
                        lease_seconds=lease, output_dir_local=bool(payload.get('local')))
        return {'task': spec, 'commands': commands}

    def worker_heartbeat(self, payload):
        worker = self._register_worker(payload)
        commands = self._pop_commands(worker['worker_id'])
        info = payload.get('task')
        lease = float(self.policies['lease_seconds'])
        with self.lock:
            if info:
                task = self.tasks.get(info.get('task_id'))
                if not task or task['state'] != TaskState.RUNNING or task['attempt_id'] != info.get('attempt_id'):
                    commands.append({'type': 'cancel', 'task_id': info.get('task_id'),
                                     'reason': 'this attempt is no longer current (it was re-queued)'})
                else:
                    task['lease_expires'] = time.time() + lease
                    self._apply_progress(task, info.get('progress') or {})
                    worker['status'], worker['task_id'] = 'busy', task['task_id']
            elif worker['status'] != 'offline':
                worker['status'], worker['task_id'] = 'idle', None
        self._ingest_events(payload.get('events') or [], worker)
        return {'commands': commands, 'server_time': time.time()}

    def _apply_progress(self, task, progress):
        base = task.get('items_base') or 0
        items = progress.get('items') or 0
        mode_absolute = (progress.get('counters') or {}).get('items_mode') == 'absolute'
        shown = max(base, items) if mode_absolute else base + items
        delta = shown - (task.get('items') or 0)
        task['items'] = max(task.get('items') or 0, shown)
        if delta > 0:
            buckets = self.state['platforms'][task['platform']].setdefault('items_by_minute', {})
            minute = str(int(time.time() // 60))
            buckets[minute] = buckets.get(minute, 0) + delta
            for key in sorted(buckets)[:-90]:
                buckets.pop(key, None)
        task['progress'] = {key: progress.get(key) for key in (
            'stage', 'stage_index', 'stage_count', 'stage_done', 'stage_total', 'fraction', 'rate_per_min',
            'eta_seconds', 'status', 'message', 'quiet_until', 'counters')}
        task['agent'] = {'status': progress.get('status'), 'pid': progress.get('pid'),
                         'last_activity_at': progress.get('last_activity_at'), 'started_at': progress.get('started_at')}
        self.state['platforms'][task['platform']]['last_activity_at'] = progress.get('last_activity_at')
        self.store.mark_dirty()

    def _ingest_events(self, events, worker):
        for event in events:
            kind = event.get('kind') or 'log'
            platform = event.get('platform') or worker.get('platform')
            task_id = event.get('task_id')
            with self.lock:
                task = self.tasks.get(task_id) if task_id else None
            topic = task['topic'] if task else event.get('topic')
            data = event.get('data') or {}
            level = event.get('level') or 'info'
            if kind == 'agent_line':
                self.log.agent_line(platform, task_id or 'worker', event.get('msg', ''), stream=data.get('stream', 'stdout'),
                                    level=level, topic=topic, ts=event.get('ts'))
            elif kind == 'agent_error':
                self.log.emit(event.get('msg', 'error'), component=f'agent:{platform}', level='error', kind='agent_error',
                              platform=platform, task_id=task_id, topic=topic, ts=event.get('ts'),
                              data={'source': data.get('source')})
                if task and task.get('attempt_id') == event.get('attempt_id'):
                    self._live_error(task, event.get('msg', ''), data.get('traceback') or '')
            else:
                self.log.emit(event.get('msg', ''), component=f'worker:{platform}', level=level, kind=kind,
                              platform=platform, task_id=task_id, topic=topic, ts=event.get('ts'), data=data or None)
                if kind == 'agent_note' and data.get('note') == 'needs_human' and task:
                    self._needs_human_note(task, event.get('msg', ''))

    def worker_complete(self, payload):
        task_id, attempt_id = payload.get('task_id'), payload.get('attempt_id')
        result = payload.get('result') or {}
        with self.lock:
            task = self.tasks.get(task_id)
            worker = self.state['workers'].get(payload.get('worker_id'))
            if worker:
                worker['status'], worker['task_id'] = 'idle', None
            if not task:
                return {'ok': False, 'reason': 'unknown task'}
            if task['attempt_id'] != attempt_id or task['state'] != TaskState.RUNNING:
                self.log.emit(f'Late result for an attempt of "{task["topic"]}" that was already re-queued; ignored',
                              level='warning', platform=task['platform'], task_id=task_id)
                return {'ok': True, 'ignored': True}
            outcome = result.get('outcome') or Outcome.FAILED
            history = task['history'][-1] if task['history'] else {}
            history.update(ended_at=utc_now_iso(), outcome=outcome, exit_code=result.get('exit_code'),
                           duration_seconds=result.get('duration_seconds'), rows=result.get('rows'),
                           marker=result.get('marker'))
            rows = result.get('rows') or {}
            task['rows'] = rows
            if rows.get('comments') is not None:
                task['items_base'] = rows['comments']
                task['items'] = rows['comments']
            task['agent'] = {'status': 'exited', 'exit_code': result.get('exit_code'), 'pid': result.get('pid')}
            task['progress'] = {**(task.get('progress') or {}), **{key: (result.get('progress') or {}).get(key)
                                                                   for key in ('stage', 'fraction', 'stage_done', 'stage_total')}}
            task['attempt_id'], task['worker_id'], task['lease_expires'] = None, None, None
            if outcome in (Outcome.SUCCESS, Outcome.PARTIAL):
                self._task_succeeded(task, result, outcome)
            elif outcome == Outcome.CANCELLED:
                self._task_cancelled(task, result)
            else:
                self._task_failed(task, result)
            self.store.mark_dirty()
        return {'ok': True}

    def worker_upload(self, query, reader, length):
        """Remote workers send their CSVs here; the file name always comes from our manifest, never the client."""
        task_id, attempt_id, kind = query.get('task_id'), query.get('attempt_id'), query.get('kind')
        with self.lock:
            task = self.tasks.get(task_id)
            if not task or task['attempt_id'] != attempt_id:
                return 409, {'ok': False, 'reason': 'not the current attempt'}
            manifest = self.manifests[task['platform']]
            if kind not in manifest['output']:
                return 400, {'ok': False, 'reason': f'unknown output kind {kind}'}
            target = Path(task['output_dir']) / manifest['output'][kind]
        if length > 2_000_000_000:
            return 413, {'ok': False, 'reason': 'file too large'}
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = target.with_name(f'.{target.name}.upload')
        remaining = length
        with open(temp, 'wb') as handle:
            while remaining > 0:
                chunk = reader.read(min(1 << 20, remaining))
                if not chunk:
                    break
                handle.write(chunk)
                remaining -= len(chunk)
        if remaining:
            temp.unlink(missing_ok=True)
            return 400, {'ok': False, 'reason': 'upload incomplete'}
        for pause in (0.1, 0.3, 1.0, 2.0, None):   # a live merge may be copying the previous file this instant
            try:
                os.replace(temp, target)
                break
            except PermissionError:
                if pause is None:
                    temp.unlink(missing_ok=True)
                    return 409, {'ok': False, 'reason': f'{target.name} is locked; upload again'}
                time.sleep(pause)
        self.log.emit(f'Received {target.name} ({length / 1e6:.1f} MB) from {query.get("worker_id")}',
                      platform=task['platform'], task_id=task_id, kind='upload')
        return 200, {'ok': True}

    # ------------------------------------------------------------ outcomes

    def _task_succeeded(self, task, result, outcome):
        platform_state = self.state['platforms'][task['platform']]
        platform_state['consecutive_failures'] = 0
        if platform_state['circuit'] != 'closed':
            platform_state['circuit'], platform_state['reopen_at'] = 'closed', None
            self.log.emit(f'{self.display(task["platform"])} recovered: probe task succeeded, circuit closed',
                          kind='heal', level='warning', platform=task['platform'])
        rows = (result.get('rows') or {}).get('comments') or 0
        state = TaskState.SUCCEEDED if outcome == Outcome.SUCCESS else TaskState.PARTIAL
        attempts = task['claims']
        if self.policies.get('continuous') and not self.state.get('stop_requested'):
            self._next_pass(task, rows)
        else:
            self._set_state(task, state, f'{rows:,} comments' + (f' after {attempts} attempts' if attempts > 1 else ''))
        self._resolve_incidents(task, f'Recovered: "{task["topic"]}" finished on attempt {attempts}')
        if result.get('marker', '') and result['marker'].startswith('NO_DATA'):
            self._diagnose_and_record(task, result, apply_action=False)
        self.request_merge()

    def _next_pass(self, task, rows):
        """Continuous runs: a finished pass rests, then the same topic is collected again for what is new.
        The collectors resume from their own files, so a pass only adds posts and comments not seen yet."""
        task['passes'] = (task.get('passes') or 0) + 1
        if task.get('held'):   # put on hold while this pass was finishing: it waits for Resume, not for a timer
            task.update(failures=0, free_retries=0, repeat_count=0, wait_for_network=False, next_attempt_at=None)
            self._set_state(task, TaskState.QUEUED, f'on hold (Pause): pass {task["passes"]} done ({rows:,} comments); '
                                                    f'continues on Resume')
            return
        pause = self._pass_pause(task['platform'])
        task.update(failures=0, free_retries=0, repeat_count=0, wait_for_network=False, next_attempt_at=time.time() + pause)
        self._set_state(task, TaskState.RETRY_WAIT, f'pass {task["passes"]} done ({rows:,} comments so far); '
                                                    f'next pass in {human_duration(pause)}')

    def _task_cancelled(self, task, result):
        intent = task.get('cancel_intent')
        task['cancel_intent'] = None
        if intent == 'stop' or self.state.get('stop_requested'):
            rows = (result.get('rows') or {}).get('comments') or 0
            how = 'Stop & save' if self.state.get('stop_requested') else 'stopped from the dashboard'
            self._set_state(task, TaskState.CANCELLED, f'{how}: {rows:,} comments kept')
            self.request_merge(immediate=True)
        elif intent == 'pause':
            self._set_state(task, TaskState.QUEUED, 'platform paused; will continue on Resume')
        elif intent == 'hold':
            rows = (result.get('rows') or {}).get('comments') or 0
            self._set_state(task, TaskState.QUEUED, f'on hold (Pause): {rows:,} comments kept; continues on Resume')
            self.request_merge(immediate=True)
        else:
            # restart from the dashboard, a worker shutdown, or a superseded attempt: run it again, no failure counted
            reason = 'restarted from the dashboard' if intent == 'restart' else (result.get('stop_reason') or 'interrupted')
            self._set_state(task, TaskState.QUEUED, reason)

    def _task_failed(self, task, result):
        if self.state.get('stop_requested'):
            # The collector ended badly while the run was stopping (often because it was stopped): no retries.
            rows = (result.get('rows') or {}).get('comments') or 0
            self._set_state(task, TaskState.CANCELLED, f'Stop & save: {rows:,} comments kept')
            self.request_merge(immediate=True)
            return
        incident, diagnosis = self._diagnose_and_record(task, result, apply_action=True)
        action_text = self._remediate(task, diagnosis, result)
        incident['action_taken'] = action_text
        incident['updated_at'] = utc_now_iso()
        level = 'error' if SEVERITY_RANK.get(diagnosis['severity'], 2) >= 2 else 'warning'
        self.log.emit(f'{self.display(task["platform"])} · {diagnosis["title"]} → {action_text}', component='healer',
                      level=level, kind='incident', platform=task['platform'], task_id=task['task_id'], topic=task['topic'],
                      data={'incident_id': incident['incident_id'], 'action': diagnosis['action'],
                            'source': diagnosis.get('source'), 'fix': diagnosis.get('fix')})

    def _context_for(self, task, result, marker=None, traceback_text=None):
        manifest = self.manifests[task['platform']]
        return build_context(
            platform=task['platform'], platform_name=manifest['display_name'], topic=task['topic'], task_id=task['task_id'],
            attempt=task['claims'], max_attempts=task['max_attempts'], exit_code=result.get('exit_code'),
            marker=marker if marker is not None else result.get('marker'), tail=result.get('tail'),
            traceback_text=traceback_text if traceback_text is not None else result.get('traceback'),
            error_lines=result.get('error_lines'), manifest=manifest, stage=result.get('stage'), output_dir=task['output_dir'],
            log_path=str(self.run_dir / 'logs' / 'agents' / task['platform'] / f'{task["task_id"]}.log'),
            rule_tail=result.get('diag_tail'))

    def _diagnose_and_record(self, task, result, apply_action):
        context = self._context_for(task, result)
        fp = fingerprint(context)
        repeat = task['repeat_count'] + 1 if fp == task.get('last_fingerprint') else 1
        context['repeat_count'] = repeat
        task['last_fingerprint'], task['repeat_count'] = fp, repeat
        diagnosis = self.diagnoser.diagnose(context, on_update=partial(self._refined, task['task_id']))
        incident = self._record_incident(task, diagnosis, live=False, result=result)
        return incident, diagnosis

    def _live_error(self, task, message, traceback_text):
        """A traceback the collector printed while it kept running: record it, act on it only at exit."""
        context = self._context_for(task, {'tail': [], 'error_lines': [message]}, marker='', traceback_text=traceback_text)
        diagnosis = self.diagnoser.diagnose(context, on_update=partial(self._refined, task['task_id']))
        with self.lock:
            incident = self._record_incident(task, diagnosis, live=True, result={'tail': context['tail']})
            if not incident.get('action_taken'):
                incident['action_taken'] = 'None needed yet: the collector carried on. If it exits because of this, ' \
                                           'the healer acts then.'

    def _needs_human_note(self, task, message):
        diagnosis = {'source': 'agent', 'rule_id': 'agent_needs_human', 'title': 'Collector is waiting for you',
                     'category': 'auth', 'severity': 'critical', 'explanation': message,
                     'fix': [f'Look at the {self.display(task["platform"])} Chrome window: {message}',
                             self.manifests[task['platform']].get('login_help', '')],
                     'action': 'none', 'transient': True, 'needs_human': True, 'confidence': 0.9, 'escalated': False,
                     'fingerprint': f'needs-human-{task["platform"]}', 'exception': message, 'frame': '',
                     'llm_status': None, 'counts_as_failure': False}
        with self.lock:
            incident = self._record_incident(task, diagnosis, live=True, result={})
            incident['action_taken'] = 'Waiting: the collector stays open so you can act in its window.'

    def _record_incident(self, task, diagnosis, live, result, attempt_id=None):
        attempt_id = attempt_id or task.get('attempt_id') or (task['history'][-1].get('attempt_id') if task['history'] else None)
        with self.lock:
            for incident_id in reversed(self.state['incident_order'][-200:]):
                incident = self.state['incidents'][incident_id]
                if incident['platform'] == task['platform'] and incident['fingerprint'] == diagnosis['fingerprint'] \
                        and incident['status'] == 'open':
                    # The traceback seen live and the exit it caused are one occurrence, not two.
                    seen = incident.setdefault('attempt_ids', [])
                    if attempt_id not in seen:
                        incident['count'] += 1
                        seen.append(attempt_id)
                        del seen[:-50]
                    incident['updated_at'] = utc_now_iso()
                    incident['diagnosis'].update({key: diagnosis[key] for key in (
                        'severity', 'explanation', 'action', 'escalated', 'needs_human', 'title') if key in diagnosis})
                    if task['topic'] not in incident['topics']:
                        incident['topics'].append(task['topic'])
                    if task['task_id'] not in incident['active_tasks']:
                        incident['active_tasks'].append(task['task_id'])
                    incident['attempt'] = task['claims']
                    incident['live'] = incident['live'] and live
                    task['incident_id'] = incident_id
                    self.store.mark_dirty()
                    return incident
            incident_id = self.store.new_incident_id()
            incident = {
                'incident_id': incident_id, 'platform': task['platform'], 'task_id': task['task_id'], 'topic': task['topic'],
                'topics': [task['topic']], 'active_tasks': [task['task_id']], 'created_at': utc_now_iso(),
                'updated_at': utc_now_iso(), 'count': 1, 'attempt_ids': [attempt_id], 'fingerprint': diagnosis['fingerprint'], 'live': live,
                'status': 'open', 'attempt': task['claims'], 'exit_code': result.get('exit_code'),
                'diagnosis': {key: diagnosis.get(key) for key in (
                    'title', 'category', 'severity', 'explanation', 'fix', 'action', 'source', 'rule_id', 'confidence',
                    'escalated', 'exception', 'frame', 'llm_status', 'needs_human', 'evidence', 'model')},
                'traceback': (diagnosis.get('traceback') or '')[-6000:], 'tail': (result.get('tail') or [])[-30:],
                'action_taken': None, 'resolution': None,
            }
            self.state['incidents'][incident_id] = incident
            self.state['incident_order'].append(incident_id)
            task['incident_id'] = incident_id
            self.store.mark_dirty()
        self.log.emit(f'Incident {incident_id}: {diagnosis["title"]} ({diagnosis.get("source")})', component='diagnosis',
                      level='warning' if live else 'error', kind='incident', platform=task['platform'],
                      task_id=task['task_id'], topic=task['topic'],
                      data={'incident_id': incident_id, 'explanation': diagnosis['explanation'], 'fix': diagnosis['fix'],
                            'rule_id': diagnosis.get('rule_id'), 'live': live})
        return incident

    def _resolve_incidents(self, task, resolution):
        for incident in self.state['incidents'].values():
            if incident['status'] != 'open' or task['task_id'] not in incident['active_tasks']:
                continue
            incident['active_tasks'].remove(task['task_id'])
            if not incident['active_tasks']:
                incident['status'] = 'resolved'
                incident['resolution'] = resolution
                incident['updated_at'] = utc_now_iso()
                self.log.emit(f'Incident {incident["incident_id"]} resolved: {resolution}', component='healer',
                              kind='heal', level='info', platform=task['platform'], task_id=task['task_id'])
        self.store.mark_dirty()

    def _refined(self, task_id, diagnosis):
        """Claude answered for an error no rule knew: update the incident and, if useful, the remediation."""
        with self.lock:
            task = self.tasks.get(task_id)
            incident = next((item for item in self.state['incidents'].values()
                             if item['fingerprint'] == diagnosis.get('fingerprint') and item['status'] == 'open'), None)
            if not incident:
                return
            if diagnosis.get('source') != 'claude':
                incident['diagnosis']['llm_status'] = diagnosis.get('llm_status')
                return
            incident['diagnosis'].update({key: diagnosis.get(key) for key in (
                'title', 'category', 'severity', 'explanation', 'fix', 'action', 'source', 'confidence', 'needs_human',
                'llm_status', 'model')})
            incident['updated_at'] = utc_now_iso()
            applied = ''
            if task and task['state'] in (TaskState.RETRY_WAIT, TaskState.QUEUED) and not incident['live'] \
                    and diagnosis['action'] in ('pause_platform', 'skip_task', 'cooldown_platform', 'wait_rate_limit'):
                applied = ' → ' + self._remediate(task, {**diagnosis, 'counts_as_failure': False}, {'rows': task.get('rows')})
                incident['action_taken'] = (incident.get('action_taken') or '') + f' · Claude: {diagnosis["action"]}{applied}'
            self.store.mark_dirty()
        self.log.emit(f'Claude diagnosed incident {incident["incident_id"]}: {diagnosis["title"]}{applied}',
                      component='diagnosis', level='warning', kind='incident', platform=incident['platform'],
                      task_id=task_id, data={'incident_id': incident['incident_id'], 'fix': diagnosis.get('fix'),
                                             'explanation': diagnosis.get('explanation')})

    # ------------------------------------------------------------ remediation

    def _remediate(self, task, diagnosis, result):
        """Apply the diagnosis' action to the task (and maybe the platform). Returns what was done, in words."""
        manifest = self.manifests[task['platform']]
        platform_state = self.state['platforms'][task['platform']]
        name = self.display(task['platform'])
        counts = diagnosis.get('counts_as_failure', True)
        if counts:
            task['failures'] += 1
            platform_state['consecutive_failures'] += 1
        else:
            task['free_retries'] += 1
        rows = ((result.get('rows') or {}).get('comments')) or 0
        action = diagnosis['action']
        now = time.time()
        backoff = manifest['retry']['backoff_seconds']

        def backoff_delay():
            base = diagnosis.get('retry_delay') or backoff[min(max(task['failures'] - 1, 0), len(backoff) - 1)]
            return base * random.uniform(0.85, 1.15)

        def schedule(delay, reason, network=False):
            task['next_attempt_at'] = now + delay
            task['wait_for_network'] = network
            self._set_state(task, TaskState.RETRY_WAIT, reason, level='warning')

        def finish(reason):
            state = TaskState.PARTIAL if rows > 0 else TaskState.FAILED
            self._set_state(task, state, reason, level='error')
            if rows:
                self.request_merge()
            return state

        if task['free_retries'] > max(12, task['max_attempts'] * 3):
            finish('too many retries')
            return f'Gave up after {task["claims"]} attempts (retries that did not count as failures also have a limit).'
        if action == 'skip_task':
            state = finish(diagnosis['title'])
            return f'Skipped this task ({state}); the other tasks continue.'
        if action == 'pause_platform':
            task['blocked_reason'] = diagnosis['title']
            self._set_state(task, TaskState.BLOCKED, f'needs a person: {diagnosis["title"]}', level='error')
            platform_state['blocked_reason'] = diagnosis['title']
            platform_state['blocked_incident'] = task.get('incident_id')
            return (f'Paused {name}: it needs a person ({diagnosis["title"]}). The other platforms keep running; '
                    f'click Resume on {name} once fixed.')
        if action == 'cooldown_platform':
            minutes = diagnosis.get('cooldown_minutes') or 15
            self._open_circuit(task['platform'], minutes, diagnosis['title'])
            schedule(minutes * 60, f'{name} cooling down')
            text = f'Cooling {name} down for {minutes} min, then probing with one task.'
        elif action == 'wait_rate_limit':
            quiet_until = (task.get('progress') or {}).get('quiet_until')
            delay = max(60, quiet_until - now) if quiet_until and quiet_until > now else (diagnosis.get('retry_delay') or 900)
            schedule(delay, 'waiting for the rate limit to reset')
            text = f'Waiting {human_duration(delay)} for the rate limit to reset, then continuing (no attempt used).'
        elif action == 'retry_after_network':
            schedule(10, 'waiting for the internet', network=True)
            text = 'Waiting for the internet connection to come back, then retrying (no attempt used).'
        elif action == 'restart_fresh':
            delay = min(backoff_delay(), 20) if task['failures'] <= 1 else backoff_delay()
            schedule(delay, 'restarting with a fresh browser')
            text = f'Restarting the collector with a fresh browser in {human_duration(delay)}.'
        else:
            delay = backoff_delay()
            schedule(delay, f'retry {task["claims"] + 1} in {human_duration(delay)}')
            text = f'Retrying in {human_duration(delay)} (exponential backoff).'
        if counts and task['failures'] >= task['max_attempts'] and task['state'] == TaskState.RETRY_WAIT:
            state = finish(f'failed {task["failures"]} times')
            text += f' But that was the last of {task["max_attempts"]} attempts, so the task is marked {state}' + \
                    (' (the data collected so far is kept and merged).' if rows else '.')
        breaker = self.policies['circuit_breaker']
        if counts and platform_state['circuit'] == 'half_open':
            minutes = min(60, int(breaker['cooldown_minutes']) * 2)
            self._open_circuit(task['platform'], minutes, 'probe task failed')
            text += f' The probe failed, so {name} cools down for another {minutes} min.'
        elif counts and platform_state['circuit'] == 'closed' and not platform_state['blocked_reason'] \
                and platform_state['consecutive_failures'] >= int(breaker['failures']):
            self._open_circuit(task['platform'], int(breaker['cooldown_minutes']),
                               f'{platform_state["consecutive_failures"]} failures in a row')
            text += (f' {name} failed {platform_state["consecutive_failures"]} times in a row, so its circuit breaker '
                     f'opened: no new {name} work for {breaker["cooldown_minutes"]} min (other platforms unaffected).')
        return text

    def _open_circuit(self, platform, minutes, reason):
        platform_state = self.state['platforms'][platform]
        platform_state['circuit'] = 'open'
        platform_state['reopen_at'] = time.time() + minutes * 60
        platform_state['circuit_reason'] = reason
        self.store.mark_dirty()
        self.log.emit(f'{self.display(platform)} circuit opened for {minutes} min: {reason}', component='healer',
                      level='warning', kind='heal', platform=platform)

    def _attempt_lost(self, task, reason):
        history = task['history'][-1] if task['history'] else {}
        history.update(ended_at=utc_now_iso(), outcome=Outcome.LOST, marker=reason)
        task['infra_retries'] += 1
        task['attempt_id'], task['worker_id'], task['lease_expires'] = None, None, None
        task['agent'] = {'status': 'lost'}
        if task['infra_retries'] > 5:
            task['failures'] += 1
        diagnosis = {'source': 'rules', 'rule_id': 'worker_lost', 'title': 'Worker stopped responding', 'category': 'infrastructure',
                     'severity': 'warning', 'fingerprint': f'worker-lost-{task["platform"]}',
                     'explanation': f'{reason}. Its task went back to the queue; collected data is kept and the collector '
                                    'resumes from it.',
                     'fix': ['Local worker: nothing to do, it is restarted automatically.',
                             'Remote worker: check that machine is awake and online, then run its '
                             '`python -m pipeline worker ...` command again.'],
                     'action': 'retry', 'confidence': 0.9, 'escalated': False, 'needs_human': False, 'exception': reason,
                     'frame': '', 'llm_status': None}
        incident = self._record_incident(task, diagnosis, live=False, result={})
        if self.state.get('stop_requested'):   # stopping anyway: keep its data, do not run it again
            incident['action_taken'] = 'Run is stopping: task closed, its data is kept and merged.'
            self._set_state(task, TaskState.CANCELLED, f'Stop & save ({reason})', level='warning')
            self.request_merge(immediate=True)
            return
        incident['action_taken'] = 'Task re-queued for the next available worker.'
        self._set_state(task, TaskState.QUEUED, reason, level='warning')

    # ------------------------------------------------------------ probes and workers

    def _probe_changed(self, what, value):
        if what == 'internet':
            self.log.emit('Internet connection is back; waiting tasks resume' if value else
                          'Internet connection lost: no new tasks start until it is back; running collectors may fail '
                          'and will be retried without using up attempts', component='health',
                          level='warning' if value else 'error', kind='health')
        elif what == 'disk':
            self.log.emit(f'Disk space low ({self.probes.disk_free_gb:.1f} GB free): new tasks are held' if value else
                          'Disk space OK again', component='health', level='error' if value else 'info', kind='health')

    def worker_process_died(self, platform, code, tail, delay):
        self.log.emit(f'Local worker for {self.display(platform)} exited (code {code}); restarting in {delay}s',
                      component='supervisor', level='error', kind='worker', platform=platform,
                      data={'tail': tail[-20:]})
        with self.lock:
            for worker in self.state['workers'].values():
                if worker['platform'] == platform and worker.get('local'):
                    worker['status'] = 'offline'
            for task in self._task_list(platform, {TaskState.RUNNING}):
                if task['worker_id'] and self.state['workers'].get(task['worker_id'], {}).get('local'):
                    self._attempt_lost(task, f'the local {self.display(platform)} worker crashed (exit code {code})')

    # ------------------------------------------------------------ dashboard actions

    def action(self, name, **kwargs):
        result_ok = True
        with self.lock:
            if name == 'pause':
                platform = kwargs['platform']
                platform_state = self.state['platforms'][platform]
                platform_state['paused'], platform_state['paused_reason'] = True, 'paused from the dashboard'
                for task in self._task_list(platform, {TaskState.RUNNING}):
                    task['cancel_intent'] = 'pause'
                    self._queue_cancel(task, 'platform paused')
                message = f'{self.display(platform)} paused'
            elif name == 'resume':
                platform = kwargs['platform']
                platform_state = self.state['platforms'][platform]
                platform_state.update(paused=False, paused_reason=None, blocked_reason=None, blocked_incident=None,
                                      circuit='closed', reopen_at=None, consecutive_failures=0)
                for task in self._task_list(platform, {TaskState.BLOCKED}):
                    task['blocked_reason'] = None
                    task['repeat_count'] = 0
                    self._set_state(task, TaskState.QUEUED, 'resumed from the dashboard')
                for task in self._task_list(platform, {TaskState.RETRY_WAIT}):
                    task['next_attempt_at'] = time.time()
                message = f'{self.display(platform)} resumed'
            elif name == 'restart':
                platform = kwargs['platform']
                running = self._task_list(platform, {TaskState.RUNNING})
                for task in running:
                    task['cancel_intent'] = 'restart'
                    self._queue_cancel(task, 'restart requested')
                for task in self._task_list(platform, {TaskState.RETRY_WAIT}):
                    task['next_attempt_at'] = time.time()
                message = f'{self.display(platform)}: restarting {len(running)} running task(s)'
            elif name in ('retry_task', 'stop_task'):
                task = self.tasks[kwargs['task_id']]
                if name == 'stop_task':
                    if task['state'] == TaskState.RUNNING:
                        task['cancel_intent'] = 'stop'
                        self._queue_cancel(task, 'stopped from the dashboard')
                    elif task['state'] in (TaskState.QUEUED, TaskState.RETRY_WAIT, TaskState.BLOCKED):
                        self._set_state(task, TaskState.CANCELLED, 'stopped from the dashboard')
                    message = f'Stopping "{task["topic"]}" on {self.display(task["platform"])}'
                else:
                    self.state['stop_requested'] = False
                    if task['state'] == TaskState.RUNNING:
                        task['cancel_intent'] = 'restart'
                        self._queue_cancel(task, 'retry requested')
                    else:
                        task.update(failures=0, free_retries=0, repeat_count=0, blocked_reason=None, next_attempt_at=None)
                        self._set_state(task, TaskState.QUEUED, 'retry requested from the dashboard')
                    message = f'Retrying "{task["topic"]}" on {self.display(task["platform"])}'
            elif name == 'stop_run':
                # Stop & save: every collector is asked to stop (they save what they hold), nothing new starts,
                # and once the last one has exited the run completes with a final merge of everything.
                # The running topic is stopped, saved and taken out of the queue; the topics up next stay queued
                # until Start.
                current = {self._queue_group(task) for task in self._task_list(states={TaskState.RUNNING, TaskState.RETRY_WAIT})
                           if not task.get('held')}
                current.add(self.active_group())
                current.discard(None)
                self.state['stop_requested'] = True
                running = sum(self.close_group(topic, 'Stop & save') for topic in current)
                self.state['after_hold'] = None
                if current:
                    self.state['last_saved'] = {'topics': sorted(current), 'at': utc_now_iso()}
                waiting = len([item for item in self.queue_view() if item['section'] == 'next'])
                self.request_merge(immediate=True)
                message = ((f'Stop & save: stopping {", ".join(sorted(current))} ({running} collector(s)); the merge '
                            f'follows once they have saved (usually 10-20 s)') if running
                           else 'Stop & save: nothing was running; merge started') + (
                    f'. {waiting} topic(s) wait in the queue: click Start to continue' if waiting else '')
            elif name in ('finish_topic', 'remove_topic'):
                topic = self.owner_topic(kwargs['topic'])
                if topic is None:
                    raise KeyError('topic')
                finish = name == 'finish_topic'
                running = self.close_group(topic, 'finished & saved from the dashboard' if finish else 'removed from the queue',
                                           'finished' if finish else 'removed')
                if finish:
                    self.state['last_saved'] = {'topics': [topic], 'at': utc_now_iso()}
                self.request_merge(immediate=True)
                message = (f'"{topic}" ' + ('finished' if finish else 'removed from the queue')
                           + (f': {running} collector(s) saving' if running else '')
                           + f'. Its CSV keeps what was collected: {self.topic_folder(topic) / "comments.csv"}')
            elif name == 'hold_topic':
                held, upcoming = self.hold_current()
                if held is None:
                    message = 'Nothing is running to put on hold'
                else:
                    self.request_merge(immediate=True)
                    message = (f'"{held}" is on hold; what it collected is saved in its CSV. '
                               + (f'Now collecting "{upcoming}" into its own CSV.' if upcoming
                                  else 'No other topic is waiting: add one, or Resume.'))
            elif name == 'resume_topic':
                ok, message = self.resume_held(kwargs['topic'])
                result_ok = ok
            elif name == 'start_queue':
                self.state['stop_requested'] = False
                if self.state['status'] in ('completed', 'waiting_for_human', 'on_hold'):
                    self.state['status'] = 'running'
                    self.state['finished_at'] = None
                    self._final_merge_done = False
                if self.held_groups():
                    # topics are on hold: the next topic runs in their place, then the queue waits for Resume
                    upcoming = next((q['topic'] for q in self.queue_view() if q['section'] == 'next'), None)
                    self.state['after_hold'] = upcoming
                nxt = self.active_group()
                message = f'Started: "{nxt}" is collected now' if nxt else 'The queue is empty: add a topic'
            elif name == 'retry_failed':
                self.state['stop_requested'] = False
                count = 0
                for task in self._task_list(states={TaskState.FAILED, TaskState.CANCELLED, TaskState.BLOCKED}):
                    if task.get('closed'):
                        continue   # finished, stopped or removed on purpose: not brought back
                    task.update(failures=0, free_retries=0, repeat_count=0, blocked_reason=None)
                    self._set_state(task, TaskState.QUEUED, 'retry requested from the dashboard')
                    count += 1
                for platform_state in self.state['platforms'].values():
                    platform_state.update(blocked_reason=None, circuit='closed', reopen_at=None, consecutive_failures=0)
                message = f'Re-queued {count} task(s)'
            elif name == 'ack':
                incident = self.state['incidents'][kwargs['incident_id']]
                incident['status'] = 'acknowledged' if incident['status'] == 'open' else incident['status']
                message = f'Incident {incident["incident_id"]} acknowledged'
            elif name in ('add_topics', 'add_keywords', 'reorder_topics'):
                message = None
            elif name == 'merge':
                message = 'Merge requested'
            else:
                raise KeyError(name)
            self.store.mark_dirty()
        result = {}
        if name == 'add_topics':
            created = self.add_topics(kwargs['topics'], source='dashboard', dates=kwargs.get('dates'))
            topics = list(dict.fromkeys(self.known_topic(topic) for topic in kwargs['topics'] if self.known_topic(topic)))
            folders = {topic: str(self.topic_folder(topic)) for topic in topics}
            result['folders'] = folders
            if not created:
                message = f'Already in this run: {", ".join(topics)}' + (
                    ' (the dates you chose apply only to topics new to this run; nothing was changed)'
                    if kwargs.get('dates') else '')
            elif len(topics) == 1:
                message = f'Added "{topics[0]}" ({len(created)} task(s)). Its folder: {folders[topics[0]]}'
            else:
                message = (f'Added {len(topics)} topics ({len(created)} task(s)). Each has its own folder in '
                           f'{self.run_dir / "topics"}')
            if kwargs.get('keywords') and len(topics) == 1:
                _, added, skipped = self.add_keywords(topics[0], kwargs['keywords'], dates=kwargs.get('dates'))
                if added:
                    message += f' + {len(added)} keyword(s): {", ".join(added)}'
                if skipped:
                    message += f' (skipped, already in this run: {", ".join(skipped)})'
        if name == 'add_keywords':
            topic = self.known_topic(kwargs['topic'])
            if topic is None:
                raise KeyError('topic')
            created, added, skipped = self.add_keywords(topic, kwargs['keywords'], dates=kwargs.get('dates'))
            result['folders'] = {topic: str(self.topic_folder(topic))}
            message = (f'Added {len(added)} keyword(s) to "{topic}" ({len(created)} task(s)): {", ".join(added)}. '
                       f'Their rows go into {self.topic_folder(topic) / "comments.csv"}' if added
                       else f'Nothing added to "{topic}"')
            if skipped:
                message += f' (skipped, already in this run: {", ".join(skipped)})'
        if name == 'reorder_topics':
            order = self.reorder_topics(kwargs['order'])
            message = f'Queue order: {" > ".join(order[:5])}' + (' ...' if len(order) > 5 else '')
            self.request_merge(immediate=True)   # comments_all.csv follows the new order
        if name == 'merge':
            self.request_merge(immediate=True)
        self.log.emit(f'Dashboard: {message}', component='dashboard', kind='action',
                      level='warning' if name == 'stop_run' else 'info',
                      platform=kwargs.get('platform'), task_id=kwargs.get('task_id'))
        return {'ok': result_ok, 'message': message, **result}

    # ------------------------------------------------------------ merge, report

    def request_merge(self, immediate=False):
        debounce = float(self.policies.get('merge_debounce_seconds', 10))
        self._merge_requested_at = time.time() - (debounce if immediate else 0)

    def _maybe_merge(self):
        if self._merge_requested_at is None or (self._merge_thread and self._merge_thread.is_alive()):
            return
        if time.time() - self._merge_requested_at < float(self.policies.get('merge_debounce_seconds', 10)):
            return
        self._merge_requested_at = None
        self._merge_thread = threading.Thread(target=self.run_merge, name='merge', daemon=True)
        self._merge_thread.start()

    def _maybe_live_merge(self, now):
        """While collectors are writing, merge every live_merge_seconds, but only if some file changed."""
        interval = float(self.policies.get('live_merge_seconds') or 0)
        if interval <= 0 or now - self._live_checked_at < interval:
            return
        self._live_checked_at = now
        signature = []
        with self.lock:
            for task in self._task_list():
                if task['state'] in TERMINAL_STATES:
                    continue
                manifest = self.manifests.get(task['platform'])
                for name in (manifest['output'].values() if manifest else ()):
                    try:
                        stat = (Path(task['output_dir']) / name).stat()
                    except OSError:
                        continue
                    signature.append((task['task_id'], name, stat.st_size, stat.st_mtime_ns))
        signature = tuple(signature)
        if signature and signature != self._live_signature:
            self._live_signature = signature
            self.request_merge(immediate=True)

    def run_merge(self):
        with self.lock:
            tasks = [dict(task) for task in self._task_list()]
            self.state['merge']['status'] = 'running'
            before = self.state['merge'].get('rows') or 0
        # Live merges happen every few seconds; their routine lines stay at debug level so the log stays readable.
        self.log.emit('Merging platform files into the unified dataset', component='merger', kind='merge', level='debug')
        try:
            summary = self.merger.merge(tasks, self.run_id)
        except Exception as error:  # never let a merge problem stop collection
            with self.lock:
                self.state['merge'].update(status='error', error=f'{type(error).__name__}: {error}', last_at=utc_now_iso())
            self.log.emit(f'Merge failed: {type(error).__name__}: {error} (collection continues; it is retried on the '
                          f'next finished task, or click Merge now)', component='merger', level='error', kind='merge')
            return None
        live = bool(summary['live_tasks'])
        rows = summary['rows'].get('comments', 0)
        with self.lock:
            merge = self.state['merge']
            if rows > before:
                self.state['last_comment_ts'] = time.time()
            merge.update(status='done', last_at=utc_now_iso(), outputs=summary['outputs'], rows=rows,
                         post_rows=summary['rows'].get('posts', 0), warnings=summary['warnings'][-50:], error=None,
                         runs=merge.get('runs', 0) + 1, missing=summary['missing'], live=live,
                         live_tasks=summary['live_tasks'], duration_seconds=summary.get('duration_seconds'),
                         platform_rows={platform: info['rows'] for platform, info in summary['platforms'].items()},
                         topic_rows={platform: info['topics'] for platform, info in summary['platforms'].items()},
                         topic_files={topic: {key: value for key, value in info.items() if key != 'folder'}
                                      for topic, info in summary['topics'].items()})
            self.store.mark_dirty()
        platforms = ', '.join(f'{self.display(p)} {info["rows"].get("comments", 0):,}' for p, info in summary['platforms'].items())
        added = rows - before
        # A live merge that found nothing new is not news; one that grew the dataset, or a final merge, is.
        level = 'warning' if summary['warnings'] and not live else ('debug' if live and added <= 0 else 'info')
        self.log.emit(f'{"Live merge" if live else "Merged"}: {rows:,} comments' + (f' (+{added:,})' if live and added > 0 else '')
                      + f' ({platforms}) -> {summary["outputs"].get("comments", "-")}', component='merger', kind='merge',
                      level=level, data={'warnings': summary['warnings'][:10], 'outputs': summary['outputs'], 'live': live})
        self.write_report()
        try:
            self.find_related(summary)
        except Exception as error:   # an extra: never a reason to disturb the merge or the collection
            self.log.emit(f'Looking for related topics failed: {type(error).__name__}: {error}', component='related',
                          level='warning', kind='plan')
        return summary

    def find_related(self, summary, now=None):
        """After a merge: for each topic with enough collected rows (checked every few minutes), find related searches
        in its data and add the best ones to the run by themselves (pipeline.json "related_topics"). Only while
        the run is collecting; a related topic gets no related topics of its own."""
        settings = self.related_settings
        if not settings.get('auto_add', True) or self.stopping.is_set():
            return []
        now = now or time.time()
        with self.lock:
            if self.state['status'] != 'running' or self.state.get('stop_requested'):
                return []
            parents = dict(self.state['topic_parents'])
            topics = list(self.state['topics'])
            found = {topic: dict(info) for topic, info in self.state['related'].items()}
        limit = int(settings.get('max_per_topic', 4))
        added_now = []
        for topic in topics:
            info = found.get(topic, {})
            added = list(info.get('added', []))
            merged = summary.get('topics', {}).get(topic)
            if topic in parents or len(added) >= limit or not merged:
                continue
            records = merged.get('comments', 0) + merged.get('posts', 0)
            if records < int(settings.get('min_records', 150)):
                continue
            if now - info.get('checked_ts', 0) < float(settings.get('check_every_minutes', 10)) * 60:
                continue
            rows = read_rows(merged['folder'])
            candidates = self.finder.candidates(topic, rows, topics)
            if getattr(self.finder, 'last_error', None):
                self.log.emit(f'Ollama query generation failed for "{topic}": {self.finder.last_error}',
                              component='related', level='warning', kind='plan')
            chosen = pick(candidates, limit - len(added))
            with self.lock:
                self.state['related'][topic] = {
                    'checked_ts': now, 'checked_at': utc_now_iso(), 'rows': records,
                    'anchor': (self.finder.anchors(topic, rows) or [''])[0],
                    'candidates': candidates[:10], 'added': added + [candidate['topic'] for candidate in chosen]}
                self.store.mark_dirty()
            for candidate in chosen:
                if self.add_topics([candidate['topic']], source='related', parent=topic):
                    added_now.append(candidate['topic'])
                    topics.append(candidate['topic'])
                    self.log.emit(f'Related topic added for "{topic}": "{candidate["topic"]}" ({candidate["why"]})',
                                  component='related', kind='plan', data={'parent': topic, **candidate})
        return added_now

    def write_report(self):
        try:
            with self.lock:
                text = render_report(self.state, self.manifests)
            atomic_write_bytes(self.run_dir / 'report.md', text.encode('utf-8'))
        except Exception as error:  # a report problem must never stop the run
            self.log.emit(f'Could not write report.md: {type(error).__name__}: {error}', component='report', level='warning')

    # ------------------------------------------------------------ healing loop

    # ------------------------------------------------------------ dashboard presence

    def dashboard_opened(self):
        with self.lock:
            self._dashboards += 1
            self._dashboard_seen = True
            self._dashboard_left_at = None

    def dashboard_closed(self):
        with self.lock:
            self._dashboards = max(0, self._dashboards - 1)
            if self._dashboards == 0:
                self._dashboard_left_at = time.time()

    def _check_dashboard_closed(self, now):
        """Closing the dashboard stops the program (like Ctrl+C: collectors save, a final merge, then exit), once no
        dashboard has been open for a little while, so a reload or a short network blip does not stop the run."""
        grace = float(self.policies.get('dashboard_close_grace_seconds', 15))
        if not self.policies.get('exit_when_dashboard_closed', True) or self.exit_requested.is_set():
            return
        with self.lock:
            if not self._dashboard_seen or self._dashboards or self._dashboard_left_at is None:
                return
            if now - self._dashboard_left_at < grace:
                return
        self.exit_reason = 'the dashboard was closed'
        self.log.emit(f'The dashboard was closed (no dashboard open for {int(grace)} s): stopping the run and saving '
                      f'everything collected', kind='run', level='warning')
        self.exit_requested.set()

    def record_analysis_counts(self, youtube, relevant):
        with self.lock:
            if youtube > self.state.get('youtube_rows', 0):
                self.state['last_comment_ts'] = time.time()
            self.state.update(youtube_rows=youtube, relevant_comments=relevant)
            self.store.mark_dirty()

    def _active_seconds(self, now=None):
        now = time.time() if now is None else now
        base = float(self.state.get('active_seconds') or 0.0)
        last = getattr(self, '_active_checkpoint_ts', None)
        if last is None:
            last = self.state.get('created_ts', now)
        return base + max(0.0, now - last)

    def _advance_active_seconds(self, now, *, cap_sleep=False, flush_interval=5.0):
        last = getattr(self, '_active_checkpoint_ts', None)
        if last is None:
            return
        delta = max(0.0, now - last)
        if cap_sleep and delta > 60.0:
            # Machine slept while the process stayed alive; do not count suspended hours as active runtime.
            delta = 1.0
        if delta:
            self.state['active_seconds'] = float(self.state.get('active_seconds') or 0.0) + delta
        self._active_checkpoint_ts = now
        if flush_interval <= 0 or now - getattr(self, '_active_dirty_ts', 0.0) >= flush_interval:
            self.store.mark_dirty()
            self._active_dirty_ts = now

    def _run_limit(self, now):
        """Check cumulative active runtime across resumes (excluding stopped/offline gaps), plus row/idle caps."""
        started = self.state['created_ts']
        runtime = self.policies.get('max_runtime_minutes', 1440)
        if runtime and self._active_seconds(now) >= runtime * 60:
            return f'Run reached its {runtime}-minute active collection limit'
        rows = (self.state['merge'].get('rows') or 0) + self.state.get('youtube_rows', 0)
        maximum = self.policies.get('max_comments', 0)
        if maximum and rows >= maximum:
            return f'Collected {rows} comments (limit {maximum})'
        relevant = self.state.get('relevant_comments', 0)
        goal = self.policies.get('max_relevant_comments', 0)
        if goal and relevant >= goal:
            return f'Groq retained {relevant} relevant comments (limit {goal})'
        idle = self.policies.get('no_new_comments_minutes', 0)
        if idle and now - self.state.get('last_comment_ts', started) >= idle * 60:
            return f'No increase in collected comments for {idle} minutes'

    def tick(self):
        now = time.time()
        self._check_dashboard_closed(now)
        with self.lock:
            self._advance_active_seconds(now, cap_sleep=True)
            reason = self._run_limit(now)
            if reason and not self.exit_requested.is_set():
                self._limit_reached = True
                self.state['limit_reached'] = True
                self.store.mark_dirty()
                self.exit_reason = reason
                self.exit_requested.set()
                self.log.emit(reason, kind='run')
            if reason:
                return
            for task in self._task_list(states={TaskState.RUNNING}):
                if (task['lease_expires'] or 0) < now:
                    worker = self.state['workers'].get(task['worker_id'] or '', {})
                    self._attempt_lost(task, f'worker {task["worker_id"]} stopped responding for '
                                             f'{int(self.policies["lease_seconds"])} s')
                    if worker:
                        worker['status'] = 'offline'
            for task in self._task_list(states={TaskState.RETRY_WAIT}):
                if (task['next_attempt_at'] or 0) <= now and (not task['wait_for_network'] or self.probes.internet_up):
                    task['wait_for_network'] = False
                    self._set_state(task, TaskState.QUEUED, f'attempt {task["claims"] + 1} ready')
            for platform, platform_state in self.state['platforms'].items():
                if platform_state['circuit'] == 'open' and (platform_state['reopen_at'] or 0) <= now:
                    platform_state['circuit'] = 'half_open'
                    self.log.emit(f'{self.display(platform)} cool-down over: one probe task allowed', component='healer',
                                  kind='heal', platform=platform)
            lease = float(self.policies['lease_seconds'])
            for worker in self.state['workers'].values():
                if worker['status'] != 'offline' and now - worker.get('last_seen_ts', 0) > lease:
                    worker['status'] = 'offline'
                    self.log.emit(f'Worker {worker["worker_id"]} went offline (no heartbeat for {int(lease)} s)',
                                  component='control', level='error', kind='worker', platform=worker.get('platform'))
            self._check_completion()
        self.workers.tick()
        self._maybe_live_merge(now)
        self._maybe_merge()

    def _halted(self, platform):
        platform_state = self.state['platforms'].get(platform) or {}
        return bool(platform_state.get('paused') or platform_state.get('blocked_reason'))

    def _check_completion(self):
        tasks = self._task_list()
        if not tasks:
            return
        # Work queued behind a paused or blocked platform waits for a person, so it does not keep the run "running".
        stopped = self.state.get('stop_requested')   # Stop & save: topics up next wait for Start
        held = self.held_groups()
        active = self.active_group() if held else None   # with a topic on hold, only the topic in its place runs
        if any(task['state'] == TaskState.RUNNING or (task['state'] in ACTIVE_STATES and not stopped
                                                       and not self._halted(task['platform'])
                                                       and not task.get('held')
                                                       and (not held or self._queue_group(task) == active))
               for task in tasks):
            if self.state['status'] != 'running':
                self.state['status'] = 'running'
            return
        blocked = [task for task in tasks if task['state'] == TaskState.BLOCKED
                   or (task['state'] in ACTIVE_STATES and self._halted(task['platform']))]
        blocked = [task for task in blocked if not task.get('held')]
        status = 'waiting_for_human' if blocked else 'on_hold' if held and not stopped else 'completed'
        if self.state['status'] == status:
            return
        self.state['status'] = status
        if status == 'completed':
            self.state['finished_at'] = utc_now_iso()
        counts = defaultdict(int)
        for task in tasks:
            counts[task['state']] += 1
        summary = ', '.join(f'{count} {state}' for state, count in sorted(counts.items()))
        if status == 'completed' and self.state.get('stop_requested'):
            self.log.emit(f'Stop & save: every collector has stopped ({summary}); merging everything collected into '
                          f'unified/comments_all.csv one last time', kind='run', level='warning')
            self.request_merge(immediate=True)
            self.store.mark_dirty()
            return
        if status == 'on_hold':
            self.log.emit(f'The topic in place of {", ".join(held)} has finished; {", ".join(held)} on hold: click '
                          f'Resume on the dashboard to continue it. ' + summary, kind='run', level='warning')
            self.request_merge(immediate=True)
            self.store.mark_dirty()
            return
        self.log.emit(('Run complete: ' if status == 'completed' else
                       'All work that can run has finished; waiting for you on: ' +
                       ', '.join(sorted({self.display(t["platform"]) for t in blocked})) + '. ') + summary,
                      kind='run', level='info' if status == 'completed' else 'warning')
        self.request_merge(immediate=True)
        self.store.mark_dirty()

    def healing_loop(self):
        while not self.stopping.wait(1.0):
            try:
                self.tick()
            except Exception as error:  # the loop must survive its own bugs
                import traceback
                self.log.emit(f'Healer loop error: {type(error).__name__}: {error}', component='healer', level='critical',
                              data={'traceback': traceback.format_exc()[-3000:]})
            if self.policies.get('exit_when_done') and self.state['status'] in ('completed', 'waiting_for_human') \
                    and self._merge_requested_at is None and not (self._merge_thread and self._merge_thread.is_alive()):
                self.log.emit('exit_when_done is set: shutting down', kind='run')
                self.stopping.set()

    def start(self):
        self.store.start_flusher()
        self.probes.start()
        self.probes.check_internet()
        threading.Thread(target=self.healing_loop, name='healer', daemon=True).start()

    def shutdown(self):
        self.log.emit('Shutting down: asking workers to stop their collectors (data so far is kept)', kind='run',
                      level='warning')
        self.stopping.set()
        self.workers.stop_all()
        if self._merge_thread and self._merge_thread.is_alive():
            self._merge_thread.join(timeout=60)
        # The collectors have saved and exited: fold everything they wrote since the last merge into unified/.
        self.log.emit('Final merge of everything collected so far', component='merger', kind='merge', level='warning')
        self.run_merge()
        with self.lock:
            self._advance_active_seconds(time.time(), flush_interval=0.0)
            if getattr(self, '_limit_reached', False):
                self.state['status'] = 'completed'
                self.state['finished_at'] = utc_now_iso()
            elif self.state['status'] == 'running':
                self.state['status'] = 'stopped'
        self.write_report()
        self.store.close()
        self.probes.stop()
        self.diagnoser.shutdown()
        try:
            self.log.text_block(self._summary_lines())
        except Exception as error:  # a summary problem must never stop the shutdown
            self.log.emit(f'Could not write the run summary: {type(error).__name__}: {error}', level='warning')
        self.log.emit('Stopped. Resume later with: python -m pipeline up --resume ' + self.run_id, kind='run')
        self.log.close()

    # ------------------------------------------------------------ dashboard snapshot

    def snapshot(self):
        cached_at, cached = self._snapshot_cache
        if cached is not None and time.time() - cached_at < 0.5:
            return cached
        now = time.time()
        sessions = self.session_views()   # reads a few small files at most every 10 minutes: outside the lock
        with self.lock:
            state = self.state
            tasks = self._task_list()
            platforms = []
            for name, manifest in self.manifests.items():
                platform_state = state['platforms'][name]
                platform_tasks = [task for task in tasks if task['platform'] == name]
                workers = [worker for worker in state['workers'].values() if worker.get('platform') == name]
                health, reason = self._platform_health(name, platform_state, platform_tasks, workers, now)
                running = next((task for task in platform_tasks if task['state'] == TaskState.RUNNING), None)
                minute = int(now // 60)
                buckets = platform_state.get('items_by_minute') or {}
                spark = [buckets.get(str(m), 0) for m in range(minute - 29, minute + 1)]
                by_state = defaultdict(int)
                for task in platform_tasks:
                    by_state[task['state']] += 1
                platforms.append({
                    **public_manifest(manifest), 'health': health, 'reason': reason, 'paused': platform_state['paused'],
                    'circuit': platform_state['circuit'], 'reopen_at': platform_state.get('reopen_at'),
                    'blocked_reason': platform_state['blocked_reason'], 'blocked_incident': platform_state.get('blocked_incident'),
                    'consecutive_failures': platform_state['consecutive_failures'],
                    'items': sum(task.get('items') or 0 for task in platform_tasks),
                    'rate_per_min': round(sum(spark[-5:]) / 5, 1), 'spark': spark, 'tasks': dict(by_state),
                    'task_total': len(platform_tasks), 'active': self._task_view(running, now) if running else None,
                    'workers': [self._worker_view(worker, now) for worker in workers],
                    'last_activity_at': platform_state.get('last_activity_at'),
                    'session': sessions.get(name),
                })
            incidents = [state['incidents'][incident_id] for incident_id in state['incident_order'][-60:]]
            llm = self.diagnoser.llm
            llm_ok, llm_reason = llm.available() if llm else (False, 'disabled in pipeline.json')
            components = [
                {'id': 'control', 'name': 'Control plane', 'status': 'ok',
                 'detail': f'up {human_duration(now - self.started_ts)} · restarts {state.get("restarts", 0)}'},
                {'id': 'store', 'name': 'State store', 'status': 'ok' if not self.store.save_errors else 'degraded',
                 'detail': self.store.last_save_error or 'state.json saved'},
                {'id': 'log', 'name': 'Event log', 'status': 'ok' if not self.log.write_errors else 'degraded',
                 'detail': self.log.last_write_error or f'{self.log.seq:,} events'},
                {'id': 'internet', 'name': 'Internet', 'status': 'ok' if self.probes.internet_up else 'down',
                 'detail': 'reachable' if self.probes.internet_up else
                 f'down since {datetime.fromtimestamp(self.probes.internet_down_since or now).strftime("%H:%M:%S")}'},
                {'id': 'disk', 'name': 'Disk', 'status': 'down' if self.probes.disk_low else 'ok',
                 'detail': f'{self.probes.disk_free_gb:.1f} GB free' if self.probes.disk_free_gb is not None else 'unknown'},
                {'id': 'merger', 'name': 'Merger', 'status': {'error': 'down', 'running': 'busy'}.get(state['merge']['status'], 'ok'),
                 'detail': state['merge'].get('error') or (f'{state["merge"].get("rows", 0):,} rows · '
                                                            + ('live · ' if state['merge'].get('live') else '')
                                                            + state['merge']['last_at'][11:19]
                                                            if state['merge'].get('last_at') else 'waiting for data')},
                {'id': 'ai', 'name': 'AI diagnosis', 'status': 'ok' if llm_ok else 'off',
                 'detail': f'Claude ({llm.model}) · {llm.calls} calls' if llm_ok else llm_reason},
            ]
            for platform in platforms:
                online = [worker for worker in platform['workers'] if worker['status'] != 'offline']
                components.append({'id': f'worker:{platform["platform"]}', 'name': f'{platform["display_name"]} worker',
                                   'status': 'ok' if online else ('down' if self.platform_has_work(platform['platform']) else 'off'),
                                   'detail': ', '.join(f'{w["host"]} ({w["status"]})' for w in platform['workers']) or 'not connected'})
                status = {'running': 'ok', 'done': 'ok', 'queued': 'ok', 'resting': 'ok', 'idle': 'off', 'waiting': 'busy', 'retrying': 'busy',
                          'cooldown': 'busy', 'paused': 'off', 'quiet': 'busy'}.get(platform['health'], 'down')
                components.append({'id': f'agent:{platform["platform"]}', 'name': f'{platform["display_name"]} collector',
                                   'status': status, 'detail': platform['reason']})
            snapshot = {
                'server_time': now,
                'run': {'run_id': self.run_id, 'name': state.get('name'), 'status': state['status'],
                        'created_at': state['created_at'], 'created_ts': state.get('created_ts'),
                        'active_seconds': round(self._active_seconds(now), 1),
                        'finished_at': state.get('finished_at'), 'topics': state['topics'], 'version': __version__,
                        'topic_parents': dict(state.get('topic_parents') or {}),
                        'keywords': {topic: list(words) for topic, words in (state.get('keywords') or {}).items()},
                        'queue': self.queue_view(), 'stop_requested': bool(state.get('stop_requested')),
                        'related': {topic: {key: info.get(key) for key in ('anchor', 'added', 'checked_at', 'rows')}
                                    for topic, info in (state.get('related') or {}).items()},
                        'run_dir': str(self.run_dir), 'items': sum(task.get('items') or 0 for task in tasks),
                        'task_total': len(tasks),
                        'tasks_done': sum(1 for task in tasks if task['state'] in TERMINAL_STATES),
                        'stopping': self.stopping.is_set(),
                        'stop_requested': bool(state.get('stop_requested')),
                        'continuous': bool(self.policies.get('continuous')),
                        'continuous_pause_seconds': self.policies.get('continuous_pause_seconds'),
                        'live_merge_seconds': self.policies.get('live_merge_seconds'),
                        'passes': sum(task.get('passes') or 0 for task in tasks)},
                'platforms': platforms,
                'tasks': [self._task_view(task, now) for task in tasks],
                'incidents': [self._incident_view(incident) for incident in reversed(incidents)],
                'components': components,
                'merge': state['merge'],
                'current': self._current_view(tasks),
                'last_saved': self._saved_view(),
            }
        self._snapshot_cache = (now, snapshot)
        return snapshot

    def _topic_numbers(self, topic):
        """A topic's own CSV as last merged: rows in all and per platform, and where it is."""
        info = (self.state['merge'].get('topic_files') or {}).get(topic) or {}
        path = self.topic_folder(topic) / 'comments.csv'
        return {'rows': info.get('comments', 0), 'posts': info.get('posts', 0),
                'platform_rows': dict(info.get('comments_by_platform') or {}),
                'path': str(path), 'file': f'{path.parent.name}/comments.csv'}

    def _current_view(self, tasks):
        """What the dashboard's counters show: only the topic being collected, or the next one in the queue (from
        zero) after a Stop & save, so every topic starts with fresh numbers and its own CSV."""
        queue = self.queue_view()
        item = (next((q for q in queue if q['section'] == 'running'), None)
                or next((q for q in queue if q['section'] == 'held'), None)
                or next((q for q in queue if q['section'] == 'next'), None))
        if item is None and not self.state.get('stop_requested'):
            # The queue ran out by itself: keep showing the topic that finished last (Stop & save starts from zero).
            last = max((task for task in tasks if task.get('finished_at') and task.get('closed') != 'removed'),
                       key=lambda task: task['finished_at'], default=None)
            if last is not None:
                item = {'topic': self._queue_group(last), 'section': 'finished'}
        if item is None:
            return {'topic': None, 'running': False, 'task_ids': [], 'items': 0, 'platform_items': {}, 'rows': 0,
                    'posts': 0, 'platform_rows': {}, 'path': None, 'file': None}
        topic = item['topic']
        mine = [task for task in tasks if self._queue_group(task) == topic
                and (not task.get('closed') or item['section'] == 'finished')]
        platform_items = defaultdict(int)
        for task in mine:
            platform_items[task['platform']] += task.get('items') or 0
        return {'topic': topic, 'running': item['section'] == 'running', 'task_ids': [t['task_id'] for t in mine],
                'items': sum(platform_items.values()), 'platform_items': dict(platform_items), **self._topic_numbers(topic)}

    def _saved_view(self):
        saved = self.state.get('last_saved')
        if not saved:
            return None
        topics = [{'topic': topic, **self._topic_numbers(topic)} for topic in saved['topics']]
        return {'at': saved['at'], 'topics': topics}

    def _platform_health(self, name, platform_state, tasks, workers, now):
        running = [task for task in tasks if task['state'] == TaskState.RUNNING]
        if platform_state['paused']:
            return 'paused', 'Paused from the dashboard'
        if platform_state['blocked_reason']:
            return 'needs_human', platform_state['blocked_reason']
        if platform_state['circuit'] == 'open':
            until = datetime.fromtimestamp(platform_state['reopen_at'] or now).strftime('%H:%M')
            return 'cooldown', f'Cooling down until {until}: {platform_state.get("circuit_reason") or ""}'.strip(': ')
        if running:
            task = running[0]
            progress = task.get('progress') or {}
            status = progress.get('status') or 'running'
            if status == 'needs_human':
                return 'needs_human', progress.get('message') or 'Collector is waiting for you'
            if status == 'waiting':
                until = progress.get('quiet_until')
                message = progress.get('message') or 'Waiting'
                when = f' (resumes ~{datetime.fromtimestamp(until - 90).strftime("%H:%M")})' if until and 'until' not in message else ''
                return 'waiting', message + when
            if status in ('stalled', 'stopping'):
                return 'stalled' if status == 'stalled' else 'running', 'Stopping the collector' if status == 'stopping' else 'Stalled'
            last = progress and (task.get('agent') or {}).get('last_activity_at')
            if last and now - last > 120:
                return 'quiet', f'No output for {human_duration(now - last)}'
            stage = progress.get('stage') or 'starting'
            return 'running', progress.get('message') or f'{stage.capitalize()}'
        pending = [task for task in tasks if task['state'] in (TaskState.QUEUED, TaskState.RETRY_WAIT)]
        online = [worker for worker in workers if worker['status'] != 'offline']
        if pending:
            mode = self.manifests[name].get('mode', 'local')
            if not online:
                return 'down', ('Waiting for the remote worker to connect' if mode == 'remote' else 'Worker offline; restarting it')
            if not self.probes.internet_up:
                return 'waiting', 'Internet down: holding new tasks'
            if self.probes.disk_low:
                return 'waiting', 'Disk almost full: holding new tasks'
            queued = [task for task in pending if task['state'] == TaskState.QUEUED]
            resting = self._outside_active_hours(name)
            if queued and resting:
                return 'resting', resting[0].upper() + resting[1:]
            if not queued:
                upcoming = min(task['next_attempt_at'] or now for task in pending)
                if all(task.get('passes') and not task.get('failures') for task in pending) and self.policies.get('continuous'):
                    return 'resting', f'Pass done; next pass in {human_duration(upcoming - now)}'
                return 'retrying', f'Next attempt in {human_duration(upcoming - now)}'
            return 'queued', f'{len(queued)} task(s) queued'
        if any(task['state'] == TaskState.BLOCKED for task in tasks):
            return 'needs_human', 'Waiting for you'
        if tasks and all(task['state'] in TERMINAL_STATES for task in tasks):
            failed = [task for task in tasks if task['state'] == TaskState.FAILED]
            if failed and len(failed) == len(tasks):
                return 'failed', f'All {len(tasks)} task(s) failed'
            if self.state.get('stop_requested'):
                kept = sum(task.get('items') or 0 for task in tasks)
                return 'done', f'Stopped and saved: {kept:,} comments' + (f', {len(failed)} failed' if failed else '')
            return 'done', f'{sum(1 for t in tasks if t["state"] in (TaskState.SUCCEEDED, TaskState.PARTIAL))}/{len(tasks)} done' + \
                   (f', {len(failed)} failed' if failed else '')
        return 'idle', 'No work'

    @staticmethod
    def _task_view(task, now):
        progress = task.get('progress') or {}
        state = task['state']
        fraction = 1.0 if state in (TaskState.SUCCEEDED, TaskState.PARTIAL) else (progress.get('fraction') or 0)
        return {
            'task_id': task['task_id'], 'topic': task['topic'], 'platform': task['platform'], 'state': state,
            'reason': task.get('state_reason'), 'attempt': task.get('claims', 0), 'failures': task.get('failures', 0),
            'max_attempts': task.get('max_attempts'), 'items': task.get('items') or 0, 'rows': task.get('rows') or {},
            'fraction': fraction, 'stage': progress.get('stage'), 'stage_done': progress.get('stage_done'),
            'stage_total': progress.get('stage_total'), 'stage_index': progress.get('stage_index'),
            'stage_count': progress.get('stage_count'), 'rate_per_min': progress.get('rate_per_min'),
            'eta_seconds': progress.get('eta_seconds'), 'status': progress.get('status'), 'message': progress.get('message'),
            'quiet_until': progress.get('quiet_until'), 'pid': (task.get('agent') or {}).get('pid'),
            'last_activity_at': (task.get('agent') or {}).get('last_activity_at'),
            'started_at': task.get('attempt_started_at'), 'finished_at': task.get('finished_at'),
            'next_attempt_at': task.get('next_attempt_at'), 'worker_id': task.get('worker_id'),
            'incident_id': task.get('incident_id'), 'output_dir': task.get('output_dir'),
            'history': (task.get('history') or [])[-10:], 'passes': task.get('passes') or 0,
        }

    @staticmethod
    def _worker_view(worker, now):
        return {'worker_id': worker['worker_id'], 'host': worker.get('host'), 'pid': worker.get('pid'),
                'local': worker.get('local'), 'status': worker['status'], 'task_id': worker.get('task_id'),
                'seen_ago': round(now - worker.get('last_seen_ts', now), 1)}

    @staticmethod
    def _incident_view(incident):
        return {key: incident.get(key) for key in (
            'incident_id', 'platform', 'topic', 'topics', 'created_at', 'updated_at', 'count', 'status', 'live', 'attempt',
            'exit_code', 'diagnosis', 'action_taken', 'resolution', 'traceback', 'tail', 'task_id')}

    def task_log(self, task_id, lines=200):
        with self.lock:
            task = self.tasks.get(task_id)
        if not task:
            return None
        return self.log.task_tail(task['platform'], task_id, lines)

    def outputs(self):
        with self.lock:
            return dict(self.state['merge'].get('outputs') or {})

    def iso_age(self, value):
        ts = iso_to_ts(value)
        return None if ts is None else time.time() - ts

    def pid_ok(self, pid):
        return pid_alive(pid)
