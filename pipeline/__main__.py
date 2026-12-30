"""Command line: python -m pipeline <command>

  up        start the control plane + local workers + live dashboard (the normal way to run)
  worker    run one platform's collector for a control plane (on a teammate's machine: --server http://...)
  demo      simulated X / Instagram / Reddit collectors with injected faults, to watch self-healing live
  status    print the state of a run (works even if the control plane is down)
  merge     rebuild the unified CSV of a run
  analyze   combine a run's comments with YouTube and write sentiment and Groq summaries
  diagnose  explain an error: paste it or pass --file (rules first, Claude if configured)
  check     preflight: config, collectors, Chrome, ports, disk, internet, secrets before a git push
"""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline import __version__  # noqa: E402
from pipeline.config import (ConfigError, environment, load_all_manifests, load_manifest, load_pipeline_config,  # noqa: E402
                             load_topics_file, unique_topics, window_params)
from pipeline.contract import TERMINAL_STATES  # noqa: E402
from pipeline.sessions import all_statuses, expand_paths, session_status  # noqa: E402
from pipeline.util import free_disk_gb, human_duration, iso_to_ts, load_dotenv, read_json, tcp_probe  # noqa: E402


def _console_utf8():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding='utf-8', errors='replace')
        except (AttributeError, ValueError):
            pass


def _config_path(value):
    path = Path(value)
    return path if path.is_absolute() or path.exists() else ROOT / value


def _lan_ip():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(('8.8.8.8', 53))   # no packet is sent; this only picks the outgoing interface
            return probe.getsockname()[0]
    except OSError:
        return None


# ---------------------------------------------------------------- up / demo

def apply_continuous_params(manifests, explicit=None):
    """No limits: each manifest's continuous_params replace its usual params (pipeline.json's included);
    params named on the command line (`explicit`, {platform: {key: value}}) still win."""
    explicit = explicit or {}
    for name, manifest in manifests.items():
        manifest['params'] = {**manifest['params'], **(manifest.get('continuous_params') or {}), **explicit.get(name, {})}
    return manifests


def _run_one_up(args, config_file=None, extra_overrides=None, *, agent=None, resume_all=False):
    from datetime import datetime, timedelta
    from collectors.common.window import IST
    from pipeline.controlplane import ControlPlane, find_run
    from pipeline.server import DashboardServer
    overrides = dict(extra_overrides or {})
    # Server / container runs (Google Cloud Run, Docker): settings from the environment, so one pipeline.json serves
    # both the laptop and the cloud.
    if os.environ.get('PIPELINE_DATA_DIR'):
        overrides['data_dir'] = os.environ['PIPELINE_DATA_DIR']
    if os.environ.get('K_SERVICE') or os.environ.get('PIPELINE_SERVER_MODE') == '1':
        overrides.setdefault('policies', {})['exit_when_dashboard_closed'] = False   # nobody keeps a tab open there
    server = {}
    if args.host:
        server['host'] = args.host
    if args.port:
        server['port'] = args.port
    if server:
        overrides['server'] = server
    if getattr(args, 'exit_when_done', False) or resume_all:
        overrides.setdefault('policies', {})['exit_when_done'] = True
    if getattr(args, 'no_related', False):
        overrides.setdefault('related_topics', {})['auto_add'] = False
    if getattr(args, 'continuous', False):
        overrides.setdefault('policies', {})['continuous'] = True
    if getattr(args, 'pass_pause', None) is not None:
        overrides.setdefault('policies', {})['continuous_pause_seconds'] = max(0, args.pass_pause)
    explicit = {}   # params named on the command line: they win over the continuous_params of a manifest
    for item in getattr(args, 'param', None) or []:
        platform, _, assignment = item.partition('.')
        key, _, value = assignment.partition('=')
        if not platform or not key or not _:
            raise ConfigError(f'--param expects PLATFORM.KEY=VALUE (e.g. x.posts_limit=20), got "{item}".')
        for convert in (int, float):
            try:
                value = convert(value)
                break
            except ValueError:
                continue
        overrides.setdefault('platforms', {}).setdefault(platform, {}).setdefault('params', {})[key] = value
        explicit.setdefault(platform, {})[key] = value
    config = load_pipeline_config(_config_path(config_file or args.config), overrides)
    if agent:
        config['policies']['max_runtime_minutes'] = min(
            config['policies']['max_runtime_minutes'], agent.job['maxRuntimeMinutes'])
    if getattr(args, 'analyze', None) is not None:
        config['analysis']['enabled'] = args.analyze
    if args.command == 'demo':
        config['analysis']['enabled'] = False
    unknown = sorted({item.partition('.')[0] for item in getattr(args, 'param', None) or []} - set(config['platforms']))
    if unknown:
        raise ConfigError(f'--param names platform(s) {unknown} that pipeline.json does not define.')
    if getattr(args, 'only', None):
        for name, platform in config['platforms'].items():
            platform['enabled'] = name in args.only
    manifests = load_all_manifests(config)
    if config['policies'].get('continuous'):
        apply_continuous_params(manifests, explicit)
    window = dict(config.get('window') or {})
    explicit_window = any(getattr(args, attr, None) is not None for attr in ('date_from', 'date_to', 'days'))
    for key, value in (('from', getattr(args, 'date_from', None)), ('to', getattr(args, 'date_to', None)),
                       ('days', getattr(args, 'days', None))):
        if value is not None:
            window[key] = value
    if args.resume and not explicit_window:
        data_dir = Path(config['data_dir'])
        data_dir = (data_dir if data_dir.is_absolute() else Path(config['_root']) / data_dir).resolve()
        try:
            saved_state = read_json(find_run(data_dir, args.resume) / 'state.json') or {}
        except ValueError:
            saved_state = {}
        if isinstance(saved_state.get('window'), dict):
            window = dict(saved_state['window'])
        elif saved_state.get('created_ts'):
            _, base_resolved = window_params(window)
            days_val = int(window.get('days') or 2) if str(window.get('days') or '').strip() != '0' else 0
            if base_resolved.start and days_val > 0:
                orig_start = datetime.fromtimestamp(float(saved_state['created_ts']), IST) - timedelta(days=days_val)
                window = {'from': orig_start.replace(microsecond=0).isoformat(), 'to': '', 'days': ''}
    dates, resolved = window_params(window)
    for manifest in manifests.values():
        manifest['params'] = {**manifest['params'], **dates}
    saved_window = ({'from': resolved.start_iso, 'to': '', 'days': ''}
                    if (not resolved.explicit and resolved.start)
                    else {'from': dates['date_from'], 'to': dates['date_to'], 'days': dates['days'] if not (dates['date_from'] or dates['date_to']) else ''})
    topics = list(args.topics or [])
    if getattr(args, 'topics_file', None):
        topics += load_topics_file(args.topics_file)
    topics = unique_topics(topics) or (None if args.resume else config['topics'])
    if not args.resume and not topics:
        raise ConfigError('No topics: put them in pipeline.json ("topics"), pass --topics "first topic" "second", '
                          'or --topics-file topics.txt.')
    cp_kwargs = {'topics': topics, 'resume': args.resume, 'run_name': getattr(args, 'name', None)}
    if resume_all:
        cp_kwargs['resume_all'] = True
    if not args.resume:
        cp_kwargs['window'] = saved_window
    cp = ControlPlane(config, manifests, **cp_kwargs)
    analysis = None
    if config['analysis']['enabled']:
        from pipeline.analysis.incremental import IncrementalAnalysis
        if agent:
            analysis = IncrementalAnalysis(cp, config['analysis'], writer=agent.attach(cp),
                                           youtube='youtube' in agent.job['platforms'])
        elif cp.env.get('PIPELINE_MONGODB_URI', '').strip():
            analysis = IncrementalAnalysis(cp, config['analysis'])
        else:
            print('Analysis disabled. Set PIPELINE_MONGODB_URI to save results.', file=sys.stderr)
    extra_hosts = [name.strip() for name in os.environ.get('PIPELINE_ALLOWED_HOSTS', '').split(',') if name.strip()]
    httpd = DashboardServer(cp, config['server']['host'], config['server']['port'],
                            allowed_hosts=[*(config['server'].get('allowed_hosts') or []), *extra_hosts])
    httpd.start()
    cp.start()
    if analysis:
        analysis.start()
    remote = [name for name, manifest in manifests.items() if manifest.get('mode') == 'remote']
    print('\n' + '=' * 78)
    print(f' Web Scraping Pipeline {__version__} · run {cp.run_id}')
    print(f' Dashboard : {httpd.url}')
    print(f' Data      : {cp.run_dir}')
    if analysis:
        print(' Incremental analysis sends results to the backend.' if agent else
              ' Incremental analysis writes directly to MongoDB.')
    print(f' Platforms : {", ".join(m["display_name"] + (" (remote)" if m.get("mode") == "remote" else "") for m in manifests.values())}')
    live = config['policies'].get('live_merge_seconds') or 0
    print(f' Unified   : {cp.run_dir / "unified" / "comments_all.csv"}'
          + (f' (updated every {live:g} s while collecting)' if live else ''))
    print(f' Collection limit: {cp.policies.get("max_runtime_minutes", 1440)} minutes of active run time.')
    if cp.policies.get('continuous'):
        print(' Mode      : continuous. Each topic is collected again and again for new posts and comments '
              f'(rest {human_duration(cp.policies.get("continuous_pause_seconds", 300))} between passes) until a run limit is reached or you '
              'click "Stop & save" on the dashboard or press Ctrl+C. Either way the collectors save and a final '
              'merge runs.')
    print(f' Dates     : {resolved.label} (posts and comments; --from/--to/--days change it)'
          + ('; a rolling window: each collector start uses its own last days' if not resolved.explicit
             and resolved.limited else ''))
    related = config.get('related_topics') or {}
    print(' Related   : ' + (f'on: up to {related.get("max_per_topic", 4)} related topics per topic are found in the collected '
                             'data and added by themselves (--no-related turns it off)' if related.get('auto_add', True)
                             else 'off'))
    if remote:
        host = config['server']['host']
        address = _lan_ip() if host in ('0.0.0.0', '') else host
        print(' Remote workers (run on each teammate\'s machine, inside their clone of the repo):')
        for name in remote:
            print(f'   python -m pipeline worker --platform {name} --server http://{address}:{config["server"]["port"]} '
                  f'--token {cp.token}')
        if host in ('127.0.0.1', 'localhost'):
            print('   NOTE: server.host is 127.0.0.1, so other machines cannot connect. Set it to 0.0.0.0 (trusted LAN) '
                  'or your Tailscale IP in pipeline.json.')
    if agent:
        print(' Stop the agent with Ctrl+C. Closing the dashboard does not stop remote jobs.')
    else:
        print(' Stop with Ctrl+C, or close the dashboard tab (collected data is kept; resume with --resume).')
    print('=' * 78 + '\n', flush=True)
    if not args.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(httpd.url)).start()
    interrupted = False

    def _on_sigterm(signum, frame):   # Cloud Run, Docker and systemd stop a program with SIGTERM
        nonlocal interrupted
        interrupted = True
        if agent:
            agent.quit = True
        cp.exit_reason = 'Stop signal (SIGTERM) received'
        cp.exit_requested.set()
    try:
        previous_signal = signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError):
        previous_signal = None
    try:
        while not cp.stopping.wait(0.5):
            if cp.exit_requested.is_set():
                print(f'\n{cp.exit_reason or "Exit requested"}: stopping collectors cleanly (up to ~30 s)...', flush=True)
                break
    except KeyboardInterrupt:
        interrupted = True
        if agent:
            agent.quit = True
        print('\nCtrl+C received: stopping collectors cleanly (up to ~30 s)...', flush=True)
    finally:
        if analysis:
            analysis.stop()
        cp.shutdown()
        httpd.stop()
        if previous_signal is not None:
            signal.signal(signal.SIGTERM, previous_signal)
    if analysis:
        if agent and not agent.cancelled.is_set():
            print('Collection ended. Finishing analysis and backend sync. Keep the agent running.', flush=True)
        return analysis.finish(), interrupted
    return 0, interrupted


def cmd_up(args, config_file=None, extra_overrides=None, *, agent=None):
    if getattr(args, 'resume_all', False):
        from pipeline.controlplane import find_stopped_runs
        overrides = dict(extra_overrides or {})
        if os.environ.get('PIPELINE_DATA_DIR'):
            overrides['data_dir'] = os.environ['PIPELINE_DATA_DIR']
        config = load_pipeline_config(_config_path(config_file or args.config), overrides)
        data_dir = Path(config['data_dir'])
        data_dir = (data_dir if data_dir.is_absolute() else Path(config['_root']) / data_dir).resolve()
        runs = find_stopped_runs(data_dir)
        if not runs:
            print(f'No stopped runs found in {data_dir / "runs"}.')
            return 0
        print(f'Resuming {len(runs)} stopped run(s): {", ".join(runs)}', flush=True)
        for index, run_id in enumerate(runs):
            run_args = argparse.Namespace(**vars(args))
            run_args.resume = run_id
            run_args.resume_all = False
            run_args.no_browser = args.no_browser or index > 0
            code, interrupted = _run_one_up(run_args, config_file=config_file,
                                            extra_overrides=extra_overrides, agent=agent, resume_all=True)
            if interrupted or code:
                return code
        return 0
    code, _ = _run_one_up(args, config_file=config_file, extra_overrides=extra_overrides, agent=agent)
    return code


def cmd_demo(args):
    overrides = {'related_topics': {'auto_add': False}}   # simulated text has nothing related to find
    if args.calm:
        overrides['platforms'] = {name: {'params': {'fault': 'none'}} for name in ('x', 'instagram', 'reddit')}
    args.topics = args.topics or None
    args.resume = None
    args.config = 'pipeline.demo.json'
    args.only = None
    return cmd_up(args, config_file='pipeline.demo.json', extra_overrides=overrides)


# ---------------------------------------------------------------- worker

def cmd_worker(args):
    from pipeline.worker import Worker
    token = args.token or os.environ.get('PIPELINE_TOKEN') or environment(ROOT).get('PIPELINE_TOKEN')
    if not token:
        print('A token is required: --token <token shown by the control plane> (or PIPELINE_TOKEN in .env).',
              file=sys.stderr)
        return 2
    env = environment(ROOT)
    manifest_path, params = f'agents/{args.platform}/agent.json', {}
    try:
        config = load_pipeline_config(_config_path(args.config))
        platform = config['platforms'].get(args.platform) or {}
        manifest_path, params = platform.get('manifest', manifest_path), platform.get('params', {})
        root = Path(config['_root'])
    except ConfigError:
        root = ROOT   # a remote machine may not have pipeline.json; the manifest is enough
    manifest = load_manifest(manifest_path, args.platform, env, root)
    manifest['params'] = {**manifest.get('params', {}), **params}
    worker = Worker(args.platform, args.server, token, manifest=manifest, worker_id=args.worker_id, local=args.local,
                    data_dir=args.data_dir, parent_pid=args.parent_pid, root=root)
    return worker.serve()


# ---------------------------------------------------------------- status / merge

def _load_run(args):
    from pipeline.controlplane import find_run
    config = load_pipeline_config(_config_path(args.config))
    data_dir = Path(os.environ.get('PIPELINE_DATA_DIR') or config['data_dir'])
    data_dir = data_dir if data_dir.is_absolute() else Path(config['_root']) / data_dir
    run_dir = find_run(data_dir, args.run)
    return config, run_dir, read_json(run_dir / 'state.json')


def cmd_status(args):
    config, run_dir, state = _load_run(args)
    port = config['server']['port']
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/health', timeout=2) as response:
            health = json.loads(response.read())
            live = f'UP (serving run {health["run_id"]})'
    except OSError:
        live = 'DOWN (not running on this machine)'
    print(f'Run {state["run_id"]} · status {state["status"]} · control plane {live}')
    print(f'Started {state["created_at"]} · topics: {", ".join(state["topics"])}')
    print(f'{"task":6} {"platform":10} {"state":11} {"comments":>9} {"tries":>5}  topic / reason')
    for task_id in state['task_order']:
        task = state['tasks'][task_id]
        rows = (task.get('rows') or {}).get('comments')
        print(f'{task_id:6} {task["platform"]:10} {task["state"]:11} {rows if rows is not None else task.get("items", 0):>9} '
              f'{task.get("claims", 0):>5}  {task["topic"]}' + (f' — {task["state_reason"]}' if task.get('state_reason') else ''))
    open_incidents = [state['incidents'][i] for i in state.get('incident_order', []) if state['incidents'][i]['status'] == 'open']
    if open_incidents:
        print(f'\nOpen incidents ({len(open_incidents)}):')
        for incident in open_incidents[-10:]:
            diagnosis = incident['diagnosis']
            print(f'  {incident["incident_id"]} [{incident["platform"]}] {diagnosis["title"]} x{incident["count"]}')
            print(f'      why: {diagnosis["explanation"][:220]}')
            for step in (diagnosis.get('fix') or [])[:3]:
                print(f'      fix: {step[:220]}')
    merge = state.get('merge') or {}
    if merge.get('outputs', {}).get('comments'):
        print(f'\nUnified dataset: {merge["outputs"]["comments"]} ({merge.get("rows", 0):,} comments)')
    print(f'Report: {run_dir / "report.md"}')
    return 0


def cmd_merge(args):
    from pipeline.merger import Merger
    config, run_dir, state = _load_run(args)
    manifests = load_all_manifests(config, only_enabled=False)
    tasks = [state['tasks'][task_id] for task_id in state['task_order']]
    summary = Merger(run_dir, manifests).merge(tasks, state['run_id'])
    for kind, count in summary['rows'].items():
        print(f'{kind}: {count:,} rows -> {summary["outputs"].get(kind)}')
    for platform, info in summary['platforms'].items():
        print(f'  {platform}: {info["rows"]}')
    for warning in summary['warnings']:
        print(f'  warning: {warning}')
    return 0


def _analyze(run_dir, state, env, offline=False, refresh=False, classification_batch_size=64):
    from pipeline.analysis.pipeline import analyze_run
    print(f'Analyzing comments for run {state["run_id"]}...', flush=True)
    from pipeline.analysis.mongo import NewsWriter
    writer = NewsWriter(env)
    if not offline and not writer.uri:
        raise ConfigError('Set PIPELINE_MONGODB_URI or use --offline for a console preview.')
    report = analyze_run(run_dir, state, env, offline=offline, refresh=refresh,
                         classification_batch_size=classification_batch_size)
    for item in report['topics']:
        print(f'{item["topic"]}: {item["totalComments"]:,} unique comments ({item["source"]})')
        for warning in item['warnings']:
            print(f'  warning: {warning}', file=sys.stderr)
    if offline:
        print('Offline preview only. MongoDB unchanged.')
        return 0
    try:
        if not writer.sync(report):
            return 1
        print('MongoDB sync complete.')
        return 0
    finally:
        writer.close()


def cmd_analyze(args):
    config, run_dir, state = _load_run(args)
    env = {} if args.offline else {**load_dotenv(Path(config['_root']) / '.env'), **os.environ}
    return _analyze(run_dir, state, env, args.offline, args.refresh,
                    config['analysis']['classification_batch_size'])


# ---------------------------------------------------------------- diagnose

def cmd_diagnose(args):
    from pipeline.diagnosis import Diagnoser, build_context
    from pipeline.diagnosis.llm import ClaudeDiagnoser
    if args.file:
        text = Path(args.file).read_text(encoding='utf-8', errors='replace')
    else:
        print('Paste the error, then press Ctrl+Z and Enter (Windows) or Ctrl+D (macOS/Linux):', file=sys.stderr)
        text = sys.stdin.read()
    if not text.strip():
        print('Nothing to diagnose.', file=sys.stderr)
        return 2
    env = environment(ROOT)
    manifest = None
    try:
        config = load_pipeline_config(_config_path(args.config))
        entry = config['platforms'].get(args.platform)
        if entry:
            manifest = load_manifest(entry['manifest'], args.platform, env, Path(config['_root']))
    except ConfigError:
        pass
    lines = text.splitlines()
    traceback_text = text if 'Traceback (most recent call last)' in text else ''
    errors = [line for line in lines if re.search(r'(?i)error|exception|failed|denied|refused|timeout', line)]
    context = build_context(platform=args.platform, tail=lines, traceback_text=traceback_text, error_lines=errors[-5:],
                            manifest=manifest, exit_code=args.exit_code)
    llm = None if args.no_llm else ClaudeDiagnoser()
    done = threading.Event()
    refined = {}

    def on_update(diagnosis):
        refined.update(diagnosis)
        done.set()

    diagnosis = Diagnoser(llm=llm, cache_path=None).diagnose(context, on_update=on_update)
    _print_diagnosis(diagnosis)
    if diagnosis.get('llm_status') == 'pending':
        print(f'\nAsking Claude (up to {args.wait} s)...', flush=True)
        if done.wait(args.wait) and refined.get('source') == 'claude':
            _print_diagnosis(refined)
        else:
            print('No answer from Claude (check ANTHROPIC_API_KEY / `ant auth login`, or the network).')
    elif str(diagnosis.get('llm_status', '')).startswith('unavailable'):
        print(f'\n(Claude not used: {diagnosis["llm_status"][13:]})')
    return 0


def _print_diagnosis(diagnosis):
    source = diagnosis.get('source')
    rule = f' / rule {diagnosis["rule_id"]}' if diagnosis.get('rule_id') else ''
    print(f'\n[{diagnosis["severity"].upper()}] {diagnosis["title"]}   (diagnosed by {source}{rule}, '
          f'confidence {diagnosis.get("confidence", 0):.0%})')
    print(f'\nWhat happened:\n  {diagnosis["explanation"]}')
    if diagnosis.get('frame') and 'traceback' not in diagnosis['frame']:
        print(f'\nWhere: {diagnosis["frame"]}')
    print('\nFix:')
    for number, step in enumerate(diagnosis.get('fix') or [], 1):
        print(f'  {number}. {step}')
    print(f'\nWhat the pipeline does automatically: {diagnosis["action"]}'
          + (' (needs a person)' if diagnosis.get('needs_human') else ''))


# ---------------------------------------------------------------- check

SECRET_KEY = re.compile(r'"(password|passwd|api[_-]?key|secret|token)"\s*:\s*"([^"]+)"', re.I)


def _scan_secrets(folders):
    hits = []
    for folder in folders:
        folder = Path(folder)
        if not folder.is_dir():
            continue
        for path in list(folder.glob('*.json')) + list(folder.glob('*/*.json')):
            if any(part in ('.venv', 'node_modules', 'data', 'output', 'outputs') for part in path.parts):
                continue
            if path.name == 'accounts.json' or path.parent.name == 'auth':
                continue   # the git-ignored places meant for sign-in details (reported separately)
            try:
                text = path.read_text(encoding='utf-8-sig', errors='replace')[:200_000]
            except OSError:
                continue
            for match in SECRET_KEY.finditer(text):
                if match.group(2).strip() and not match.group(2).startswith('${'):
                    hits.append((path, match.group(1)))
    return hits


def setup_check_problem(manifest, env):
    """A manifest's optional "setup_check": {"env_any": [...], "files_any": [...]} says what a collector needs
    before its first run (credentials, or a saved session file). Returns a warning when none of it exists.
    %NAME% in file paths is filled from the environment (including .env); unset names never match."""
    check = manifest.get('setup_check') or {}
    if not check:
        return None
    if any((env.get(name) or '').strip() for name in check.get('env_any', [])):
        return None
    if any(path.is_file() for path in expand_paths(check.get('files_any', []), env)):
        return None
    return f'not set up on this machine yet (no saved session or credentials): {manifest.get("login_help") or "see its README"}'


def session_check_line(status):
    """(level, text) for `pipeline check`: how long a platform's saved sign-in still lasts."""
    level = {'ok': 'OK', 'expiring': 'WARN', 'expired': 'WARN', 'unreadable': 'WARN', 'missing': 'INFO'}[status['state']]
    text = status['message']
    if status['state'] == 'missing' and status['automatic']:
        text += ' (it signs in by itself on its first run)'
    elif status['state'] in ('expiring', 'expired'):
        text += ('; it signs in again by itself (automatic sign-in is set up)' if status['automatic']
                 else f'; renew it: {status["renew"]}')
    return level, text


def cmd_sessions(args):
    config = load_pipeline_config(_config_path(args.config))
    manifests = load_all_manifests(config)
    statuses = all_statuses(manifests, environment(config['_root']))
    print('Saved sign-ins on this machine. Each platform decides how long a sign-in lasts (X and Instagram about a\n'
          'year, Reddit about six months); every collector run saves the refreshed session again, so a platform that\n'
          'extends it keeps the later date.\n')
    if not statuses:
        print('  No platform here describes its sign-in (a "session" block in its manifest).')
        return 0
    width = max(len(status['label']) for status in statuses)
    for status in statuses:
        print(f'  {status["label"]:<{width}}  {status["message"]}')
        if status['credentials_env']:
            print(f'  {"":<{width}}  automatic sign-in: ' + ('on' if status['automatic'] else
                                                         'off (put the username and password in accounts.json)'))
    for manifest in manifests.values():
        if manifest['mode'] == 'remote':
            print(f'  {manifest["display_name"]:<{width}}  runs on a teammate\'s machine: check it there')
    print('\nWhen a sign-in ends, a collector with automatic sign-in signs in again by itself (a code or a security check\n'
          'is still yours); the others ask you in their browser window, and the dashboard shows "Needs you".')
    for status in statuses:
        if status['state'] != 'ok' and status['renew']:
            print(f'  To sign in to {status["label"]}: {status["renew"]}')
    return 1 if any(status['state'] in ('expired', 'missing', 'unreadable') for status in statuses) else 0


def cmd_check(args):
    ok = True

    def line(status, text):
        nonlocal ok
        ok = ok and status != 'FAIL'
        print(f'  [{status:4}] {text}')

    print(f'Web Scraping Pipeline {__version__} preflight\n')
    line('OK' if sys.version_info >= (3, 10) else 'FAIL', f'Python {sys.version.split()[0]} ({sys.executable})')
    try:
        config = load_pipeline_config(_config_path(args.config))
        line('OK', f'{config["_path"]} is valid ({len(config["topics"])} topic(s))')
    except ConfigError as error:
        line('FAIL', str(error))
        return 1
    try:
        manifests = load_all_manifests(config)
    except ConfigError as error:
        line('FAIL', str(error))
        return 1
    for name, manifest in manifests.items():
        label = f'{manifest["display_name"]} ({manifest["mode"]})'
        if manifest['mode'] == 'remote':
            line('INFO', f'{label}: runs on a teammate\'s machine; checked there with `python -m pipeline check`')
            continue
        cwd = Path(manifest['cwd'])
        if not cwd.is_dir():
            line('FAIL', f'{label}: folder {cwd} does not exist (manifest "cwd")')
            continue
        command = [part.replace('{python}', sys.executable) for part in manifest['command']]
        executable = Path(command[0])
        resolved = cwd / executable if not executable.is_absolute() else executable
        if not resolved.exists():
            found = shutil.which(str(executable))
            resolved = Path(found) if found else None
        if resolved is None or not resolved.exists():
            line('FAIL', f'{label}: executable {manifest["command"][0]} not found in {cwd} or on PATH')
            continue
        line('OK', f'{label}: {resolved}')
        env = environment(config['_root'])
        setup = setup_check_problem(manifest, env)
        if setup:
            line('WARN', f'{label}: {setup}')
        session = session_status(manifest, env)
        if session and not (setup and session['state'] == 'missing'):   # "not set up" already says it
            level, text = session_check_line(session)
            line(level, f'{label}: {text}')
        if resolved.name.lower().startswith('python'):
            probe = subprocess.run([str(resolved), '-c', 'import playwright, sys; print(sys.version.split()[0])'],
                                   cwd=cwd, capture_output=True, text=True, timeout=60)
            line('OK' if probe.returncode == 0 else 'WARN',
                 f'{label}: Playwright importable' if probe.returncode == 0 else
                 f'{label}: Playwright not importable by that Python (pip install -r requirements.txt)')
            if len(command) > 2 and command[1] == '-m':
                module = command[2]
                probe = subprocess.run([str(resolved), '-c', f'import importlib, sys; importlib.import_module({module!r})'],
                                       cwd=cwd, capture_output=True, text=True, timeout=60)
                line('OK' if probe.returncode == 0 else 'FAIL',
                     f'{label}: module {module} importable' if probe.returncode == 0 else
                     f'{label}: module {module} does not import from {cwd}: '
                     f'{(probe.stderr.strip().splitlines() or ["no output"])[-1]}')
    chrome = [Path(os.environ.get(var, '')) / 'Google/Chrome/Application/chrome.exe'
              for var in ('PROGRAMFILES', 'PROGRAMFILES(X86)', 'LOCALAPPDATA')]
    if os.name == 'nt':
        line('OK' if any(path.is_file() for path in chrome) else 'WARN', 'Google Chrome installed'
             if any(path.is_file() for path in chrome) else 'Google Chrome not found (collectors using channel="chrome" need it)')
    port = config['server']['port']
    busy = tcp_probe(f'127.0.0.1:{port}', timeout=1)
    line('WARN' if busy else 'OK', f'port {port} ' + ('is in use (a pipeline already running? use --port)' if busy else 'is free'))
    data_dir = Path(config['data_dir'])
    data_dir = data_dir if data_dir.is_absolute() else Path(config['_root']) / data_dir
    free = free_disk_gb(data_dir)
    line('OK' if free is None or free > 2 else 'WARN', f'disk: {free:.1f} GB free at {data_dir}' if free is not None else 'disk: unknown')
    if 'onedrive' in str(data_dir.resolve()).lower():
        line('WARN', 'data_dir is inside OneDrive: syncing can lock CSV files mid-run. Prefer e.g. "C:/pipeline-data".')
    line('OK' if any(tcp_probe(t, 3) for t in ('1.1.1.1:443', '8.8.8.8:53')) else 'WARN', 'internet reachable')
    import importlib.util
    if importlib.util.find_spec('anthropic') is None:
        line('INFO', 'AI diagnosis off: `pip install anthropic` and set ANTHROPIC_API_KEY to let Claude explain unknown errors')
    else:
        has_key = bool(environment(ROOT).get('ANTHROPIC_API_KEY') or environment(ROOT).get('ANTHROPIC_AUTH_TOKEN'))
        line('OK' if has_key else 'INFO', 'AI diagnosis: anthropic installed' + ('' if has_key else
             ' (no ANTHROPIC_API_KEY found; an `ant auth login` profile also works)'))
    folders = {Path(config['_root'])} | {Path(m['cwd']) for m in manifests.values() if m['mode'] == 'local'}
    hits = _scan_secrets(folders)
    for path, key in hits:
        line('WARN', f'secret "{key}" stored in {path}: move it to .env (git-ignored) before pushing to GitHub, '
                     'and change that password if the file was ever shared or synced')
    if not hits:
        line('OK', 'no plaintext secrets found in JSON config files')
    accounts = Path(config['_root']) / 'accounts.json'
    if accounts.is_file():
        line('INFO', f'sign-in details are in {accounts} and saved sessions in {Path(config["_root"]) / "auth"} '
                     '(both git-ignored; they travel with the project folder, so keep that folder private)')
    print('\nAll checks passed.' if ok else '\nSome checks failed; fix them before `python -m pipeline up`.')
    return 0 if ok else 1


# ---------------------------------------------------------------- entry point

def build_parser():
    parser = argparse.ArgumentParser(prog='python -m pipeline', description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command', required=True)

    up = sub.add_parser('up', help='start control plane, local workers and the live dashboard')
    up.add_argument('--config', default='pipeline.json')
    up.add_argument('--topics', nargs='+', help='topics to collect (default: "topics" in pipeline.json)')
    up.add_argument('--topics-file', metavar='FILE', help='more topics from a UTF-8 text file, one per line')
    resume_group = up.add_mutually_exclusive_group()
    resume_group.add_argument('--resume', nargs='?', const='latest', help='continue a run (default: the latest)')
    resume_group.add_argument('--resume-all', action='store_true',
                              help='resume all stopped or interrupted runs sequentially')
    up.add_argument('--name', help='label for the run folder')
    up.add_argument('--only', nargs='+', help='run only these platforms, e.g. --only x reddit')
    up.add_argument('--param', action='append', metavar='PLATFORM.KEY=VALUE',
                    help='override a collector parameter for this run, e.g. --param x.posts_limit=20 (repeatable)')
    up.add_argument('--from', dest='date_from', metavar='YYYY-MM-DD',
                    help='collect posts and comments from this day on (Indian Standard Time; default: the last 2 days)')
    up.add_argument('--to', dest='date_to', metavar='YYYY-MM-DD', help='... up to the end of this day (IST)')
    up.add_argument('--days', metavar='N', help='without --from: how many days back (default 2; 0 with no dates: '
                                                 'no date limit)')
    up.add_argument('--host')
    up.add_argument('--port', type=int)
    up.add_argument('--no-browser', action='store_true', help='do not open the dashboard automatically')
    up.add_argument('--exit-when-done', action='store_true', help='stop once every task has finished')
    mode = up.add_mutually_exclusive_group()
    mode.add_argument('--analyze', action='store_true', default=None, help='enable incremental comment analysis')
    mode.add_argument('--no-analysis', dest='analyze', action='store_false', help='collect and merge only')
    up.add_argument('--continuous', action='store_true',
                    help='repeat passes until a run limit, Stop & save or '
                         'Ctrl+C; the unified CSV is updated live')
    up.add_argument('--no-related', action='store_true',
                    help='do not add related topics found in the collected data (pipeline.json "related_topics")')
    up.add_argument('--pass-pause', type=float, metavar='SECONDS',
                    help='with --continuous: rest between passes of a topic (default 300)')

    worker = sub.add_parser('worker', help="run one platform's collector for a control plane")
    worker.add_argument('--platform', required=True)
    worker.add_argument('--server', required=True, help='control plane URL, e.g. http://192.168.1.20:8765')
    worker.add_argument('--token', help='token printed by the control plane (or PIPELINE_TOKEN)')
    worker.add_argument('--config', default='pipeline.json')
    worker.add_argument('--worker-id')
    worker.add_argument('--data-dir', help='staging folder for remote workers')
    worker.add_argument('--local', action='store_true', help=argparse.SUPPRESS)
    worker.add_argument('--run-id', help=argparse.SUPPRESS)
    worker.add_argument('--parent-pid', type=int, help=argparse.SUPPRESS)

    demo = sub.add_parser('demo', help='simulated collectors with injected faults (no real platforms touched)')
    demo.add_argument('--topics', nargs='+')
    demo.add_argument('--calm', action='store_true', help='no injected faults')
    demo.add_argument('--port', type=int)
    demo.add_argument('--host')
    demo.add_argument('--no-browser', action='store_true')
    demo.add_argument('--exit-when-done', action='store_true')
    demo.add_argument('--continuous', action='store_true', help='simulate a continuous run (stop it from the dashboard)')
    demo.add_argument('--pass-pause', type=float, metavar='SECONDS')

    for name, text in (('status', 'print the state of a run'), ('merge', 'rebuild the unified CSV of a run'),
                       ('analyze', 'analyze merged comments and YouTube reactions')):
        command = sub.add_parser(name, help=text)
        command.add_argument('--run', default='latest')
        command.add_argument('--config', default='pipeline.json')
        if name == 'analyze':
            command.add_argument('--offline', action='store_true', help='analyze local data including saved YouTube reactions')
            command.add_argument('--refresh', action='store_true', help='recompute analysis and refresh YouTube when online')

    diagnose = sub.add_parser('diagnose', help='explain an error (paste it, or --file)')
    diagnose.add_argument('--file')
    diagnose.add_argument('--platform', default='x')
    diagnose.add_argument('--exit-code', type=int)
    diagnose.add_argument('--config', default='pipeline.json')
    diagnose.add_argument('--no-llm', action='store_true', help='rules only, never call Claude')
    diagnose.add_argument('--wait', type=int, default=90, help='seconds to wait for Claude')

    check = sub.add_parser('check', help='preflight checks')
    check.add_argument('--config', default='pipeline.json')

    sessions = sub.add_parser('sessions', help='how long each platform\'s saved sign-in lasts on this machine')
    sessions.add_argument('--config', default='pipeline.json')
    return parser


def main(argv=None):
    _console_utf8()
    args = build_parser().parse_args(argv)
    handlers = {'up': cmd_up, 'worker': cmd_worker, 'demo': cmd_demo, 'status': cmd_status, 'merge': cmd_merge,
                'diagnose': cmd_diagnose, 'check': cmd_check, 'sessions': cmd_sessions, 'analyze': cmd_analyze}
    try:
        return handlers[args.command](args)
    except (ConfigError, ValueError, OSError) as error:
        print(f'Error: {error}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
