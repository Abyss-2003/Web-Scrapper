"""Load and validate pipeline.json and the per-platform agent manifests (agents/<platform>/agent.json).

Every mistake is reported at startup with the file and key that is wrong, before any browser opens.
"""

import copy
import json
import os
from pathlib import Path
import re

from collectors.common.accounts import ACCOUNTS_ENV, AccountsError, account_env
from collectors.common.window import resolve_window
from pipeline.contract import CONTRACT_VERSION
from pipeline.util import expand_env, load_dotenv

ROOT = Path(__file__).resolve().parent.parent

PIPELINE_DEFAULTS = {
    'run_name': '',
    'topics': [],
    'data_dir': 'data',
    'server': {'host': '127.0.0.1', 'port': 8765, 'token': ''},
    'platforms': {},
    'analysis': {'enabled': True, 'local_seconds': 60, 'youtube_seconds': 900,
                 'classification_seconds': 300, 'classification_comments': 100,
                 'classification_batch_size': 64, 'summary_seconds': 600},
    # The dates collected, for every platform (posts and comments): IST days, both ends inclusive. Without from/to,
    # the last `days` days (0: no date limit). --from / --to / --days on `pipeline up` override these.
    'window': {'from': '', 'to': '', 'days': 2},
    'policies': {
        'max_runtime_minutes': 1440,
        'max_comments': 0,
        'max_relevant_comments': 0,
        'no_new_comments_minutes': 0,
        'lease_seconds': 45,                 # a worker that stays silent this long is considered gone
        'worker_poll_seconds': 2,
        'circuit_breaker': {'failures': 3, 'cooldown_minutes': 10},
        'merge_debounce_seconds': 10,
        'live_merge_seconds': 15,            # while collectors run, fold new rows into unified/ this often (0: off)
        'continuous': False,                 # keep collecting until stopped: a finished topic starts its next pass
        'continuous_pause_seconds': 300,     # rest between passes of one topic
        'min_free_disk_gb': 1.0,
        'internet_probe': {'enabled': True, 'interval_seconds': 15, 'targets': ['1.1.1.1:443', '8.8.8.8:53']},
        'spawn_local_workers': True,
        'exit_when_done': False,
    },
    # Related topics (pipeline/related.py): searches found in the collected data ("dhoni csk" for "dhoni ipl
    # retirement") added to the run by themselves, grouped under the topic they came from.
    'related_topics': {
        'auto_add': True,
        'max_per_topic': 4,          # related topics added for one topic, at most
        'min_records': 150,          # a topic is examined once it has this many merged rows (posts + comments)
        'min_count': 20,             # a candidate must be mentioned in at least this many of them ...
        'min_share': 0.05,           # ... and in this share of the rows that mention the topic's main word
        'check_every_minutes': 10,
        'anchors': {},               # topic -> words every related topic must contain, e.g. {"dhoni ipl retirement": ["dhoni"]}
        'aliases': {},               # word -> other names for it, e.g. {"dhoni": ["ms dhoni", "thala", "mahi"]}
    },
    'diagnosis': {
        'llm': {'enabled': True, 'model': 'claude-opus-5-5', 'effort': 'high', 'max_calls_per_run': 20,
                'timeout_seconds': 90},
    },
}

MANIFEST_DEFAULTS = {
    'display_name': None,
    'color': '#8b9bb4',
    'contract_version': CONTRACT_VERSION,
    'enabled': True,
    'cwd': '.',
    'command': None,
    'output': {'comments': 'comments.csv'},
    'collect_from': {},
    'exit_codes': {'0': 'success'},
    'timeouts': {'stall_seconds': 300, 'max_task_minutes': 720, 'startup_seconds': 180},
    'retry': {'max_attempts': 4, 'backoff_seconds': [20, 60, 180, 600]},
    'progress': {'stages': [{'name': 'collecting', 'weight': 1.0}], 'patterns': []},
    'log_files': [],
    'env': {},
    'column_map': {'comments': {}, 'posts': {}},
    'null_tokens': ['\\N', 'null', 'None', 'NaN'],
    'login_help': 'Sign in once in the collector\'s browser profile, then click Resume.',
    'params': {},
    'continuous_params': {},   # params for --continuous runs (no limits); explicit --param values still win
}

PATTERN_KEYS = {'regex', 'stage', 'done', 'total', 'items', 'add_items', 'status', 'quiet_seconds',
                'quiet_minutes', 'until', 'message', 'level', 'event', 'stream', 'ignore_case'}
STATUS_VALUES = {'running', 'waiting', 'needs_human'}
EXIT_MEANINGS = {'success', 'partial', 'interrupted', 'failed'}


class ConfigError(ValueError):
    pass


def parse_active_hours(text):
    """Active hours like "08:00-23:00" -> (480, 1380): minutes after midnight, local time; the end may be past midnight
    ("22:00-02:00"). None when it is not in that form."""
    match = re.fullmatch(r'\s*(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})\s*', str(text or ''))
    if not match:
        return None
    h1, m1, h2, m2 = (int(part) for part in match.groups())
    if h1 > 23 or h2 > 24 or m1 > 59 or m2 > 59 or (h2 == 24 and m2):
        return None
    start, end = h1 * 60 + m1, h2 * 60 + m2
    return None if start == end else (start, end)


def within_active_hours(text, moment):
    """True when `moment` (a datetime, local time) is inside the "HH:MM-HH:MM" window, or no window is set."""
    window = parse_active_hours(text) if text else None
    if window is None:
        return True
    start, end = window
    minute = moment.hour * 60 + moment.minute
    return start <= minute < end if start < end else minute >= start or minute < end


def deep_merge(base, override):
    result = copy.deepcopy(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def unique_topics(items):
    """Topics with spaces collapsed, blanks dropped and repeats (ignoring case) removed, in their original order."""
    seen, topics = set(), []
    for item in items:
        topic = ' '.join(str(item).split())
        if topic and topic.casefold() not in seen:
            seen.add(topic.casefold())
            topics.append(topic)
    return topics


def load_topics_file(path):
    """Topics from a UTF-8 text file, one per line. Every line is a topic as written: '#NEETPaperLeak' is a
    hashtag topic, not a comment."""
    try:
        lines = Path(path).read_text(encoding='utf-8-sig').splitlines()
    except FileNotFoundError:
        raise ConfigError(f'Topics file {path} not found.') from None
    except UnicodeDecodeError:
        raise ConfigError(f'Topics file {path} is not UTF-8 text. Save it as UTF-8 (Notepad: Save as > Encoding).') from None
    return unique_topics(lines)


def environment(root=ROOT):
    """os.environ plus the repo's .env file (which wins only for keys not set in the real environment), plus
    accounts.json: its credentials win over both, and the session files (auth/<platform>_auth.json) are filled in
    where no *_AUTH_FILE is set. Every collector the pipeline starts gets these. Values are secrets: never log them."""
    env = dict(load_dotenv(Path(root) / '.env'))
    env.update(os.environ)
    path = Path(env.get(ACCOUNTS_ENV) or Path(root) / 'accounts.json')
    try:
        env.update(account_env(path=path, env=env))
    except AccountsError as error:
        raise ConfigError(str(error)) from None
    return env


def window_params(window):
    """pipeline.json's "window" block (with command-line overrides) as collector params: date_from, date_to and days
    (strings; '' means not given). ConfigError for dates the collectors would refuse."""
    window = window or {}
    if not isinstance(window, dict):
        raise ConfigError('"window" must be an object like {"from": "", "to": "", "days": 2}.')
    date_from, date_to = str(window.get('from') or '').strip(), str(window.get('to') or '').strip()
    days = window.get('days', 2)
    days = '' if days is None else str(days).strip()
    try:
        resolved = resolve_window(date_from, date_to, days)
    except ValueError as error:
        raise ConfigError(f'window: {error}') from None
    return {'date_from': date_from, 'date_to': date_to, 'days': days or '2'}, resolved


def _apply_run_timers(config, root):
    env = {**load_dotenv(root / '.env'), **os.environ}
    # Only expose known run settings. Never import unrelated environment data into run state.
    timers = {
        'MAX_RUNTIME_MINUTES': ('policies', 'max_runtime_minutes', 1),
        'MAX_COMMENTS': ('policies', 'max_comments', 0),
        'MAX_RELEVANT_COMMENTS': ('policies', 'max_relevant_comments', 0),
        'NO_NEW_COMMENTS_MINUTES': ('policies', 'no_new_comments_minutes', 0),
        'LIVE_MERGE_SECONDS': ('policies', 'live_merge_seconds', 0),
        'MERGE_DEBOUNCE_SECONDS': ('policies', 'merge_debounce_seconds', 0),
        'CONTINUOUS_PAUSE_SECONDS': ('policies', 'continuous_pause_seconds', 0),
        'RELATED_CHECK_MINUTES': ('related_topics', 'check_every_minutes', 1),
        'VADER_SECONDS': ('analysis', 'local_seconds', 1),
        'YOUTUBE_SECONDS': ('analysis', 'youtube_seconds', 1),
        'GROQ_CLASSIFICATION_SECONDS': ('analysis', 'classification_seconds', 1),
        'GROQ_CLASSIFICATION_COMMENTS': ('analysis', 'classification_comments', 1),
        'GROQ_CLASSIFICATION_BATCH_SIZE': ('analysis', 'classification_batch_size', 1),
        'GROQ_SUMMARY_SECONDS': ('analysis', 'summary_seconds', 1),
    }

    def apply(target, name, key, minimum):
        variable = 'PIPELINE_' + name
        value = env.get(variable, '').strip()
        if not value:
            return
        if not re.fullmatch(r'[0-9]{1,10}', value) or int(value) < minimum:
            raise ConfigError(f'{variable} must be a whole number from {minimum} to 9999999999.')
        target[key] = int(value)

    for name, (section, key, minimum) in timers.items():
        if isinstance(config[section], dict):
            apply(config[section], name, key, minimum)
    if isinstance(config['platforms'], dict):
        for platform, settings in config['platforms'].items():
            if isinstance(settings, dict):
                apply(settings, platform.upper() + '_PASS_PAUSE_MINUTES', 'pass_pause_minutes', 0)


def load_pipeline_config(path=None, overrides=None):
    path = Path(path or ROOT / 'pipeline.json')
    try:
        raw = json.loads(path.read_text(encoding='utf-8-sig'))
    except FileNotFoundError:
        raise ConfigError(f'{path} not found. Copy pipeline.example.json to pipeline.json.') from None
    except json.JSONDecodeError as error:
        raise ConfigError(f'{path} is not valid JSON: line {error.lineno}, column {error.colno}: {error.msg}') from None
    config = deep_merge(PIPELINE_DEFAULTS, raw)
    _apply_run_timers(config, path.parent)
    config = deep_merge(config, overrides or {})
    config['_path'] = str(path)
    config['_root'] = str(path.parent.resolve())
    for key in ('max_runtime_minutes', 'max_comments', 'max_relevant_comments', 'no_new_comments_minutes'):
        minimum = 1 if key == 'max_runtime_minutes' else 0
        limit = config['policies'][key]
        if type(limit) is not int or limit < minimum:
            raise ConfigError(f'policies.{key} must be a whole number of at least {minimum}.')
    analysis = config['analysis']
    if not isinstance(analysis, dict) or type(analysis.get('enabled')) is not bool:
        raise ConfigError('analysis.enabled must be true or false.')
    for name in PIPELINE_DEFAULTS['analysis']:
        if name != 'enabled' and (type(analysis[name]) is not int or analysis[name] < 1):
            raise ConfigError(f'analysis.{name} must be a positive integer.')
    topics = config.get('topics')
    if isinstance(topics, str):
        topics = [topics]
    if not isinstance(topics, list) or any(not isinstance(t, str) or not t.strip() for t in topics):
        raise ConfigError(f'{path}: "topics" must be a list of non-empty strings.')
    seen, unique = set(), []
    for topic in topics:
        key = topic.strip().casefold()
        if key not in seen:
            seen.add(key)
            unique.append(topic.strip())
    config['topics'] = unique
    if not isinstance(config['platforms'], dict) or not config['platforms']:
        raise ConfigError(f'{path}: "platforms" must name at least one platform.')
    for name, platform in config['platforms'].items():
        if not re.fullmatch(r'[a-z0-9_]{1,32}', name):
            raise ConfigError(f'{path}: platform name "{name}" must be lowercase letters, digits or _.')
        if not isinstance(platform, dict):
            raise ConfigError(f'{path}: platforms.{name} must be an object.')
        platform.setdefault('enabled', True)
        platform.setdefault('mode', 'local')
        platform.setdefault('manifest', f'agents/{name}/agent.json')
        platform.setdefault('params', {})
        pause = platform.get('pass_pause_minutes')
        if pause is not None and (not isinstance(pause, (int, float)) or pause < 0):
            raise ConfigError(f'{path}: platforms.{name}.pass_pause_minutes must be a number of minutes (0 or more).')
        hours = platform.get('active_hours')
        if hours not in (None, '') and parse_active_hours(hours) is None:
            raise ConfigError(f'{path}: platforms.{name}.active_hours must look like "08:00-23:00" (24-hour clock, '
                              f'local time), not {hours!r}.')
        if platform['mode'] not in ('local', 'remote'):
            raise ConfigError(f'{path}: platforms.{name}.mode must be "local" or "remote".')
    port = config['server'].get('port')
    if not isinstance(port, int) or not 0 < port < 65536:
        raise ConfigError(f'{path}: server.port must be a TCP port number.')
    return config


def _compile_pattern(pattern, where):
    if not isinstance(pattern, dict) or 'regex' not in pattern:
        raise ConfigError(f'{where}: every progress pattern needs a "regex".')
    unknown = set(pattern) - PATTERN_KEYS
    if unknown:
        raise ConfigError(f'{where}: unknown keys {sorted(unknown)} (allowed: {sorted(PATTERN_KEYS)}).')
    flags = re.IGNORECASE if pattern.get('ignore_case') else 0
    try:
        compiled = re.compile(pattern['regex'], flags)
    except re.error as error:
        raise ConfigError(f'{where}: invalid regex {pattern["regex"]!r}: {error}') from None
    if pattern.get('status') and pattern['status'] not in STATUS_VALUES:
        raise ConfigError(f'{where}: status must be one of {sorted(STATUS_VALUES)}.')
    groups = set(compiled.groupindex)
    for key in ('done', 'total', 'items', 'add_items', 'until'):
        value = pattern.get(key)
        if isinstance(value, str) and value not in groups:
            raise ConfigError(f'{where}: "{key}" names group "{value}" but the regex has groups {sorted(groups)}.')
    result = dict(pattern)
    result['_re'] = compiled
    return result


def load_manifest(path, platform=None, env=None, root=ROOT):
    """A validated manifest. `platform` is the key used in pipeline.json and must match."""
    path = Path(path)
    if not path.is_absolute():
        path = Path(root) / path
    try:
        raw = json.loads(path.read_text(encoding='utf-8-sig'))
    except FileNotFoundError:
        raise ConfigError(f'Agent manifest {path} not found.') from None
    except json.JSONDecodeError as error:
        raise ConfigError(f'{path} is not valid JSON: line {error.lineno}, column {error.colno}: {error.msg}') from None
    manifest = deep_merge(MANIFEST_DEFAULTS, raw)
    where = str(path)
    name = manifest.get('platform') or platform
    if platform and name != platform:
        raise ConfigError(f'{where}: "platform" is "{name}" but pipeline.json calls it "{platform}".')
    if not name:
        raise ConfigError(f'{where}: "platform" is required.')
    manifest['platform'] = name
    manifest['display_name'] = manifest['display_name'] or name.title()
    if manifest['contract_version'] != CONTRACT_VERSION:
        raise ConfigError(f'{where}: contract_version {manifest["contract_version"]} is not supported '
                          f'(this pipeline speaks version {CONTRACT_VERSION}).')
    command = manifest['command']
    if not isinstance(command, list) or not command or any(not isinstance(part, str) for part in command):
        raise ConfigError(f'{where}: "command" must be a list of strings, e.g. ["python", "scraper.py", "--topic", "{{topic}}"].')
    output = manifest['output']
    if not isinstance(output, dict) or 'comments' not in output:
        raise ConfigError(f'{where}: "output" must name at least the comments file, e.g. {{"comments": "comments.csv"}}.')
    for code, meaning in manifest['exit_codes'].items():
        if not re.fullmatch(r'-?\d+', str(code)) or meaning not in EXIT_MEANINGS:
            raise ConfigError(f'{where}: exit_codes maps exit codes to one of {sorted(EXIT_MEANINGS)}.')
    stages = manifest['progress'].get('stages') or [{'name': 'collecting', 'weight': 1.0}]
    total_weight = sum(float(stage.get('weight', 1.0)) for stage in stages) or 1.0
    manifest['progress']['stages'] = [{'name': stage['name'], 'weight': float(stage.get('weight', 1.0)) / total_weight}
                                      for stage in stages]
    manifest['progress']['patterns'] = [
        _compile_pattern(pattern, f'{where}: progress.patterns[{index}]')
        for index, pattern in enumerate(manifest['progress'].get('patterns', []))]
    retry = manifest['retry']
    if not isinstance(retry.get('max_attempts'), int) or retry['max_attempts'] < 1:
        raise ConfigError(f'{where}: retry.max_attempts must be a positive integer.')
    if not retry.get('backoff_seconds'):
        retry['backoff_seconds'] = [30]
    env = env if env is not None else environment(root)
    manifest['cwd'] = str((Path(root) / expand_env(manifest['cwd'], env)).resolve())
    manifest['command'] = [expand_env(part, env) for part in command]
    manifest['env'] = {key: expand_env(str(value), env) for key, value in manifest['env'].items()}
    manifest['log_files'] = [expand_env(item, env) for item in manifest['log_files']]
    manifest['_path'] = where
    return manifest


def load_all_manifests(config, env=None, only_enabled=True):
    env = env if env is not None else environment(config['_root'])
    manifests = {}
    for name, platform in config['platforms'].items():
        if only_enabled and not platform.get('enabled', True):
            continue
        manifest = load_manifest(platform['manifest'], name, env, config['_root'])
        manifest['params'] = {**manifest.get('params', {}), **platform.get('params', {})}
        # pipeline.json may keep a platform light in --continuous runs too (its own continuous_params win)
        manifest['continuous_params'] = {**(manifest.get('continuous_params') or {}),
                                         **(platform.get('continuous_params') or {})}
        manifest['mode'] = platform['mode']
        manifests[name] = manifest
    if not manifests:
        raise ConfigError('No platform is enabled in pipeline.json.')
    return manifests


def public_manifest(manifest):
    """What the dashboard and remote workers may see (no commands, env or paths)."""
    return {key: manifest[key] for key in ('platform', 'display_name', 'color', 'mode', 'login_help')
            if key in manifest} | {'stages': [stage['name'] for stage in manifest['progress']['stages']],
                                   'max_attempts': manifest['retry']['max_attempts']}
