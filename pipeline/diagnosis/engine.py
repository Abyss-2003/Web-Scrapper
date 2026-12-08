"""Turn an error (exit code, traceback, last output lines) into a diagnosis: what happened, why, how to
fix it, and which automatic action the healer should take.

Order: known-error rules (instant, offline) -> Claude for anything unrecognised (optional, cached per
error fingerprint, redacted before it leaves the machine) -> a generic fallback that still points at
the failing line of code.
"""

from concurrent.futures import ThreadPoolExecutor
import copy
import hashlib
from pathlib import Path
import re
import threading

from pipeline.diagnosis.rules import RULES
from pipeline.util import SafeFormat, atomic_write_json, read_json

_FRAME = re.compile(r'File "(?P<file>[^"]+)", line (?P<line>\d+), in (?P<func>[^\n]+)')
_EXC_LINE = re.compile(r'^(?P<type>[A-Za-z_][\w.]*(Error|Exception|Exit|Interrupt|Warning|Stopped|Detected|Stalled|Limited|Loaded|Failure)\b)(:\s*(?P<msg>.*))?$')
_LIB_PATH = re.compile(r'(?i)(site-packages|[\\/]lib[\\/]python\d|[\\/]Python\d+[\\/]lib[\\/]|<frozen|playwright[\\/]_impl|'
                       r'[\\/]asyncio[\\/]|[\\/]threading\.py|[\\/]subprocess\.py|[\\/]greenlet)')
SEVERITY_UP = {'info': 'warning', 'warning': 'error', 'error': 'critical', 'critical': 'critical'}


def parse_traceback(text):
    """Frames, the deepest frame in the collector's own code, and the final exception text."""
    if not text:
        return {'frames': [], 'app_frame': None, 'exception': None, 'exception_type': None}
    frames = [{'file': m.group('file'), 'line': int(m.group('line')), 'func': m.group('func').strip()}
              for m in _FRAME.finditer(text)]
    app_frames = [frame for frame in frames if not _LIB_PATH.search(frame['file'])]
    exception, exception_type = None, None
    lines = text.rstrip().splitlines()
    for index in range(len(lines) - 1, -1, -1):
        match = _EXC_LINE.match(lines[index].strip())
        if match and not lines[index].startswith((' ', '\t')):
            exception_type = match.group('type').rsplit('.', 1)[-1]
            # Playwright appends a multi-line "Call log:"; keep the message and the first log lines.
            exception = '\n'.join(line.rstrip() for line in lines[index:index + 6])
            break
    return {'frames': frames, 'app_frame': (app_frames or frames or [None])[-1], 'exception': exception,
            'exception_type': exception_type}


def _frame_text(frame, cwd=None):
    if not frame:
        return 'the line shown in the traceback'
    file = frame['file']
    if cwd:
        try:
            file = str(Path(file).resolve().relative_to(Path(cwd).resolve()))
        except (ValueError, OSError):
            pass
    return f'{file}:{frame["line"]} (in {frame["func"]})'


def _windows_status(code):
    if code is None or not isinstance(code, int):
        return ''
    if code < 0:
        code &= 0xFFFFFFFF
    return f' (0x{code:08X})' if code > 0xFFFF else ''


def build_context(*, platform, platform_name=None, topic=None, task_id=None, attempt=None, max_attempts=None,
                  exit_code=None, marker=None, tail=None, traceback_text=None, error_lines=None, manifest=None,
                  stage=None, output_dir=None, log_path=None, repeat_count=1, rule_tail=None):
    """Everything a rule or Claude needs to explain one failure.

    Rules look at the primary text first (worker marker, final exception, error lines, exit code), then at
    rule_tail: recent output lines the manifest did not recognise as normal progress."""
    manifest = manifest or {}
    parsed = parse_traceback(traceback_text or '')
    tail = [line for line in (tail or []) if line.strip()][-120:]
    rule_tail = [line for line in (rule_tail if rule_tail is not None else tail) if line.strip()][-40:]
    error_lines = [line for line in (error_lines or []) if line.strip()][-8:]
    exit_line = f'exit code {exit_code}{_windows_status(exit_code)}' if exit_code is not None else ''
    primary = '\n'.join(part for part in (marker, parsed['exception'], *error_lines, exit_line) if part)
    full = '\n'.join(part for part in (primary, traceback_text or '', *rule_tail) if part)
    command = manifest.get('command') or ['python']
    return {
        'platform': platform, 'platform_name': platform_name or manifest.get('display_name') or platform,
        'topic': topic or '', 'task_id': task_id or '', 'attempt': attempt, 'max_attempts': max_attempts,
        'exit_code': exit_code, 'marker': marker, 'stage': stage, 'repeat_count': repeat_count,
        'primary_text': primary, 'full_text': full, 'traceback': traceback_text or '', 'tail': tail[-60:],
        'exception': (parsed['exception'] or (error_lines[-1] if error_lines else marker) or exit_line or '').split('\n')[0],
        'exception_type': parsed['exception_type'], 'frame': _frame_text(parsed['app_frame'], manifest.get('cwd')),
        'frame_file': (parsed['app_frame'] or {}).get('file', '?'), 'frame_line': (parsed['app_frame'] or {}).get('line', '?'),
        'manifest': manifest.get('_path', f'agents/{platform}/agent.json'), 'cwd': manifest.get('cwd', '.'),
        'python': command[0], 'login_help': manifest.get('login_help', 'sign in once in the collector profile'),
        'output_dir': output_dir or '', 'log_path': log_path or '',
    }


def fingerprint(context):
    """Same error, same fingerprint: numbers, paths, URLs, ids and quoted values are normalised away."""
    basis = context.get('exception_type') or ''
    text = (context.get('marker') or context.get('exception') or context.get('primary_text') or '')[:300].lower()
    text = re.sub(r'https?://\S+', '<url>', text)
    text = re.sub(r'([a-z]:)?[\\/][^\s\'"]+', '<path>', text)
    text = re.sub(r'"[^"]*"|\'[^\']*\'', '<q>', text)
    text = re.sub(r'0x[0-9a-f]+|\d+', '#', text)
    frame = context.get('frame', '')
    frame = re.sub(r':\d+', '', frame)
    raw = f'{context.get("platform")}|{basis}|{text}|{frame}'
    return hashlib.sha1(raw.encode('utf-8')).hexdigest()[:12]


class Diagnoser:
    def __init__(self, rules=None, llm=None, cache_path=None, log=None):
        self.rules = rules or RULES
        self.llm = llm
        self.log = log
        self.cache_path = Path(cache_path) if cache_path else None
        self._cache = (read_json(self.cache_path, {}) if self.cache_path else {}) or {}
        self._lock = threading.Lock()
        self._pending = set()
        self._pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix='diagnosis')

    # ------------------------------------------------------------ rules

    def _from_rule(self, rule, found, context):
        values = SafeFormat({key: value for key, value in context.items() if isinstance(value, (str, int, float))})
        values.update({key: value for key, value in found.groupdict().items() if value is not None})
        if 'path' in values:
            values['path_name'] = Path(str(values['path'])).name
        values['selector_hint'] = f' {values["selector"]}' if values.get('selector') else ''
        values.setdefault('repeat_count', context.get('repeat_count', 1))
        diagnosis = {
            'source': 'rules', 'rule_id': rule.id, 'title': rule.title.format_map(values), 'category': rule.category,
            'severity': rule.severity, 'explanation': rule.explanation.format_map(values),
            'fix': [step.format_map(values) for step in rule.fix], 'action': rule.action,
            'transient': rule.transient, 'needs_human': rule.needs_human, 'retry_delay': rule.retry_delay,
            'cooldown_minutes': rule.cooldown_minutes, 'counts_as_failure': rule.counts_as_failure,
            'confidence': rule.confidence, 'escalated': False, 'evidence': found.group(0)[:300],
        }
        if rule.escalate_after and context.get('repeat_count', 1) >= rule.escalate_after:
            diagnosis['escalated'] = True
            diagnosis['severity'] = SEVERITY_UP[rule.severity]
            if rule.escalation:
                diagnosis['explanation'] += ' ' + rule.escalation.format_map(values)
            if rule.escalated_action:
                diagnosis['action'] = rule.escalated_action
                diagnosis['needs_human'] = rule.escalated_action == 'pause_platform'
                if rule.escalated_action == 'cooldown_platform':
                    diagnosis['cooldown_minutes'] = rule.cooldown_minutes or 15
        return diagnosis

    def match_rules(self, context):
        platform = context.get('platform')
        for text in (context['primary_text'], context['full_text']):
            if not text:
                continue
            for rule in self.rules:
                found = rule.match(text, platform)
                if found:
                    return self._from_rule(rule, found, context)
        return None

    def _fallback(self, context):
        exception = context.get('exception') or 'no error message was captured'
        return {
            'source': 'heuristic', 'rule_id': None, 'title': f'Unrecognised error: {exception[:90]}',
            'category': 'unknown', 'severity': 'error',
            'explanation': f'No known error pattern matched. The last error was "{exception[:300]}" at {context["frame"]}.',
            'fix': [f'Read the traceback below and the task log ({context.get("log_path") or "logs/agents"}).',
                    f'The failing line in the collector is {context["frame"]}.',
                    'Once understood, add a Rule to pipeline/diagnosis/rules.py so the pipeline recognises it next time.'],
            'action': 'retry', 'transient': True, 'needs_human': False, 'retry_delay': None, 'cooldown_minutes': None,
            'counts_as_failure': True, 'confidence': 0.3, 'escalated': False, 'evidence': exception[:300],
        }

    # ------------------------------------------------------------ public

    def diagnose(self, context, on_update=None):
        """A diagnosis now; for unrecognised errors Claude may refine it later via on_update(diagnosis)."""
        fp = fingerprint(context)
        diagnosis = self.match_rules(context)
        if diagnosis is None:
            cached = self._cache.get(fp)
            if cached:
                diagnosis = copy.deepcopy(cached)
                diagnosis['llm_status'] = 'cached'
            else:
                diagnosis = self._fallback(context)
                diagnosis['llm_status'] = self._maybe_ask_llm(fp, context, diagnosis, on_update)
        diagnosis.update(fingerprint=fp, exception=context.get('exception'), frame=context.get('frame'),
                         traceback=context.get('traceback', '')[-6000:], platform=context.get('platform'),
                         repeat_count=context.get('repeat_count', 1))
        return diagnosis

    def _maybe_ask_llm(self, fp, context, base, on_update):
        if not self.llm:
            return 'disabled'
        available, reason = self.llm.available()
        if not available:
            return f'unavailable: {reason}'
        with self._lock:
            if fp in self._pending:
                return 'pending'
            self._pending.add(fp)
        self._pool.submit(self._ask_llm, fp, context, base, on_update)
        return 'pending'

    def _ask_llm(self, fp, context, base, on_update):
        try:
            result = self.llm.diagnose(context)
        except Exception as error:  # the diagnosis path must never take the pipeline down
            result = None
            if self.log:
                self.log.emit(f'Claude diagnosis failed: {type(error).__name__}: {error}', component='diagnosis',
                              level='warning', platform=context.get('platform'))
        finally:
            with self._lock:
                self._pending.discard(fp)
        if not result:
            if on_update:
                on_update({**base, 'fingerprint': fp, 'llm_status': 'failed'})
            return
        diagnosis = {**base, **result, 'source': 'claude', 'rule_id': None, 'llm_status': 'done', 'fingerprint': fp,
                     'exception': context.get('exception'), 'frame': context.get('frame'),
                     'traceback': context.get('traceback', '')[-6000:], 'platform': context.get('platform')}
        with self._lock:
            self._cache[fp] = {key: value for key, value in diagnosis.items() if key != 'traceback'}
            if self.cache_path:
                try:
                    atomic_write_json(self.cache_path, self._cache)
                except OSError:
                    pass
        if on_update:
            on_update(diagnosis)

    def shutdown(self):
        self._pool.shutdown(wait=False, cancel_futures=True)
