"""Small helpers shared by every part of the pipeline: time, files, redaction, processes."""

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import threading
import time

IS_WINDOWS = os.name == 'nt'


# ---------------------------------------------------------------- time

def utc_now_iso(ts=None):
    moment = datetime.fromtimestamp(ts if ts is not None else time.time(), timezone.utc)
    return moment.strftime('%Y-%m-%dT%H:%M:%S.') + f'{moment.microsecond // 1000:03d}Z'


def iso_to_ts(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace('Z', '+00:00')).timestamp()
    except ValueError:
        return None


def human_duration(seconds):
    if seconds is None:
        return '-'
    seconds = int(max(0, seconds))
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f'{hours}h {minutes:02d}m'
    if minutes:
        return f'{minutes}m {secs:02d}s'
    return f'{secs}s'


# ---------------------------------------------------------------- names and paths

_FORBIDDEN = re.compile(r'[<>:"/\\|?*\x00-\x1f#%&{}$!\'@+`=]')


def topic_slug(topic, max_length=60):
    """A folder-safe, collision-free name for a topic in any script (Windows rules applied)."""
    text = _FORBIDDEN.sub(' ', topic.strip())
    text = re.sub(r'\s+', '-', text).strip('-. ').lower() or 'topic'
    text = text[:max_length].rstrip('-. ')
    if re.match(r'^(con|prn|aux|nul|com[1-9]|lpt[1-9])$', text):
        text = '_' + text
    digest = hashlib.sha1(topic.strip().encode('utf-8')).hexdigest()[:6]
    return f'{text}-{digest}'


def atomic_write_bytes(path, data, attempts=8):
    """Write via a temp file + replace. Windows refuses the replace while another program (Excel,
    OneDrive, antivirus) has the target open, so retry with backoff and only then write in place."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f'.{path.name}.{os.getpid()}.{threading.get_ident()}.tmp')
    temp.write_bytes(data)
    for attempt in range(attempts):
        try:
            os.replace(temp, path)
            return True
        except PermissionError:
            time.sleep(0.05 * (2 ** attempt))
    try:
        path.write_bytes(data)
        return False
    finally:
        try:
            temp.unlink()
        except OSError:
            pass


def atomic_write_json(path, value):
    return atomic_write_bytes(path, json.dumps(value, indent=1, ensure_ascii=False, default=str).encode('utf-8'))


def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8-sig'))
    except FileNotFoundError:
        return default


def free_disk_gb(path):
    try:
        probe = Path(path)
        while not probe.exists() and probe.parent != probe:
            probe = probe.parent
        return shutil.disk_usage(probe).free / 1e9
    except OSError:
        return None


# ---------------------------------------------------------------- configuration text

_ENV_REF = re.compile(r'\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}')


def expand_env(text, env):
    """Expand ${VAR} and ${VAR:-default} using env (a dict)."""
    if not isinstance(text, str):
        return text
    return _ENV_REF.sub(lambda m: env.get(m.group(1)) or (m.group(2) if m.group(2) is not None else ''), text)


def load_dotenv(path):
    """KEY=VALUE lines (no interpolation). Values are secrets: never log them."""
    values = {}
    try:
        lines = Path(path).read_text(encoding='utf-8-sig').splitlines()
    except FileNotFoundError:
        return values
    for line in lines:
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        key, value = line.split('=', 1)
        key = key.strip().removeprefix('export ').strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in '"\'':
            value = value[1:-1]
        if re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', key):
            values[key] = value
    return values


class SafeFormat(dict):
    """str.format_map helper that leaves unknown {placeholders} visible instead of raising."""

    def __missing__(self, key):
        return '{' + key + '}'


# ---------------------------------------------------------------- redaction

_SECRET = re.compile(
    r'(?i)\b(authorization|cookie|set-cookie|auth_token|ct0|csrf(?:token)?|password|passwd|pwd|token|'
    r'api[_-]?key|secret|sessionid|access[_-]?token|refresh[_-]?token|[a-z]+_password)'
    r'(["\']?\s*[:=]\s*)("[^"]*"|\'[^\']*\'|[^\s,;}&]+)')
_BEARER = re.compile(r'(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}')
_API_KEY = re.compile(r'\bsk-ant-[A-Za-z0-9_\-]{8,}')
_EMAIL = re.compile(r'\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b', re.I)
_USER_PATH = re.compile(r'(?i)([a-z]:[\\/]+users[\\/]+)([^\\/:*?"<>|\r\n]+)')


def redact(text, hide_user_paths=False):
    """Remove credentials and emails; optionally anonymise C:\\Users\\<name> (for text sent off-machine)."""
    if not isinstance(text, str):
        return text
    text = _API_KEY.sub('[redacted-key]', text)
    text = _BEARER.sub('Bearer [redacted]', text)
    text = _SECRET.sub(lambda m: f'{m.group(1)}{m.group(2)}[redacted]', text)
    text = _EMAIL.sub('[email]', text)
    if hide_user_paths:
        text = _USER_PATH.sub(lambda m: m.group(1) + '<user>', text)
    return text


def redact_obj(value, hide_user_paths=False):
    if isinstance(value, str):
        return redact(value, hide_user_paths)
    if isinstance(value, dict):
        return {key: redact_obj(item, hide_user_paths) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_obj(item, hide_user_paths) for item in value]
    return value


# ---------------------------------------------------------------- processes

def pid_alive(pid):
    if not pid:
        return False
    if IS_WINDOWS:
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel32.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        handle = kernel32.OpenProcess(0x1000, False, int(pid))  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(int(pid), 0)
        return True
    except OSError:
        return False


def kill_tree(pid, timeout=10):
    """Kill a process and every child (Playwright driver, Chrome). Returns True if it is gone."""
    if not pid_alive(pid):
        return True
    if IS_WINDOWS:
        subprocess.run(['taskkill', '/PID', str(pid), '/T', '/F'], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=timeout, check=False)
    else:
        try:
            os.killpg(os.getpgid(pid), signal.SIGKILL)
        except (OSError, ProcessLookupError):
            pass
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not pid_alive(pid):
            return True
        time.sleep(0.2)
    return not pid_alive(pid)


class ProcessJob:
    """Windows job object around one agent: every process it starts (Playwright driver, Chrome) is in the
    job, so a stop or a worker crash kills the whole tree. Leftover Chrome would otherwise keep the profile
    locked and break the retry. No-op elsewhere (process groups do the same job there)."""

    def __init__(self):
        self.handle = None
        self._kernel32 = None
        if not IS_WINDOWS:
            return
        try:
            import ctypes
            from ctypes import wintypes

            class BasicLimits(ctypes.Structure):
                _fields_ = [('PerProcessUserTimeLimit', ctypes.c_int64), ('PerJobUserTimeLimit', ctypes.c_int64),
                            ('LimitFlags', wintypes.DWORD), ('MinimumWorkingSetSize', ctypes.c_size_t),
                            ('MaximumWorkingSetSize', ctypes.c_size_t), ('ActiveProcessLimit', wintypes.DWORD),
                            ('Affinity', ctypes.c_size_t), ('PriorityClass', wintypes.DWORD),
                            ('SchedulingClass', wintypes.DWORD)]

            class IoCounters(ctypes.Structure):
                _fields_ = [(name, ctypes.c_uint64) for name in (
                    'ReadOperationCount', 'WriteOperationCount', 'OtherOperationCount',
                    'ReadTransferCount', 'WriteTransferCount', 'OtherTransferCount')]

            class ExtendedLimits(ctypes.Structure):
                _fields_ = [('BasicLimitInformation', BasicLimits), ('IoInfo', IoCounters),
                            ('ProcessMemoryLimit', ctypes.c_size_t), ('JobMemoryLimit', ctypes.c_size_t),
                            ('PeakProcessMemoryUsed', ctypes.c_size_t), ('PeakJobMemoryUsed', ctypes.c_size_t)]

            kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
            kernel32.CreateJobObjectW.restype = wintypes.HANDLE
            kernel32.CreateJobObjectW.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
            kernel32.SetInformationJobObject.argtypes = (wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD)
            kernel32.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
            kernel32.TerminateJobObject.argtypes = (wintypes.HANDLE, wintypes.UINT)
            kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
            handle = kernel32.CreateJobObjectW(None, None)
            if not handle:
                return
            info = ExtendedLimits()
            info.BasicLimitInformation.LimitFlags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            if not kernel32.SetInformationJobObject(handle, 9, ctypes.byref(info), ctypes.sizeof(info)):
                kernel32.CloseHandle(handle)
                return
            self.handle, self._kernel32 = handle, kernel32
        except (OSError, AttributeError, ValueError):
            self.handle = None

    def assign(self, proc):
        if not self.handle:
            return False
        try:
            return bool(self._kernel32.AssignProcessToJobObject(self.handle, int(proc._handle)))
        except (OSError, AttributeError, ValueError):
            return False

    def terminate(self):
        if self.handle:
            try:
                self._kernel32.TerminateJobObject(self.handle, 1)
            except OSError:
                pass

    def close(self):
        if self.handle:
            try:
                self._kernel32.CloseHandle(self.handle)
            except OSError:
                pass
            self.handle = None


def popen_group_kwargs():
    """Start children in their own group so a stop request can target the whole tree."""
    if IS_WINDOWS:
        return {'creationflags': subprocess.CREATE_NEW_PROCESS_GROUP}
    return {'start_new_session': True}


def request_graceful_stop(proc):
    """Ctrl+Break on Windows / SIGINT elsewhere; the agent may ignore it, then kill_tree follows."""
    try:
        if IS_WINDOWS:
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            os.killpg(os.getpgid(proc.pid), signal.SIGINT)
    except (OSError, ValueError, ProcessLookupError):
        pass


def tcp_probe(host_port, timeout=3.0):
    host, _, port = host_port.rpartition(':')
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def hostname():
    try:
        return socket.gethostname()
    except OSError:
        return 'localhost'
