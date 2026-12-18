"""HTTP: the live dashboard (+ SSE stream), the dashboard's control actions, and the worker API.

Security for a local tool: binds to 127.0.0.1 by default; every /api call needs the run's token (the
dashboard page carries it, remote workers are given it); the Host header is checked so a web page cannot
reach the API through DNS rebinding. Expose it to other machines only on a trusted network or a VPN
such as Tailscale (see INTEGRATION_GUIDE.md).
"""

import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import mimetypes
import os
from pathlib import Path
import queue
import socket
import threading
import time
import traceback
from urllib.parse import parse_qs, unquote, urlsplit

from pipeline.config import ConfigError, window_params
from pipeline.desktop import reveal

DASHBOARD_DIR = Path(__file__).resolve().parent / 'dashboard'
MAX_JSON_BODY = 8_000_000
STATIC_TYPES = {'.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
                '.html': 'text/html; charset=utf-8', '.svg': 'image/svg+xml', '.json': 'application/json',
                '.png': 'image/png', '.ico': 'image/x-icon', '.woff2': 'font/woff2'}


def split_list(value):
    """A list of names from a JSON list or from text (one per line or comma-separated); empty ones dropped."""
    if isinstance(value, str):
        value = value.replace('\n', ',').split(',')
    if not isinstance(value, list):
        return []
    return [item.strip() for item in value if isinstance(item, str) and item.strip()]


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    # On Windows SO_REUSEADDR lets a second process bind the same port, so a second pipeline would silently
    # share it; without it the second bind fails loudly, and a restart can still bind straight away.
    # On Linux/macOS SO_REUSEADDR is needed to rebind right after a restart and never allows two listeners.
    allow_reuse_address = os.name != 'nt'


class DashboardServer:
    def __init__(self, cp, host='127.0.0.1', port=8765, allowed_hosts=None):
        self.cp = cp
        self.host = host
        self.port = port
        self.allowed_hosts = {'localhost', '127.0.0.1', '::1', socket.gethostname().lower(), host.lower(),
                              *(name.lower() for name in (allowed_hosts or []))}
        handler = self._make_handler()
        try:
            self.httpd = _Server((host, port), handler)
        except OSError as error:
            raise OSError(f'Cannot listen on {host}:{port} ({error.strerror or error}). Is another pipeline already '
                          f'running? Use --port to pick another port.') from None
        self.thread = None

    @property
    def url(self):
        host = '127.0.0.1' if self.host in ('0.0.0.0', '::', '') else self.host
        return f'http://{host}:{self.port}/'

    def start(self):
        self.thread = threading.Thread(target=self.httpd.serve_forever, kwargs={'poll_interval': 0.5},
                                       name='http', daemon=True)
        self.thread.start()

    def stop(self):
        self.httpd.shutdown()
        self.httpd.server_close()

    def _make_handler(self):
        outer = self
        cp = self.cp

        class Handler(BaseHTTPRequestHandler):
            server_version = 'WebScrapingPipeline/1.0'
            protocol_version = 'HTTP/1.0'

            def log_message(self, format, *args):  # noqa: A002 - signature of the base class
                return

            # -------------------------------------------------------- helpers

            def _host_ok(self):
                host = (self.headers.get('Host') or '').strip().lower()
                if host.startswith('['):
                    name = host[1:].split(']', 1)[0]
                else:
                    name = host.rsplit(':', 1)[0] if host.count(':') == 1 else host
                if not name or name in outer.allowed_hosts:
                    return True
                if os.environ.get('K_SERVICE') and name.endswith('.run.app'):
                    return True      # Cloud Run's own address (access is already checked by Google's IAM)
                try:
                    ipaddress.ip_address(name)
                    return True      # direct IP access (LAN / VPN) is fine; foreign domain names are not
                except ValueError:
                    return False

            def _token(self, query):
                auth = self.headers.get('Authorization') or ''
                if auth.startswith('Bearer '):
                    return auth[7:].strip()
                return self.headers.get('X-Pipeline-Token') or (query.get('token') or [''])[0]

            def _authorized(self, query):
                return hmac.compare_digest(self._token(query).encode(), cp.token.encode())

            def _send(self, status, body, content_type='application/json; charset=utf-8', headers=None):
                data = body if isinstance(body, bytes) else (
                    json.dumps(body, ensure_ascii=False, default=str).encode('utf-8') if not isinstance(body, str)
                    else body.encode('utf-8'))
                self.send_response(status)
                self.send_header('Content-Type', content_type)
                self.send_header('Content-Length', str(len(data)))
                self.send_header('Cache-Control', 'no-store')
                self.send_header('X-Content-Type-Options', 'nosniff')
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    pass

            def _json_body(self):
                length = int(self.headers.get('Content-Length') or 0)
                if length > MAX_JSON_BODY:
                    raise ValueError('request body too large')
                raw = self.rfile.read(length) if length else b''
                return json.loads(raw.decode('utf-8')) if raw else {}

            def _guard(self, query, need_token=True):
                if not self._host_ok():
                    self._send(403, {'error': 'unexpected Host header'})
                    return False
                if need_token and not self._authorized(query):
                    self._send(401, {'error': 'missing or wrong token'})
                    return False
                return True

            def _fail(self, error):
                cp.log.emit(f'HTTP handler error on {self.command} {urlsplit(self.path).path}: {type(error).__name__}: {error}',
                            component='server', level='error', data={'traceback': traceback.format_exc()[-3000:]})
                try:
                    self._send(500, {'error': f'{type(error).__name__}: {error}'})
                except OSError:
                    pass

            # -------------------------------------------------------- GET

            def do_GET(self):
                parts = urlsplit(self.path)
                path, query = parts.path, parse_qs(parts.query)
                try:
                    if path in ('/', '/index.html'):
                        if not self._guard(query, need_token=False):
                            return
                        html = (DASHBOARD_DIR / 'index.html').read_text(encoding='utf-8')
                        html = html.replace('__PIPELINE_TOKEN__', cp.token).replace('__RUN_ID__', cp.run_id)
                        return self._send(200, html, 'text/html; charset=utf-8')
                    if path.startswith('/static/'):
                        if not self._guard(query, need_token=False):
                            return
                        name = unquote(path[len('/static/'):])
                        file = (DASHBOARD_DIR / name).resolve()
                        if DASHBOARD_DIR not in file.parents or not file.is_file():
                            return self._send(404, {'error': 'not found'})
                        # Fixed types: the Windows registry often maps .js to text/plain, which nosniff would block.
                        kind = STATIC_TYPES.get(file.suffix.lower()) or mimetypes.guess_type(file.name)[0] or 'application/octet-stream'
                        return self._send(200, file.read_bytes(), kind)
                    if path == '/api/health':
                        return self._send(200, {'ok': True, 'run_id': cp.run_id, 'status': cp.state['status']})
                    if not self._guard(query):
                        return
                    if path == '/api/state':
                        return self._send(200, cp.snapshot())
                    if path == '/api/stream':
                        return self._stream()
                    if path == '/api/logs':
                        events = cp.log.recent(int((query.get('limit') or ['500'])[0]),
                                               platform=(query.get('platform') or [None])[0],
                                               task_id=(query.get('task_id') or [None])[0],
                                               min_level=(query.get('level') or [None])[0])
                        return self._send(200, events)
                    if path.startswith('/api/tasks/') and path.endswith('/log'):
                        lines = cp.task_log(path.split('/')[3])
                        if lines is None:
                            return self._send(404, {'error': 'unknown task'})
                        return self._send(200, '\n'.join(lines), 'text/plain; charset=utf-8')
                    if path == '/api/download/topic':
                        return self._download_topic((query.get('topic') or [''])[0], (query.get('kind') or ['comments'])[0])
                    if path.startswith('/api/download/'):
                        return self._download(path.rsplit('/', 1)[-1])
                    return self._send(404, {'error': 'not found'})
                except Exception as error:
                    return self._fail(error)

            def _download_topic(self, topic, kind):
                """One topic's own CSV (its subtopics' rows included): topics/<slug>/<kind>.csv."""
                owner = cp.owner_topic(topic)
                if owner is None or kind not in ('comments', 'posts'):
                    return self._send(404, {'error': 'unknown topic'})
                file = cp.topic_folder(owner) / f'{kind}.csv'
                if not file.is_file():
                    return self._send(404, {'error': f'"{owner}" has no {kind}.csv yet (it is written by the next merge)'})
                return self._send_file(file, f'{file.parent.name}_{file.name}')

            def _download(self, kind):
                outputs = cp.outputs()
                target = {'report': str(cp.run_dir / 'report.md')}.get(kind) or outputs.get(kind)
                if not target or not Path(target).is_file():
                    return self._send(404, {'error': f'{kind} is not available yet'})
                file = Path(target)
                return self._send_file(file, f'{cp.run_id}_{file.name}')

            def _send_file(self, file, name):
                self.send_response(200)
                self.send_header('Content-Type', 'text/csv; charset=utf-8' if file.suffix == '.csv' else
                                 'application/octet-stream')
                self.send_header('Content-Disposition', f'attachment; filename="{name}"')
                self.send_header('Content-Length', str(file.stat().st_size))
                self.end_headers()
                with open(file, 'rb') as handle:
                    while chunk := handle.read(1 << 20):
                        self.wfile.write(chunk)

            def _event(self, name, data):
                payload = json.dumps(data, ensure_ascii=False, default=str)
                self.wfile.write(f'event: {name}\ndata: {payload}\n\n'.encode('utf-8'))
                self.wfile.flush()

            def _stream(self):
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream; charset=utf-8')
                self.send_header('Cache-Control', 'no-store')
                self.send_header('X-Accel-Buffering', 'no')
                self.end_headers()
                subscriber = cp.log.subscribe()
                cp.dashboard_opened()
                try:
                    self.wfile.write(b'retry: 2000\n\n')
                    self._event('snapshot', cp.snapshot())
                    self._event('history', cp.log.recent(600))
                    last_snapshot = last_ping = time.time()
                    while not cp.stopping.is_set():
                        batch = []
                        try:
                            batch.append(subscriber.get(timeout=0.25))
                            while len(batch) < 300:
                                batch.append(subscriber.get_nowait())
                        except queue.Empty:
                            pass
                        if batch:
                            self._event('events', batch)
                        now = time.time()
                        if now - last_snapshot >= 1.0:
                            self._event('snapshot', cp.snapshot())
                            last_snapshot = now
                        if now - last_ping >= 10:
                            self.wfile.write(b': ping\n\n')
                            self.wfile.flush()
                            last_ping = now
                    self._event('bye', {'reason': 'control plane shutting down'})
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                    pass
                finally:
                    cp.log.unsubscribe(subscriber)
                    cp.dashboard_closed()

            # -------------------------------------------------------- POST / PUT

            def do_POST(self):
                parts = urlsplit(self.path)
                path, query = parts.path, parse_qs(parts.query)
                if not self._guard(query):
                    return
                try:
                    body = self._json_body()
                except (ValueError, UnicodeDecodeError) as error:
                    return self._send(400, {'error': f'bad JSON: {error}'})
                try:
                    if path == '/api/worker/claim':
                        return self._send(200, cp.worker_claim(body))
                    if path == '/api/worker/heartbeat':
                        return self._send(200, cp.worker_heartbeat(body))
                    if path == '/api/worker/complete':
                        return self._send(200, cp.worker_complete(body))
                    if path.startswith('/api/control/'):
                        action = path.rsplit('/', 1)[-1]
                        if action == 'open_folder':
                            return self._open_folder(body)
                        allowed = {'pause', 'resume', 'restart', 'retry_task', 'stop_task', 'retry_failed', 'ack',
                                   'add_topics', 'add_keywords', 'reorder_topics', 'merge', 'stop_run',
                                   'finish_topic', 'remove_topic', 'start_queue', 'hold_topic', 'resume_topic'}
                        if action not in allowed:
                            return self._send(404, {'error': f'unknown action {action}'})
                        arguments = {key: body[key] for key in ('platform', 'task_id', 'incident_id', 'topics') if key in body}
                        keywords = split_list(body.get('keywords'))
                        if action in ('add_keywords', 'finish_topic', 'remove_topic', 'resume_topic'):
                            if not isinstance(body.get('topic'), str) or not body['topic'].strip():
                                return self._send(400, {'error': 'topic is required'})
                            arguments['topic'] = body['topic'].strip()
                        if action == 'add_keywords':
                            if not isinstance(body.get('topic'), str) or not body['topic'].strip():
                                return self._send(400, {'error': 'topic is required'})
                            if not keywords:
                                return self._send(400, {'error': 'keywords must be a non-empty list'})
                            arguments['topic'] = body['topic'].strip()
                        if keywords and action in ('add_topics', 'add_keywords'):
                            arguments['keywords'] = keywords[:200]
                        if action == 'reorder_topics':
                            order = body.get('order')
                            if not isinstance(order, list) or not all(isinstance(t, str) for t in order):
                                return self._send(400, {'error': 'order must be a list of topics'})
                            arguments['order'] = order[:500]
                        if 'platform' in arguments and arguments['platform'] not in cp.manifests:
                            return self._send(400, {'error': 'unknown platform'})
                        if 'task_id' in arguments and arguments['task_id'] not in cp.tasks:
                            return self._send(400, {'error': 'unknown task'})
                        if action == 'add_topics':
                            topics = arguments.get('topics')
                            if keywords and len(split_list(topics)) != 1:
                                return self._send(400, {'error': 'keywords can be added to one topic at a time'})
                            if isinstance(topics, str):
                                topics = [part.strip() for part in topics.replace('\n', ',').split(',')]
                            if not isinstance(topics, list) or not any(isinstance(t, str) and t.strip() for t in topics):
                                return self._send(400, {'error': 'topics must be a non-empty list'})
                            arguments['topics'] = [t.strip() for t in topics if isinstance(t, str) and t.strip()][:200]
                        if action in ('add_topics', 'add_keywords'):
                            date_from = str(body.get('date_from') or '').strip()
                            date_to = str(body.get('date_to') or '').strip()
                            if date_from or date_to:
                                # Dates for these topics only (IST days); the run's own `days` fills a missing start.
                                days = next((m['params'].get('days') for m in cp.manifests.values()
                                             if m.get('params', {}).get('days') not in (None, '')), 2)
                                try:
                                    arguments['dates'] = window_params({'from': date_from, 'to': date_to, 'days': days})[0]
                                except ConfigError as error:
                                    return self._send(400, {'error': str(error).removeprefix('window: ')})
                        return self._send(200, cp.action(action, **arguments))
                    return self._send(404, {'error': 'not found'})
                except KeyError as error:
                    return self._send(400, {'error': f'missing or unknown {error}'})
                except Exception as error:
                    return self._fail(error)

            def _open_folder(self, body):
                """Explorer on the unified comments file (selected), or on a topic's folder ({"topic": ...}), in
                front of the browser. The path is always returned, so the dashboard can show where it is."""
                client = self.client_address[0]
                if client not in ('127.0.0.1', '::1'):
                    return self._send(403, {'error': 'only from this computer'})
                topic = body.get('topic')
                if topic is not None and not isinstance(topic, str):
                    return self._send(400, {'error': 'topic must be text'})
                target = cp.folder_to_show(topic)
                if target is None:
                    return self._send(400, {'error': 'unknown topic'})
                shown = reveal(target)
                where = f'{target.parent} (with {target.name} selected)' if target.is_file() else str(target)
                return self._send(200, {'ok': shown, 'path': str(target),
                                        'message': f'Opened in Explorer: {where}' if shown else None})

            def do_PUT(self):
                parts = urlsplit(self.path)
                path, query = parts.path, parse_qs(parts.query)
                if not self._guard(query):
                    return
                try:
                    if path != '/api/worker/upload':
                        return self._send(404, {'error': 'not found'})
                    length = int(self.headers.get('Content-Length') or 0)
                    flat = {key: values[0] for key, values in query.items()}
                    status, body = cp.worker_upload(flat, self.rfile, length)
                    return self._send(status, body)
                except Exception as error:
                    return self._fail(error)

        return Handler
