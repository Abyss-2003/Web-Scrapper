"""pipeline_sdk: optional 40-line helper a collector can import to report live progress to the pipeline.

Copy this single file into your collector (no dependencies). When your script runs on its own it does
nothing; when the pipeline runs it, each call prints one line that the worker reads:

    from pipeline_sdk import Reporter
    rep = Reporter()                        # reads PIPELINE_* environment variables
    out_dir = rep.output_dir("output")      # where to write comments.csv (fallback when run standalone)
    rep.stage("posts", total=200)
    rep.progress(done=40, total=200)        # posts found so far
    rep.stage("comments", total=len(posts))
    rep.progress(done=i, items=comments_so_far)   # items = comments written so far (running total)
    rep.waiting(seconds=900, reason="Instagram rate limit")   # announced waits are never treated as hangs
    rep.needs_human("Enter the verification code in the Chrome window")
    rep.error(exc)                          # inside except: sends the traceback for diagnosis
    if rep.should_stop(): ...               # the pipeline asked to stop: save and exit(0)

Protocol (if you write your collector in another language): print a line
    @@PIPELINE {"type": "progress", "done": 3, "total": 10, "items": 120}
to stdout and flush. Types: heartbeat, stage, progress, waiting, needs_human, running, log, error.
"""

import json
import os
import sys
import time
import traceback

PREFIX = '@@PIPELINE '


class Reporter:
    def __init__(self):
        self.enabled = bool(os.environ.get('PIPELINE_TASK_ID'))
        self.topic = os.environ.get('PIPELINE_TOPIC')
        self.platform = os.environ.get('PIPELINE_PLATFORM')
        self.attempt = int(os.environ.get('PIPELINE_ATTEMPT') or 1)
        self.params = json.loads(os.environ.get('PIPELINE_PARAMS') or '{}')
        self._stop_file = os.environ.get('PIPELINE_STOP_FILE')
        self._last_beat = 0.0

    def _send(self, kind, **fields):
        if not self.enabled:
            return
        fields['type'] = kind
        try:
            sys.stdout.write(PREFIX + json.dumps(fields, ensure_ascii=False, default=str) + '\n')
            sys.stdout.flush()
        except (OSError, ValueError):
            pass

    def output_dir(self, default='output'):
        path = os.environ.get('PIPELINE_OUTPUT_DIR') or default
        os.makedirs(path, exist_ok=True)
        return path

    def heartbeat(self, every=10):
        """Call often inside long loops; sends at most one line every `every` seconds."""
        now = time.monotonic()
        if now - self._last_beat >= every:
            self._last_beat = now
            self._send('heartbeat')

    def stage(self, name, total=None):
        self._send('stage', name=name, total=total)

    def progress(self, done=None, total=None, items=None, fraction=None, **counters):
        self._last_beat = time.monotonic()
        self._send('progress', done=done, total=total, items=items, fraction=fraction, counters=counters or None)

    def log(self, message, level='info'):
        self._send('log', message=str(message), level=level)

    def waiting(self, seconds, reason='waiting'):
        self._send('waiting', seconds=seconds, reason=reason)

    def running(self):
        self._send('running')

    def needs_human(self, message, seconds=None):
        self._send('needs_human', message=message, seconds=seconds)

    def error(self, exc=None, message=None, fatal=False):
        text = message or (f'{type(exc).__name__}: {exc}' if exc else 'error')
        trace = ''.join(traceback.format_exception(type(exc), exc, exc.__traceback__)) if exc else ''
        self._send('error', message=text, traceback=trace, fatal=fatal)

    def should_stop(self):
        return bool(self._stop_file) and os.path.exists(self._stop_file)
