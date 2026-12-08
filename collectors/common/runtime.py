"""What every collector run shares: exit codes, progress reports for the pipeline, announced waits and
stop requests.

Progress goes two ways with one call: a log line for whoever watches the console, and an event for the
pipeline (sdk/pipeline_sdk.py: `@@PIPELINE {...}` lines, sent only when the pipeline started the collector).
"""

from enum import IntEnum
import logging
import time

from collectors.common.textutil import format_duration

try:   # the pipeline's SDK lives in the same repository
    from sdk.pipeline_sdk import Reporter
except ImportError:   # a collector copied out of the repository simply sends no progress events
    Reporter = None


class ExitCode(IntEnum):
    """Exit codes of every collector in this repository (agents/<platform>/agent.json maps them)."""
    SUCCESS = 0
    FAILED = 1          # an error, or nothing collected: the pipeline diagnoses it and retries
    USAGE = 2           # bad command-line arguments (argparse uses 2 as well)
    PARTIAL = 3         # data saved but some items unfinished: run again on the same folder to finish them
    NEEDS_HUMAN = 4     # the account needs a person: security check, wrong password, sign-in not completed
    INTERRUPTED = 130   # Ctrl+C


class StopRequested(Exception):
    """The pipeline asked the collector to stop: save what has been collected and exit cleanly."""


class SilentReporter:
    """Stands in for the SDK's Reporter when the SDK is not importable."""
    enabled = False

    def stage(self, name, total=None):
        pass

    def progress(self, done=None, total=None, items=None, fraction=None, **counters):
        pass

    def waiting(self, seconds, reason='waiting'):
        pass

    def running(self):
        pass

    def needs_human(self, message, seconds=None):
        pass

    def error(self, exc=None, message=None, fatal=False):
        pass

    def heartbeat(self, every=10):
        pass

    def should_stop(self):
        return False


class Progress:
    """Keeps people (log lines) and the pipeline (SDK events) informed, and runs every pause."""

    MAX_SLICE = 5.0   # long waits sleep in slices this long, checking for a stop request in between

    def __init__(self, log, reporter=None, clock=time.monotonic):
        self.log = log
        self.reporter = reporter if reporter is not None else (Reporter() if Reporter else SilentReporter())
        self.clock = clock          # tests pass a fake clock that their fake sleep advances
        self._sleep = time.sleep
        self._periodic = []
        self._in_periodic = False

    def every(self, seconds, task, name):
        """Run task() about every `seconds` while the collector works, from its pauses and stop checks (which
        every loop makes): e.g. saving the refreshed sign-in during a long run. A failing task is logged; the run
        goes on."""
        self._periodic.append({'seconds': seconds, 'task': task, 'name': name, 'last': self.clock()})

    def _run_periodic(self):
        if self._in_periodic:   # a task that pauses must not start tasks (itself included) from inside
            return
        self._in_periodic = True
        try:
            for entry in self._periodic:
                if self.clock() - entry['last'] >= entry['seconds']:
                    try:
                        entry['task']()
                    except Exception as error:   # extra work: never a reason to end the run
                        self.log.warning(f'{entry["name"]} failed: {type(error).__name__}: {error}')
                    entry['last'] = self.clock()   # the next interval starts when this run of it ended
        finally:
            self._in_periodic = False

    def use_sleep(self, sleep):
        """Pauses run through sleep(seconds). Browser collectors pass a wrapper around page.wait_for_timeout,
        so Playwright keeps serving the page (and its event handlers) while the collector waits."""
        self._sleep = sleep or time.sleep

    def stage(self, name, total=None):
        self.reporter.stage(name, total=total)

    def update(self, done=None, total=None, items=None, **counters):
        self.reporter.progress(done=done, total=total, items=items, **counters)

    def running(self):
        self.reporter.running()

    def needs_human(self, message, seconds=None):
        self.log.warning(message)
        self.reporter.needs_human(message, seconds=seconds)

    def error(self, exc=None, message=None, fatal=False):
        """Send an error (with its traceback) to the pipeline's diagnosis."""
        self.reporter.error(exc, message=message, fatal=fatal)

    def check_stop(self):
        if self._periodic:
            self._run_periodic()
        if self.reporter.should_stop():
            raise StopRequested('The pipeline asked the collector to stop.')

    def pause(self, seconds):
        """A short pacing pause, without a log line. Raises StopRequested if the pipeline asked to stop."""
        self.check_stop()
        if seconds > 0:
            self._sleep(seconds)

    def wait(self, seconds, reason, level=logging.WARNING):
        """A long pause, announced: logged with its reason, reported to the pipeline as a deliberate wait (so it
        is never mistaken for a hang) and cut short if the pipeline asks the collector to stop."""
        seconds = max(0.0, float(seconds))
        if not seconds:
            return
        self.log.log(level, f'{reason} Waiting {format_duration(seconds)}...')
        self.reporter.waiting(seconds=round(seconds), reason=reason)
        deadline = self.clock() + seconds
        while (left := deadline - self.clock()) > 0:
            self.check_stop()
            self._sleep(min(left, self.MAX_SLICE))
        self.reporter.running()
