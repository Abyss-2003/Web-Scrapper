"""One background writer per running scraper. Only read completed merges, never a collector's live CSV."""

import copy
import sys
import threading
import time

from pipeline.util import utc_now_iso
from .groq import GroqClient
from .mongo import NewsWriter
from .pipeline import analyze_run
from .storage import youtube_records
from .youtube import YouTubeClient


class IncrementalAnalysis:
    def __init__(self, cp, settings, clock=time.monotonic):
        self.cp, self.settings, self.clock = cp, settings, clock
        self.groq = GroqClient(cp.env)
        self.news = NewsWriter(cp.env)
        self._retry_at = 0
        self._youtube = YouTubeClient(cp.env)
        self._youtube_deadlines = {}
        self._snapshots = {}
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name='analysis', daemon=True)
        self._previous = None
        self._merge = None
        self._trigger_rows = 0
        self._complete = False
        self._next = {name: clock() + settings[name + '_seconds']
                      for name in ('local', 'classification', 'summary')}

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()

    def finish(self):
        self._thread.join()
        try:
            ok = self._safe_tick(final=True)
            if self.news.pending and not self.news.sync(self.news.pending):
                return 1
            return 0 if ok else 1
        finally:
            self.news.close()

    def _run(self):
        while not self._stop.wait(1):
            if not self._safe_tick():
                self._stop.wait(10)

    def _safe_tick(self, final=False):
        try:
            self.tick(final)
            return True
        except Exception as error:
            # Never interrupt collectors or print provider response bodies.
            print(f'Analysis update failed ({type(error).__name__}). MongoDB retains the last successful update.',
                  file=sys.stderr, flush=True)
            return False

    def tick(self, final=False):
        now = self.clock()
        if not final and self.news.pending and now >= self._retry_at:
            self._sync(self.news.pending)
        with self.cp.lock:
            state = self.cp.state
            merge = state['merge']
            if merge['status'] != 'done':
                if final:
                    raise ValueError('Final merge unavailable')
                return
            complete = final or (state['status'] in ('completed', 'waiting_for_human', 'on_hold')
                                 and self.cp._merge_requested_at is None)
            generation = merge.get('runs', 0)
            changed = generation != self._merge
            if self._complete and complete and not changed:
                return
            due = {name for name, deadline in self._next.items() if now >= deadline}
            threshold = self.settings['classification_comments']
            rows = merge.get('rows', 0)
            youtube_due = any(deadline <= now for deadline in self._youtube_deadlines.values())
            if not (complete or self._merge is None or youtube_due or (changed and rows >= self._trigger_rows)
                    or (changed and 'local' in due) or due - {'local'}):
                return
            # Copy only what analysis uses. Release the control plane lock before disk or API work.
            snapshot = {k: copy.deepcopy(state.get(k)) for k in
                        ('run_id', 'created_at', 'finished_at', 'topics', 'topic_parents', 'merge')}
            snapshot['tasks'] = {key: {k: task.get(k) for k in
                                 ('topic', 'parent_topic', 'started_at', 'closed', 'params')}
                                 for key, task in state['tasks'].items()}
        self.minimum = 1 if complete or 'classification' in due else threshold
        self.summary = complete or 'summary' in due
        self._poll_at = now
        self._closing = complete
        self.until = snapshot['merge']['last_at'] if complete else utc_now_iso()
        report = analyze_run(self.cp.run_dir, snapshot, self.cp.env, cycle=self)
        results = report['topics']
        self._complete, self._merge = complete, generation
        self._youtube_deadlines = {t['topic']: self._youtube_deadlines[t['topic']] for t in results}
        self._snapshots = {topic: self._snapshots[topic] for topic in self._youtube_deadlines}
        if not self._stop.is_set():
            # Every retained, locally scored comment is still unverified for relevance.
            self.cp.record_analysis_counts(
                sum(len(snapshot[1]) for snapshot in self._snapshots.values()),
                sum(t['totalComments'] - t['localClassified'] for t in results))
        # Local updates must not reset the count towards the next classification batch.
        pending = max((t['localClassified'] for t in results if t['localClassified'] < threshold), default=0)
        self._trigger_rows = rows + threshold - pending
        for name in due | {'local'}:
            self._next[name] = now + self.settings[name + '_seconds']

    def youtube_records(self, topic, window, warnings):
        """Keep the last poll's provenance and warnings intact while local comments change."""
        deadline = self._youtube_deadlines.get(topic)
        previous = self._snapshots.get(topic)
        if (previous is None or previous[0].start != window.start or previous[0].end > window.end
                or (not self._closing and self._poll_at >= deadline)):
            notes = []
            records, source = youtube_records(self.cp.run_dir, topic, window, self._youtube,
                                             deadline is not None, notes, incremental=True)
            self._snapshots[topic] = (window, records, source, notes)
            self._youtube_deadlines[topic] = self._poll_at + self.settings['youtube_seconds']
        window, records, source, notes = self._snapshots[topic]
        warnings.extend(notes)
        return records, source, window

    def _sync(self, report):
        if not self.news.sync(report):
            self._retry_at = self.clock() + 60
        elif self.news.uri:
            print(f"MongoDB sync complete for run {report['runId']}", flush=True)

    def publish(self, report):
        # A timer can fire without a change to any reaction. Avoid rewriting unchanged reports.
        stable = [{k: v for k, v in item.items() if k not in ('generatedAt', 'youtubeSource', 'youtubeWindow')}
                  for item in report['topics']]
        if stable == self._previous:
            return
        self._previous = stable
        self._sync(report)
        for item in report['topics']:
            for warning in item['warnings']:
                print(f'  warning: {warning}', file=sys.stderr)
