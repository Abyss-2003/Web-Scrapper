"""One background writer per running scraper. Only read completed merges, never a collector's live CSV."""

import copy
import sys
import threading
import time

from pipeline.util import utc_now_iso
from .groq import GroqClient
from .mongo import NewsWriter
from .pipeline import analyze_run, preview_run
from .storage import youtube_records
from .youtube import YouTubeClient


class IncrementalAnalysis:
    def __init__(self, cp, settings, clock=time.monotonic, *, writer=None, youtube=True):
        self.cp, self.settings, self.clock = cp, settings, clock
        self.groq = GroqClient(cp.env, event_log=getattr(cp, 'log', None))
        self.news = writer or NewsWriter(cp.env)
        self.cancelled = getattr(writer, 'cancelled', None)
        self.on_batch = self._preview if getattr(writer, 'live_progress', False) else None
        self._preview_lock = threading.Lock()
        self._preview_generation = -1
        self.groq.cancelled = self.cancelled
        self._retry_at = 0
        self._youtube = YouTubeClient(cp.env) if youtube else None
        if self._youtube:
            self._youtube.cancelled = self.cancelled
        self._youtube_deadlines = {}
        self._snapshots = {}
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name='analysis', daemon=True)
        self._previous = None
        self._merge = None
        self._summary_retry_at = {}
        self._groq_summaries = {}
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
            if self.cancelled is not None and self.cancelled.is_set():
                return 1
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
            print(f'Analysis update failed ({type(error).__name__}). The last successful update is retained.',
                  file=sys.stderr, flush=True)
            return False

    def _preview(self, *, changed_only=False):
        # Batch callbacks and the local timer share one ordered publisher. Never
        # hold the collector lock while reading CSVs, scoring, or writing SQLite.
        with self._preview_lock:
            if self.cancelled is not None and self.cancelled.is_set():
                return
            try:
                with self.cp.lock:
                    state = self.cp.state
                    merge = state['merge']
                    generation = merge.get('runs', 0)
                    if merge['status'] != 'done' or (changed_only and generation <= self._preview_generation):
                        return
                    snapshot = {k: copy.deepcopy(state.get(k)) for k in
                                ('run_id', 'topics', 'topic_parents', 'merge')}
                now = self.clock()
                due_topics = ({topic for topic in snapshot['topics']
                               if now >= self._summary_retry_at.get(topic, 0)}
                              if not changed_only else set())
                target = getattr(getattr(self.news, 'agent', None), 'job', {}).get('topic')
                if target in due_topics:
                    due_topics = {target}
                report = preview_run(
                    self.cp.run_dir, snapshot, self.groq, self._snapshots.copy(),
                    summary_topics=due_topics,
                    summary_minimum=self.settings['classification_comments'])
                if report['topics']:
                    for item in report['topics']:
                        progress = item.get('progress') or {}
                        relevant = max(0, item['totalComments'] - progress.get('pending', item['totalComments']))
                        if item['topic'] in due_topics and relevant >= self.settings['classification_comments']:
                            self._summary_retry_at[item['topic']] = (
                                now + self.settings['summary_seconds'])
                    self.publish(report)
                    self._preview_generation = generation
            except Exception as error:
                print(f'Local preview failed ({type(error).__name__}). Analysis continues.', file=sys.stderr)

    def _preview_timer(self, done):
        while not done.wait(self.settings['local_seconds']):
            self._preview(changed_only=True)

    def _analyze(self, snapshot):
        if not self.on_batch:
            report = analyze_run(self.cp.run_dir, snapshot, self.cp.env, cycle=self)
            self.publish(report)
            return report
        done = threading.Event()
        timer = threading.Thread(target=self._preview_timer, args=(done,), name='local-preview', daemon=True)
        timer.start()
        try:
            if not (self._previous is None and getattr(self.cp, 'resumed', False)):
                self._preview(changed_only=True)
            report = analyze_run(self.cp.run_dir, snapshot, self.cp.env, cycle=self)
        finally:
            done.set()
            timer.join()
        # A long provider call can finish after the timer published a newer merge.
        if snapshot['merge'].get('runs', 0) >= self._preview_generation:
            self.publish(report)
        return report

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
        # Either Groq deadline runs both stages. Zero forces a fresh pass even
        # when no new rows have arrived, independently of the row threshold.
        self.summary = complete or bool({'classification', 'summary'} & due)
        self.minimum = 0 if self.summary else threshold
        self._poll_at = now
        self._closing = complete
        self.until = snapshot['merge']['last_at'] if complete else utc_now_iso()
        report = self._analyze(snapshot)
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

    def youtube_records(self, topic, window, warnings, *, related_topics=()):
        """Keep the last poll's provenance and warnings intact while local comments change."""
        related = tuple(related_topics or ())
        if self._youtube is None:
            self._youtube_deadlines[topic] = float('inf')
            self._snapshots[topic] = (window, [], 'offline', [], related)
            return [], 'offline', window
        deadline = self._youtube_deadlines.get(topic)
        previous = self._snapshots.get(topic)
        if (previous is None or previous[0].start != window.start or previous[0].end > window.end
                or previous[4] != related or (not self._closing and self._poll_at >= deadline)):
            notes = []
            records, source = youtube_records(self.cp.run_dir, topic, window, self._youtube,
                                             deadline is not None, notes, incremental=True,
                                             related_topics=related)
            self._snapshots[topic] = (window, records, source, notes, related)
            self._youtube_deadlines[topic] = self._poll_at + self.settings['youtube_seconds']
            if self.on_batch and records:
                self._preview()
        window, records, source, notes, _ = self._snapshots[topic]
        warnings.extend(notes)
        return records, source, window

    def _sync(self, report):
        if not self.news.sync(report):
            self._retry_at = self.clock() + 60
        elif isinstance(self.news, NewsWriter) and self.news.uri:
            print(f"MongoDB sync complete for run {report['runId']}", flush=True)

    def publish(self, report):
        summary_fields = ('aiSummary', 'keyTakeaway', 'summarySource', 'narratives', 'aspects')
        for item in report['topics']:
            topic = item['topic']
            if item.get('summarySource') == 'groq' and item.get('aiSummary'):
                self._groq_summaries[topic] = {
                    key: item[key] for key in summary_fields if key in item
                }
            elif topic in self._groq_summaries:
                item.update(self._groq_summaries[topic])
        # A timer can fire without a change to any reaction. Avoid rewriting unchanged reports.
        stable = [{k: v for k, v in item.items() if k not in ('generatedAt', 'youtubeSource', 'youtubeWindow')}
                  for item in report['topics']]
        if stable == self._previous:
            return
        self._sync(report)
        self._previous = stable
        for item in report['topics']:
            for warning in item['warnings']:
                print(f'  warning: {warning}', file=sys.stderr)
