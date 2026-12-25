"""One durable job and its newest undelivered revision per agent."""
from contextlib import closing
import json
import sqlite3

from pipeline.analysis.mongo import PULSE_FIELDS


class Outbox:
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.execute('''CREATE TABLE IF NOT EXISTS current_job (
            slot INTEGER PRIMARY KEY CHECK (slot=1), job TEXT, run_id TEXT,
            sequence INTEGER DEFAULT 0, pulse TEXT, terminal TEXT)''')

    def execute(self, sql, *params):
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.row_factory = sqlite3.Row
            return db.execute(sql, params).fetchone()

    def load(self):
        return self.execute('SELECT * FROM current_job')

    def start(self, job):
        self.execute('INSERT INTO current_job(slot,job) VALUES (1,?)', json.dumps(job))

    def bind(self, run_id):
        self.execute('UPDATE current_job SET run_id=?', run_id)

    def publish(self, item):
        pulse = {key: item[key] for key in PULSE_FIELDS if key in item}
        # Bound quoted strings for transport. Never send credentials, raw batches or local diagnostics.
        for key in ('topPositive', 'topNegative', 'keywords'):
            pulse[key] = [value[:8000] for value in pulse.get(key, [])]
        self.execute('UPDATE current_job SET sequence=sequence+1,pulse=?', json.dumps(pulse, allow_nan=False))

    def flush(self, client, job):
        row = self.load()
        if row['pulse']:
            seq = row['sequence']
            pulse = json.loads(row['pulse'])
            reply = client.request('analysis', job, {'sequence': seq, 'pulse': pulse})
            if reply['sequence'] < seq:
                raise ValueError('Backend acknowledged an earlier revision')
            self.execute('UPDATE current_job SET pulse=NULL WHERE sequence=?', seq)
            print(f"Backend acknowledged job {job['jobId']} sequence {reply['sequence']} "
                  f"({pulse['totalComments']} retained)", flush=True)

    def finish(self, ok):
        self.execute("UPDATE current_job SET terminal=CASE WHEN sequence>0 AND ? THEN 'complete' ELSE 'fail' END", ok)

    def reject(self):
        self.execute("UPDATE current_job SET terminal='fail',pulse=NULL")

    def clear(self):
        self.execute('DELETE FROM current_job')


class RemoteWriter:
    """Incremental analysis sink. The agent owns retries, heartbeat and final delivery."""
    pending = None
    uri = 'remote'
    live_progress = True

    def __init__(self, agent):
        self.agent = agent
        self.cancelled = agent.cancelled
        self._last = None

    def sync(self, report):
        for item in report['topics']:
            if item['topic'] != self.agent.job['topic'] or self.cancelled.is_set():
                continue
            # Provider warnings and timestamps can change without changing the payload.
            fields = {key: item[key] for key in PULSE_FIELDS if key in item}
            if fields == self._last:
                continue
            progress = item.get('progress')
            if progress:
                counts = ', '.join(f'{key} {value}' for key, value in progress.items())
                print(f"Analysis | {counts}, retained {item['totalComments']}", flush=True)
            # Correct an earlier preview even when every comment was excluded.
            if not item['totalComments'] and not (progress and progress['unique'] and
                                                  self.agent.box.load()['sequence']):
                continue
            self.agent.box.publish(item)
            self._last = fields
            self.agent.wake.set()
        return True

    def close(self):
        pass
