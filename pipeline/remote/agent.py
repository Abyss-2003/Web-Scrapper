"""Run one claimed pipeline at a time, independent of local MongoDB."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sys
import threading
import time

from pipeline.config import ROOT
from pipeline.util import load_dotenv
from .client import Client, LostLease, Rejected, Unavailable
from .outbox import Outbox, RemoteWriter


def interval(env, key, default, maximum=3600):
    value = int(env.get(key) or default)
    if not 1 <= value <= maximum:
        raise ValueError(f'{key} must be between 1 and {maximum}')
    return value


@contextmanager
def exclusive_agent(folder):
    # Keep a second process from replaying or deleting an active agent's outbox.
    with (folder / 'agent.lock').open('a+b') as handle:
        try:
            if os.name == 'nt':
                import msvcrt
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise ValueError('Cannot lock agent workspace. Check for another running agent.') from error
        yield


class Agent:
    def __init__(self, env, root=ROOT):
        self.client = Client(env)
        self.root = Path(root)
        scope = hashlib.sha256((self.client.url + '/' + self.client.machine).encode()).hexdigest()[:20]
        self.box = Outbox(self.root / 'data' / 'agent' / (scope + '.sqlite3'))
        self.poll = interval(env, 'SCRAPER_POLL_SECONDS', 15)
        self.beat = interval(env, 'SCRAPER_HEARTBEAT_SECONDS', 30, 45)
        self.retry = interval(env, 'SCRAPER_SYNC_RETRY_SECONDS', 15, 45)
        self.quit = self.fatal = False
        self.wake = threading.Event()
        self.cancelled = threading.Event()

    def attach(self, cp):
        self.cp = cp
        self.box.bind(cp.run_id)
        cp.add_keywords(self.job['topic'], self.job['keywords'], source='server')
        if self.cancelled.is_set():
            cp.exit_requested.set()
        return RemoteWriter(self)

    def stop_collection(self, reason):
        self.cancelled.set()
        if self.cp:
            self.cp.exit_reason = reason
            self.cp.exit_requested.set()

    def communicate(self):
        next_beat = time.monotonic() + self.beat
        last_ok = time.monotonic()
        next_send = 0
        while not self.done.is_set():
            self.wake.wait(1)
            self.wake.clear()
            now = time.monotonic()
            try:
                if now >= next_beat:
                    self.client.request('heartbeat', self.job)
                    last_ok = now
                    next_beat = now + self.beat
                if now >= next_send:
                    self.box.flush(self.client, self.job)
            except Unavailable as error:
                print(f'Agent offline ({error}). Latest results retained.', file=sys.stderr)
                next_send = now + self.retry
                if now >= next_beat:
                    next_beat = now + self.retry
            except (LostLease, Rejected) as error:
                if isinstance(error, Rejected):
                    print(f'Backend rejected {error}', file=sys.stderr)
                self.lost = isinstance(error, LostLease)
                self.rejected = not self.lost
                self.stop_collection('Job revoked or result rejected')
                return
            except Exception as error:
                print(f'Agent communication failed ({type(error).__name__})', file=sys.stderr)
                self.rejected = True
                self.stop_collection('Agent communication failed')
                return
            if time.monotonic() - last_ok >= 115:
                self.stop_collection('Could not renew job lease')
                return

    def collect(self, resume):
        from pipeline.__main__ import build_parser, cmd_up
        args = build_parser().parse_args(['up', '--no-browser', '--exit-when-done', '--analyze'])
        args.topics = [] if resume else [self.job['topic']]
        args.resume = resume
        args.only = [p for p in self.job['platforms'] if p != 'youtube']
        settings = {'policies': {'exit_when_dashboard_closed': False, 'continuous': False},
                    'server': {'host': '127.0.0.1'}}
        return cmd_up(args, self.root / 'pipeline.json', settings, agent=self)

    def step(self):
        row = self.box.load()
        if not row:
            job = self.client.claim()
            if not job:
                return False
            self.box.start(job)
            row = self.box.load()
        self.job = json.loads(row['job'])
        self.cp = None
        self.cancelled.clear()
        self.lost = self.rejected = False
        try:
            self.client.request('heartbeat', self.job)
            if not row['terminal']:
                print('Running scraper job', self.job['jobId'], flush=True)
                self.done = threading.Event()
                thread = threading.Thread(target=self.communicate, name='job-sync', daemon=True)
                thread.start()
                ok = False
                try:
                    ok = self.collect(row['run_id']) == 0
                except Exception as error:
                    # A bad local configuration or occupied dashboard port must not drain the queue.
                    self.quit = self.fatal = True
                    print(f'Collection failed ({type(error).__name__})', file=sys.stderr)
                finally:
                    self.done.set()
                    self.wake.set()
                    thread.join()
                if self.lost:
                    raise LostLease()
                if self.rejected:
                    raise Rejected('analysis')
                if self.quit or (self.cp and (self.cp.state['status'] == 'waiting_for_human'
                                              or self.cp.state.get('stop_requested'))):
                    ok = False
                self.box.finish(ok)
            self.box.flush(self.client, self.job)
            row = self.box.load()
            self.client.request(row['terminal'], self.job, {'sequence': row['sequence']})
            print('Job', self.job['jobId'], row['terminal'], flush=True)
        except LostLease:
            print('Job lease ended. No further updates will be sent for this lease.')
        except Rejected as error:
            print(f"Backend rejected job {self.job['jobId']} update ({error}).", file=sys.stderr)
            self.box.reject()
            try:
                self.client.request('fail', self.job)
            except LostLease:
                pass
        self.box.clear()
        return True

    def run(self):
        while not self.quit:
            try:
                if not self.step():
                    time.sleep(self.poll)
            except Unavailable as error:
                print(f'Agent retrying ({error})', file=sys.stderr)
                time.sleep(self.retry)


def main():
    env = {**load_dotenv(ROOT / '.env'), **os.environ}
    try:
        agent = Agent(env)
        with exclusive_agent(agent.box.path.parent):
            agent.run()
            if agent.fatal:
                return 1
    except KeyboardInterrupt:
        return 0
    except (ValueError, Rejected) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
