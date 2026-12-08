"""Read a collector's output: SDK events, manifest progress patterns, multi-line Python tracebacks."""

from collections import deque
from datetime import datetime, timedelta
import json
import time

from pipeline.contract import EVENT_PREFIX
from pipeline.util import SafeFormat


def _int(value):
    if value is None or value == '':
        return None
    try:
        return int(str(value).replace(',', '').strip())
    except ValueError:
        try:
            return int(float(value))
        except ValueError:
            return None


def _float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def until_to_epoch(text, now=None):
    """'21:45:10' (local wall clock, as collectors print it) -> the next such moment as epoch seconds."""
    now = now or time.time()
    try:
        clock = datetime.strptime(text.strip(), '%H:%M:%S').time()
    except ValueError:
        return None
    today = datetime.fromtimestamp(now)
    moment = datetime.combine(today.date(), clock)
    if moment.timestamp() < now - 60:
        moment += timedelta(days=1)
    return moment.timestamp()


class ProgressTracker:
    """Live progress of one task attempt: stage, counts, items (comments), rate and ETA."""

    def __init__(self, stages, clock=time.time):
        self.clock = clock
        self.stages = [stage['name'] for stage in stages] or ['collecting']
        self.weights = {stage['name']: stage['weight'] for stage in stages} or {'collecting': 1.0}
        self.stage = self.stages[0]
        self.stage_done = 0
        self.stage_total = None
        self.items = 0
        self.items_base = 0           # items found from earlier attempts (resumed data)
        self.fraction = 0.0
        self.explicit_fraction = None
        self.status = 'starting'
        self.message = None
        self.quiet_until = None
        self.counters = {}
        self._samples = deque(maxlen=400)
        self._sample()

    def _sample(self):
        self._samples.append((self.clock(), self.items, self.fraction))

    def set_stage(self, name, total=None):
        if name != self.stage:
            if name not in self.weights:
                self.stages.append(name)
                self.weights[name] = 0.0
            self.stage = name
            self.stage_done = 0
            self.stage_total = None
        if total is not None:
            self.stage_total = total
        self._recompute()

    def update(self, done=None, total=None, items=None, add_items=None, fraction=None):
        changed = False
        if total is not None and total != self.stage_total:
            self.stage_total, changed = total, True
        if done is not None and done != self.stage_done:
            self.stage_done, changed = done, True
        if items is not None:
            self.counters['items_mode'] = 'absolute'   # the collector reports its running total itself
            if items != self.items:
                self.items, changed = max(items, 0), True
        if add_items:
            self.items += add_items
            changed = True
        if fraction is not None:
            self.explicit_fraction = max(0.0, min(1.0, float(fraction)))
            changed = True
        if changed:
            if self.status in ('waiting', 'starting', 'stalled'):
                self.status = 'running'
                self.quiet_until = None
            self._recompute()
        return changed

    def _recompute(self):
        if self.explicit_fraction is not None:
            value = self.explicit_fraction
        else:
            value = 0.0
            for name in self.stages:
                weight = self.weights.get(name, 0.0)
                if name == self.stage:
                    if self.stage_total:
                        value += weight * min(1.0, self.stage_done / self.stage_total)
                    break
                value += weight
        self.fraction = max(self.fraction, min(value, 0.999))
        self._sample()

    def rate_per_min(self, window=300):
        now = self.clock()
        points = [(t, items) for t, items, _ in self._samples if now - t <= window]
        if len(points) < 2 or points[-1][0] - points[0][0] < 20:
            return 0.0
        return max(0.0, (points[-1][1] - points[0][1]) / (points[-1][0] - points[0][0]) * 60)

    def eta_seconds(self, window=600):
        now = self.clock()
        points = [(t, f) for t, _, f in self._samples if now - t <= window]
        if len(points) < 2:
            return None
        (t0, f0), (t1, f1) = points[0], points[-1]
        if f1 <= f0 or t1 - t0 < 30:
            return None
        return max(0, (1.0 - f1) / ((f1 - f0) / (t1 - t0)))

    def snapshot(self):
        return {'stage': self.stage, 'stage_index': self.stages.index(self.stage) if self.stage in self.stages else 0,
                'stage_count': len(self.stages), 'stage_done': self.stage_done, 'stage_total': self.stage_total,
                'items': self.items, 'fraction': round(self.fraction, 4), 'rate_per_min': round(self.rate_per_min(), 1),
                'eta_seconds': self.eta_seconds(), 'status': self.status, 'message': self.message,
                'quiet_until': self.quiet_until, 'counters': dict(self.counters)}


class TracebackAssembler:
    """Collects 'Traceback (most recent call last):' blocks, including chained ones and Playwright call logs."""

    def __init__(self):
        self._buffer = None
        self._state = None
        self._message_lines = 0
        self._blank = 0

    def _finish(self):
        text = '\n'.join(self._buffer).rstrip()
        self._buffer, self._state = None, None
        return text

    def feed(self, line):
        """Returns a finished traceback when this line ends one, else None."""
        line = line.rstrip('\r\n')
        starts = line.startswith('Traceback (most recent call last):')
        if self._buffer is None:
            if starts:
                self._buffer, self._state = [line], 'frames'
            return None
        if self._state == 'frames':
            if starts or line.startswith((' ', '\t')) or not line.strip():
                self._buffer.append(line)
            elif line.startswith(('During handling of the above exception', 'The above exception was the direct cause')):
                self._buffer.append(line)
                self._state = 'chain'
            else:
                self._buffer.append(line)
                self._state, self._message_lines, self._blank = 'message', 0, 0
            return None
        if self._state == 'message':
            if not line.strip():
                self._blank += 1
                if self._blank >= 2:
                    return self._finish()
                self._buffer.append(line)
                return None
            if line.startswith(('During handling of the above exception', 'The above exception was the direct cause')):
                self._buffer.append(line)
                self._state = 'chain'
                return None
            # Playwright continues its messages with "Call log:", "Browser logs:" and boxed hints.
            continuation = (line.startswith((' ', '\t', 'Call log:', 'Browser logs:'))
                            or (not line[:1].isalnum() and not starts))
            if continuation and self._message_lines < 14:
                self._buffer.append(line)
                self._message_lines += 1
                self._blank = 0
                return None
            finished = self._finish()
            if starts:
                self._buffer, self._state = [line], 'frames'
            return finished
        if self._state == 'chain':
            if starts:
                self._buffer.append(line)
                self._state = 'frames'
                return None
            if not line.strip():
                self._buffer.append(line)
                return None
            return self._finish()
        return None

    def flush(self):
        return self._finish() if self._buffer else None


class LineParser:
    """One collector line -> zero or more updates on the tracker plus what to log."""

    def __init__(self, manifest, tracker, clock=time.time):
        self.patterns = manifest['progress']['patterns']
        self.tracker = tracker
        self.clock = clock
        self.tracebacks = TracebackAssembler()

    def feed(self, line, stream='stdout'):
        """Returns dict(sdk=event|None, level=str|None, message=str|None, event=str|None, traceback=str|None)."""
        result = {'sdk': None, 'level': None, 'message': None, 'event': None, 'traceback': None, 'matched': False}
        stripped = line.strip()
        if stripped.startswith(EVENT_PREFIX.strip()):
            try:
                payload = json.loads(stripped[len(EVENT_PREFIX.strip()):].strip())
                if isinstance(payload, dict):
                    result['sdk'] = payload
                    self.apply_sdk(payload)
                    return result
            except ValueError:
                pass
        result['traceback'] = self.tracebacks.feed(line)
        for pattern in self.patterns:
            if pattern.get('stream') and pattern['stream'] not in (stream, 'any'):
                continue
            found = pattern['_re'].search(line)
            if not found:
                continue
            self.apply_pattern(pattern, found)
            result['matched'] = True
            if pattern.get('level'):
                result['level'] = pattern['level']
            if pattern.get('message'):
                result['message'] = pattern['message'].format_map(SafeFormat(found.groupdict()))
                self.tracker.message = result['message']
            result['event'] = pattern.get('event')
            break
        return result

    def apply_pattern(self, pattern, found):
        groups = found.groupdict()

        def value(key):
            raw = pattern.get(key)
            if raw is None:
                return None
            return groups.get(raw) if isinstance(raw, str) else raw

        tracker = self.tracker
        if pattern.get('stage'):
            tracker.set_stage(pattern['stage'])
        tracker.update(done=_int(value('done')), total=_int(value('total')), items=_int(value('items')),
                       add_items=_int(value('add_items')))
        status = pattern.get('status')
        if status:
            tracker.status = status
            if status == 'running':
                tracker.quiet_until = None
        quiet = _float(value('quiet_seconds'))
        if quiet is None and value('quiet_minutes') is not None:
            quiet = (_float(value('quiet_minutes')) or 0) * 60
        until = until_to_epoch(str(value('until'))) if value('until') else None
        if quiet is not None or until is not None:
            moment = until if until is not None else self.clock() + quiet
            tracker.quiet_until = moment + 90  # grace for the collector to wake up and print
            if not status:
                tracker.status = 'waiting'

    def apply_sdk(self, event):
        tracker = self.tracker
        kind = event.get('type')
        if kind == 'stage':
            tracker.set_stage(str(event.get('name') or tracker.stage), _int(event.get('total')))
        elif kind == 'progress':
            tracker.update(done=_int(event.get('done')), total=_int(event.get('total')), items=_int(event.get('items')),
                           add_items=_int(event.get('add_items')), fraction=_float(event.get('fraction')))
            for key, number in (event.get('counters') or {}).items():
                tracker.counters[str(key)] = number
        elif kind == 'waiting':
            seconds = _float(event.get('seconds')) or 0
            tracker.status = 'waiting'
            tracker.quiet_until = self.clock() + seconds + 90
            tracker.message = event.get('reason') or 'waiting'
        elif kind == 'needs_human':
            tracker.status = 'needs_human'
            tracker.message = event.get('message') or 'needs attention'
            seconds = _float(event.get('seconds'))
            tracker.quiet_until = self.clock() + (seconds if seconds else 600) + 60
        elif kind == 'running':
            tracker.status = 'running'
            tracker.quiet_until = None
        if kind in ('heartbeat', 'progress', 'stage') and tracker.status == 'starting':
            tracker.status = 'running'

    def flush(self):
        return self.tracebacks.flush()
