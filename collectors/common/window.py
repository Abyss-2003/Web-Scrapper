"""The date window a run collects: which posts and comments are kept, by the time they were posted.

Dates are Indian Standard Time (UTC+05:30) days. A run keeps what was posted in [start, end]:

    --from 2026-11-20 --to 2026-11-25   20 Nov 00:00:00 IST to 25 Nov 23:59:59 IST
    --from 2026-11-20                   20 Nov 00:00 IST onwards (also what is posted while the run goes on)
    --to 2026-11-25                     the `days` days before the end of 25 Nov (IST)
    (nothing)                           the last `days` days (default 2: from 48 hours before the run starts,
                                        and everything posted while it runs)
    --days 0 (and no dates)             no date limit

A full ISO time with an offset (2026-11-20T18:00:00+05:30) is accepted too; a time without an offset is IST.
Posts and comments whose time the platform does not show are kept (they cannot be judged).
"""

from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30), 'IST')
DEFAULT_DAYS = 2
MAX_DAYS = 3650
DAY_FORMATS = ('%Y-%m-%d', '%d-%m-%Y', '%Y/%m/%d', '%d/%m/%Y', '%B %d, %Y', '%b %d, %Y', '%d %B %Y', '%d %b %Y')


def _parse_moment(text, end_of_day):
    """A day (start or end of it, IST) or an ISO time -> aware datetime. ValueError for unreadable text."""
    clean = ' '.join(str(text).split())
    for fmt in DAY_FORMATS:
        try:
            day = datetime.strptime(clean, fmt).date()
        except ValueError:
            continue
        return datetime.combine(day, time.max.replace(microsecond=0) if end_of_day else time.min, IST)
    try:
        moment = datetime.fromisoformat(clean.replace('Z', '+00:00'))
    except ValueError:
        raise ValueError(f"Could not read the date '{text}'. Write it as YYYY-MM-DD, e.g. 2026-11-26 "
                         '(an Indian Standard Time day).') from None
    return moment if moment.tzinfo else moment.replace(tzinfo=IST)


def parse_days(value):
    """'2', 2, '' -> whole days (DEFAULT_DAYS for ''/None). ValueError for anything else."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return DEFAULT_DAYS
    try:
        number = float(str(value).strip())
    except ValueError:
        raise ValueError(f'--days must be a whole number of days, not {value!r}.') from None
    if number != int(number) or not 0 <= number <= MAX_DAYS:
        raise ValueError(f'--days must be a whole number from 0 to {MAX_DAYS}, not {value!r}.')
    return int(number)


@dataclass(frozen=True)
class TimeWindow:
    start: int = 0        # Unix seconds, inclusive; 0 = no lower bound
    end: int = 0          # Unix seconds, inclusive; 0 = no upper bound
    label: str = 'any date'
    explicit: bool = False   # from/to dates were given (a fixed window), not the rolling default

    @property
    def limited(self):
        return bool(self.start or self.end)

    def contains(self, unix_seconds):
        """True when the time is in the window. A missing time (0, None, '') is kept: it cannot be judged."""
        try:
            moment = int(float(unix_seconds or 0))
        except (TypeError, ValueError):
            return True
        if moment <= 0:
            return True
        return (not self.start or moment >= self.start) and (not self.end or moment <= self.end)

    def before_start(self, unix_seconds):
        """True when the time is known and older than the window (a newest-first listing can stop there)."""
        try:
            moment = int(float(unix_seconds or 0))
        except (TypeError, ValueError):
            return False
        return bool(self.start) and 0 < moment < self.start

    @property
    def start_iso(self):
        return datetime.fromtimestamp(self.start, IST).isoformat() if self.start else ''

    @property
    def end_iso(self):
        return datetime.fromtimestamp(self.end, IST).isoformat() if self.end else ''


def _label(start, end):
    def show(moment):
        local = moment.astimezone(IST)
        return local.strftime('%d %b %Y %H:%M')
    return f'{show(start)} to {show(end)} IST'


def resolve_window(date_from='', date_to='', days=None, now=None):
    """The window for these options (see the module help). Raises ValueError with a message for people."""
    days = parse_days(days)
    now = (now or datetime.now(timezone.utc)).astimezone(IST).replace(microsecond=0)
    date_from = str(date_from or '').strip()
    date_to = str(date_to or '').strip()
    if not date_from and not date_to:
        if not days:
            return TimeWindow()
        # No upper bound: a run that goes on for hours keeps what is posted meanwhile.
        start = now - timedelta(days=days)
        return TimeWindow(int(start.timestamp()), 0,
                          f'last {days} day{"s" if days != 1 else ""} ({_label(start, now)} onwards)')
    end = _parse_moment(date_to, end_of_day=True) if date_to else now
    if date_from:
        start = _parse_moment(date_from, end_of_day=False)
    elif days:
        start = end - timedelta(days=days) + timedelta(seconds=1)
    else:
        start = None
    if start and start > now:
        raise ValueError(f'The start date ({date_from}) is in the future (Indian Standard Time).')
    if start and start > end:
        raise ValueError(f'The start date ({date_from or start.date()}) is after the end date ({date_to or "now"}).')
    if start is None:
        return TimeWindow(0, int(end.timestamp()), f'up to {_label(end, end).split(" to ")[0]} IST', True)
    if not date_to:   # from a day on, with no end: also what is posted while the run goes on
        return TimeWindow(int(start.timestamp()), 0, f'{_label(start, start).split(" to ")[0]} IST onwards', True)
    return TimeWindow(int(start.timestamp()), int(end.timestamp()), _label(start, end), True)


def add_window_arguments(parser):
    """--from / --to / --days on a collector's command line (empty values mean 'not given')."""
    parser.add_argument('--from', dest='date_from', default='',
                        help='keep posts and comments from this day on (YYYY-MM-DD, Indian Standard Time)')
    parser.add_argument('--to', dest='date_to', default='',
                        help='keep posts and comments up to the end of this day (YYYY-MM-DD, IST)')
    parser.add_argument('--days', default='',
                        help=f'without --from: how many days back (default {DEFAULT_DAYS}; 0 with no dates: no date limit)')
