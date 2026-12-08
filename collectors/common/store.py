"""The files a collector keeps in its output folder, shared by every platform.

    RecordFile   posts.csv: every post found, rewritten as a whole (atomically) after each search
    RowStore     comments.csv: rows appended page by page and de-duplicated by id, plus a small JSON state
                 file of the items (posts) whose rows are finished or unavailable, so a rerun resumes
    RowBuffer    one item's rows while they are fetched: de-duplicated, capped, handed to the store after
                 every page, and offered again if the file was locked

A rerun on the same folder (a pipeline retry, the next pass of a continuous run, or the same command again)
adds to these files and skips finished items.
"""

from pathlib import Path

from collectors.common import csvio
from collectors.common.state import ItemState

DONE, UNAVAILABLE = 'done', 'unavailable'


class RecordFile:
    """A CSV of records keyed by one field. `from_row(row)` -> record or None (unreadable rows are skipped),
    `to_row(record)` -> CSV row, `order(records)` -> the order they are written in."""

    def __init__(self, path, fields, text_fields, key, from_row, to_row, order=None):
        self.path = Path(path)
        self.fields = list(fields)
        self.text_fields = tuple(text_fields)
        self.key = key
        self.from_row = from_row
        self.to_row = to_row
        self.order = order

    def load(self):
        """{key: record} from an earlier run on this folder ({} for a new folder). The first row of a key wins."""
        records = {}
        for row in csvio.read_rows(self.path):
            record = self.from_row(row)
            if record and record.get(self.key):
                records.setdefault(record[self.key], record)
        return records

    def save(self, records):
        """Rewrite the file with every record. Raises csvio.FileLockedError if it stays locked (Excel)."""
        records = list(records.values()) if isinstance(records, dict) else list(records)
        ordered = self.order(records) if self.order else records
        csvio.write_rows(self.path, self.fields, (self.to_row(record) for record in ordered), self.text_fields)


class RowStore:
    """Rows appended to a CSV, never twice for the same `id_field`, and the resume state of their items."""

    def __init__(self, path, fields, text_fields, id_field, state_path):
        self.path = Path(path)
        self.fields = list(fields)
        self.text_fields = tuple(text_fields)
        self.id_field = id_field
        self.state = ItemState(state_path)
        self.seen_ids = set()
        self._prepare()

    def _prepare(self):
        """Create the CSV with its header (so it exists even when nothing is collected), or read the ids already
        saved. A file written by an older version with other columns is rewritten with the current ones."""
        header = csvio.read_header(self.path)
        if not header:
            csvio.write_rows(self.path, self.fields, [], self.text_fields)
            return
        rows = csvio.read_rows(self.path)
        self.seen_ids = {row[self.id_field].strip() for row in rows if (row.get(self.id_field) or '').strip()}
        if header != csvio.columns_with_escape_field(self.fields):
            csvio.write_rows(self.path, self.fields, rows, self.text_fields)

    @property
    def total(self):
        """Rows in the CSV."""
        return len(self.seen_ids)

    def save(self, rows):
        """Append the rows not saved yet. Returns how many were new, or None if the file stayed locked."""
        new, ids = [], set()
        for row in rows:
            row_id = str(row.get(self.id_field) or '').strip()
            if row_id and row_id not in self.seen_ids and row_id not in ids:
                ids.add(row_id)
                new.append(row)
        if not new:
            return 0
        if not csvio.append_rows(self.path, self.fields, new, self.text_fields):
            return None
        self.seen_ids.update(ids)
        return len(new)

    def is_finished(self, item_id):
        return self.state.status(item_id) in (DONE, UNAVAILABLE)

    def details(self, item_id):
        """What was recorded when the item was finished ({} if nothing was)."""
        entry = self.state.items.get(str(item_id))
        return dict(entry) if isinstance(entry, dict) else {}

    def mark_done(self, item_id, **details):
        """Record a finished item. Returns False if the state file could not be written (kept in memory)."""
        return self.state.mark(item_id, DONE, **details)

    def mark_unavailable(self, item_id, reason):
        return self.state.mark(item_id, UNAVAILABLE, reason=reason)

    def save_state(self):
        return self.state.save()


class RowBuffer:
    """One item's rows while they are fetched: de-duplicated by `id_field`, capped at `limit` (0: no cap) and
    handed to `save(rows) -> bool` after every page. Rows that could not be saved (file locked) are offered again
    with the next page."""

    def __init__(self, key, limit, save, id_field='comment_id', progress_every=10, keep=None):
        self.key = key
        self.limit = max(0, int(limit or 0))
        self.save = save
        self.id_field = id_field
        self.progress_every = max(1, progress_every)
        self.keep = keep          # optional row -> bool: False leaves the row out (e.g. outside the date window)
        self.rows = []
        self.seen = set()
        self.saved_upto = 0
        self.pages = 0
        self.left_out = 0         # new rows `keep` refused (they still count as seen, for "no new rows" checks)

    @property
    def full(self):
        return bool(self.limit) and len(self.rows) >= self.limit

    @property
    def all_saved(self):
        return self.saved_upto == len(self.rows)

    def add(self, row):
        """True when the row is new and was kept."""
        row_id = row.get(self.id_field)
        if self.full or not row_id or row_id in self.seen:
            return False
        self.seen.add(row_id)
        if self.keep is not None and not self.keep(row):
            self.left_out += 1
            return False
        self.rows.append(row)
        return True

    def flush(self):
        pending = self.rows[self.saved_upto:]
        if pending and self.save(pending):
            self.saved_upto = len(self.rows)

    def page_done(self):
        """Count one fetched page and save. Returns True when a progress line is due."""
        self.pages += 1
        self.flush()
        return self.pages % self.progress_every == 0
