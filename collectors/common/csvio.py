"""CSV files the way every collector writes them.

- UTF-8 with a BOM, so Excel shows Hindi text and emoji correctly.
- Rewrites are atomic (temp file, then os.replace): a crash never leaves half a file behind.
- When another program (usually Excel) holds the file, writes wait a few seconds before giving up.
- Text a spreadsheet would run as a formula (starting with =, +, - or @) gets a leading apostrophe, and the
  row's csv_escaped_fields column lists those fields. The pipeline's merger and read_rows() undo it, so the
  exact text survives.
"""

import csv
import errno
import json
import os
from pathlib import Path
import re
import sys
import time

ESCAPED_FIELDS = 'csv_escaped_fields'
LOCK_PAUSES = (0.5, 1.0, 2.0, 4.0)   # seconds between attempts while a file is locked (about 7.5 s in all)

_PLAIN_NUMBER = re.compile(r'-?\d+(\.\d+)?')

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))


class FileLockedError(PermissionError):
    """The file stayed locked (open in Excel?) through every retry. str() reads like Python's own error,
    "[Errno 13] Permission denied: '<path>'", which the pipeline's file_locked rule recognises."""

    def __init__(self, path):
        super().__init__(errno.EACCES, 'Permission denied', str(path))


def needs_formula_escape(text):
    """The merger's test: a cell whose first non-space character is = + - @ (and that is not a plain
    number) would be run as a formula by a spreadsheet."""
    stripped = str(text).lstrip()
    return bool(stripped) and stripped[0] in '=+-@' and not _PLAIN_NUMBER.fullmatch(stripped)


def escape_row(row, text_fields):
    """A copy of `row` with formula-like text fields prefixed by an apostrophe and listed in csv_escaped_fields."""
    out = dict(row)
    escaped = []
    for name in text_fields:
        value = out.get(name)
        if isinstance(value, str) and needs_formula_escape(value):
            out[name] = "'" + value
            escaped.append(name)
    out[ESCAPED_FIELDS] = json.dumps(escaped) if escaped else ''
    return out


def unescape_row(row):
    """Undo escape_row: the text exactly as collected, without the csv_escaped_fields column."""
    out = dict(row)
    raw = out.pop(ESCAPED_FIELDS, '') or ''
    try:
        names = json.loads(raw) if raw else []
    except ValueError:
        names = []
    for name in names if isinstance(names, list) else []:
        value = out.get(name)
        if isinstance(value, str) and value.startswith("'"):
            out[name] = value[1:]
    return out


def columns_with_escape_field(fieldnames):
    fieldnames = list(fieldnames)
    return fieldnames if ESCAPED_FIELDS in fieldnames else [*fieldnames, ESCAPED_FIELDS]


def read_header(path):
    """The header row of a CSV, [] for an empty file, None if the file does not exist."""
    try:
        with open(path, encoding='utf-8-sig', newline='') as handle:
            return next(csv.reader(handle), [])
    except FileNotFoundError:
        return None


def read_rows(path):
    """Every row of a CSV written by this module, with escaping undone. A missing file gives []."""
    try:
        with open(path, encoding='utf-8-sig', newline='') as handle:
            return [unescape_row(row) for row in csv.DictReader(handle)]
    except FileNotFoundError:
        return []


def _retry_while_locked(action, path, pauses=LOCK_PAUSES):
    for pause in (*pauses, None):
        try:
            return action()
        except PermissionError:
            if pause is None:
                raise FileLockedError(path) from None
            time.sleep(pause)


def write_rows(path, fieldnames, rows, text_fields=()):
    """Replace the file atomically with a header and `rows` (dicts; extra keys are ignored).
    Raises FileLockedError if the file stays locked."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = columns_with_escape_field(fieldnames)
    temp = path.with_name(f'.{path.name}.tmp')
    with open(temp, 'w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction='ignore')
        writer.writeheader()
        for row in rows:
            writer.writerow(escape_row(row, text_fields))
    try:
        _retry_while_locked(lambda: os.replace(temp, path), path)
    except FileLockedError:
        temp.unlink(missing_ok=True)
        raise


def append_rows(path, fieldnames, rows, text_fields=()):
    """Append `rows`, writing the header first when the file is new or empty.
    Returns False (nothing written) if the file stayed locked, True otherwise."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = columns_with_escape_field(fieldnames)
    rows = [escape_row(row, text_fields) for row in rows]

    def append():
        new_file = not path.exists() or path.stat().st_size == 0
        # Opening in append mode is where Windows reports a lock, so nothing is half-written.
        with open(path, 'a', encoding='utf-8-sig', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=columns, extrasaction='ignore')
            if new_file:
                writer.writeheader()
            writer.writerows(rows)

    try:
        _retry_while_locked(append, path)
    except FileLockedError:
        return False
    return True
