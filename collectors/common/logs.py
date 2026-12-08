"""Logging for collectors.

Console: INFO and above as 'HH:MM:SS | LEVEL   | message'. The pipeline reads these lines and takes the level
from the LEVEL word, so ERROR lines feed its error diagnosis.
File (optional): DEBUG and above with the date, including every API request and full tracebacks.
Both pass through a Redactor, so configured secrets, session cookies and e-mail addresses never reach a log.
"""

import logging
import re
import sys
import traceback

FORMAT = '%(asctime)s | %(levelname)-7s | %(message)s'


class Redactor(logging.Filter):
    """Masks secrets in every record before any handler writes it."""

    PATTERNS = (
        (re.compile(r'(?i)\b(sessionid|csrftoken|ds_user_id|auth_token|ct0|token|password)(["\']?\s*[=:]\s*["\']?)([^;,\s&"\']+)'),
         r'\1\2[redacted]'),
        (re.compile(r'(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}'), 'Bearer [redacted]'),
        (re.compile(r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b'), '[email]'),
    )

    def __init__(self, secrets=()):
        super().__init__()
        # Very short values would mask ordinary words; real passwords and handles are longer.
        self.secrets = sorted({str(value) for value in secrets if value and len(str(value)) >= 4}, key=len, reverse=True)

    def redact(self, text):
        for secret in self.secrets:
            text = text.replace(secret, '[redacted]')
        for pattern, replacement in self.PATTERNS:
            text = pattern.sub(replacement, text)
        return text

    def filter(self, record):
        message = record.getMessage()
        clean = self.redact(message)
        if clean != message:
            record.msg, record.args = clean, ()
        return True


def setup_logging(name, log_file=None, secrets=(), stream=None):
    """A logger writing INFO+ to the console and, if log_file is given, DEBUG+ to that file (appended)."""
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    for old in list(logger.filters):
        logger.removeFilter(old)
    logger.addFilter(Redactor(secrets))

    stream = stream or sys.stdout
    try:   # Hindi topics must never crash logging on a console that is not UTF-8
        stream.reconfigure(errors='replace')
    except (AttributeError, ValueError, OSError):
        pass
    console = logging.StreamHandler(stream)
    console.setLevel(logging.INFO)
    console.setFormatter(logging.Formatter(FORMAT, '%H:%M:%S'))
    logger.addHandler(console)

    if log_file:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, mode='a', encoding='utf-8')
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(logging.Formatter(FORMAT, '%Y-%m-%d %H:%M:%S'))
        logger.addHandler(file_handler)
    return logger


def log_exception(log, message):
    """An ERROR line on the console and in the file; the traceback goes to the file only (DEBUG)."""
    log.error(message)
    log.debug('Traceback:\n' + traceback.format_exc().rstrip())
