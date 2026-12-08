"""Error diagnosis: known-error rules first, Claude for errors no rule recognises."""

from pipeline.diagnosis.engine import Diagnoser, build_context, parse_traceback

__all__ = ['Diagnoser', 'build_context', 'parse_traceback']
