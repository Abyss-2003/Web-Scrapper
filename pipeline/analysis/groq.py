"""A synchronous Groq chat client for JSON responses, with bounded retries and model fallback."""

import json
import math
import re
import sys
import time
import traceback

from pipeline.util import redact
from .http import ApiError, request_json

URL = 'https://api.groq.com/openai/v1/chat/completions'
DEFAULT_MODELS = ('openai/gpt-oss-120b', 'qwen/qwen3.8-27b', 'openai/gpt-oss-20b')


class GroqError(Exception):
    """A safe error for the analysis report."""


def _values(*values):
    return list(dict.fromkeys(item.strip() for value in values for item in value.split(',') if item.strip()))


def _retry_seconds(value):
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return 5
    return min(60, seconds) if math.isfinite(seconds) and seconds > 0 else 5


def _provider_reason(error):
    reason = getattr(error, 'reason', '')
    if isinstance(reason, str) and re.fullmatch(r'[A-Za-z0-9_.-]{1,80}', reason):
        return reason
    return None


def _content(response):
    try:
        choice = response['choices'][0]
        text = choice['message']['content']
        if choice.get('finish_reason') == 'length' or not isinstance(text, str):
            raise ValueError
        result = json.loads(text)
        if not isinstance(result, dict) or not result:
            raise ValueError
        return result
    except (ValueError, KeyError, IndexError, TypeError, RecursionError):
        raise GroqError('invalid JSON completion') from None


class GroqClient:
    def __init__(self, env, *, request=request_json, sleep=time.sleep, clock=time.monotonic, event_log=None):
        self.keys = _values(*(env.get(name, '') for name in (
            'GROQ_API_KEYS', 'GROQ_API_KEY', 'GROQ_API_KEY_1', 'GROQ_API_KEY_2', 'GROQ_API_KEY_3')))
        self.models = _values(env.get('GROQ_MODELS', '')) or list(DEFAULT_MODELS)
        self.request, self.sleep, self.clock = request, sleep, clock
        self.event_log = event_log
        self._key = 0
        self._next_call = 0.0
        self._auth_error = None
        self._model_retry_at = {}

    def _log(self, level, message, **data):
        details = {key: value for key, value in data.items() if value is not None}
        if self.event_log is not None:
            self.event_log.emit(f'Groq {message}', component='analysis:groq', level=level, kind='groq',
                                data=details or None)
            return
        context = ', '.join(f'{key}={value}' for key, value in details.items())
        suffix = f' ({context})' if context else ''
        stream = sys.stderr if level in ('warning', 'error', 'critical') else sys.stdout
        print(f'[Groq] {message}{suffix}', file=stream, flush=True)

    def _exception_details(self, error):
        message = redact(str(error))
        trace = redact(''.join(traceback.format_exception(type(error), error, error.__traceback__)))
        for key in self.keys:
            if len(key) >= 8:
                message = message.replace(key, '[redacted-key]')
                trace = trace.replace(key, '[redacted-key]')
        return {
            'exception_type': type(error).__name__,
            'exception_message': message[:1000],
            'traceback': trace[:6000],
        }

    def _wait(self, seconds, model, attempt, cancelled, purpose):
        if seconds <= 0:
            return
        try:
            stopped = cancelled.wait(seconds) if cancelled is not None else False
            if cancelled is None:
                self.sleep(seconds)
        except Exception as error:
            details = self._exception_details(error)
            self._log('error', f'{purpose} wait failed: {details["exception_message"]}',
                      model=model, attempt=attempt, **details)
            raise
        if stopped:
            self._log('warning', f'request cancelled while waiting for {purpose}',
                      model=model, attempt=attempt)
            raise GroqError('Job stopped')

    def complete_json(self, system, data):
        """Return (JSON object, model). Keep all user-controlled text in a separate data message."""
        if not self.keys:
            self._log('error', 'request unavailable: missing GROQ_API_KEY')
            raise GroqError('missing GROQ_API_KEY')
        if self._auth_error:
            self._log('error', 'request unavailable after authentication failure', error=self._auth_error)
            raise GroqError(self._auth_error)
        messages = [{'role': 'system', 'content': system},
                    {'role': 'user', 'content': json.dumps(data, ensure_ascii=False)}]
        failure = 'no available model'
        now = self.clock()
        models = [model for model in self.models if self._model_retry_at.get(model, 0) <= now]
        if not models:
            model = min(self.models, key=lambda candidate: self._model_retry_at.get(candidate, 0))
            wait = max(0, self._model_retry_at[model] - now)
            cancelled = getattr(self, 'cancelled', None)
            self._log('warning', 'all models are rate-limited; waiting for the earliest model cooldown',
                      model=model, retry_seconds=wait)
            self._wait(wait, model, 1, cancelled, 'model cooldown')
            self._model_retry_at.pop(model, None)
            models = [model]
        limited = 0
        last_error_details = {}
        # Try keys independently of models. Advancing both in lockstep misses valid pairs.
        max_attempts = len(models) * max(2, len(self.keys))
        for attempt in range(max_attempts):
            if not models:
                break
            cancelled = getattr(self, 'cancelled', None)
            if cancelled is not None and cancelled.is_set():
                self._log('warning', 'request cancelled before sending', attempt=attempt + 1)
                raise GroqError('Job stopped')
            model = models.pop(0)
            payload = {'model': model, 'messages': messages, 'temperature': 0.2,
                       'response_format': {'type': 'json_object'}, 'max_completion_tokens': 3000}
            if model.startswith('openai/gpt-oss-'):
                payload.update(reasoning_effort='low', include_reasoning=False)
            wait = self._next_call - self.clock()
            self._wait(wait, model, attempt + 1, cancelled, 'request interval')
            self._next_call = self.clock() + 1
            started = self.clock()
            request_context = {'model': model, 'attempt': attempt + 1, 'max_attempts': max_attempts,
                               'key_index': self._key + 1, 'key_count': len(self.keys)}
            self._log('info', 'request started', **request_context)
            try:
                response = self.request('POST', URL, json=payload,
                                        headers={'Authorization': f'Bearer {self.keys[self._key]}'})
                result = _content(response)
            except GroqError as error:
                failure = str(error)
                last_error_details = self._exception_details(error)
                self._log('warning', f'response rejected: {last_error_details["exception_message"]}; '
                          'trying another model',
                          **request_context, duration_ms=round(max(0, self.clock() - started) * 1000),
                          error=failure, **last_error_details)
            except ApiError as error:
                failure = str(error)
                last_error_details = self._exception_details(error)
                if error.status in (401, 403):
                    self._auth_error = f'authentication failed ({error.status})'
                    self._log('error', f'request failed: authentication error ({failure})', **request_context,
                              duration_ms=round(max(0, self.clock() - started) * 1000), status=error.status,
                              provider_reason=_provider_reason(error), **last_error_details)
                    raise GroqError(self._auth_error) from None
                if error.status in (400, 404, 413, 422):
                    self._log('warning', f'model rejected request ({failure}); trying another model',
                              **request_context,
                              duration_ms=round(max(0, self.clock() - started) * 1000), error=failure,
                              status=error.status, provider_reason=_provider_reason(error), **last_error_details)
                    limited = 0
                    continue  # this model cannot serve the request
                if error.status == 429:
                    self._key = (self._key + 1) % len(self.keys)
                    limited += 1
                    delay = _retry_seconds(error.retry_after)
                    if limited < len(self.keys):
                        self._next_call = max(self._next_call, self.clock() + delay)
                        self._log('warning', f'{failure}; retrying the model with another API key',
                                  **request_context, duration_ms=round(max(0, self.clock() - started) * 1000),
                                  status=error.status, provider_reason=_provider_reason(error),
                                  retry_seconds=delay, next_key_index=self._key + 1,
                                  **last_error_details)
                        models.insert(0, model)
                        continue
                    self._model_retry_at[model] = max(self._model_retry_at.get(model, 0),
                                                      self.clock() + delay)
                    if models:
                        self._log('warning', f'{failure}; switching from rate-limited model to fallback',
                                  **request_context, duration_ms=round(max(0, self.clock() - started) * 1000),
                                  status=error.status, provider_reason=_provider_reason(error),
                                  retry_seconds=delay, next_model=models[0], **last_error_details)
                        limited = 0
                        continue
                    next_model = min(self.models, key=lambda candidate: self._model_retry_at.get(candidate, 0))
                    cooldown = max(0, self._model_retry_at[next_model] - self.clock())
                    self._log('warning', f'{failure}; no immediate fallback, waiting for the earliest model '
                              'cooldown',
                              **request_context, duration_ms=round(max(0, self.clock() - started) * 1000),
                              status=error.status, provider_reason=_provider_reason(error),
                              retry_seconds=cooldown, next_model=next_model, **last_error_details)
                    self._wait(cooldown, next_model, attempt + 1, cancelled, 'model cooldown')
                    models = [candidate for candidate in self.models
                              if self._model_retry_at.get(candidate, 0) <= self.clock()]
                    if not models:
                        models = [next_model]
                    limited = 0
                    continue
                else:
                    delay = 2 ** min(attempt, 3)
                    self._next_call = max(self._next_call, self.clock() + delay)
                    self._log('warning', f'request failed ({failure}); scheduling retry or fallback',
                              **request_context, duration_ms=round(max(0, self.clock() - started) * 1000),
                              error=failure, status=error.status, provider_reason=_provider_reason(error),
                              retry_seconds=delay, **last_error_details)
            except Exception as error:
                last_error_details = self._exception_details(error)
                self._log('error', f'request failed unexpectedly: {last_error_details["exception_message"]}',
                          **request_context,
                          duration_ms=round(max(0, self.clock() - started) * 1000),
                          **last_error_details)
                raise
            else:
                self._model_retry_at.pop(model, None)
                self._log('info', 'request succeeded', **request_context,
                          duration_ms=round(max(0, self.clock() - started) * 1000))
                return result, model
            limited = 0
            models.append(model)
        self._log('error', f'request attempts exhausted: {failure}', attempts=max_attempts,
                  error=failure, **last_error_details)
        raise GroqError(f'Groq request failed ({failure})')
