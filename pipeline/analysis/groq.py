"""A synchronous Groq chat client for JSON responses, with bounded retries and model fallback."""

import json
import math
import time

from .http import ApiError, request_json

URL = 'https://api.groq.com/openai/v1/chat/completions'
DEFAULT_MODELS = ('openai/gpt-oss-120b', 'openai/gpt-oss-20b')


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
    def __init__(self, env, *, request=request_json, sleep=time.sleep, clock=time.monotonic):
        self.keys = _values(*(env.get(name, '') for name in (
            'GROQ_API_KEYS', 'GROQ_API_KEY', 'GROQ_API_KEY_1', 'GROQ_API_KEY_2', 'GROQ_API_KEY_3')))
        self.models = _values(env.get('GROQ_MODELS', '')) or list(DEFAULT_MODELS)
        self.request, self.sleep, self.clock = request, sleep, clock
        self._key = 0
        self._next_call = 0.0
        self._auth_error = None

    def complete_json(self, system, data):
        """Return (JSON object, model). Keep all user-controlled text in a separate data message."""
        if not self.keys:
            raise GroqError('missing GROQ_API_KEY')
        if self._auth_error:
            raise GroqError(self._auth_error)
        messages = [{'role': 'system', 'content': system},
                    {'role': 'user', 'content': json.dumps(data, ensure_ascii=False)}]
        failure = 'no available model'
        models = list(self.models)
        limited = 0
        # Try keys independently of models. Advancing both in lockstep misses valid pairs.
        for attempt in range(len(models) * max(2, len(self.keys))):
            if not models:
                break
            cancelled = getattr(self, 'cancelled', None)
            if cancelled is not None and cancelled.is_set():
                raise GroqError('Job stopped')
            model = models.pop(0)
            payload = {'model': model, 'messages': messages, 'temperature': 0.2,
                       'response_format': {'type': 'json_object'}, 'max_completion_tokens': 3000}
            if model.startswith('openai/gpt-oss-'):
                payload.update(reasoning_effort='low', include_reasoning=False)
            wait = self._next_call - self.clock()
            if wait > 0:
                if cancelled is None:
                    self.sleep(wait)
                elif cancelled.wait(wait):
                    raise GroqError('Job stopped')
            self._next_call = self.clock() + 1
            try:
                response = self.request('POST', URL, json=payload,
                                        headers={'Authorization': f'Bearer {self.keys[self._key]}'})
                return _content(response), model
            except GroqError as error:
                failure = str(error)
            except ApiError as error:
                failure = str(error)
                if error.status in (401, 403):
                    self._auth_error = f'authentication failed ({error.status})'
                    raise GroqError(self._auth_error) from None
                if error.status in (400, 404, 413, 422):
                    limited = 0
                    continue  # this model cannot serve the request
                if error.status == 429:
                    self._key = (self._key + 1) % len(self.keys)
                    limited += 1
                    delay = _retry_seconds(error.retry_after)
                else:
                    delay = 2 ** min(attempt, 3)
                self._next_call = max(self._next_call, self.clock() + delay)
                if error.status == 429 and limited < len(self.keys):
                    models.insert(0, model)
                    continue
            limited = 0
            models.append(model)
        raise GroqError(f'Groq request failed ({failure})')
