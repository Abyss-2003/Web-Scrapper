"""Shared JSON transport. Never expose provider response bodies, request URLs or credentials in errors."""

import requests


class ApiError(Exception):
    def __init__(self, status=None, *, reason='', retry_after=None):
        self.status = status
        self.reason = reason
        self.retry_after = retry_after
        super().__init__(f'HTTP {status}' if status else 'network error')


def request_json(method, url, **kwargs):
    kwargs.setdefault('allow_redirects', False)
    kwargs.setdefault('timeout', (5, 45))
    try:
        response = requests.request(method, url, **kwargs)
    except (requests.RequestException, UnicodeError):
        raise ApiError() from None
    try:
        body = response.json()
    except (ValueError, RecursionError):
        body = None
    if not 200 <= response.status_code < 300 or not isinstance(body, dict):
        # YouTube uses HTTP 403 for both per-video restrictions and exhausted project quota.
        try:
            reason = body['error']['errors'][0]['reason']
        except (KeyError, IndexError, TypeError):
            reason = ''
        raise ApiError(response.status_code, reason=reason, retry_after=response.headers.get('Retry-After'))
    return body
