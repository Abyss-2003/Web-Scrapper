"""Authenticated worker API. Never log headers or backend response bodies."""
import re
from urllib.parse import urlsplit

import requests


class LostLease(Exception):
    pass


class Rejected(Exception):
    pass


class Unavailable(Exception):
    pass


class Client:
    def __init__(self, env):
        base = env.get('BACKEND_API_URL', '').strip().rstrip('/')
        url = urlsplit(base)
        local = url.scheme == 'http' and url.hostname in ('localhost', '127.0.0.1', '::1')
        if not url.hostname or url.username or url.password or url.query or url.fragment or (
                not local and url.scheme != 'https'):
            raise ValueError('Set BACKEND_API_URL to an HTTPS origin or local test server.')
        self.url = base + '/api/scraper/jobs/'
        self.token = env.get('SCRAPER_API_TOKEN', '').strip()
        self.machine = env.get('SCRAPER_MACHINE_ID', '').strip()
        if len(self.token) < 32 or not re.fullmatch(r'[\w.-]{1,80}', self.machine, re.ASCII):
            raise ValueError('Set SCRAPER_MACHINE_ID and a SCRAPER_API_TOKEN of at least 32 characters.')

    def request(self, action, job=None, payload=None):
        headers = {'Authorization': 'Bearer ' + self.token}
        if job:
            headers['X-Job-Lease'] = job['lease']
            action = job['jobId'] + '/' + action
        try:
            response = requests.request('PUT' if action.endswith('/analysis') else 'POST',
                                        self.url + action, json=payload or {}, headers=headers,
                                        timeout=(5, 12), allow_redirects=False)
            if response.status_code == 409:
                raise LostLease()
            if response.status_code in (400, 413, 422):
                raise Rejected(f'{action} HTTP {response.status_code}')
            if response.status_code != 200:
                raise Unavailable(f'HTTP {response.status_code}')
            return response.json()
        except (requests.RequestException, ValueError):
            raise Unavailable('Backend unreachable or invalid response') from None

    def claim(self):
        job = self.request('claim', payload={'machineId': self.machine})
        if job is None:
            return None
        if (not isinstance(job, dict) or not re.fullmatch('[0-9a-f]{24}', str(job.get('jobId')))
                or not isinstance(job.get('lease'), str) or not isinstance(job.get('topic'), str)
                or not isinstance(job.get('keywords'), list) or not isinstance(job.get('platforms'), list)
                or not set(job['platforms']).intersection({'x', 'instagram', 'reddit'})
                or not set(job['platforms']) <= {'x', 'instagram', 'reddit', 'youtube'}
                or type(job.get('maxRuntimeMinutes')) is not int or not 1 <= job['maxRuntimeMinutes'] <= 1440):
            raise Rejected('invalid job')
        return job
