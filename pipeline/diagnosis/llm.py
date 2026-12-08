"""Optional Claude diagnosis for errors no rule recognises.

Turned on when the `anthropic` package is installed and credentials resolve (ANTHROPIC_API_KEY, or an
`ant auth login` profile). Everything sent is redacted first (credentials, emails, your Windows user
name), each distinct error is asked about once (cached by fingerprint), and a per-run cap bounds cost.
Claude may only choose an action from contract.AUTO_ACTIONS, so its answer can steer the healer but
can never make the pipeline run commands.
"""

import importlib.util
import json
import threading

from pipeline.contract import AUTO_ACTIONS, SEVERITIES
from pipeline.util import redact

CATEGORIES = ['network', 'rate_limit', 'auth', 'bot_challenge', 'browser', 'selector_or_layout', 'parsing',
              'filesystem', 'environment', 'code_bug', 'resource', 'data', 'hang', 'unknown']

SCHEMA = {
    'type': 'object',
    'properties': {
        'title': {'type': 'string', 'description': 'Short name of the problem, under 70 characters.'},
        'category': {'type': 'string', 'enum': CATEGORIES},
        'severity': {'type': 'string', 'enum': list(SEVERITIES)},
        'explanation': {'type': 'string', 'description': 'What happened and the most likely root cause, 1-3 sentences.'},
        'fix': {'type': 'array', 'items': {'type': 'string'},
                'description': 'Concrete steps, most useful first; name the file:line and the change when visible.'},
        'action': {'type': 'string', 'enum': list(AUTO_ACTIONS)},
        'transient': {'type': 'boolean'},
        'needs_human': {'type': 'boolean'},
        'confidence': {'type': 'number', 'description': '0 to 1'},
    },
    'required': ['title', 'category', 'severity', 'explanation', 'fix', 'action', 'transient', 'needs_human', 'confidence'],
    'additionalProperties': False,
}

SYSTEM_PROMPT = """You diagnose failures in a data-collection pipeline. Three collectors (X, Instagram, Reddit) are
Python or Node programs that drive a real Chrome browser with Playwright on Windows to collect public comments
for a search topic and write CSV files. A worker runs each collector as a subprocess; a healer applies one
automatic action per failure. You receive the platform, the exit code, the traceback, and the collector's last
output lines.

Answer with the root cause and a fix a student developer can apply right away:
- Name the exact file:line and the code change when the traceback shows it.
- Prefer the simplest explanation the evidence supports; say how confident you are.
- Choose the safest action that is likely to work:
  retry (transient, backoff) | retry_after_network (connection problems) | restart_fresh (browser state looks bad) |
  wait_rate_limit (throttling) | cooldown_platform (temporary block) | pause_platform (needs a person or a code fix) |
  skip_task (this topic cannot work) | none (harmless).
- Never suggest getting around CAPTCHAs, bot checks, or platform protections; for those choose pause_platform.
- Keep the explanation under 3 sentences and the fix under 5 steps."""


class ClaudeDiagnoser:
    def __init__(self, model='claude-opus-5-5', effort='high', max_calls=20, timeout=90.0):
        self.model = model
        self.effort = effort
        self.max_calls = max_calls
        self.timeout = timeout
        self.calls = 0
        self._client = None
        self._disabled_reason = None
        self._lock = threading.Lock()

    def available(self):
        if self._disabled_reason:
            return False, self._disabled_reason
        if importlib.util.find_spec('anthropic') is None:
            return False, 'the anthropic package is not installed (pip install anthropic)'
        if self.calls >= self.max_calls:
            return False, f'per-run limit of {self.max_calls} Claude diagnoses reached'
        return True, None

    def _get_client(self):
        with self._lock:
            if self._client is None:
                import anthropic
                self._client = anthropic.Anthropic(timeout=self.timeout, max_retries=2)
            return self._client

    @staticmethod
    def build_prompt(context):
        lines = '\n'.join(context.get('tail', [])[-60:])
        parts = [
            f'Platform: {context.get("platform_name")} ({context.get("platform")})',
            f'Collector stage: {context.get("stage") or "unknown"}',
            f'Attempt: {context.get("attempt")} of {context.get("max_attempts")}; same error {context.get("repeat_count", 1)} time(s) in a row',
            f'Exit code: {context.get("exit_code")}',
            f'Worker note: {context.get("marker") or "-"}',
            f'Deepest frame in collector code: {context.get("frame")}',
            '', 'Traceback:', (context.get('traceback') or '(none captured)')[-6000:],
            '', 'Last output lines:', lines[-8000:] or '(none)',
        ]
        return redact('\n'.join(parts), hide_user_paths=True)

    def diagnose(self, context):
        available, reason = self.available()
        if not available:
            return None
        import anthropic
        with self._lock:
            self.calls += 1
        client = self._get_client()
        try:
            response = client.beta.messages.create(
                model=self.model,
                max_tokens=16000,
                betas=['server-side-fallback-2026-07-01'],
                fallbacks='default',
                system=SYSTEM_PROMPT,
                output_config={'effort': self.effort, 'format': {'type': 'json_schema', 'schema': SCHEMA}},
                messages=[{'role': 'user', 'content': self.build_prompt(context)}],
            )
        except anthropic.AuthenticationError:
            self._disabled_reason = 'no valid Anthropic credentials (set ANTHROPIC_API_KEY or run `ant auth login`)'
            return None
        except anthropic.PermissionDeniedError:
            self._disabled_reason = 'the Anthropic API key lacks permission for this model'
            return None
        except anthropic.NotFoundError:
            self._disabled_reason = f'model {self.model} not available to this key'
            return None
        except anthropic.RateLimitError:
            return None
        except anthropic.APIStatusError:
            return None
        except anthropic.APIConnectionError:
            return None
        except TypeError as error:
            # Raised by the SDK when no credentials can be resolved at all.
            self._disabled_reason = f'Anthropic client not configured ({error})'
            return None
        if response.stop_reason == 'refusal':
            return None
        text = next((block.text for block in response.content if block.type == 'text'), None)
        if not text:
            return None
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            return None
        if data.get('action') not in AUTO_ACTIONS:
            data['action'] = 'retry'
        if data.get('severity') not in SEVERITIES:
            data['severity'] = 'error'
        data['confidence'] = max(0.0, min(1.0, float(data.get('confidence') or 0.5)))
        data['fix'] = [str(step) for step in (data.get('fix') or [])][:6]
        data['counts_as_failure'] = data['action'] not in ('wait_rate_limit', 'retry_after_network', 'none')
        data['retry_delay'] = None
        data['cooldown_minutes'] = 15 if data['action'] == 'cooldown_platform' else None
        data['escalated'] = False
        data['evidence'] = context.get('exception', '')[:300]
        data['model'] = getattr(response, 'model', self.model)
        return data
