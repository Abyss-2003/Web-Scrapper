"""The agent contract: names and values shared by the control plane, workers, the SDK and the dashboard.

Anything a teammate's collector must know lives here (and is mirrored in sdk/pipeline_sdk.py and
INTEGRATION_GUIDE.md). Change it only with a CONTRACT_VERSION bump.
"""

CONTRACT_VERSION = 1

# A collector that imports the SDK prints one JSON object per line after this prefix on stdout.
EVENT_PREFIX = '@@PIPELINE '

# Environment variables every agent process receives.
ENV_RUN_ID = 'PIPELINE_RUN_ID'
ENV_TASK_ID = 'PIPELINE_TASK_ID'
ENV_TOPIC = 'PIPELINE_TOPIC'
ENV_PLATFORM = 'PIPELINE_PLATFORM'
ENV_OUTPUT_DIR = 'PIPELINE_OUTPUT_DIR'
ENV_ATTEMPT = 'PIPELINE_ATTEMPT'
ENV_STOP_FILE = 'PIPELINE_STOP_FILE'      # created by the worker to ask the agent to stop gracefully
ENV_PARAMS = 'PIPELINE_PARAMS'            # JSON object with the platform's params from pipeline.json


class TaskState:
    QUEUED = 'queued'            # waiting for a worker
    RUNNING = 'running'          # leased by a worker, agent process alive
    RETRY_WAIT = 'retry_wait'    # an attempt failed; next attempt scheduled at next_attempt_at
    BLOCKED = 'blocked'          # needs a human (login, 2FA, CAPTCHA) or the platform is paused
    SUCCEEDED = 'succeeded'
    PARTIAL = 'partial'          # finished with some data, but short of the target or cut by a time limit
    FAILED = 'failed'            # retries exhausted or a non-retryable error
    CANCELLED = 'cancelled'


TERMINAL_STATES = {TaskState.SUCCEEDED, TaskState.PARTIAL, TaskState.FAILED, TaskState.CANCELLED}
# Finished tasks that may have rows. A stopped (cancelled) task keeps what it collected; the merger also reads
# unfinished tasks from live snapshots, so every task with a data file is merged.
DATA_STATES = {TaskState.SUCCEEDED, TaskState.PARTIAL, TaskState.FAILED, TaskState.CANCELLED}
ACTIVE_STATES = {TaskState.QUEUED, TaskState.RUNNING, TaskState.RETRY_WAIT}


class AgentStatus:
    STARTING = 'starting'
    RUNNING = 'running'
    WAITING = 'waiting'          # alive and deliberately idle (rate-limit reset, cooldown)
    NEEDS_HUMAN = 'needs_human'  # alive but blocked on a person (sign in, verification code)
    STALLED = 'stalled'
    STOPPING = 'stopping'


# Attempt outcomes reported by a worker when an agent process ends.
class Outcome:
    SUCCESS = 'success'
    PARTIAL = 'partial'
    FAILED = 'failed'
    STALLED = 'stalled'
    TIMEOUT = 'timeout'
    CANCELLED = 'cancelled'
    SPAWN_ERROR = 'spawn_error'
    LOST = 'lost'                # worker vanished; decided by the control plane, never reported


# Remediations the healer may apply. Diagnoses (rules or Claude) pick from this closed set only,
# so nothing a model writes can make the pipeline run arbitrary commands.
AUTO_ACTIONS = (
    'retry',                # retry with exponential backoff
    'retry_after_network',  # wait until the internet probe succeeds, then retry
    'restart_fresh',        # retry now with a fresh process and browser
    'wait_rate_limit',      # wait for the platform's reset, then retry (does not use up an attempt)
    'cooldown_platform',    # stop sending this platform work for a while, then probe with one task
    'pause_platform',       # stop this platform until a human clicks Resume
    'skip_task',            # give up on this task, keep going with the rest
    'none',                 # informational, nothing to do
)

SEVERITIES = ('info', 'warning', 'error', 'critical')

# Unified dataset columns (see merger.py for how platform columns are mapped onto them).
UNIFIED_COMMENT_COLUMNS = [
    'record_id', 'platform', 'topic', 'parent_topic', 'comment_id', 'comment_url', 'parent_post_id', 'parent_post_url',
    'parent_comment_id', 'depth', 'author', 'text', 'created_at_utc', 'collected_at_utc',
    'like_count', 'reply_count', 'share_count', 'view_count', 'language', 'hashtags', 'mentions', 'media',
    'platform_extra', 'run_id', 'task_id', 'source_file', 'csv_escaped_fields',
]
UNIFIED_POST_COLUMNS = [
    'record_id', 'platform', 'topic', 'parent_topic', 'post_id', 'post_url', 'author', 'title', 'text', 'created_at_utc',
    'collected_at_utc', 'like_count', 'reply_count', 'share_count', 'view_count', 'language', 'hashtags',
    'mentions', 'media', 'community', 'platform_extra', 'run_id', 'task_id', 'source_file', 'csv_escaped_fields',
]
