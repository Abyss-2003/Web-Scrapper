"""Known-error knowledge base for Playwright collectors on Windows (X, Instagram, Reddit).

Each rule recognises one failure, explains it in plain words, lists the fix, and names the automatic
action the healer takes (one of contract.AUTO_ACTIONS). Rules are tried in order: the most specific
first, catch-alls last. Text in {braces} is filled from the error (named regex groups) and the task.

To teach the pipeline a new error: add a Rule here (and a test in tests/test_diagnosis.py).
"""

from dataclasses import dataclass, field
import re

from pipeline.contract import AUTO_ACTIONS, SEVERITIES


@dataclass
class Rule:
    id: str
    title: str
    category: str
    severity: str
    patterns: list
    explanation: str
    fix: list
    action: str = 'retry'
    transient: bool = True
    needs_human: bool = False
    retry_delay: int = None          # seconds before the retry (default: the manifest's backoff)
    cooldown_minutes: int = None     # for cooldown_platform
    platforms: tuple = None          # limit to these platforms (None = all)
    escalate_after: int = None       # same error this many times in a row -> escalation applies
    escalation: str = None
    escalated_action: str = None
    counts_as_failure: bool = True   # False: does not use up one of the task's attempts
    confidence: float = 0.9
    compiled: list = field(default_factory=list, repr=False)

    def __post_init__(self):
        assert self.action in AUTO_ACTIONS, self.id
        assert self.escalated_action in (None, *AUTO_ACTIONS), self.id
        assert self.severity in SEVERITIES, self.id
        self.compiled = [re.compile(pattern, re.IGNORECASE | re.MULTILINE) for pattern in self.patterns]

    def match(self, text, platform=None):
        if self.platforms and platform not in self.platforms:
            return None
        for regex in self.compiled:
            found = regex.search(text)
            if found:
                return found
        return None


RULES = [
    # ------------------------------------------------------------------ synthesized by the worker
    Rule('spawn_failed', 'Collector could not be started', 'environment', 'critical',
         [r'SPAWN_ERROR: (?P<detail>.+)'],
         'The worker could not start the collector process: {detail}. The command or working folder '
         'in the agent manifest does not exist on this machine.',
         ['Open {manifest} and check "command" (the first item must be the Python of the collector\'s '
          'virtual environment, e.g. .venv\\Scripts\\python.exe) and "cwd" (the collector\'s folder: {cwd}).',
          'Paths in "command" are relative to "cwd". Set an environment variable in .env instead of '
          'hard-coding a machine-specific path.',
          'Then click Resume on the {platform_name} card.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.97),
    Rule('stalled', 'Collector stopped making progress', 'hang', 'warning',
         [r'STALL: no output or progress for (?P<seconds>\d+)'],
         'The {platform_name} collector was alive but printed nothing and wrote no data for {seconds} s, '
         'so the worker killed it. Typical causes: a dialog in the browser window (cookie banner, '
         '"save password", app-install prompt), an endless spinner, or a wait the collector did not announce.',
         ['Nothing to do now: the browser was closed and the task restarted with a fresh one. Data already '
          'saved is kept; collectors that resume (like X) continue where they stopped.',
          'If this repeats, watch the Chrome window during the next attempt for a dialog or page that '
          'blocks the collector, and dismiss it in code (e.g. page.get_by_role("button", name="Not now").click()).',
          'If the collector legitimately goes quiet for longer, raise timeouts.stall_seconds in {manifest}, '
          'or print a progress line / call reporter.waiting() before long pauses.'],
         action='restart_fresh', escalate_after=3,
         escalation='The same task stalled {repeat_count} times in a row; a page or dialog is probably blocking it.',
         confidence=0.85),
    Rule('task_timeout', 'Task hit its time limit', 'limit', 'warning',
         [r'TASK_TIMEOUT: exceeded (?P<minutes>\d+) minutes'],
         'The task ran longer than timeouts.max_task_minutes ({minutes} min) and was stopped. What it '
         'collected so far is kept and merged.',
         ['Raise timeouts.max_task_minutes in {manifest} if long runs are expected, or lower the per-topic '
          'limits in pipeline.json so a task fits in the window.'],
         action='skip_task', transient=False, confidence=0.95),
    Rule('output_missing', 'Collector finished without writing its CSV', 'contract', 'error',
         [r'OUTPUT_MISSING: (?P<detail>.+)'],
         'The collector exited, but the file the pipeline expects was not there: {detail}.',
         ['Make the collector write into the folder it is given: the {{output_dir}} placeholder in '
          '"command", or the PIPELINE_OUTPUT_DIR environment variable.',
          'If the collector always writes to a fixed place, add "collect_from" in {manifest} so the '
          'worker copies the file from there.',
          'Check the file name in "output" in {manifest} (comments.csv by default).'],
         action='retry', escalate_after=2, escalated_action='pause_platform',
         escalation='Every attempt ended without the expected file, so this is a configuration problem, not bad luck.',
         confidence=0.9),
    Rule('no_data', 'Collector finished but collected nothing', 'data', 'warning',
         [r'NO_DATA: (?P<detail>.+)'],
         'The collector reported success but its comments file has no rows ({detail}). Either nothing '
         'matched "{topic}" on {platform_name}, or the selectors silently matched nothing because the page changed.',
         ['Search "{topic}" on {platform_name} by hand: if there are posts with comments, the collector\'s '
          'selectors are out of date.',
          'If other topics also come back empty, treat it as a layout change: update the selectors.',
          'A topic that is simply too narrow can be ignored; the other platforms are unaffected.'],
         action='skip_task', transient=False, confidence=0.7),

    # ------------------------------------------------------------------ accounts and access
    # Instagram collector (collectors/instagram): its own wording, so the fixes can be specific.
    Rule('instagram_flagged', 'Instagram flagged the account', 'auth', 'critical',
         [r'Instagram flagged this account'],
         'Instagram answered with a security check (checkpoint) instead of data, so the collector stopped at once '
         'rather than push on and risk a longer block. Everything collected so far is saved.',
         ['Open instagram.com in a normal browser with this account and complete the check.',
          'Then leave the account alone for a few hours: repeated attempts extend such blocks.',
          'Click Resume on the Instagram card. Unfinished posts continue where they stopped.'],
         action='pause_platform', transient=False, needs_human=True, platforms=('instagram',), confidence=0.97),
    Rule('instagram_signin_timeout', 'Instagram sign-in was not completed', 'auth', 'critical',
         [r'Instagram sign-in did not finish within'],
         'The collector had no valid Instagram session, and nobody finished signing in (or the verification '
         'code / security check) in its browser window within 5 minutes.',
         ['Sign in once: {login_help}', 'Then click Resume on the Instagram card.'],
         action='pause_platform', transient=False, needs_human=True, platforms=('instagram',), confidence=0.95),
    Rule('instagram_no_posts', 'Instagram search found no posts', 'data', 'warning',
         [r'Instagram search found no posts'],
         'Instagram\'s keyword search showed no posts for this topic, also without spaces. That is often '
         'temporary (Instagram serves an empty grid under load or to a throttled account), so the topic is '
         'tried again in a few minutes.',
         ['Nothing to do now: the task is retried automatically.',
          'If every topic comes back empty, search by hand in the collector\'s browser: an empty result there too '
          'means the account\'s search is limited for a while.'],
         action='retry', retry_delay=180, escalate_after=3, escalated_action='skip_task',
         escalation='Three searches in a row found nothing, so the topic is skipped; it is probably too narrow '
                    'for Instagram (try other words).',
         platforms=('instagram',), confidence=0.85),
    # Reddit collector (collectors/reddit): it reads signed out and asks for a sign-in only when Reddit refuses.
    Rule('reddit_blocked', 'Reddit blocked the collector', 'blocked', 'critical',
         [r'Reddit blocked the requests'],
         'Reddit refused the requests ("blocked by network security") even with a signed-in session, so the '
         'collector stopped at once instead of pushing on. Everything collected so far is saved.',
         ['Open reddit.com in a normal browser with the same account and check that it works there.',
          'Leave Reddit alone for an hour or so: blocks like this pass, and repeated attempts extend them.',
          'If it keeps happening, sign in again ({login_help}), then click Resume on the Reddit card.'],
         action='pause_platform', transient=False, needs_human=True, platforms=('reddit',), confidence=0.95),
    Rule('reddit_signin_timeout', 'Reddit sign-in was not completed', 'auth', 'critical',
         [r'Reddit sign-in did not finish within'],
         'The collector had no valid Reddit session (none saved yet, or it expired) and Reddit refuses signed-out '
         'requests, so it asked for a sign-in in its browser window, but nobody signed in within 5 minutes.',
         ['Sign in once: {login_help}', 'Then click Resume on the Reddit card.'],
         action='pause_platform', transient=False, needs_human=True, platforms=('reddit',), confidence=0.95),
    # X collector (collectors/x): signs in from auth/x_auth.json, automatically with accounts.json's X account.
    Rule('x_signin_timeout', 'X sign-in was not completed', 'auth', 'critical',
         [r'X sign-in did not finish within'],
         'The collector had no valid X session (none saved yet, or X ended it) and nobody finished signing in (or '
         'the code / check X asked for) in its browser window within 5 minutes.',
         ['Sign in once: {login_help}', 'Then click Resume on the X card.'],
         action='pause_platform', transient=False, needs_human=True, platforms=('x',), confidence=0.95),
    Rule('x_session_ended', 'X signed the collector out mid-run', 'auth', 'warning',
         [r'X signed the browser out during'],
         'X ended the session while the collector was searching or reading threads (it showed its sign-in page). '
         'Everything collected so far is saved.',
         ['Nothing to do if the X username and password are in accounts.json: the next attempt signs in by itself.',
          'Otherwise sign in once: {login_help}'],
         action='restart_fresh', retry_delay=60, escalate_after=2, escalated_action='pause_platform',
         escalation='X signed the collector out again right after signing in: sign in by hand ({login_help}).',
         platforms=('x',), confidence=0.9),
    Rule('reddit_search_failed', 'Reddit search kept failing', 'network', 'warning',
         [r"Reddit search failed for '[^'\n]*': (?![^\n]*rate-limited)"],
         'Reddit\'s search did not answer properly, even after the collector\'s own retries (timeouts or server '
         'errors). That is usually a passing problem on Reddit\'s side or with the connection.',
         ['Nothing to do: the topic is tried again after the backoff.',
          'If every topic fails, watch the collector\'s browser window during the next attempt: old.reddit.com '
          'should load there.'],
         action='retry', platforms=('reddit',), confidence=0.85),
    Rule('bad_credentials', 'Password was rejected', 'auth', 'critical',
         [r'rejected the configured password', r'\bwrong password\b', r'incorrect password',
          r'the password you entered is incorrect', r'invalid username or password', r'sorry, your password was incorrect'],
         '{platform_name} rejected the configured password. Automatic sign-in is not retried, because '
         'repeated wrong passwords get accounts locked.',
         ['Fix the password in the .env file (never in a committed file), or sign in by hand: {login_help}',
          'Click Resume on the {platform_name} card. The other platforms keep running meanwhile.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.97),
    Rule('account_challenge', 'Account needs verification', 'auth', 'critical',
         [r'temporarily limited your login', r'temporarily limited sign-ins', r'LoginLimitedError', r'challenge_required', r'checkpoint_required',
          r'suspicious (login|activity)', r'confirm (it\'?s|that it\'?s) you', r'verify your (account|identity)',
          r'enter the (verification |security )?code', r'two-factor authentication', r'help us confirm'],
         '{platform_name} wants extra verification for the account (security check, code, or a temporary '
         'login limit). No script can or should answer this.',
         ['Open the collector\'s Chrome window (or the {platform_name} app) and complete the check.',
          'Leave the account alone for a while if it says "temporarily limited"; repeated attempts extend the limit.',
          'Then click Resume on the {platform_name} card.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.93),
    Rule('bot_challenge', 'Bot check (CAPTCHA / Cloudflare) shown', 'bot_challenge', 'critical',
         [r'captcha', r'cf-mitigated', r'challenge script returned HTML', r'/cdn-cgi/challenge-platform',
          r'are you a (robot|human)', r'verify (that )?you are (a )?human', r'unusual traffic',
          r'blocked by network security', r'whoa there, pardner', r'checking your browser'],
         '{platform_name} showed a bot check instead of content. The pipeline does not try to get around '
         'such checks; it pauses this platform and keeps the others running.',
         ['Open the collector\'s Chrome window and complete the check by hand if one is shown.',
          'Slow the collector down (longer pauses between scrolls, fewer posts per topic) and avoid VPN or '
          'data-center connections.',
          'Click Resume on the {platform_name} card when done.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.9),
    Rule('login_required', 'Not signed in', 'auth', 'critical',
         [r'Saved login is unavailable', r'Signed-in account controls were not detected',
          r'Access stopped during [\w -]+: (identifier|password)', r'\blogin required\b', r'\bnot (logged|signed) in\b',
          r'/accounts/login', r'log ?in to (continue|see|view)', r'must be (logged|signed) in', r'session (has )?expired',
          r'LOGIN_REQUIRED'],
         'The collector has no valid saved {platform_name} session (never signed in, or the session expired), '
         'so it cannot see the posts.',
         ['Sign in once: {login_help}',
          'Click Resume on the {platform_name} card (or run again with --resume). Its queued topics continue '
          'automatically; the other platforms were not affected.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.93),
    Rule('rate_limited', 'Rate limited by the platform', 'rate_limit', 'warning',
         [r'HTTP 429', r'\b429\b.{0,40}(too many|rate)', r'XRateLimitDetected', r'too many requests',
          r'rate[- ]?limit(ed)?\b', r'please wait a few minutes before you try again', r'you are doing that too much',
          r'RATELIMIT'],
         '{platform_name} is throttling this account or connection. Continuing to send requests would '
         'only extend the block.',
         ['Nothing to do: the task waits for the reset and then continues; the wait does not use up an attempt.',
          'If it happens on every topic, lower the per-topic limits or add pauses in the collector.'],
         action='wait_rate_limit', counts_as_failure=False, retry_delay=900, confidence=0.9),
    Rule('x_search_blank', 'X keeps showing its error page for searches', 'blocked', 'error',
         [r'X search error page', r'No post cards appeared before the search wait expired',
          r'X search page showed no posts'],
         'X answered the search with its "Something went wrong. Try reloading." page instead of posts, and it '
         'was still there after the X collector clicked Retry for about 8 minutes. That is a temporary search '
         'restriction on the account (common after a long scrape) or an X-side problem; the topic is not empty.',
         ['Nothing to do now: X is left alone for 20 minutes, then the topic is retried.',
          'If it keeps happening, search by hand on x.com with the same account. If X shows "Something went '
          'wrong" there too, the account\'s search is restricted for a while: collect less per hour, or use '
          'another account.'],
         action='cooldown_platform', cooldown_minutes=20, platforms=('x',), confidence=0.85),
    Rule('access_denied', 'Server refused access (HTTP 403)', 'blocked', 'error',
         [r'\b403 forbidden\b', r'HTTP Error 403', r'status(_code)?\W{1,3}403\b', r'\baccess denied\b'],
         '{platform_name} refused the request (HTTP 403): usually a blocked IP/account or a page that needs sign-in.',
         ['Check that you are signed in ({login_help}).',
          'If you are, the account or IP is blocked for now: the platform is cooled down for 15 minutes, then retried.'],
         action='cooldown_platform', cooldown_minutes=15, confidence=0.75),

    # ------------------------------------------------------------------ installation and environment
    Rule('playwright_browser_missing', 'Playwright browser is not installed', 'environment', 'critical',
         [r"Executable doesn't exist at", r'Looks like Playwright .{0,40}was just installed or updated',
          r'please run the following command to download new browsers', r'playwright install'],
         'Playwright cannot find the browser it is supposed to drive on this machine.',
         ['In the collector\'s folder ({cwd}) run:  {python} -m playwright install chromium',
          'If the collector uses channel="chrome", install Google Chrome instead.',
          'Then click Resume on the {platform_name} card.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.97),
    Rule('chrome_not_installed', 'Google Chrome is not installed', 'environment', 'critical',
         [r"Chromium distribution 'chrome' is not found", r'Google Chrome was not found', r'chrome\.exe.{0,40}not found'],
         'The collector launches the installed Google Chrome (channel="chrome"), and none was found.',
         ['Install Google Chrome, or switch the collector to Playwright\'s bundled Chromium '
          '({python} -m playwright install chromium and remove channel="chrome").',
          'Then click Resume on the {platform_name} card.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.97),
    Rule('missing_module', 'Python package missing', 'environment', 'critical',
         [r"ModuleNotFoundError: No module named '(?P<module>[\w.]+)'", r"ImportError: cannot import name '(?P<module>\w+)'"],
         'The collector runs with a Python that does not have "{module}". Usually the manifest points at the '
         'system Python instead of the project\'s virtual environment, or requirements were never installed.',
         ['Run in {cwd}:  {python} -m pip install -r requirements.txt',
          'Check that the first item of "command" in {manifest} is the venv Python (.venv\\Scripts\\python.exe).',
          'Then click Resume on the {platform_name} card.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.96),
    Rule('code_bug', 'Bug in the collector code', 'code_bug', 'critical',
         [r'^\s*(SyntaxError|IndentationError|TabError): (?P<detail>.+)', r"NameError: name '(?P<name>\w+)' is not defined",
          r'TypeError: .{0,80}(missing \d+ required|takes \d+ positional|got an unexpected keyword)'],
         'The collector\'s own code fails at {frame} ({exception}). Retrying cannot help.',
         ['Fix the code at {frame}, push it, and git pull on this machine.',
          'Then click Resume on the {platform_name} card.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.9),
    Rule('console_encoding', 'Text encoding error (Windows code page)', 'environment', 'error',
         [r"UnicodeEncodeError: '(charmap|cp\d+)' codec can't encode"],
         'Windows tried to write non-English text (emoji, Hindi, ...) with its legacy code page. '
         'Happens when a file is opened without encoding="utf-8" or the console is not UTF-8.',
         ['Open files with encoding="utf-8" (CSV: encoding="utf-8-sig", newline="") at {frame}.',
          'For console output add sys.stdout.reconfigure(encoding="utf-8", errors="replace") at start-up.',
          'The pipeline already runs collectors with PYTHONUTF8=1; it retried once with a fresh process.'],
         action='restart_fresh', escalate_after=2, escalated_action='pause_platform',
         escalation='The encoding error repeats, so the code needs the fix above.', confidence=0.92),
    Rule('decode_error', 'File could not be decoded', 'data', 'error',
         [r"UnicodeDecodeError: '(?P<codec>[\w-]+)' codec can't decode"],
         'A file was read with the wrong encoding ({codec}) at {frame}.',
         ['Read CSV files with encoding="utf-8-sig" (handles the BOM Excel adds).',
          'If an earlier run left a half-written file, delete it from the task\'s folder and retry.'],
         action='retry', escalate_after=2, escalated_action='pause_platform', confidence=0.85),

    # ------------------------------------------------------------------ files and disk
    Rule('disk_full', 'Disk is full', 'resource', 'critical',
         [r'No space left on device', r'\[Errno 28\]', r'not enough space on the disk', r'\[WinError 112\]'],
         'The disk holding the data folder is full.',
         ['Free some space, or set "data_dir" in pipeline.json to a bigger drive.',
          'Then click Resume. Collected data is kept.'],
         action='pause_platform', transient=False, needs_human=True, confidence=0.98),
    Rule('file_locked', 'File is locked by another program', 'filesystem', 'error',
         [r"PermissionError: \[Errno 13\] Permission denied: '(?P<path>[^']+)'",
          r"\[WinError 32\][^\n']*'(?P<path>[^']+)'", r'being used by another process'],
         'Windows refused to write {path}. Almost always the file is open in Excel (Excel locks CSV files '
         'it has open), or OneDrive / antivirus is touching it at that moment.',
         ['Close the file in Excel while a run is live (open a copy to look at data).',
          'Keep "data_dir" out of OneDrive (e.g. C:\\pipeline-data) so syncing never locks files.',
          'Nothing else to do: the task is retried automatically.'],
         action='retry', retry_delay=30, escalate_after=3,
         escalation='The file has been locked for several attempts in a row; close the program that holds it.',
         confidence=0.9),
    Rule('bad_path', 'Invalid or too-long file path', 'filesystem', 'error',
         [r'\[WinError 206\]', r'filename or extension is too long', r"\[Errno 22\] Invalid argument: '(?P<path>[^']+)'",
          r'\[WinError 123\]', r'filename, directory name, or volume label syntax is incorrect'],
         'The collector built a path Windows does not accept (characters like : ? * " in a topic, or a path '
         'longer than 260 characters).',
         ['Write output into the folder the pipeline passes ({{output_dir}} / PIPELINE_OUTPUT_DIR): it is '
          'already safe for Windows.',
          'Otherwise sanitise topic names before using them in paths (see pipeline.util.topic_slug).'],
         action='skip_task', transient=False, confidence=0.9),

    # ------------------------------------------------------------------ browser
    Rule('x_page_stalled', 'X did not finish loading', 'browser', 'warning',
         [r'XPageStalled', r'X Home did not load', r'The X sign-in page did not load',
          r'X home remained on its loading screen'],
         'X\'s app never finished loading (a slow connection or a Cloudflare check), so the collector could not '
         'even see whether it was signed in.',
         ['Nothing to do: the task is retried with a fresh browser after a pause.',
          'If it persists, open x.com in Chrome by hand to see what it shows.'],
         action='restart_fresh', platforms=('x',), retry_delay=60, confidence=0.9),
    Rule('browser_closed', 'Browser window closed', 'browser', 'warning',
         [r'Target (page, context or browser )?(has been )?closed', r'TargetClosedError', r'Browser (has been )?closed',
          r'browser has disconnected', r'Chrome window was closed', r'Connection closed while reading from the driver'],
         'The collector\'s Chrome window went away mid-task (closed by someone, or Chrome crashed).',
         ['Do not close collector windows during a run; minimise them instead.',
          'Nothing else to do: the task restarts with a fresh browser.'],
         action='restart_fresh', confidence=0.88),
    Rule('browser_crash', 'Browser or process crashed', 'browser', 'error',
         [r'Page crashed', r'Aw, Snap', r'\bout of memory\b', r'MemoryError', r'RESULT_CODE_HUNG',
          r'STATUS_ACCESS_VIOLATION', r'exit code (3221225477|-1073741819)\b', r'0xC0000005'],
         'Chrome or the collector process crashed (memory pressure or a native crash).',
         ['Close other heavy programs. For very long runs, lower per-topic limits so each task is shorter.',
          'Nothing else to do: the task restarts with a fresh browser.'],
         action='restart_fresh', escalate_after=3,
         escalation='It crashed {repeat_count} times in a row: check free memory (Task Manager) during the run.',
         confidence=0.85),

    # ------------------------------------------------------------------ network
    Rule('network_down', 'Network connection lost', 'network', 'error',
         [r'ERR_INTERNET_DISCONNECTED', r'ERR_NAME_NOT_RESOLVED', r'ERR_NETWORK_CHANGED', r'ERR_ADDRESS_UNREACHABLE',
          r'ERR_CONNECTION_(RESET|REFUSED|CLOSED|ABORTED|TIMED_OUT)', r'ERR_PROXY_CONNECTION_FAILED',
          r'getaddrinfo failed', r'\[Errno 11001\]', r'Temporary failure in name resolution', r'ConnectionResetError',
          r'ConnectionAbortedError', r'RemoteDisconnected', r'Network is unreachable', r'\[WinError 100(54|60|61)\]'],
         'The connection to {platform_name} dropped (Wi-Fi, VPN, proxy, or the site reset the connection).',
         ['Check the internet connection on this machine.',
          'Nothing else to do: the pipeline waits until the internet probe succeeds, then retries; '
          'waiting for the network does not use up attempts.'],
         action='retry_after_network', counts_as_failure=False, confidence=0.9),
    Rule('tls_error', 'Secure connection failed', 'network', 'error',
         [r'CERTIFICATE_VERIFY_FAILED', r'ssl\.SSLError', r'ERR_CERT_\w+', r'SSL: \w+'],
         'The HTTPS connection could not be verified: a wrong system clock, antivirus HTTPS scanning, or a '
         'college/office proxy intercepting traffic.',
         ['Check the Windows clock and time zone.',
          'Turn off HTTPS scanning in the antivirus for Chrome/Python, or use another network.'],
         action='retry', escalate_after=2, escalated_action='pause_platform', confidence=0.85),
    Rule('server_error', 'Platform server error', 'network', 'warning',
         [r'HTTP Error 5\d\d', r'\b50[234]\b.{0,20}(bad gateway|service unavailable|gateway timeout)',
          r'internal server error', r'status(_code)?\W{1,3}5\d\d\b'],
         '{platform_name} returned a server error. This is on their side and usually passes in minutes.',
         ['Nothing to do: retried with backoff.'],
         action='retry', confidence=0.8),
    Rule('navigation_timeout', 'Page took too long to load', 'network', 'warning',
         [r'page\.goto: Timeout \d+ms exceeded', r'Navigation timeout of \d+ ?ms exceeded', r'net::ERR_TIMED_OUT'],
         'A page of {platform_name} did not load in time (slow network or slow site).',
         ['Nothing to do: retried. If it keeps happening, raise the navigation timeout in the collector.'],
         action='retry', confidence=0.85),
    Rule('selector_timeout', 'Expected page element never appeared', 'selector_or_layout', 'error',
         [r'waiting for (?:get_by_\w+|locator)\((?P<selector>[^\n]{1,160}?)\)(?:\.(?:first|last|nth\(\d+\)))*(?=\s|$)',
          r'(Locator|Page|Frame)\.(?P<method>\w+): Timeout (?P<ms>\d+) ?ms exceeded',
          r'Timeout (?P<ms>\d+) ?ms exceeded'],
         'The page never showed the element the collector waits for{selector_hint}. In order of '
         'likelihood: the page was slow; a login wall, block page or dialog covered it; or {platform_name} '
         'changed its layout so the selector no longer matches.',
         ['Nothing to do for a one-off: the task restarted with a fresh browser.',
          'If it repeats, open {platform_name} in the collector\'s profile and look at what the page shows.',
          'If the layout changed, update the selector{selector_hint} at {frame}.'],
         action='restart_fresh', escalate_after=2, escalated_action='pause_platform',
         escalation='The same element was missing on {repeat_count} attempts in a row: a layout change is likely. '
                    'The platform is paused so it stops wasting attempts; fix the selector, then Resume.',
         confidence=0.75),

    # ------------------------------------------------------------------ data and parsing
    Rule('thread_unavailable', 'A post could not be opened', 'data', 'info',
         [r'ThreadNotLoaded', r'this post is unavailable', r"sorry, this page isn't available", r"this page doesn.t exist",
          r'post (was|has been) deleted', r'this community is private', r'community has been banned'],
         'One post or thread could not be opened (deleted, private or restricted). Collectors skip it and continue.',
         ['Nothing to do.'],
         action='none', counts_as_failure=False, confidence=0.9),
    Rule('age_gate', 'Mature-content gate', 'data', 'warning',
         [r'\bover18\b', r'you must be 18', r'mature content', r'\bNSFW\b'],
         '{platform_name} hides this content behind an age check.',
         ['Sign in with an account that allows mature content, or leave such communities out of the topic.'],
         action='skip_task', transient=False, confidence=0.7),
    Rule('bad_json', 'Expected data, got a web page', 'parsing', 'warning',
         [r'JSONDecodeError', r'Expecting value: line 1 column 1', r"Unexpected token '?<'?", r'is not valid JSON'],
         'The collector expected JSON but received HTML: usually a login wall, a block page or a rate-limit '
         'page served instead of data.',
         ['Nothing to do for a one-off: retried with backoff.',
          'If it repeats, check sign-in ({login_help}) and rate limits.'],
         action='retry', escalate_after=3, escalated_action='cooldown_platform', cooldown_minutes=15, confidence=0.8),
    Rule('parse_error', 'Unexpected page data', 'parsing', 'error',
         [r"KeyError: '(?P<key>[^']+)'", r'IndexError: list index out of range',
          r"AttributeError: 'NoneType' object has no attribute '(?P<attr>\w+)'", r"TypeError: 'NoneType' object is not subscriptable"],
         'The collector\'s parsing code at {frame} met data it did not expect ({exception}): a field missing '
         'on one post (deleted, private, a different post type) or a changed page/API structure.',
         ['Guard the code at {frame}: check for None / missing keys before using them.',
          'Wrap per-post parsing in try/except so one odd post is skipped instead of ending the run.',
          'Pipeline action: retried, because it may have been one odd post.'],
         action='retry', escalate_after=2, escalated_action='pause_platform',
         escalation='The same parsing error happened {repeat_count} times in a row, so it is the code, not one post.',
         confidence=0.8),
    Rule('interrupted', 'Collector was interrupted', 'interrupted', 'info',
         [r'KeyboardInterrupt', r'exit code (130|-1073741510|3221225786)\b', r'0xC000013A'],
         'The collector was interrupted (Ctrl+C, or its console window was closed).',
         ['Nothing to do: the task resumes.'],
         action='retry', counts_as_failure=False, confidence=0.9),
    Rule('generic_timeout', 'Operation timed out', 'network', 'warning',
         [r'TimeoutError', r'\btimed out\b'],
         'An operation timed out at {frame}.',
         ['Nothing to do for a one-off: retried with backoff.'],
         action='retry', confidence=0.6),
]

RULES_BY_ID = {rule.id: rule for rule in RULES}
assert len(RULES_BY_ID) == len(RULES), 'duplicate rule ids'
