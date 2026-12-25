# Social Comments: X + Instagram + Reddit comments, one pipeline

Give it a topic (or a list). One collector per platform finds the posts about it and collects their **comments**,
all three in parallel. A control plane keeps them running (retries, hang detection,
rate-limit waits, circuit breakers), explains every error with its fix, and merges everything into **one CSV**.
A live dashboard shows progress and which part is down. Incremental [comment analysis](#comment-analysis)
combines the merged reactions with YouTube comments and replies.

- Design: [ARCHITECTURE.md](ARCHITECTURE.md)
- The contract a collector meets and the SDK: [INTEGRATION_GUIDE.md](INTEGRATION_GUIDE.md)
- The collectors: [collectors/README.md](collectors/README.md) (X, Instagram, Reddit, and what they share)

Needs Python 3.10+, Playwright and Google Chrome. Every command below runs from this folder.

```powershell
py -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Try it in 1 minute (simulated platforms, no accounts needed)

```powershell
.venv\Scripts\python.exe -m pipeline demo
```

The dashboard opens at http://127.0.0.1:8765. Three simulated collectors run three topics with injected
faults: an X rate limit, a crash on a missing page element and a locked file; an Instagram hang and a
login problem; Reddit network errors and an unknown error. Watch each one get diagnosed and healed.
One fault needs you on purpose: when **Instagram needs you** appears, click **Resume Instagram**.
`--calm` runs without faults.

## Run it for real

```powershell
copy accounts.example.json accounts.json     # the three accounts, for automatic sign-in (never commit it)
.venv\Scripts\python.exe -m pipeline check
.venv\Scripts\python.exe -m pipeline up --topics "NEET paper leak" "Dhoni IPL retirement"
```

Or double-click `run_pipeline.cmd` (topics from `pipeline.json`). X, Instagram and Reddit are enabled.
`--topics-file topics.txt` runs your own UTF-8 keyword list (one topic per line),
and `--only x` runs a single platform.

Each collector also runs on its own, one topic at a time (see its README):

| Platform | Command | Finds posts with | Comments |
|---|---|---|---|
| X | `python -m collectors.x --topic "..." --scrolls 12` | Latest search, scrolled | direct replies of each post |
| Instagram | `python -m collectors.instagram --topic "..." --scrolls 12` | keyword search grid | comments and their replies |
| Reddit | `python -m collectors.reddit --topic "..." --pages 3` | old.reddit.com search | every comment, replies included |

All three read each post's comments as soon as the search finds it, keep only the run's dates (`--from`, `--to`,
`--days`: Indian Standard Time days, by default the last 2 days), write `posts.csv` and `comments.csv` into
`--output-dir`, and continue where they stopped when run again on the same folder.

### Browser resource filtering

After sign-in, the collectors skip image and video downloads and scripts from known ad and analytics domains.
Site scripts and API responses still supply post and comment data, including media URLs. The CSV columns and
collection limits stay the same. To compare with normal loading or troubleshoot a page that depends on a skipped
request, set `SCRAPER_BLOCK_RESOURCES=0` in the scraper worker's environment or the project's `.env` before starting it.
Use the same topics and date window in separate runs, then compare elapsed time, post and comment IDs, and populated
fields. Playwright disables the browser HTTP cache when request routing is active. [Playwright routing docs](https://playwright.dev/python/docs/api/class-browsercontext#browser-context-route)

### Sign-ins

Every platform's sign-in is one Playwright session file in `auth\`: `x_auth.json`, `instagram_auth.json` and
`reddit_auth.json`. No browser profile is involved, so the sessions travel with this folder (OneDrive) to any
computer. To sign in by hand once: `python -m collectors.x --login-only` (likewise `collectors.instagram`,
`collectors.reddit`). With the accounts in `accounts.json` (`.env` works too), a collector whose session is missing
or ended signs in by itself; a code or a security check is still yours, and the dashboard then shows "Needs you".

Each platform sets the length when you sign in: X and Instagram about a year, Reddit about six months.
`python -m pipeline sessions` prints each date (the dashboard shows it on each platform, and `pipeline check` warns
30 days before the end). Every run saves the refreshed session again (also every 30 minutes), so a platform that
extends a sign-in keeps the later date. `accounts.json` and `auth\` work like passwords: both are git-ignored;
keep this folder private.

## Related topics (added by themselves)

While a run collects, the pipeline looks in each topic's collected posts and comments for other searches that find
more of the same subject, and adds the best ones to the run as topics of their own. For "dhoni ipl retirement"
that was "dhoni ipl", "dhoni retirement", "dhoni csk" and "thala dhoni" on real data. How (`pipeline/related.py`):

- **Anchor**: every related topic contains the topic's main word, the topic word most collected rows mention
  ("dhoni"), so it stays about the same subject. `"anchors"` in `pipeline.json` can name it, and `"aliases"` can add
  other names (`{"dhoni": ["ms dhoni", "thala"]}`).
- **Candidates**: the topic with one word left out ("dhoni retirement"); two-word phrases with the anchor in the
  collected text ("dhoni csk"); hashtags with the anchor ("#DhoniCSK"); an initial plus the anchor gets the topic's
  specific word ("ms dhoni retirement").
- **Score**: how many collected rows mention it. Kept only when that is at least `min_count` (20) rows and
  `min_share` (5%) of the rows that name the subject (most comments never repeat the name).
- **Left out**: the anchor alone, topics already in the run, and anything containing one (a narrower search
  finds nothing new). A related topic gets no related topics of its own.
- **When**: once a topic has `min_records` (150) merged rows, checked again every `check_every_minutes` (10), up to
  `max_per_topic` (4) related topics per topic, and only while the run is collecting (not after Stop & save).

Each addition is announced on the dashboard (a toast and a log line with its score), listed under its parent in the
task table (↳), and collected on every platform like any topic. In the data: the unified CSVs have a
`parent_topic` column (a topic's own name for topics you entered), and the parent's folder gets
`comments_with_related.csv` / `posts_with_related.csv` with its rows and its related topics' rows, each post or
comment once. Turn it off with `--no-related` or `"auto_add": false` in `pipeline.json` (the demo has it off).

## Where the data goes

```
data/runs/<run_id>/
  unified/comments_all.csv      <- all platforms and topics, one schema (the deliverable)
  unified/posts_all.csv            posts, when collectors provide them
  unified/merge_manifest.json      rows per platform/topic, column mapping, warnings, missing tasks
  analysis/cache.sqlite3           local scores, validated classifications and summaries
  raw/youtube/<topic>/comments.json   saved YouTube comments and replies for analysis
  topics/<topic>/comments.csv      one topic's rows from every platform (same columns as unified/), and posts.csv
  topics/<topic>/comments_with_related.csv   the topic plus its related topics, each row once (and posts_...)
  raw/<platform>/<topic>/          each collector's own files, untouched
  report.md                        summary + every incident with cause, fix and what was done
  logs/                            pipeline.jsonl / pipeline.log / incidents.jsonl / agents/<platform>/<task>.log
```

`<topic>` is the topic's folder name: the topic in lower case with dashes, plus a short code that keeps two
similar topics apart (e.g. `neet-paper-leak-1a2b3c`). A topic's folders (`topics/<topic>/` and one per platform under
`raw/`) are created as soon as it is planned, whether it came from `--topics` or the dashboard's "＋ Topics" button,
not only when its collector starts. Its merged files there are updated with every merge (live during a run).

The dashboard has a download button and a 📂 button that opens Explorer on `unified/` with `comments_all.csv`
selected (or the run folder before the first merge); each topic in the task table has its own 📂 for its
`topics/<topic>/` folder, and adding a topic shows where its folder is. Explorer is brought in front of the
browser. Tip: set `"data_dir"` in `pipeline.json` to a folder outside OneDrive (e.g. `C:/pipeline-data`) so syncing
never locks files mid-run.

## Remote jobs from BNN

Use this mode when the BNN server owns MongoDB and this computer runs the browsers.
The existing local command remains available. Start only one agent per workspace.
The agent runs one job at a time, including that job's keyword searches and final analysis.

1. On the BNN server, set `SCRAPER_QUEUE_ENABLED=true` and configure a private
   worker token of at least 32 characters. See the BNN scraper queue section in the server's API_REFERENCE.md.
2. In this project's .env set BACKEND_API_URL to the server origin (for example
   https://api.example.com), SCRAPER_API_TOKEN to the same secret and SCRAPER_MACHINE_ID
   to a stable unique name such as desktop-01. Keep provider keys and browser sessions here.
   HTTP is accepted only on loopback. Leave the local MongoDB URI blank for agent-only use.
3. Run **.\run_agent.cmd** or **.venv\Scripts\python.exe -m pipeline.remote.agent**.
   Keep the process running while accepting jobs. The agent opens no browser dashboard tab.
   The job dashboard remains on loopback. Leave its port free.
4. Use the BNN admin or scheduled Bolta Hai Bharat trigger or POST /api/scraper/jobs on
   the server. Check job history with an admin JWT at GET /api/scraper/jobs.

The agent polls every 15 seconds. Heartbeats renew a two-minute lease every 30 seconds.
Set SCRAPER_POLL_SECONDS, SCRAPER_HEARTBEAT_SECONDS and SCRAPER_SYNC_RETRY_SECONDS to tune
polling and retries. Heartbeat and retry intervals must be between 1 and 45 seconds.
The tighter of the job and local runtime limits applies. Platform hours, including X's
overnight pause, still apply. Jobs run one pass and exit when finished.

Collection can finish before analysis. Keep the agent running until it prints the job's
terminal result. During slow provider calls, the agent checks for new completed merges
every `analysis.local_seconds` (60 by default). It also queues a fresh preview after
each successful Groq classification batch. The outbox coalesces pending updates.
Look for `Backend acknowledged` to confirm delivery.

In MongoDB, `pulseAnalysis.progress` shows `fetched` (including YouTube), `unique`
after dropping blank text and duplicates, `classified` by Groq, `excluded` by local filters or Groq, and
`pending` scored locally without a Groq label. Pending rows contribute to
`pulseAnalysis.totalComments` until excluded. They may remain if Groq is unavailable.
The retained total equals unique minus excluded and can decrease as classification proceeds.

The SQLite outbox under data/agent keeps the current lease, local run ID, latest unsent
analysis and pending completion across restarts. Protect this folder. A restart resumes
an unexpired assignment. A revoked or expired assignment is discarded and cannot update
the new owner's article. A reassigned job starts a new local run. Local CSVs and caches stay
on this machine. Only the selected analysis fields and sample quotes are sent to BNN.
For a local integration test with MongoDB running, set BNN_TEST_SERVER to the BNN server
directory and run **.venv\Scripts\python.exe -m unittest tests.test_remote_agent**.
This starts a test-only HTTP listener and simulator and removes its random test database.

## Automatic stopping

Every run, including continuous runs, stops collection after 24 hours by default.
Resuming keeps the original start time. Set these whole numbers in the project `.env`
before starting. Runtime must be positive. Zero disables each optional limit.

```dotenv
PIPELINE_MAX_RUNTIME_MINUTES=1440
PIPELINE_MAX_COMMENTS=0
PIPELINE_MAX_RELEVANT_COMMENTS=0
PIPELINE_NO_NEW_COMMENTS_MINUTES=0
```

The first enabled limit reached requests graceful shutdown. The final merge, pending analysis
and database writes can extend past the collection deadline. Normal task limits still apply.
Total comments count merged scraper rows plus the latest analyzed YouTube snapshot sizes.
Relevant comments count retained Groq labels across parent topics, excluding local-only scores.
YouTube and relevance counts require live analysis. Counts update in batches and may overshoot.
The idle timer begins at run creation and resets when merged rows or YouTube counts increase.
Allow enough time for the first merge and provider calls when enabling this limit.

## MongoDB News drafts

Install `requirements.txt` and set these values in the project `.env` before starting a run.
Use your BNN database name. This example uses a local database.

```dotenv
PIPELINE_MONGODB_URI=mongodb://127.0.0.1:27017
PIPELINE_MONGODB_DATABASE=bnn
```

Leaving the URI blank disables live analysis. The database setting can be omitted if the URI names the
database. Keep credentials out of Git. Use a database user with read and write access to `news`.

Live analysis directly updates one Bolta Hai Bharat draft per run and parent topic
with retained comments. A deterministic ObjectId keeps retries idempotent. Each newer snapshot
refreshes the draft's summary, content, article, tags, available sources and `pulseAnalysis`.
Publish only after the run if you want all updates. Published articles are left alone.
Raw scraper comments and diagnostics stay outside the News document.

After a failed write the worker retries the latest report after a minute, on a new report or
at shutdown. Pending writes are held in memory. A persistent failure returns a nonzero exit
code at shutdown. Run `python -m pipeline analyze --run RUN_ID` to rebuild from the merged
comments and cache and write to MongoDB. This can make fresh provider requests.
`--offline` previews counts in the console without writing to MongoDB.

Install `mongomock` to run the in-memory database tests.

## Comment analysis

Install the current `requirements.txt` in the virtual environment. For online analysis, set these in the
environment or in the git-ignored `.env` next to `pipeline.json`. Environment variables take precedence.

```dotenv
YOUTUBE_API_KEY=your-youtube-data-api-key
GROQ_API_KEY=your-groq-key
```

```powershell
# Collect, merge and analyze while scraping
.\run_pipeline.cmd --topics "NEET paper leak"

# Collect and merge with analysis disabled
.\run_pipeline.cmd --topics "NEET paper leak" --no-analysis

# Analyze the latest merged run, or replace latest with a run ID
.venv\Scripts\python.exe -m pipeline analyze --run latest

# Score the CSV and any saved YouTube comments locally with no external calls
.venv\Scripts\python.exe -m pipeline analyze --run latest --offline

# Recompute scores, fetch YouTube again and request fresh Groq results
.venv\Scripts\python.exe -m pipeline analyze --run latest --refresh
```

With MongoDB configured, normal `up` runs, including `--continuous`, update News drafts
as results change. No separate analysis report is written to disk.
Use `--no-analysis` to opt out or `--analyze` to override `"enabled": false`. The `demo` command
does not contact YouTube or Groq.

| Stage | Default timing | Setting |
|---|---|---|
| Merge scraper CSVs | Every 15 seconds when data changes | `policies.live_merge_seconds` |
| Local sentiment | First completed merge, then every minute with new merges | `analysis.local_seconds` |
| YouTube | First analysis of each topic, then every 15 minutes | `analysis.youtube_seconds` |
| Groq classification and summary | Every 5 minutes, with an extra classification pass at 100 pending comments per topic | `analysis.classification_comments`, `analysis.classification_seconds` |
| Additional full Groq pass | Every 10 minutes, combined with classification if both are due | `analysis.summary_seconds` |

To override run timers, add the desired lines to `.env` next to `pipeline.json` and restart the run.
Command-line options take priority over shell variables, then `.env`, then `pipeline.json`.
Use whole numbers. Zero disables live merging or removes a pause or debounce delay.
Other settings require at least 1. The last three examples override the global pause for each
platform in continuous mode. Leave them unset to keep the platform's configured pause or fallback.

```dotenv
PIPELINE_LIVE_MERGE_SECONDS=15
PIPELINE_MERGE_DEBOUNCE_SECONDS=10
PIPELINE_VADER_SECONDS=60
PIPELINE_YOUTUBE_SECONDS=900
PIPELINE_GROQ_CLASSIFICATION_SECONDS=300
PIPELINE_GROQ_CLASSIFICATION_COMMENTS=100
PIPELINE_GROQ_CLASSIFICATION_BATCH_SIZE=64
PIPELINE_GROQ_SUMMARY_SECONDS=600
PIPELINE_RELATED_CHECK_MINUTES=10
PIPELINE_CONTINUOUS_PAUSE_SECONDS=300
PIPELINE_X_PASS_PAUSE_MINUTES=30
PIPELINE_INSTAGRAM_PASS_PAUSE_MINUTES=5
PIPELINE_REDDIT_PASS_PAUSE_MINUTES=5
```

Live analysis classifies only uncached comments; repeated deadlines reuse validated labels rather
than spending quota to reclassify unchanged comments. New comments are processed once they meet
the classification threshold, and an early Groq summary can be generated from 32 already-classified
comments once the configured threshold is met (100 by default). Full analysis summaries also use
at most 32 representative retained comments instead of submitting the full corpus. Summary results
are cached by their inputs and configuration. Standalone `analyze` reuses cached results unless
you request a refresh.

**Online analysis sends comment excerpts to Groq.** Classification sends the topic, platform and
up to 400 characters per uncached comment in batches of 64 by default. Set
`PIPELINE_GROQ_CLASSIFICATION_BATCH_SIZE` to change the batch size. It omits author and URL columns and
applies the pipeline's email and credential redaction to text. Free text and local quotes can still
contain personal information. Keep the run folder private. For N new eligible comments, budget
`ceil(N / batch_size)` classification calls, plus bounded summary calls and retries. Use `--offline` to
prevent all provider calls and ignore saved AI results.

### Analysis fields

MongoDB stores the News model fields under `pulseAnalysis`, including the progress counters.

Each entry in `topics` describes one parent topic, including its keyword and related searches.

- YouTube searches for relevant videos in India using the saved date window. The client skips live,
  upcoming, long and unrelated videos and pages through public threads and replies. Untouched topics
  without collected data are skipped.
- `inputComments` counts unique nonblank reactions. Matching record IDs or text with equivalent case,
  Unicode and whitespace count once per topic. `platformCounts` credits the first source, with scraper
  rows considered before YouTube. `duplicatesRemoved` counts duplicates at the combination step.
- `excluded` tracks spam and unrelated comments. Local rules remove obvious promotions, deleted
  placeholders and link-only posts. Groq checks relevance and multilingual sentiment for each
  remaining reaction. `totalComments` counts the retained reactions. Their `sentimentCounts` and
  `platformSentiment` report exact counts and percentages. Each reaction has equal weight.
- `groqClassified` counts validated labels including cached ones. A failed or malformed batch falls
  back to local scoring. After two consecutive failures the remaining uncached rows use local scoring.
  Local scoring uses Python VADER and limited Hindi, Hinglish and regional-language words with negation
  handling on the first 4,000 characters. It can miss sarcasm, other dialects and off-topic comments.
- `tone` follows the seven BNN tone rules. Local summaries and takeaways use overall percentages and
  keywords. The six-emotion English lexicon counts each matched word once per comment. Local emotion
  percentages round independently as in BNN and may sum to slightly more or less than 100.
  Without matches, local emotion fields stay empty. An empty topic has no tone or summary.
- Groq summaries use a redacted sample of up to 32 retained comments; early live summaries
  use only Groq-classified comments. `sampleSize` reports the number covered by a successful summary.
  Emotion quotes come from numbered excerpts. `summarySource` and `emotionSource` identify local fallback and Groq output. Check `warnings`
  and stderr for missing credentials or service failures.

### Reusing a run

The YouTube snapshot stores text, video and comment IDs, parent IDs and timestamps. It is separate from
the scraper CSVs. Matching windows and collection limits reuse a complete snapshot. Incomplete fetches
are retried on the next online run. A failed refresh keeps the previous matching snapshot.
`--offline` also reads a saved snapshot that matches the topic and window, including partial results.

The run's SQLite cache reuses local scores by text, Groq labels by topic, platform, text, prompt and
model configuration, and summaries by the submitted data and configuration. Failed calls are retried
on subsequent runs. `--refresh` bypasses cached results. Combine it with `--offline` to recompute local
scores using saved data. An unreadable input or failed merge returns a nonzero exit code.

For key rotation use `GROQ_API_KEYS` (comma-separated) or `GROQ_API_KEY_1` through `GROQ_API_KEY_3`.
`GROQ_MODELS` sets the ordered model list, defaulting to
`openai/gpt-oss-120b,qwen/qwen3.8-27b,openai/gpt-oss-20b`. When all configured API keys
are rate-limited for a model, the client cools down that model and switches to the next
available model; it waits for the earliest cooldown only when every model is rate-limited.
YouTube also accepts `GOOGLE_API_KEY` or the first entry in `GOOGLE_API_KEYS`. Per-topic limits
are configurable with `BHB_YOUTUBE_MAX_VIDEOS` (25), `BHB_YOUTUBE_MAX_COMMENTS` (2,000),
`BHB_YOUTUBE_MAX_COMMENTS_PER_VIDEO` (400), `BHB_YOUTUBE_MAX_DURATION_MIN` (90) and
`BHB_YOUTUBE_MAX_REQUESTS` (100 HTTP requests, including searches and reply pages).

## Commands

| Command | What it does |
|---|---|
| `python -m pipeline up [--topics ...] [--topics-file FILE] [--only x instagram]` | start a run: control plane, local workers, dashboard |
| `python -m pipeline up ... --param x.scrolls=3 --param x.comments_limit=30` | override a collector parameter for this run only (e.g. a quick small test) |
| `python -m pipeline up --resume [run_id]` | continue the latest (or given) run; finished tasks are not redone |
| `python -m pipeline demo [--calm]` | simulated collectors with injected faults |
| `python -m pipeline status [--run id]` | state of a run, open incidents and their fixes (works when nothing is running) |
| `python -m pipeline merge [--run id]` | rebuild the unified CSV of a run |
| `python -m pipeline analyze [--run id] [--offline] [--refresh]` | analyze a saved run and update MongoDB, or preview offline |
| `python -m pipeline diagnose [--file err.txt]` | explain a pasted error: cause, fix, action |
| `python -m pipeline worker --platform P --server URL --token T` | run one platform's collector on another machine |
| `python -m pipeline check` | preflight: config, collectors, sign-ins, Chrome, port, disk, internet, plaintext secrets |
| `python -m pipeline sessions` | how long each platform's saved sign-in lasts on this machine, and whether it renews itself |

Run them in this folder with `.venv\Scripts\python.exe` (or any Python 3.10+ with Playwright).

## The dashboard

- **Flow**: topics → one ring per platform (progress, comments, rate) → merge → unified CSV. Moving dots are
  real data: their rate follows each agent's throughput. Amber = waiting, purple = needs you, red = down.
- **Health strip**: control plane, state store, event log, internet, disk, merger, AI diagnosis, each
  worker and collector. If the control plane itself dies, the page says so within seconds and keeps the
  last known state on screen.
- **Agent cards**: current topic, stage, progress, ETA, comments/min, heartbeat, attempt, worker, and 🔑 until
  when the platform's saved sign-in lasts (amber in its last 30 days); Restart / Pause / Resume.
- **Tasks**: topic × platform matrix; click a cell for its attempts and live collector output, or a topic's 📂
  for its folder.
- **Incidents & fixes**: every error, grouped, with what happened, how to fix it, what the pipeline did,
  and the resolution once it recovered.
- **Live log**: every event of every component, filterable by platform, level and text.
- Add topics to a running run; merge now; retry everything that failed.

## AI diagnosis (optional)

Known errors (43 rules: logins, rate limits, CAPTCHAs, network, Playwright timeouts, missing browsers,
Excel-locked files, encoding, OneDrive paths, ...) are explained offline. For errors no rule recognises,
install the Anthropic SDK and provide a key; Claude then explains them too:

```powershell
.venv\Scripts\python.exe -m pip install anthropic
# add ANTHROPIC_API_KEY=... to .env (or use `ant auth login`)
```

Text is redacted before it is sent (credentials, emails, your Windows user name); each distinct error is
asked about once and cached; `diagnosis.llm.max_calls_per_run` caps it (default 20). Turn it off with
`"diagnosis": {"llm": {"enabled": false}}`. It uses `claude-opus-5-5` with server-side refusal fallback.

## Tests

```powershell
.venv\Scripts\python.exe -m unittest discover -s tests -v
```

Unit tests (diagnosis rules, progress parsing, tracebacks, merge) and end-to-end tests with real worker
processes: faults healing on their own, a worker killed mid-task, resume after the control plane stops.

The analysis suite uses fake HTTP responses and real CSV merges. To measure statement and branch coverage
of the analysis package alone, run these commands in PowerShell.

```powershell
.venv\Scripts\python.exe -m pip install coverage
$env:COVERAGE_FILE = Join-Path $env:TEMP 'web-scrapper-analysis-coverage'
.venv\Scripts\python.exe -m coverage run --branch --source=pipeline.analysis -m unittest discover -s tests -p "test_analysis*.py"
.venv\Scripts\python.exe -m coverage report -m --fail-under=100
```

## Project layout

```
pipeline/             control plane, worker, runner, diagnosis, merger, HTTP server, dashboard
pipeline/analysis/    YouTube, Groq, comment deduplication, local metrics and per-topic reports
collectors/common/    what every collector shares: CSV files, resume state, logging, exit codes, progress, sign-ins
collectors/x/         the X collector (python -m collectors.x)
collectors/instagram/ the Instagram collector (python -m collectors.instagram)
collectors/reddit/    the Reddit collector (python -m collectors.reddit)
agents/<platform>/    the manifest the pipeline runs each collector with
agents/simulator/     simulated collectors + manifests for the demo and tests
sdk/pipeline_sdk.py   one-file helper collectors use to report progress
tests/                unit and end-to-end tests
pipeline.json         topics, platforms, dates, policies     pipeline.demo.json   the demo
topics.txt            optional user-provided topic list (pipeline up --topics-file topics.txt)
accounts.json, auth/  sign-in details and saved sessions (git-ignored; template: accounts.example.json)
data/runs/            every pipeline run (git-ignored)     output/   collectors run by hand (git-ignored)
```
