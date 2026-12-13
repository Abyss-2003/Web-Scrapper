# Social Comments: X + Instagram + Reddit comments, one pipeline

Give it a topic (or a list). One collector per platform finds the posts about it and collects their **comments**,
all three in parallel. A control plane keeps them running (retries, hang detection,
rate-limit waits, circuit breakers), explains every error with its fix, and merges everything into **one CSV**.
A live dashboard shows progress and which part is down.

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
`--topics-file topics.txt` runs a whole keyword list (one per line; `topics.txt` holds the project's 98 topics),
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

## Commands

| Command | What it does |
|---|---|
| `python -m pipeline up [--topics ...] [--topics-file FILE] [--only x instagram]` | start a run: control plane, local workers, dashboard |
| `python -m pipeline up ... --param x.scrolls=3 --param x.comments_limit=30` | override a collector parameter for this run only (e.g. a quick small test) |
| `python -m pipeline up --resume [run_id]` | continue the latest (or given) run; finished tasks are not redone |
| `python -m pipeline demo [--calm]` | simulated collectors with injected faults |
| `python -m pipeline status [--run id]` | state of a run, open incidents and their fixes (works when nothing is running) |
| `python -m pipeline merge [--run id]` | rebuild the unified CSV of a run |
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

## Project layout

```
pipeline/             control plane, worker, runner, diagnosis, merger, HTTP server, dashboard
collectors/common/    what every collector shares: CSV files, resume state, logging, exit codes, progress, sign-ins
collectors/x/         the X collector (python -m collectors.x)
collectors/instagram/ the Instagram collector (python -m collectors.instagram)
collectors/reddit/    the Reddit collector (python -m collectors.reddit)
agents/<platform>/    the manifest the pipeline runs each collector with
agents/simulator/     simulated collectors + manifests for the demo and tests
sdk/pipeline_sdk.py   one-file helper collectors use to report progress
tests/                unit and end-to-end tests
pipeline.json         topics, platforms, dates, policies     pipeline.demo.json   the demo
topics.txt            the project's topic list (pipeline up --topics-file topics.txt)
accounts.json, auth/  sign-in details and saved sessions (git-ignored; template: accounts.example.json)
data/runs/            every pipeline run (git-ignored)     output/   collectors run by hand (git-ignored)
```
