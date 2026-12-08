# Architecture

One topic (or a list) goes in; three platform agents collect comments in parallel; one merged CSV comes
out. A control plane watches everything, explains every error, and repairs what it can without a person.

```mermaid
flowchart LR
    U([You: topics]) --> CP

    subgraph CP[Control plane - python -m pipeline up]
        PL[Planner<br/>topic x platform = task] --> Q[(Task queue<br/>state.json)]
        Q --> HL[Healer<br/>leases, retries,<br/>circuit breakers]
        DG[Diagnostician<br/>rules + Claude] --> HL
        MG[Merger] --> OUT[(unified/<br/>comments_all.csv)]
        EV[(Event log<br/>pipeline.jsonl)]
        API[HTTP + SSE] --> DB[[Live dashboard]]
    end

    Q <-->|claim / heartbeat / complete| WX[Worker X]
    Q <-->|HTTP| WI[Worker Instagram]
    Q <-->|HTTP| WR[Worker Reddit]
    WX --> AX[X collector<br/>collectors/x]
    WI --> AI[Instagram collector<br/>collectors/instagram]
    WR --> AR[Reddit collector<br/>collectors/reddit]
    AX & AI & AR -->|raw CSV per platform| MG
```

## The agents and what each one decides

| Agent | Runs where | Decides | Never does |
|---|---|---|---|
| **Planner** (control plane) | your machine | turns topics into one task per platform; accepts new topics live | touch platforms |
| **Collector agents** (one per platform) | a worker process, local or on a teammate's machine | how to scrape: each team keeps its own Playwright code | talk to other collectors or write shared files |
| **Worker** (one per platform) | next to its collector | runs the collector, reads its output, detects hangs, kills and cleans up Chrome, buffers events while the control plane is away | decide retries |
| **Diagnostician** | control plane | what went wrong and the fix: 35 known-error rules first, Claude for errors no rule knows | run commands: it can only choose from a fixed list of actions |
| **Healer** | control plane | retry now / later / with a fresh browser, wait for a rate limit or the network, cool a platform down, pause it for a person | bypass CAPTCHAs, logins or platform protections |
| **Merger** | control plane | maps every platform's columns onto one schema, de-duplicates, keeps everything else | modify raw files |

Collectors are deterministic programs (an LLM in the scraping loop would be slower, costlier and less
predictable than Playwright code). The agentic part is around them: autonomous workers, a healer that
chooses remediations, and a diagnostician that reasons about failures.

## Data: collect separately, then merge (both layers kept)

Your instinct is right, with one addition: keep both layers.

```
data/runs/<run_id>/
  raw/<platform>/<topic>/comments.csv   each collector's own columns, never modified (bronze)
  unified/comments_all.csv              one schema, all platforms and topics (silver) <- the deliverable
  unified/posts_all.csv                 the same for posts, when collectors provide them
  unified/merge_manifest.json           rows per platform/topic, column mapping, warnings, missing tasks
  report.md                             what was collected, what broke, how it was fixed
  logs/                                 pipeline.jsonl, pipeline.log, incidents.jsonl, agents/<platform>/<task>.log
  state.json                            the run's task queue (what makes --resume possible)
```

Why not let all three collectors write into one file:

- **Concurrency**: three processes appending to one CSV corrupt it; on Windows a file open in one process
  (or in Excel, or being synced by OneDrive) makes the others' writes fail.
- **Coupling**: a schema change in one collector would break the other two.
- **Fault isolation**: a crash mid-write damages only that platform's raw file, which the next attempt resumes.
- **Re-runnable**: the merge can be rebuilt any time (`python -m pipeline merge`) without scraping again.

The unified schema (`pipeline/contract.py`): `record_id, platform, topic, comment_id, comment_url,
parent_post_id, parent_post_url, parent_comment_id, depth, author, text, created_at_utc, collected_at_utc,
like_count, reply_count, share_count, view_count, language, hashtags, mentions, media, platform_extra,
run_id, task_id, source_file, csv_escaped_fields`.

- Columns a platform does not have stay empty (Reddit has no views; Instagram has no shares).
- Columns only one platform has (Reddit `subreddit`, `controversiality`; X `display_name`, `quoted_post_url`)
  go into `platform_extra` as JSON, so nothing is lost and the CSV stays rectangular.
- Values are normalised: timestamps to ISO-8601 UTC (`created_utc` epochs, X ISO strings), counts to integers
  (`1.2K` -> 1200), hashtags/mentions to JSON lists.
- `record_id` is `platform:comment_id`; a comment that matches two topics appears once per topic.
- Text cells that Excel would execute as formulas (`=`, `+`, `-`, `@`) get a leading `'`, listed in
  `csv_escaped_fields` (the same convention every collector uses), so opening the file in Excel is safe.

## Fault tolerance: what breaks, how it is noticed, what happens

| Failure | Noticed by | Automatic response | Person needed? |
|---|---|---|---|
| Collector crashes (exception, exit code) | worker sees the exit; traceback captured from output and log files | diagnosed; retry with exponential backoff and jitter (`retry.backoff_seconds`); collectors resume from their own saved files | no |
| Collector hangs (dialog, endless spinner) | no output and no file growth for `stall_seconds` (announced waits excluded) | process tree killed (Windows job object: Chrome included), restarted with a fresh browser | no |
| Rate limit | rule `rate_limited`, or the collector announces the wait | waits for the reset; does not use up an attempt | no |
| Internet down | probe of 1.1.1.1 / 8.8.8.8 every 15 s | no new tasks start; network failures wait for the connection and do not use attempts | no |
| Page layout changed (same selector fails twice) | rule `selector_timeout` escalates | platform paused, incident names the selector and file:line | yes: update the selector, click Resume |
| Logged out / 2FA / CAPTCHA | rules `login_required`, `account_challenge`, `bot_challenge` | platform paused with the exact sign-in command; other platforms continue | yes |
| A platform keeps failing | circuit breaker (`failures` in a row) | no new work for that platform for `cooldown_minutes`, then one probe task; others unaffected | no |
| Worker process dies / machine sleeps | heartbeat every 2 s, lease of `lease_seconds` | task goes back to the queue; local workers restarted with backoff | no (remote: restart that worker) |
| Control plane crashes or is stopped | dashboard shows *Control plane unreachable*; workers buffer events | `up --resume` reloads `state.json`; finished tasks are never redone; surviving workers reconnect | restart it |
| CSV open in Excel during merge | `PermissionError` on replace | writes `comments_all.HHMMSS.csv` and warns; next merge updates the main file | no |
| Disk almost full | probe every 30 s | new tasks held, incident raised | yes |
| Two tasks of a platform at once | `concurrency: 1` per platform | never happens: one browser and one saved session per platform at a time | - |

Bounded everywhere: attempts per task (`retry.max_attempts`), non-counting retries, task duration
(`max_task_minutes`), events buffered by an offline worker (20 000), log file size (rotation at 50 MB).

## Logging and automatic error explanation

Every event of every component goes to `logs/pipeline.jsonl` (one JSON object per line), with the same
content readable in `pipeline.log`. Fields: `seq, ts, run_id, level, kind, component, platform, task_id,
topic, msg, data`. The raw output of each collector attempt is kept in `logs/agents/<platform>/<task>.log`.
Credentials, cookies, tokens and email addresses are redacted before anything is written.

When an attempt fails, the diagnostician receives the exit code, the final exception with its traceback,
the deepest frame inside the collector's own code, and the collector's recent output that the manifest
did not recognise as normal progress. Then:

1. **Rules** (`pipeline/diagnosis/rules.py`, offline, instant): each rule gives a title, the cause in plain
   words, numbered fix steps (with the selector, file:line, module or path filled in), and an action.
   Repeated identical failures escalate (for example a missing selector twice in a row means a layout change).
2. **Claude** (optional): an error no rule recognises is sent, redacted (credentials, emails, your Windows
   user name), to Claude with a JSON schema for the answer. Each distinct error is asked about once (cached
   by fingerprint in `data/diagnosis_cache.json`) and a per-run cap bounds cost. Claude can only pick an
   action from the same fixed list, so it can steer the healer but never run anything.
3. **Fallback**: the failing line in the collector, the exception, and a reminder to add a rule.

Each diagnosis becomes an **incident**: shown on the dashboard with cause, fix, the action the pipeline
took and, when a later attempt succeeds, the resolution. Identical errors are grouped (`×3`). Everything is
in `incidents.jsonl` and in `report.md` at the end of the run.

This replaces "copy the error, paste it to Claude, ask what happened": the explanation is waiting on the
dashboard (and in `report.md`) before you look. For an error from elsewhere, `python -m pipeline diagnose`
takes a pasted error or `--file` and prints the same diagnosis.

## Runtime layout and integration across machines

**Code**: one private GitHub repository (monorepo) containing the pipeline and the three collectors in
their own folders. See [INTEGRATION_GUIDE.md](INTEGRATION_GUIDE.md).

**Runtime**: workers talk to the control plane over HTTP, so a collector can run wherever it has to:

- *Phase 1, one machine (start here)*: clone the repo on one computer, sign in to X, Instagram and Reddit
  once each (saved in auth/), `python -m pipeline up`. Local workers are started and
  supervised automatically.
- *Phase 2, distributed*: when a collector must run on its owner's machine (its login, its IP), set that
  platform to `"mode": "remote"` and the owner runs `python -m pipeline worker --platform instagram
  --server http://<host>:8765 --token <token>`. Use Tailscale (free) to connect machines on different networks
  without opening ports to the internet.

The contract between the pipeline and a collector is deliberately small (command line + CSV + exit code;
optional progress lines), so teammates do not have to restructure their code. Details in the guide.

## Security notes

- Dashboard and API listen on 127.0.0.1 by default. Every API call needs the run's token; the Host header is
  checked against DNS rebinding. Expose it only on a trusted LAN or a VPN such as Tailscale.
- Secrets live in `.env` (git-ignored), never in JSON configs that get committed. `python -m pipeline check`
  scans for plaintext passwords before you push.
- Collected data contains other people's posts: `data/` is git-ignored; share datasets deliberately, not via git.

## Extending

- New platform: add `agents/<platform>/agent.json`, list it in `pipeline.json`. No pipeline code changes.
- New known error: add a `Rule` in `pipeline/diagnosis/rules.py` and a test in `tests/test_diagnosis.py`.
- Later, if useful: an LLM planner that expands a topic into per-platform queries (hashtags, subreddits,
  Hindi/Hinglish variants) before the tasks are created; Parquet output next to the CSV for large runs.
