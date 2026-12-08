# Integration guide (for the X, Instagram and Reddit collector owners)

Goal: three collectors written separately, on three machines, become one pipeline, without anyone
rewriting their scraper. Each owner does four small things: put the code in the shared repo, write one
manifest, make the collector accept a topic and an output folder, and (optionally) report progress.

## 1. One private GitHub repository (monorepo)

This folder is the repository: the pipeline and the three collectors live together, so one `git pull` gets
everything on the run machine and a change to the contract and the collectors lands in one reviewed commit.

```
<this folder>/                      private GitHub repo
├── pipeline/  agents/  sdk/  tests/  pipeline.json  README.md  ...
├── collectors/
│   ├── common/         shared building blocks
│   ├── x/              X collector
│   ├── instagram/      Instagram collector
│   └── reddit/         Reddit collector
├── .github/CODEOWNERS  (optional: who reviews which folder)
└── .gitignore          secrets (accounts.json, auth/, .env), data and logs stay out
```

Before the first push:

1. **Check for secrets.** Run `python -m pipeline check`: it lists JSON files that contain passwords. Sign-in
   details belong only in `accounts.json` and sessions only in `auth/` (both git-ignored). Change any password
   that was ever stored in a shared or synced file.
2. Create a **private** repository on GitHub, add your friends as collaborators, push.
3. Protect `main` (Settings → Branches): changes come in through pull requests, so a broken collector does
   not reach the run machine unreviewed.

## 2. The contract a collector must meet

The pipeline runs a collector **once per topic** as a command and reads what it leaves behind.

| Must | How |
|---|---|
| Take the topic and an output folder from the command line (or environment) | `{topic}` and `{output_dir}` placeholders in the manifest's `command`, or env vars `PIPELINE_TOPIC`, `PIPELINE_OUTPUT_DIR` |
| Write `comments.csv` (UTF-8, header row) into that folder | posts in `posts.csv` too, if you have them |
| Exit `0` on success, non-zero on failure | `sys.exit(1)` after an error; an uncaught exception already does this |
| Never prompt on stdin | the pipeline runs unattended; stdin is closed |
| Save progress as it goes, and skip done work when re-run on the same folder | retries reuse the same folder; resuming beats starting over |

Strongly recommended:

- Write the CSV atomically (write `comments.csv.tmp`, then `os.replace`) so a crash never leaves a half file.
- Print progress lines (any format; you describe them with regexes) or use the SDK (next section).
- Let exceptions surface with a traceback (`logging.exception` or uncaught): the pipeline reads it to diagnose.
- Keep your own `requirements.txt` and virtual environment inside your folder.

## 3. The manifest: `agents/<platform>/agent.json`

`agents/x/agent.json`, `agents/instagram/agent.json` and `agents/reddit/agent.json` are complete real examples:
each runs its collector as `python -m collectors.<platform>` from the repository root with `"cwd": "."`. Collectors written into
`collectors/` should follow `collectors/README.md`, which lists the shared building blocks and a checklist.
The fields:

```jsonc
{
  "platform": "instagram",
  "display_name": "Instagram",
  "color": "#e1306c",
  "contract_version": 1,
  "cwd": "${INSTAGRAM_COLLECTOR_DIR:-../collectors/instagram}",       // your folder; ${VAR:-default} reads .env
  "command": ["${INSTAGRAM_PYTHON:-.venv/Scripts/python.exe}", "main.py",
              "--topic", "{topic}", "--out", "{output_dir}", "--max-posts", "{posts_limit}"],
  "params": {"posts_limit": 50},                    // defaults; pipeline.json can override per run
  "output": {"comments": "comments.csv", "posts": "posts.csv"},
  "exit_codes": {"0": "success", "2": "partial"},   // anything else = failed
  "timeouts": {"stall_seconds": 300, "startup_seconds": 300, "max_task_minutes": 480},
  "retry": {"max_attempts": 4, "backoff_seconds": [60, 300, 900, 1800]},
  "log_files": ["logs/*.log"],                      // your own log files, tailed for tracebacks (optional)
  "login_help": "how to sign in once (shown on the dashboard when the session expires)",
  "progress": {"stages": [...], "patterns": [...]}, // see below
  "column_map": {"comments": {"comment_id": "pk", "author": "owner_username"}}
}
```

Placeholders in `command`: `{topic}`, `{output_dir}`, `{topic_slug}`, `{attempt}`, `{run_id}`, `{task_id}`,
`{python}` (the worker's own Python) and every key in `params`.

**Column mapping.** Common names are matched automatically (`likes`, `score`, `upvotes` → `like_count`;
`created_utc`, `timestamp` → `created_at_utc`; `body`, `comment_text` → `text`; `username`, `author` →
`author`; ...). Add `column_map` only for what it gets wrong; unmatched columns are kept in
`platform_extra`. After a test run, `unified/merge_manifest.json` shows exactly which of your columns went where.

**If your collector cannot take an output folder** (paths hard-coded), keep your command and tell the
worker where the file ends up: `"collect_from": {"comments": "output/{topic}/comments.csv"}`. It is copied
after the run. Changing the code to use `{output_dir}` is better.

## 4. Progress: three levels, pick one

**Level 0, nothing.** The worker knows the process is alive, sees the CSV grow, and gets the final row
count. The dashboard shows a running agent without a percentage.

**Level 1, regex on the lines you already print.** Example for a collector printing
`[reddit] submission 3/20: 45 comments (total 380)`:

```json
"progress": {
  "stages": [{"name": "posts", "weight": 0.2}, {"name": "comments", "weight": 0.8}],
  "patterns": [
    {"regex": "^\\[reddit\\] found (?P<done>\\d+)/(?P<total>\\d+) posts", "stage": "posts", "done": "done", "total": "total"},
    {"regex": "^\\[reddit\\] submission (?P<done>\\d+)/(?P<total>\\d+): \\d+ comments \\(total (?P<items>\\d+)\\)",
     "stage": "comments", "done": "done", "total": "total", "items": "items"},
    {"regex": "rate limit.*sleeping (?P<s>\\d+)s", "quiet_seconds": "s", "status": "waiting"}
  ]
}
```

Keys: `stage`, `done`, `total`, `items` (running total of comments) or `add_items` (comments added by this
line), `status` (`running` / `waiting` / `needs_human`), `quiet_seconds` / `quiet_minutes` / `until`
(HH:MM:SS) for announced waits, `message`, `level`, `stream`. First matching pattern wins.

**Level 2, the SDK (recommended).** Copy `sdk/pipeline_sdk.py` into your folder (one file, no dependencies,
does nothing when your script runs on its own):

```python
from pipeline_sdk import Reporter
rep = Reporter()
out_dir = rep.output_dir("output")                 # PIPELINE_OUTPUT_DIR, or "output" when run by hand
rep.stage("posts", total=max_posts)
for i, post in enumerate(posts, 1):
    rep.progress(done=i, total=len(posts))
rep.stage("comments", total=len(posts))
try:
    for i, post in enumerate(posts, 1):
        if rep.should_stop():                     # the pipeline asked to stop: save and exit cleanly
            save(); sys.exit(0)
        collect_comments(post)
        rep.progress(done=i, total=len(posts), items=total_comments)
        if hit_rate_limit:
            rep.waiting(seconds=900, reason="Instagram asked to slow down")   # never mistaken for a hang
            time.sleep(900)
except Exception as exc:
    rep.error(exc, fatal=True)                    # full traceback goes to the diagnostician
    raise
```

Collector in Node.js? Print one line per event:
`console.log('@@PIPELINE ' + JSON.stringify({type: 'progress', done: 3, total: 10, items: 120}))`.

## 5. Test your collector before the pull request

```powershell
python -m pipeline check
python -m pipeline up --only instagram --topics "test topic"
```

The dashboard opens; watch your agent's card and the live log. `data/runs/<run>/raw/instagram/` holds
your CSV, `unified/comments_all.csv` the merged result, `report.md` any problems with their fixes.
Try `python -m pipeline demo` once to see what healthy and failing collectors look like.

## 6. Running a collector on its owner's machine (optional, phase 2)

Use this when a collector must keep its own login or IP. On the run machine, in `pipeline.json`:
`"instagram": {"enabled": true, "mode": "remote", ...}` and `"server": {"host": "0.0.0.0", ...}`.
`python -m pipeline up` prints the exact command for each remote worker, including the token.

On the collector owner's machine (inside their clone of the same repo):

```powershell
python -m pipeline worker --platform instagram --server http://<run-machine-ip>:8765 --token <token>
```

The worker claims Instagram tasks, runs the collector locally, streams progress and uploads the CSVs. If the
connection drops it keeps working and delivers everything when it returns.

Connecting machines: on the same Wi-Fi/LAN use the run machine's IP and allow Python through the Windows
firewall prompt. Across different networks install **Tailscale** (free) on each machine and use the
run machine's Tailscale IP: nothing is exposed to the internet. Do not port-forward the dashboard.

## 7. Rules of the road

- Respect each platform's terms and rate limits; never add CAPTCHA solving or detection evasion. The pipeline
  pauses a platform on bot checks by design.
- One browser and one saved session (`auth/<platform>_auth.json`) per platform per machine; keep `concurrency` at 1.
- Secrets only in `accounts.json`, `auth/` and `.env`; data only in `data/` and `output/` (all git-ignored).
- Changing the unified schema or the contract is a pull request everyone reviews.
