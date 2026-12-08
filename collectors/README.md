# Collectors

The pipeline runs one collector process per platform and topic. Each platform is a package in this folder;
what they all need lives in `common/`, so a new platform only writes what is specific to it.

```
collectors/
├── common/        shared building blocks (below)
├── x/             X Latest search + each post's direct replies          python -m collectors.x
├── instagram/     Instagram keyword/profile search + comments    python -m collectors.instagram
└── reddit/        Reddit search + every comment (replies included)        python -m collectors.reddit
```

Collectors run from the project folder (the repository root) with the pipeline's own Python:
`python -m collectors.<platform> --topic "..." --output-dir <folder>`.

## Conventions every collector follows

| | |
|---|---|
| **One topic per run** | `--topic` and `--output-dir`. The pipeline handles topic lists, retries, backoff and cooldowns. |
| **Output** | `comments.csv` (required) and `posts.csv` in the output folder. Create `comments.csv` with its header at the start, so it exists even when nothing is found. |
| **Resume** | A rerun on the same folder continues: rows are appended and de-duplicated by id, finished items are recorded in a small JSON state file (`common/state.py`). The pipeline's retries reuse the folder. |
| **CSV** | `common/csvio.py`: UTF-8 with BOM, atomic rewrites, appends that wait out an Excel lock, formula-like text escaped with `'` and listed in `csv_escaped_fields` (the merger undoes it). |
| **Exit codes** | `common/runtime.py` `ExitCode`: 0 done, 1 failed (Instagram: also nothing found, because its search grid can come back empty under load; Reddit's JSON search is exact, so Reddit exits 0 when it has no posts), 2 bad arguments, 3 partial, 4 needs a person, 130 Ctrl+C. Map them in `agents/<platform>/agent.json` (`"3": "partial"`). |
| **Console lines** | `common/logs.py`: `HH:MM:SS \| LEVEL \| message`. The pipeline takes the level from the LEVEL word: ERROR lines are what it diagnoses, so word them for a person ("X rejected the configured password"). |
| **Progress** | `common/runtime.py` `Progress`: `stage()`, `update(done, total, items)`, `wait(seconds, reason)` for every long pause (announced to the pipeline, so never mistaken for a hang), `needs_human()`, `check_stop()`. |
| **Secrets** | Sign-in details in `accounts.json` (`common/accounts.py`; `.env` works too, `common/env.py`). Saved sessions are Playwright session files in `auth/<platform>_auth.json` (`common/accounts.py` `auth_file`), started with `common/browser.py` `new_context_with_session` and saved with `save_storage_state`: no browser profiles. Both are git-ignored and work like passwords. Logs pass through a redactor. |
| **Being polite** | Pace requests (`common/pacing.py`), stop at once on a security check, never solve CAPTCHAs or evade detection. |

## Adding a platform (checklist; Reddit followed it)

1. `collectors/<platform>/` with `__init__.py`, `__main__.py`, `cli.py`, `settings.py`, and modules for its own logic
   (follow `collectors/instagram/`: pure parsing in its own module so it can be unit-tested without a browser).
2. Reuse `common/`: `csvio` for the CSVs, `state.ItemState` for resume, `logs.setup_logging`, `runtime.Progress` /
   `ExitCode`, `pacing.AdaptivePacer`, `browser.launch_chromium` / `fetch_json_many` / `save_storage_state`.
3. `agents/<platform>/agent.json`: `"cwd": "."`, `"command": ["{python}", "-m", "collectors.<platform>", ...]`, the exit codes,
   `column_map` from its CSV columns to the unified ones, `login_help`.
4. Enable it in `pipeline.json`; add rules for its own fatal messages in `pipeline/diagnosis/rules.py`.
5. Tests in `tests/` (see `tests/test_instagram_*.py`): parsing, store/resume, fetch logic with a fake API, the
   manifest and the merge into the unified dataset.
