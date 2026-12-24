# Instagram collector

Searches Instagram for one topic (keyword search, or a profile's posts), fills in missing post details, then
collects the comments of every post found. It is the refactored "Instagram Keyword Scraper" (MTech project),
split into modules and wired into the pipeline.

## Run it

Through the pipeline (normal use): Instagram is enabled in `pipeline.json`, so

```powershell
.\run_pipeline.cmd --topics "NEET paper leak"
.\run_pipeline.cmd --topics-file topics.txt --only instagram
```

By hand, from the project folder:

```powershell
.venv\Scripts\python.exe -m collectors.instagram --topic "NEET paper leak" --scrolls 3 --comments-limit 100
```

### Sign-in

Once per machine, either:

- `python -m collectors.instagram --login-only` and sign in in the browser window that opens (2FA / security
  checks are always done by you, in that window); or
- put `IG_USERNAME` and `IG_PASSWORD` in `.env` (git-ignored) for automatic sign-in.

The session is saved in `%LOCALAPPDATA%\Tributary\instagram\auth.json` (override with `IG_AUTH_FILE`), outside the
OneDrive-synced project folder: that file works like a password. An `auth.json` from another computer can be copied
there. It is saved again right after the browser opens, every 30 minutes during a run and when the run ends, so
cookies Instagram refreshes are kept. Instagram ends a sign-in about a year after it was made (`python -m pipeline
sessions` shows the date); with `IG_USERNAME` and `IG_PASSWORD` in `.env` the collector then signs in again by
itself. If Instagram rejects the password, the collector stops instead of retrying (repeated wrong passwords get
accounts locked); if Instagram asks for a security check, it stops at once (exit code 4) and the pipeline pauses
Instagram until you click Resume.

## Options

Two numbers limit a run; nothing else does:

| Option | Default | Meaning |
|---|---|---|
| `--scrolls`, `-s` | 12 | post finding stops after this many scrolls of the search page (0: first page only). It stops earlier only when Instagram shows no new posts for 3 scrolls in a row, the end of the results. Every post found gets its comments fetched. |
| `--comments-limit` | 0 (all) | comment fetching for a post stops at this many comments, or when the post has no more. Only top-level comments are collected (each with its `reply_count`); replies to comments are never fetched. |

Other options (not limits):

| Option | Default | Meaning |
|---|---|---|
| `--topic`, `-t` | | keyword to search; with `--mode profile`, a username |
| `--output-dir`, `-o` | `output/instagram/<topic>` | folder for the files below (the pipeline passes its own) |
| `--mode`, `-m` | `keyword` | `keyword` search or a `profile` grid |
| `--no-comments` | | posts only |
| `--comments-only` | | skip the search; fetch comments for the posts already in `posts.csv` |
| `--login-only` | | sign in, save the session, exit |
| `--browser` | `chrome` | installed Chrome; `msedge`; or `chromium` (needs `python -m playwright install chromium`) |
| `--log-file` | `<output-dir>/logs/instagram_<time>.log` | debug log: every API request, every traceback |

Fixed inside the collector: 2 posts' comments are fetched in parallel (halved automatically on rate limits), posts
whose comments fail get 2 more rounds (after 60 s and 120 s), and every post missing its owner, date or counts is
opened once to fill them in. Removed on purpose: `--max-posts`, `--enrich-limit`, `--from`/`--to`,
`--replies-limit`, `--comment-workers`, `--comment-retries`, `--retry-delay`.

From the original scraper: `-f keywords.txt`, `--retry-empty`, `--no-resume`, `--max-retries` (for keywords) and
`config.json` are gone because the pipeline does that work now: `.\run_pipeline.cmd --topics-file topics.txt` runs
a keyword list (on every platform), the pipeline retries empty or failed topics with backoff, and passwords live
in `.env`. Per-keyword and `MASTER_*` files, `*_unique_comments.csv` and the HTML reports are replaced by the
pipeline's merged `unified/comments_all.csv` and its live dashboard.

## Output (in `--output-dir`)

| File | Contents |
|---|---|
| `posts.csv` | one row per post: the original 25 columns (`matched_keyword`, `shortcode`, `post_id`, `media_type`, owner, `date_utc`, `likes`, `comments`, views, location, `hashtags`, `mentions`, URLs, `caption`) plus `collected_at_utc` |
| `comments.csv` | one row per top-level comment: the original 12 columns (`post_shortcode`, `post_id`, `comment_id`, `parent_comment_id`, `username`, `user_id`, `is_verified`, `date_utc`, `timestamp_unix`, `likes`, `reply_count`, `text`) plus `post_url`, `comment_url`, `depth` (1 comment, 2 reply), `collected_at_utc` |
| `comments_state.json` | posts whose comments are finished or unavailable (deleted, no media id) |
| `logs/` | debug logs |

Both CSVs end with `csv_escaped_fields`: text starting with `=`, `+`, `-` or `@` (4,600 of 33,000 comments in a
real run, mostly @mentions) is saved with a leading `'` so Excel shows it as text instead of running it as a formula;
the column lists which fields got it. The pipeline's merger removes the `'` again. Missing dates are empty.

**Resume.** Rerunning the same command on the same folder continues: new posts are merged into `posts.csv`,
finished posts are skipped, comments already saved are not saved twice. Raising `--comments-limit` later does not
re-open posts that already finished; delete `comments_state.json` to fetch them again (duplicates are skipped).

## How it works

1. **Sign in** (`session.py`): reuse the saved session, else sign in (automatically or by hand), then save it.
2. **Search** (`search.py`): open `explore/search/keyword/?q=<topic>` (`#` and `@` removed), scroll until no new
   posts appear 3 times in a row, or after `--scrolls` scrolls, keeping every JSON response the page loads plus
   the grid links. The search removes spaces and tries the hashtag page if the keyword yields no posts. **The posts of
   the first screen, and those each scroll reveals, get their comments right away** (step 4, in a second tab, so
   the search tab keeps its place), before the next scroll: comments reach `comments.csv` from the first minute.
3. **Details** (`search.py`, `posts.py`): posts still missing owner, date or counts are opened; the post page's JSON, then its meta description, fill the gaps.
4. **Comments** (`comments.py`): `/api/v1/media/<id>/comments/` from a second signed-in tab, 2 posts in
   parallel, until `--comments-limit` comments per post or the post has no more. On a rate limit the pacer halves the parallel posts, doubles its pauses and
   waits 1-10 minutes; on a security check everything stops. Rows are appended after every page. After the search,
   a closing pass retries (in rounds) the posts whose comments failed, and takes posts of an earlier run.
5. **Exit code**: 0 done, 1 failed or no posts found (the pipeline retries; three empty searches in a row skip
   the topic), 3 partial (some posts' comments unfinished), 4 needs a person.

Expect fewer comments than a post's count: Instagram hides filtered or restricted comments.
