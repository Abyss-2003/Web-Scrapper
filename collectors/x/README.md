# X collector

Finds the X posts about one topic with X's Latest search and collects their comments: the direct replies on each
post's page. Each post's replies are read in a second browser tab as soon as the search finds it, so comments
arrive while the search goes on; a closing pass reads the threads that were left unfinished.

## Run it

Through the pipeline (normal use): X is enabled in `pipeline.json`, so

```powershell
.\run_pipeline.cmd --topics "NEET paper leak"
.\run_pipeline.cmd --topics-file topics.txt --only x
```

By hand, from the project folder:

```powershell
.venv\Scripts\python.exe -m collectors.x --topic "NEET paper leak" --scrolls 12 --comments-limit 500
```

| Option | Meaning |
|---|---|
| `--topic` | what to search for (hashtags are searched as written) |
| `--output-dir` | folder for the files (default `output\x\<topic>`); a rerun on the same folder continues |
| `--scrolls` | scrolls of the Latest search in all (default 12; 0: the first screen only) |
| `--comments-limit` | most replies kept per post (default 500; 0: every reply X shows) |
| `--min-replies` | open only posts showing at least this many replies (default 1) |
| `--from`, `--to`, `--days` | the dates kept, Indian Standard Time days (default: the last 2 days); the search asks X for them too |
| `--login-only` | sign in, save the session, exit |
| `--browser` | `chrome` (installed Google Chrome, default), `msedge` or `chromium` |

### Sign-in

The sign-in is one file: `auth\x_auth.json`, a Playwright session file (X's cookies) that every run starts its
browser with. There is no Chrome profile, so the file works on any computer that has the project folder. To sign in
by hand once:

```powershell
.venv\Scripts\python.exe -m collectors.x --login-only
```

With the X account in `accounts.json` (`"x": {"username", "password", "email"}`; or `X_USERNAME`/`X_PASSWORD` in
`.env`), a run whose session is missing or ended signs in by itself. X sometimes asks to confirm the account's
email, phone or username first; the collector answers from the same block. A code is left to you (the pipeline
shows "Needs you"), and the password is typed at most once per 30 minutes so a rejected one cannot lock the account.
The session is saved after signing in, every 30 minutes and when the run ends. X sets about a year on it.

## How it works

- **Search.** `<topic> since_time:… until_time:… -filter:replies -filter:retweets` in Latest, scrolled
  `--scrolls` times. One Latest timeline stops serving older posts after a few thousand results; when no new post
  appears for 20 seconds the search reopens limited to posts older than the oldest one seen, and goes on there.
  Ads, reposts and replies are not posts to collect (replies are comments of their own post).
- **Comments.** Each post with replies is opened in the second tab; the page is scrolled, "Show more replies" is
  clicked, and reading stops at the limit, at the bottom of the replies, at X's "Discover more" section
  (recommended posts, not replies) or after 20 seconds without a new reply. The post's own card on that page also
  gives its whole text (the search cuts long posts) and fresh counts.
- **Rate limits.** X allows about 50 search requests per account every 15 minutes and publishes the budget in its
  answers. When it is used up, or X answers 429, the collector waits for the reset (at most 16 minutes each time,
  announced to the pipeline) and continues the same timeline.
- **X's error card.** "Something went wrong. Try reloading." is retried in place with X's Retry button (search:
  about 8 minutes in all; threads: about 1 minute, then the thread is tried again later). A search that never loads
  ends the run with `X search error page: …`, which the pipeline answers with a 20-minute cooldown.

## Files

| File | What |
|---|---|
| `posts.csv` | every post the search found, most replied-to first |
| `comments.csv` | the replies: `comment_id`, `parent_post_id`, `username`, `text`, `posted_at_utc` (UTC), counts, `hashtags`/`mentions`/`media` (JSON lists) |
| `comments_state.json` | threads finished or unavailable, so a rerun skips them |
| `logs/x_<date>_<time>.log` | the debug log of each run |

Exit codes: 0 done (also when X has no posts for the topic), 1 failed, 2 bad arguments, 3 partial (run again on the
same folder to finish), 4 needs a person (sign-in), 130 Ctrl+C.

## Code

`cli.py` (the run), `settings.py` (options, the search query), `session.py` (browser and sign-in), `xpage.py`
(sign-in state, error card, rate limits), `search.py`, `comments.py`, `cards.py` + `cards.js` (reading the post
cards on the page), `store.py` (the files). Tests: `tests/test_x_collector.py`.
