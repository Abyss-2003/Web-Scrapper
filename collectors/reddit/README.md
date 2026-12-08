# Reddit collector

Searches Reddit for one topic, then collects every comment of every post found, replies included. It is the
refactored `reddit_task` collector (old.reddit.com search + comments with Playwright and a signed-in Chrome
profile), split into modules and wired into the pipeline like the Instagram collector.

Like the original, it reads old.reddit.com's search and comment pages in a signed-in Chrome. It takes far more from
them, though: every comment's id, author, time, score, permalink and place in the reply tree come from the page's
own attributes, comments behind "load more comments" are loaded (by clicking it, as a person would) and those behind
"continue this thread" too, and errors are no longer swallowed: a blocked or rate-limited page is waited out or
reported, never saved as "no posts".

Why pages and not Reddit's JSON (checked live on 2026-11-28): Reddit refuses every `.json` address ("You've been
blocked by network security") even for a signed-in browser, while the same browser reads the pages normally.

## Run it

Through the pipeline (normal use): Reddit is enabled in `pipeline.json`, so

```powershell
.\run_pipeline.cmd --topics "NEET paper leak"
.\run_pipeline.cmd --topics-file topics.txt --only reddit
```

By hand, from the project folder:

```powershell
.venv\Scripts\python.exe -m collectors.reddit --topic "NEET paper leak" --pages 2 --comments-limit 200
```

### Sign-in (required, once per computer)

Reddit refuses signed-out readers: old.reddit.com sends them to its sign-in page and answers their JSON requests
with a plain "Not Found", and www.reddit.com answers with a 403 page (checked live on 2026-11-28). The original
collector also ran in a signed-in Chrome profile (`setup_login.py`). Sign in once:

```powershell
.venv\Scripts\python.exe -m collectors.reddit --login-only
```

A Chrome window opens on Reddit's sign-in page; sign in there with a username and password (Google sign-in is often
refused in an automated browser). The session is saved in `%LOCALAPPDATA%\Tributary\reddit\auth.json` (override
with `REDDIT_AUTH_FILE`), outside the OneDrive-synced project folder: that file works like a password. It is saved
again right after the browser opens, every 30 minutes during a run and when the run ends, so cookies Reddit
refreshes are kept. `python -m pipeline check` warns while it is missing.

**How long it lasts.** Reddit ends a sign-in about six months after it was made (its `reddit_session` cookie; the
one saved on 2026-11-28 runs to 2027-05-28). `python -m pipeline sessions` shows the date for every platform, and
`pipeline check` warns 30 days before. To never sign in by hand again, put `REDDIT_USERNAME` and `REDDIT_PASSWORD`
in `.env` (git-ignored): when the saved session is missing or expired, the collector fills in
Reddit's sign-in form itself (typed key by key; the password is masked in every log). A code, a captcha or any
other check is still left to you in the window. If Reddit says the password is wrong, the collector stops at once
(exit code 4) and does not try again, since repeated wrong passwords get accounts locked. It also types the password
at most once every 30 minutes on a computer (pipeline retries and other topics included): if Reddit asks again
sooner, that sign-in is left to you. If the form looks different from what it expects, it leaves the sign-in to you
instead.

Without a session (or when it has expired) and without those two settings, a run opens the sign-in page itself
and waits up to 5 minutes for you (the pipeline's dashboard shows "needs you"); if nobody signs in, the pipeline
pauses Reddit until you click Resume. If Reddit blocks even a signed-in session ("blocked by network security"),
the collector stops at once (exit code 4) and Reddit is paused the same way.

The automatic sign-in is tested only on a local copy of a sign-in form like Reddit's (its fields inside web
components); it has not been tried against reddit.com.

The original's Chrome profile folder (`reddit_profile/`, `C:\chrome_reddit`) is not used: it holds a whole browser's
cookies and saved passwords.

## Options

Two numbers limit a run:

| Option | Default | Meaning |
|---|---|---|
| `--pages`, `-p` | 3 | search result pages per sort order, 100 posts each. Reddit lists at most 10 pages (1,000 posts) per query and order; the search also stops when Reddit has no more. |
| `--comments-limit` | 0 (all) | comments kept per post, replies included. 0 loads every comment Reddit shows, including those behind "load more comments" and "continue this thread". |

Which posts are searched for:

| Option | Default | Meaning |
|---|---|---|
| `--topic`, `-t` | | what to search for. Several words are searched twice: as an exact phrase (`"NEET paper leak"`, precise) and as plain words (also posts that use the words apart or in another order); a post found by both is kept once. `#` and `@` are removed. |
| `--sort` | `new` | one or more of `new`, `relevance`, `top`, `comments`, `hot`, comma-separated. Each order lists other posts, so `new,relevance,top,comments` finds the most (continuous runs use that). |
| `--time` | `all` | Reddit's time window for the search: `hour`, `day`, `week`, `month`, `year`, `all` |
| `--from`, `--to` | | keep only posts created in these days (UTC, `YYYY-MM-DD`). With `new`, paging stops once the posts are older than `--from` (the original's `start_date`/`end_date`). |

Other options:

| Option | Default | Meaning |
|---|---|---|
| `--output-dir`, `-o` | `output/reddit/<topic>` | folder for the files below (the pipeline passes its own) |
| `--no-comments` | | posts only |
| `--comments-only` | | skip the search; fetch comments for the posts already in `posts.csv` |
| `--login-only` | | sign in, save the session, exit |
| `--browser` | `chrome` | installed Chrome; `msedge`; or `chromium` (needs `python -m playwright install chromium`) |
| `--log-file` | `<output-dir>/logs/reddit_<time>.log` | debug log: every request with its answer, every traceback |

Fixed inside the collector: one page (or one "load more comments" click) at a time with a 2-4 s pause (the original
paused 3-6 s per page), Reddit's rate-limit headers respected when it sends them, rate limits waited out (1-10
minutes, announced to the pipeline), failed pages retried 3 times with backoff, and posts whose comments failed get
one more round after 60 s.

From the original: `keywords.txt` + `run_many.py` (a keyword list), `merge.py` (one `posts_all.csv`), the
per-keyword `keyword_csvs/`, `run_comments.py`'s 300-posts-per-run limit, `app.py` (a Streamlit page) and the
hard-coded profile path are gone because the pipeline does that work now: `.\run_pipeline.cmd --topics-file
topics.txt` runs a keyword list on every platform, retries failures with backoff, merges everything into
`unified/comments_all.csv` and shows it live on its dashboard.

## Output (in `--output-dir`)

| File | Contents |
|---|---|
| `posts.csv` | one row per post: the original 7 columns (`keyword`, `title`, `subreddit`, `posted_at`, `score`, `num_comments`, `post_url`, now with numbers instead of "16 points" / "6 comments") plus `post_id`, `author`, `text` (the post body), `link_url`, `domain`, `upvote_ratio`, `over_18`, `is_self`, `flair`, `removed`, `created_unix`, `search_query`, `collected_at_utc` |
| `comments.csv` | one row per comment: the original 2 columns (`post_url`, `comment`) plus `comment_id`, `parent_comment_id` (empty for a comment on the post), `post_id`, `subreddit`, `author`, `created_at`, `created_unix`, `score` (empty when Reddit hides it, e.g. on stickied comments), `depth` (1 a comment on the post, 2 a reply to it, ...), `is_submitter`, `distinguished`, `stickied`, `edited_at`, `comment_url`, `media` (links of images and GIFs in the comment, as a JSON list; an image-only comment has no text), `collected_at_utc` |
| `comments_state.json` | posts whose comments are finished (with how many the post showed) or unavailable (deleted, private, quarantined, banned) |
| `logs/` | debug logs |

Both CSVs end with `csv_escaped_fields`: text starting with `=`, `+`, `-` or `@` is saved with a leading `'` so
Excel shows it as text instead of running it as a formula; the pipeline's merger removes it again. Comment and post
bodies keep their line breaks. Times are UTC (`YYYY-MM-DD HH:MM:SS`); a missing time is empty. Deleted and removed
comments stay in the file (`[deleted]` / `[removed]`) because their replies point at them.

**Resume.** Rerunning the same command on the same folder continues: new posts are merged into `posts.csv` (with
Reddit's current score and comment count), finished posts are skipped, comments already saved are not saved twice.
A finished post that has gathered at least 10 (and 10%) more comments since is fetched again for the new ones, so
the passes of a continuous run keep busy threads up to date.

## How it works

1. **Browser** (`session.py`): Chrome opens old.reddit.com with the saved session. If Reddit shows its sign-in page
   instead, the collector signs in with `REDDIT_USERNAME` / `REDDIT_PASSWORD`, or waits for you to sign in. All
   requests are sent from that page, so they carry its cookies.
2. **Search** (`search.py`): `old.reddit.com/search?q=<topic>&sort=<order>&t=<time>&type=link&limit=100`, following
   the posts' "next" link for up to `--pages` pages per order, keeping posts inside the date window. **Each result
   page's new posts get their comments right away**, before the next page is opened, so comments reach
   `comments.csv` (and the pipeline's unified CSV) from the first minute; a closing pass then retries whatever did not
   finish, plus posts of an earlier run on the same folder.
3. **Comments** (`comments.py`): each post's page with `?limit=500` (most discussed first). "load more comments" is
   clicked in the page until none is left or `--comments-limit` comments show, then the page is read; each "continue
   this thread" is opened as that comment's own page. A link that will not load leaves the post unfinished (tried
   again later). Rows are appended after every page. Deleted comments that still have replies are kept as
   `[deleted]` (their id comes from their permalink), so their replies keep their parent.
4. **Answers** (`api.py`): rate limits are waited out, errors retried, deleted or private posts recorded and
   skipped; a sign-in wall (old.reddit's plain "Not Found", a 401/403) asks for a sign-in once; a block page while
   signed in stops the run (exit code 4).
5. **Exit code**: 0 done (also when Reddit has no posts for the topic: its search is exact, so trying again would
   not help; continuous runs look again on their next pass), 1 failed (the search itself kept failing), 3 partial
   (some posts' comments, or a search order, unfinished: rerun to finish), 4 needs a person.

Expect fewer comments than a post's `num_comments`: Reddit counts removed and filtered comments it does not show.
