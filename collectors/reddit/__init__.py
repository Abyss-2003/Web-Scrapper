"""Reddit collector: post search and every comment (replies included) for one topic.

Run it from the project folder:  python -m collectors.reddit --topic "NEET paper leak"

    cli.py       command line -> Settings -> one run, exit code
    settings.py  every option of a run, the search queries for a topic
    session.py   browser start on old.reddit.com, saved sign-in, sign-in by hand when Reddit asks
    api.py       old.reddit.com pages read into Reddit-JSON shapes, "load more" clicks, answer classification,
                 pacing, retries
    search.py    finding posts: search pages per sort order, date window, phrase then words
    posts.py     post records: from the page data, merging, CSV rows (pure)
    comments.py  comment rows, the comment-tree walk, and the comment fetcher (deep threads, unfinished posts)
    store.py     posts.csv, comments.csv and comments_state.json in the output folder

It is the refactored reddit_task collector (old.reddit.com search + comments with Playwright), taking far more from
the same pages: every comment's id, author, time, score and place in the reply tree. (Reddit's JSON is refused even
to a signed-in browser, checked live on 2026-11-28, so pages it is.)
"""
