"""Instagram collector: keyword search (or a profile's grid), post details and comments for one topic.

Run it from the project folder:  python -m collectors.instagram --topic "NEET paper leak"

    cli.py       command line -> Settings -> one run, exit code
    settings.py  every option of a run, plus credentials from the environment
    session.py   browser start, sign-in, saved session
    search.py    finding posts: search page, scrolling, captured JSON, detail visits
    posts.py     post records: from Instagram's JSON, merging, CSV rows (pure)
    api.py       Instagram's web API from inside the page, answer classification, retries
    comments.py  comment rows and the comment fetcher (parallel or with replies)
    store.py     posts.csv, comments.csv and comments_state.json in the output folder
"""
