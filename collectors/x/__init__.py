"""X collector: the replies (comments) on X posts about one topic.

Run it from the project folder:  python -m collectors.x --topic "NEET paper leak"

    cli.py       command line -> Settings -> one run, exit code
    settings.py  every option of a run, the Latest search query for a topic
    session.py   the browser with the saved sign-in (auth\\x_auth.json), signing in when X asks
    xpage.py     sign-in state, X's "Something went wrong" card, rate limits, "Show more" on long posts
    search.py    finding posts: Latest search, scrolled, continued further back in time
    comments.py  each post's direct replies, read in a second tab as soon as the search finds the post
    cards.py     post and comment records from the cards on the page (pure); cards.js reads the cards
    store.py     posts.csv, comments.csv and comments_state.json in the output folder
"""
