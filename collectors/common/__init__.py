"""Building blocks shared by every collector.

    textutil   numbers ("1.2K"), timestamps, dates, hashtags and mentions (pure functions)
    csvio      CSV files: atomic rewrites, appends that wait out Excel locks, formula escaping
    state      resume state: which items (posts, threads) are finished
    env        the repository's .env file and the private folder for saved logins
    logs       console + file logging with secrets masked
    runtime    exit codes, progress for the pipeline, announced waits, stop requests
    pacing     adaptive pacing for parallel requests (rate-limit backoff)
    browser    Playwright helpers: launching Chrome, saving a session, in-page JSON requests
"""
