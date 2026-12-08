"""Collectors the pipeline runs once per topic, one package per platform.

    collectors/common/      building blocks every collector shares (CSV files, resume state, logging,
                            exit codes, progress reports, pacing, browser helpers)
    collectors/instagram/   Instagram keyword/profile search plus comments  (python -m collectors.instagram)
    collectors/reddit/      Reddit post search plus every comment, replies included  (python -m collectors.reddit)
"""
