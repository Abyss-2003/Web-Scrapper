"""The files one Reddit run keeps in its output folder (built on collectors/common/store.py).

    posts.csv             every post found for the topic (rewritten as a whole, atomically), most discussed first
    comments.csv          every comment fetched (appended after every request, de-duplicated by comment_id)
    comments_state.json   which posts' comments are finished or unavailable, so a rerun resumes

A rerun on the same folder (a pipeline retry, the next pass of a continuous run, or the same command again) adds
to these files.
"""

from pathlib import Path

from collectors.common.store import RecordFile, RowStore
from collectors.reddit.comments import COMMENT_FIELDS, COMMENT_TEXT_FIELDS
from collectors.reddit.posts import POST_FIELDS, POST_TEXT_FIELDS, by_comments, post_from_row, post_to_row


class PostsFile(RecordFile):
    """posts.csv: {post_id: record}."""

    def __init__(self, output_dir):
        super().__init__(Path(output_dir) / 'posts.csv', POST_FIELDS, POST_TEXT_FIELDS, 'post_id',
                         post_from_row, post_to_row, by_comments)


class CommentStore(RowStore):
    """comments.csv and comments_state.json, keyed by comment_id and post_id."""

    def __init__(self, output_dir):
        output_dir = Path(output_dir)
        super().__init__(output_dir / 'comments.csv', COMMENT_FIELDS, COMMENT_TEXT_FIELDS, 'comment_id',
                         output_dir / 'comments_state.json')
