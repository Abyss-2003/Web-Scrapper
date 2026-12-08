"""The files one Instagram run keeps in its output folder (built on collectors/common/store.py).

    posts.csv             every post found for the topic (rewritten as a whole, atomically)
    comments.csv          every comment fetched (appended page by page, de-duplicated by comment_id)
    comments_state.json   which posts' comments are finished or unavailable, so a rerun resumes

A rerun on the same folder (a pipeline retry, or the same command again) adds to these files.
"""

from pathlib import Path

from collectors.common.store import DONE, UNAVAILABLE, RecordFile, RowStore  # noqa: F401  (DONE/UNAVAILABLE re-exported)
from collectors.instagram.comments import COMMENT_FIELDS, COMMENT_TEXT_FIELDS
from collectors.instagram.posts import POST_FIELDS, POST_TEXT_FIELDS, post_from_row, post_to_row, sort_by_engagement


class PostsFile(RecordFile):
    """posts.csv: {shortcode: record}, written most engaging posts first."""

    def __init__(self, output_dir):
        super().__init__(Path(output_dir) / 'posts.csv', POST_FIELDS, POST_TEXT_FIELDS, 'shortcode',
                         post_from_row, post_to_row, sort_by_engagement)


class CommentStore(RowStore):
    """comments.csv and comments_state.json, keyed by comment_id and post shortcode."""

    def __init__(self, output_dir):
        output_dir = Path(output_dir)
        super().__init__(output_dir / 'comments.csv', COMMENT_FIELDS, COMMENT_TEXT_FIELDS, 'comment_id',
                         output_dir / 'comments_state.json')
