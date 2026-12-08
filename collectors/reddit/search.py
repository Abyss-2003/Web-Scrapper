"""Finding a topic's posts with old.reddit.com's search (posts only, 100 per page), page by page.

For each sort order the search pages through up to `pages` pages of 100 posts, following Reddit's cursor until it
has no more (Reddit lists at most 1,000 posts per query and sort). A topic of several words is searched twice:
as an exact phrase (precise) and as plain words (Reddit then also finds posts that use the words apart or in another
order); posts found by both are kept once. With a date window, posts outside it are left out, and the 'new' order
stops as soon as its posts are older than the window.
"""

from dataclasses import dataclass, field

from collectors.common.state import utc_now
from collectors.reddit import api
from collectors.reddit.posts import by_comments, merge_post, post_from_listing
from collectors.reddit.settings import search_queries


@dataclass
class SearchResult:
    query: str = ''                                   # the query that found the posts (or the last one tried)
    posts: dict = field(default_factory=dict)         # post_id -> record
    pages: int = 0                                    # result pages read
    results: int = 0                                  # posts Reddit listed for the query kept (in the window or not)
    outside_window: int = 0                           # posts found but outside the date window
    failed: list = field(default_factory=list)        # 'sort: message' for searches broken off by errors

    @property
    def complete(self):
        return not self.failed


class PostSearch:
    """`on_posts(posts)`, when given, receives each result page's new posts (records, most discussed first) as soon as
    the page is read, before the next page is opened: the collector fetches their comments right away."""

    def __init__(self, client, settings, progress, log, on_posts=None):
        self.client = client
        self.settings = settings
        self.progress = progress
        self.log = log
        self.on_posts = on_posts

    def run(self, topic):
        settings = self.settings
        result = SearchResult()
        self.time_filter = settings.search_time_filter()
        queries = search_queries(topic)
        result.query = ' and '.join(queries)
        self.total_pages = len(queries) * len(settings.sorts) * settings.pages
        self.progress.stage('search', total=self.total_pages)
        for query in queries:
            before = len(result.posts)
            self.log.info(f'Searching Reddit for {query} (sorted by {", ".join(settings.sorts)}; up to '
                          f'{settings.pages} pages of 100 per order; posts from {settings.window_label})')
            for sort in settings.sorts:
                self._search(topic, query, sort, result)
            if len(queries) > 1:
                self.log.info(f'{query}: {len(result.posts) - before} posts not found before ({len(result.posts)} in all)')
        return result

    def _search(self, topic, query, sort, result):
        settings = self.settings
        window = settings.window
        after = None
        for page_no in range(1, settings.pages + 1):
            self.progress.check_stop()
            url = api.search_url(query, sort, self.time_filter, after, count=(page_no - 1) * api.SEARCH_PAGE_SIZE)
            kind, data, message = self.client.request(url, what=f'search page {page_no} ({sort})')
            if kind != api.OK:
                result.failed.append(f'{sort}: {message or kind}')
                self.log.warning(f'Reddit search ({sort}) stopped at page {page_no}: {message or kind}.')
                return
            children = api.listing_children(data)
            result.pages += 1
            collected_at = utc_now()
            new, fresh = 0, []
            oldest = None
            for child in children:
                post = post_from_listing(child, keyword=topic, query=query, collected_at=collected_at)
                if not post:
                    continue
                result.results += 1
                if post['created_unix']:
                    oldest = post['created_unix'] if oldest is None else min(oldest, post['created_unix'])
                if not window.contains(post['created_unix']):
                    result.outside_window += 1
                    continue
                known = result.posts.get(post['post_id'])
                if known:
                    merge_post(known, post)
                else:
                    result.posts[post['post_id']] = post
                    fresh.append(post)
                    new += 1
            self.progress.update(done=result.pages, total=self.total_pages)
            self.log.info(f'{sort} page {page_no}: {len(children)} results, {new} new posts ({len(result.posts)} in all)')
            if fresh and self.on_posts:
                self.on_posts(by_comments(fresh))   # their comments now, before the next page
            after = api.listing_after(data)
            if not after or not children:
                return
            if sort == 'new' and oldest is not None and window.before_start(oldest):
                self.log.info(f'{sort}: the posts are now older than {window.label}; this order is done.')
                return
