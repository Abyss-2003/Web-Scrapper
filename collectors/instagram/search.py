"""Finding a topic's posts: Instagram's keyword search page (or a profile's grid), scrolled the way a person
would, keeping the JSON the page loads on the way. Posts still missing their basics afterwards (owner, date,
counts) are opened one by one. The exact keyword is searched first; if it finds no posts, a compacted keyword and
then a compacted hashtag are tried as fallbacks.
"""

from dataclasses import dataclass, field
import json
import random
import urllib.parse

from playwright.sync_api import Error as PlaywrightError

from collectors.common.logs import log_exception
from collectors.common.runtime import StopRequested
from collectors.common.textutil import condense_topic, iso_to_utc
from collectors.instagram import posts as records
from collectors.instagram.api import InstagramBlockedError
from collectors.instagram.session import LoginError
from collectors.instagram.settings import query_for

SEARCH_URL = 'https://www.instagram.com/explore/search/keyword/?q={query}'
PROFILE_URL = 'https://www.instagram.com/{username}/'
TAG_URL = 'https://www.instagram.com/explore/tags/{tag}/'
POST_LINKS = 'a[href*="/p/"], a[href*="/reel/"]'
STAGNANT_SCROLL_LIMIT = 3             # scrolls in a row without a new post end the scrolling
NAVIGATION_TIMEOUT_MS = 30000
DETAIL_TIMEOUT_MS = 15000
CAPTURED_URL_PARTS = ('/graphql', '/api/v1/', 'fbsearch', 'top_serp')
DETAIL_URL_PARTS = ('/graphql', '/api/v1/')
INLINE_JSON_HINTS = ('shortcode', 'code', 'media_grid', 'sections', 'xdt_api')

GRID_SCRIPT = r"""() => Array.from(document.querySelectorAll('a[href*="/p/"], a[href*="/reel/"]')).flatMap(a => {
    const match = (a.getAttribute('href') || '').match(/\/(?:p|reel)\/([A-Za-z0-9_-]+)/);
    if (!match) return [];
    const img = a.querySelector('img');
    return [{code: match[1], url: a.href, caption: img ? (img.getAttribute('alt') || '') : '',
             img_url: img ? (img.getAttribute('src') || '') : ''}];
})"""

PASS_THROUGH = (StopRequested, LoginError, InstagramBlockedError)   # never swallowed by best-effort steps


def without_spaces(query):
    return ''.join(query.split())


def page_url(query, mode='keyword'):
    if mode == 'profile':
        return PROFILE_URL.format(username=urllib.parse.quote(without_spaces(query)))
    if mode == 'tag':
        return TAG_URL.format(tag=urllib.parse.quote(without_spaces(query).lower()))
    return SEARCH_URL.format(query=urllib.parse.quote(query))


@dataclass
class SearchResult:
    query: str                                    # the text that was searched
    posts: dict = field(default_factory=dict)     # shortcode -> record, in the order Instagram listed them
    responses: int = 0                            # JSON responses captured
    scrolls: int = 0


class PostSearch:
    """Every post the search shows within settings.scrolls scrolls (fewer only if Instagram runs out of posts).

    `on_posts(posts)`, when given, receives the posts found since the last call (records, most engaging first) after
    the first screen and after every scroll, before scrolling on: the collector fetches their comments right away
    (in its own tab), so comments arrive from the first minute instead of after the whole search."""

    def __init__(self, context, page, session, settings, progress, log, on_posts=None):
        self.context = context
        self.page = page
        self.session = session
        self.settings = settings
        self.progress = progress
        self.log = log
        self.on_posts = on_posts
        self.delivered = set()   # shortcodes already handed to on_posts (across all attempts of a topic)

    def run(self, topic):
        query = query_for(topic)
        if not query:
            raise ValueError(f'The topic {topic!r} has nothing left to search once @, # and invisible characters '
                             'are removed.')
        if self.settings.mode == 'profile':
            return self._search(query)

        attempts = self._attempts(query)
        responses = scrolls = 0
        merged_posts = {}
        last_query = query
        window = self.settings.window
        for index, (mode, text) in enumerate(attempts, 1):
            if index > 1:
                self.progress.pause(random.uniform(2.5, 4.0))
            self.log.info(f"Attempt {index}/{len(attempts)}: {mode} search for '{text}'")
            result = self._search(text, mode)
            responses += result.responses
            scrolls += result.scrolls
            if result.posts:
                last_query = result.query
                for code, post in result.posts.items():
                    if code in merged_posts:
                        records.merge_post(merged_posts[code], post)
                    else:
                        merged_posts[code] = post
                in_window = sum(1 for post in merged_posts.values() if window.contains(post.get('timestamp_unix')))
                self.log.info(f"Attempt {index} ({mode}: '{text}') found {len(result.posts)} posts "
                              f"({in_window} in window).")
                if not window.limited or in_window > 0:
                    break
            else:
                self.log.warning(f"Attempt {index} ({mode}: '{text}') found no posts.")
        return SearchResult(last_query, merged_posts, responses, scrolls)

    @staticmethod
    def _attempts(query):
        """Try the exact keyword first, then compact/hashtag fallbacks, plus condensed terms for long topics."""
        attempts = []
        seen = set()

        def add(mode, text):
            if text and (mode, text.casefold()) not in seen:
                seen.add((mode, text.casefold()))
                attempts.append((mode, text))

        compact = without_spaces(query)
        add('keyword', query)
        add('keyword', compact)
        add('tag', compact)
        short = condense_topic(query, max_words=4)
        if short:
            short_compact = without_spaces(short)
            add('keyword', short)
            add('keyword', short_compact)
            add('tag', short_compact)
        return attempts

    # ------------------------------------------------------------------ one search
    def _search(self, query, mode=None):
        settings, page = self.settings, self.page
        mode = mode or settings.mode
        responses, grid = [], {}

        def capture(response):
            try:
                if response.status == 200 and ('json' in response.headers.get('content-type', '')
                                               or any(part in response.url for part in CAPTURED_URL_PARTS)):
                    responses.append(response.json())
            except Exception:   # a redirect without a body, a closed page, a non-JSON body: nothing to keep
                pass

        page.on('response', capture)
        try:
            self._open(page, page_url(query, mode), responses)
            responses.extend(self._inline_json(page, INLINE_JSON_HINTS))
            self._harvest(page, grid)
            self._deliver(responses, grid, query)          # the first screen's posts get their comments now
            scrolls = self._scroll(page, grid, lambda: self._deliver(responses, grid, query))
        finally:
            page.remove_listener('response', capture)

        found = records.posts_from_payloads(responses, grid.values(), keyword=query)
        self.log.info(f'Extracted {len(found)} posts from {len(responses)} captured responses and {len(grid)} '
                      'grid links.')
        self._add_details(found)
        return SearchResult(query, found, len(responses), scrolls)

    def _open(self, page, url, responses):
        self.log.info(f'Opening {url}')
        page.goto(url, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
        self.progress.pause(random.uniform(4.0, 6.0))
        if self.session.is_login_page(page):
            self.log.warning('Instagram showed its sign-in page. Checking the session...')
            self.session.ensure_logged_in(page)
            responses.clear()   # what loaded while signing in is not search data
            page.goto(url, wait_until='domcontentloaded', timeout=NAVIGATION_TIMEOUT_MS)
            self.progress.pause(random.uniform(4.0, 6.0))

    @staticmethod
    def _inline_json(page, hints):
        """The JSON Instagram embeds in <script type="application/json"> tags (the first results come this way)."""
        try:
            scripts = page.locator('script[type="application/json"]').all_inner_texts()
        except PlaywrightError:
            return []
        found = []
        for text in scripts:
            if any(hint in text for hint in hints):
                try:
                    found.append(json.loads(text))
                except ValueError:
                    pass
        return found

    def _deliver(self, responses, grid, query):
        """Hand the posts found since the last call to on_posts, then bring the search tab back to the front (the
        comments are fetched in another tab; a background tab may stop loading more results)."""
        if not self.on_posts:
            return
        found = records.posts_from_payloads(responses, grid.values(), keyword=query)
        fresh = [post for code, post in found.items() if code not in self.delivered]
        if not fresh:
            return
        self.delivered.update(post['shortcode'] for post in fresh)
        self.on_posts(records.sort_by_engagement(fresh))
        try:
            self.page.bring_to_front()
        except PlaywrightError:
            pass

    def _harvest(self, page, grid):
        """Add the grid's post links not seen yet, keeping the order they first appeared in."""
        try:
            items = page.evaluate(GRID_SCRIPT)
        except PlaywrightError as error:
            self.log.debug(f'Could not read the grid links: {error}')
            return
        for item in items:
            if isinstance(item, dict) and item.get('code') and item['code'] not in grid:
                grid[item['code']] = item

    def _scroll(self, page, grid, after_scroll=None):
        settings, progress = self.settings, self.progress
        progress.stage('search', total=settings.scrolls)
        stagnant, last_count = 0, len(grid)
        page.mouse.move(640, 500)
        for scroll in range(1, settings.scrolls + 1):
            progress.check_stop()
            try:
                links = page.locator(POST_LINKS)
                count = links.count()
                if count:
                    links.nth(count - 1).scroll_into_view_if_needed(timeout=2000)
            except PlaywrightError:
                pass
            for _ in range(3):
                page.mouse.wheel(0, random.randint(450, 750))
                progress.pause(random.uniform(0.4, 0.7))
            progress.pause(random.uniform(2.0, 3.2))
            self._harvest(page, grid)
            progress.update(done=scroll, total=settings.scrolls, posts=len(grid))
            if after_scroll:
                after_scroll()   # this scroll's new posts get their comments before the next scroll
            if len(grid) == last_count:
                stagnant += 1
                self.log.debug(f'Scroll {scroll}/{settings.scrolls}: no new posts ({stagnant}/{STAGNANT_SCROLL_LIMIT}).')
                if stagnant >= STAGNANT_SCROLL_LIMIT:   # the end of the results: more scrolls cannot add posts
                    self.log.info(f'Instagram showed no new posts for {stagnant} scrolls (the end of the results); '
                                  f'stopped at scroll {scroll}/{settings.scrolls}.')
                    return scroll
            else:
                stagnant, last_count = 0, len(grid)
                self.log.info(f'Scroll {scroll}/{settings.scrolls} | Candidate posts found: {len(grid)}')
        return settings.scrolls

    # ------------------------------------------------------------------ details of incomplete posts
    def _add_details(self, found):
        """Open every post still missing its owner, date or counts (usually only a few)."""
        targets = [post for post in found.values() if records.needs_details(post)]
        if not targets:
            return
        self.log.info(f'Opening {len(targets)} posts that are missing details...')
        self.progress.stage('details', total=len(targets))
        detail = self.context.new_page()
        captured = []

        def capture(response):
            try:
                if response.status == 200 and any(part in response.url for part in DETAIL_URL_PARTS):
                    captured.append(response.json())
            except Exception:
                pass

        detail.on('response', capture)
        try:
            for index, post in enumerate(targets, 1):
                self.progress.check_stop()
                try:
                    self._add_details_from_page(detail, post, captured)
                except PASS_THROUGH:
                    raise
                except Exception as error:   # best effort: the post keeps what the search found
                    log_exception(self.log, f'Skipped the details of {post["shortcode"]}: {error}')
                self.log.info(f'[{index}/{len(targets)}] {post["shortcode"]} -> @{post["owner_username"]} | '
                              f'likes {post["likes"]:,} | {post["date_utc"] or "date unknown"}')
                self.progress.update(done=index, total=len(targets))
        finally:
            try:
                detail.close()
            except PlaywrightError:
                pass

    def _add_details_from_page(self, detail, post, captured):
        code = post['shortcode']
        url = records.POST_URL.format(code)
        captured.clear()
        detail.goto(url, wait_until='domcontentloaded', timeout=DETAIL_TIMEOUT_MS)
        if self.session.is_login_page(detail):
            self.session.ensure_logged_in(detail)
            captured.clear()
            detail.goto(url, wait_until='domcontentloaded', timeout=DETAIL_TIMEOUT_MS)
        self.progress.pause(random.uniform(1.5, 2.6))
        payloads = list(captured) + self._inline_json(detail, (code, 'xdt_api__v1__media', 'like_count'))
        if payloads:
            seen = records.posts_from_payloads(payloads, keyword=post['matched_keyword'])
            if code in seen:
                records.merge_post(post, seen[code])
        if post['timestamp_unix'] == 0 or post['owner_username'] == records.UNKNOWN or post['likes'] == 0:
            self._add_meta_details(detail, post)

    @staticmethod
    def _add_meta_details(page, post):
        """Last resort: the counts, owner and date in the page's meta description, and its <time> element."""
        description = _attribute(page, 'meta[name="description"], meta[property="og:description"]', 'content')
        parsed = records.parse_meta_description(description)
        if parsed:
            records.merge_post(post, {**records.empty_post(post['shortcode'], post['matched_keyword']), **parsed})
        if post['timestamp_unix'] and not records.is_day_precision(post['timestamp_unix']):
            return   # an exact time from the JSON is never replaced
        timestamp, date = iso_to_utc(_attribute(page, 'time[datetime]', 'datetime'))
        if timestamp:
            post['timestamp_unix'], post['date_utc'] = timestamp, date


def _attribute(page, selector, name):
    """An attribute of the first matching element, or '' (without waiting for an element that is not there)."""
    try:
        element = page.locator(selector).first
        return (element.get_attribute(name, timeout=2000) or '') if element.count() else ''
    except PlaywrightError:
        return ''