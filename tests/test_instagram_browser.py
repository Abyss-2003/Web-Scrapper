"""The browser-facing code against fake Instagram pages in real headless Chrome.

Every request is answered by context.route: instagram.com URLs get local test pages, everything else is
aborted, so nothing leaves the machine. Skipped when Chrome cannot be started."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import urllib.parse

from collectors.common.browser import enable_resource_filter, fetch_json_many
from collectors.common.runtime import Progress
from collectors.instagram import search as search_module
from collectors.instagram.settings import Settings
from tests.ig_fakes import FakeSession, RecordingReporter, quiet_logger

try:
    from playwright.sync_api import sync_playwright
except ImportError:   # pragma: no cover
    sync_playwright = None

SEARCH_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<script type="application/json">{"require": [{"items": [{"code": "AAAAAAAAAAA", "media_type": 2, "like_count": 10,
 "comment_count": 4, "taken_at": 1795700000, "user": {"username": "alpha"}, "caption": {"text": "first #NEET"},
 "video_versions": [{"url": "https://cdn.test/clip.mp4"}], "video_duration": 12.5}]}]}</script>
</head><body style="min-height: 5000px"><div id="grid">
<a href="/p/AAAAAAAAAAA/"><img alt="Video by alpha on November 26, 2026." src="https://cdn.test/a.jpg"></a>
<a href="/p/CCCCCCCCCCC/"><img alt="Photo by someone. May be an image of text" src="https://cdn.test/c.jpg"></a>
</div><script>
let added = false;
window.addEventListener('wheel', () => {
  if (added) return;
  added = true;
  const link = document.createElement('a');
  link.href = '/reel/BBBBBBBBBBB/';
  link.innerHTML = '<img alt="" src="https://cdn.test/b.jpg">';
  document.getElementById('grid').appendChild(link);
  fetch('/api/v1/test/more/').then(response => response.json());
});
</script></body></html>"""

EMPTY_PAGE = '<!doctype html><html><body style="min-height: 3000px"><div id="grid"></div></body></html>'
MORE_JSON = {'items': [{'code': 'BBBBBBBBBBB', 'media_type': 2, 'like_count': 5, 'comment_count': 2,
                        'taken_at': 1795600000, 'user': {'username': 'bravo'}}]}
DETAIL_PAGE = """<!doctype html><html><head>
<meta name="description" content="1.2K likes, 34 comments - charlie on June 7, 2026: &quot;caption here&quot;">
</head><body><time datetime="2026-06-07T10:00:00.000Z">June 7</time></body></html>"""


@unittest.skipIf(sync_playwright is None, 'Playwright is not installed')
class BrowserTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.playwright = sync_playwright().start()
        try:
            cls.browser = cls.playwright.chromium.launch(channel='chrome', headless=True)
        except Exception as error:   # no Chrome on this machine
            cls.playwright.stop()
            raise unittest.SkipTest(f'Chrome could not be started: {error}')

    @classmethod
    def tearDownClass(cls):
        cls.browser.close()
        cls.playwright.stop()

    def setUp(self):
        self.context = self.browser.new_context()
        self.requests = []
        self.context.route('**/*', self.serve)
        self.page = self.context.new_page()
        self.reporter = RecordingReporter()
        self.progress = Progress(quiet_logger('test.instagram.browser'), reporter=self.reporter)
        self.progress.use_sleep(lambda seconds: self.page.wait_for_timeout(seconds * 1000))
        fast = mock.patch.object(search_module.random, 'uniform', lambda low, high: 0.05)
        fast.start()
        self.addCleanup(fast.stop)
        self.addCleanup(self.context.close)

    def serve(self, route):
        url = urllib.parse.urlsplit(route.request.url)
        self.requests.append(route.request.url)
        if url.hostname != 'www.instagram.com':
            return route.abort()
        query = urllib.parse.parse_qs(url.query).get('q', [''])[0]
        if url.path == '/explore/search/keyword/':
            return route.fulfill(content_type='text/html',
                                 body=EMPTY_PAGE if query in ('empty', 'em pty') else SEARCH_PAGE)
        if url.path == '/explore/tags/empty/':
            return route.fulfill(content_type='text/html', body=SEARCH_PAGE)
        if url.path == '/api/v1/test/more/':
            return route.fulfill(content_type='application/json', body=json.dumps(MORE_JSON))
        if url.path == '/p/CCCCCCCCCCC/':
            return route.fulfill(content_type='text/html', body=DETAIL_PAGE)
        if url.path == '/api/v1/echo/':
            return route.fulfill(content_type='application/json', body=json.dumps(route.request.headers))
        if url.path == '/api/v1/missing/':
            return route.fulfill(status=404, content_type='application/json', body='{"status": "fail", "message": "gone"}')
        if url.path == '/api/v1/page/':
            return route.fulfill(content_type='text/html', body='<html>login</html>')
        if url.path == '/api/v1/drop/':
            return route.abort()
        return route.fulfill(content_type='text/html', body='<html><body>home</body></html>')

    def searcher(self, topic='neet', **settings):
        settings = Settings(topic=topic, output_dir=Path(tempfile.mkdtemp()), **{'scrolls': 3, **settings})
        return search_module.PostSearch(self.context, self.page, FakeSession(), settings, self.progress,
                                        self.progress.log)

    def test_search_reads_the_grid_the_inline_json_the_scroll_responses_and_post_pages(self):
        with mock.patch.dict('os.environ', {'SCRAPER_BLOCK_RESOURCES': '1'}):
            enable_resource_filter(self.context, self.progress.log)
        result = self.searcher().run('#neet')
        self.assertEqual(result.query, 'neet')
        self.assertEqual(list(result.posts), ['AAAAAAAAAAA', 'CCCCCCCCCCC', 'BBBBBBBBBBB'])
        first, details, scrolled = result.posts['AAAAAAAAAAA'], result.posts['CCCCCCCCCCC'], result.posts['BBBBBBBBBBB']
        self.assertEqual((first['media_type'], first['likes'], first['owner_username'], first['timestamp_unix']),
                         ('Video/Reel', 10, 'alpha', 1795700000))
        self.assertEqual((first['caption'], first['hashtags']), ('first #NEET', '#NEET'))
        self.assertEqual((first['display_url'], first['video_url'], first['video_duration_sec']),
                         ('https://cdn.test/a.jpg', 'https://cdn.test/clip.mp4', 12.5))
        self.assertEqual((scrolled['owner_username'], scrolled['likes'], scrolled['post_url']),
                         ('bravo', 5, 'https://www.instagram.com/reel/BBBBBBBBBBB/'), 'JSON captured while scrolling')
        self.assertEqual((details['owner_username'], details['likes'], details['comments']), ('charlie', 1200, 34))
        self.assertEqual(details['timestamp_unix'], 1780826400, 'the exact <time> replaces the day from the meta tag')
        self.assertGreaterEqual(result.responses, 2)
        self.assertFalse(any('cdn.test' in url for url in self.requests))
        self.assertEqual(len(self.context.pages), 1, 'the detail page was closed')
        self.assertTrue(any(event[0] == 'stage' and event[1] == 'search' for event in self.reporter.events))

    def test_posts_are_handed_over_after_the_first_screen_and_after_each_scroll(self):
        groups = []
        settings = Settings(topic='neet', output_dir=Path(tempfile.mkdtemp()), scrolls=3)
        search = search_module.PostSearch(self.context, self.page, FakeSession(), settings, self.progress,
                                          self.progress.log, on_posts=lambda posts: groups.append([p['shortcode'] for p in posts]))
        result = search.run('neet')
        self.assertEqual(groups[0], ['AAAAAAAAAAA', 'CCCCCCCCCCC'], 'the first screen, before any scroll')
        self.assertEqual(groups[1], ['BBBBBBBBBBB'], 'what the scroll revealed, at once')
        self.assertEqual(len(groups), 2, 'each post is handed over once')
        self.assertEqual(sorted(result.posts), ['AAAAAAAAAAA', 'BBBBBBBBBBB', 'CCCCCCCCCCC'])

    def test_zero_scrolls_reads_only_the_first_page(self):
        result = self.searcher(scrolls=0).run('neet')
        self.assertEqual((list(result.posts), result.scrolls), (['AAAAAAAAAAA', 'CCCCCCCCCCC'], 0))

    def test_stops_after_exactly_the_given_scrolls(self):
        result = self.searcher(scrolls=1).run('neet')
        self.assertEqual((list(result.posts), result.scrolls), (['AAAAAAAAAAA', 'CCCCCCCCCCC', 'BBBBBBBBBBB'], 1))
        self.assertEqual(self.searcher(scrolls=3).run('neet').scrolls, 3, 'two scrolls without new posts do not stop it')

    def test_more_scrolls_than_results_stop_at_the_end_of_the_results(self):
        result = self.searcher(scrolls=20).run('neet')
        self.assertEqual(result.scrolls, 4, 'one scroll with a new post, then 3 without: the end of the results')
        self.assertEqual(len(result.posts), 3)

    def test_multiword_keyword_search_preserves_spaces_and_stops_on_success(self):
        result = self.searcher().run('CM Kamal Yojana')
        self.assertEqual(result.query, 'CM Kamal Yojana')
        self.assertEqual(len(result.posts), 3)
        searched = [urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)['q'][0] for url in self.requests
                    if '/explore/search/keyword/' in url]
        self.assertEqual(searched, ['CM Kamal Yojana'])
        self.assertFalse(any('/explore/tags/' in url for url in self.requests))

    def test_empty_keyword_search_falls_back_to_compact_hashtag(self):
        result = self.searcher(scrolls=0).run('em pty')
        self.assertEqual(result.query, 'empty')
        self.assertEqual(len(result.posts), 2)
        explored = [urllib.parse.urlsplit(url) for url in self.requests if '/explore/' in url]
        self.assertEqual([(url.path, urllib.parse.parse_qs(url.query).get('q')) for url in explored],
                         [('/explore/search/keyword/', ['em pty']),
                          ('/explore/search/keyword/', ['empty']),
                          ('/explore/tags/empty/', None)])

    def test_fetch_json_many_sends_cookies_headers_and_reports_failures(self):
        self.page.goto('https://www.instagram.com/')
        self.context.add_cookies([{'name': 'csrftoken', 'value': 'tok123', 'url': 'https://www.instagram.com/'}])
        answers = fetch_json_many(self.page, ['/api/v1/echo/', '/api/v1/missing/', '/api/v1/page/', '/api/v1/drop/'],
                                  headers={'X-IG-App-ID': '42'}, csrf_cookie='csrftoken', csrf_header='X-CSRFToken',
                                  stagger_ms=(0, 10))
        echo, missing, html, dropped = answers
        self.assertEqual((echo['status'], echo['data']['x-ig-app-id'], echo['data']['x-csrftoken']), (200, '42', 'tok123'))
        self.assertEqual((missing['status'], missing['data']['message']), (404, 'gone'))
        self.assertEqual((html['status'], html['data']), (200, None))
        self.assertEqual(dropped['status'], 0)
        self.assertIn('error', dropped)
        self.assertEqual(fetch_json_many(self.page, []), [])


if __name__ == '__main__':
    unittest.main()
