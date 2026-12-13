"""Verify request filtering and X media extraction together in Chrome without reaching live sites."""

import json
import unittest
from unittest import mock

from playwright.sync_api import sync_playwright

from collectors.common.browser import enable_resource_filter, with_sign_in_resources
from collectors.x import cards


PAGE_URL = 'https://x.com/search'
SITE_SCRIPT = 'https://abs.twimg.com/site.js'
TRACKER = 'https://www.googletagmanager.com/gtm.js'
PHOTO = 'https://pbs.twimg.com/photo.svg'
VIDEO = 'https://video.twimg.com/clip.mp4'
SEGMENT = 'https://video.twimg.com/segment.m4s?token=test'
MANIFEST = 'https://video.twimg.com/playlist.m3u8'
API = 'https://x.com/graphql/posts'

CARD_PAGE = f'''<!doctype html><html><body>
<article data-testid="tweet">
  <a href="/person/status/123"><time datetime="2026-12-13T06:30:00Z">now</time></a>
  <div data-testid="tweetText" lang="en"></div>
  <div data-testid="tweetPhoto"><img src="{PHOTO}"></div>
  <video preload="auto"><source src="{VIDEO}" type="video/mp4"></video>
</article>
<script src="{SITE_SCRIPT}"></script><script src="{TRACKER}"></script>
<script>
  window.loaded = Promise.allSettled([fetch('{API}'), fetch('{SEGMENT}'), fetch('{MANIFEST}')]);
</script>
</body></html>'''


class ResourceFilterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.playwright = sync_playwright().start()
        cls.addClassCleanup(cls.playwright.stop)
        try:
            cls.browser = cls.playwright.chromium.launch(channel='chrome', headless=True)
        except Exception as error:
            raise unittest.SkipTest(f'Chrome could not be started: {error}') from error
        cls.addClassCleanup(cls.browser.close)

    def setUp(self):
        self.context = self.browser.new_context()
        self.addCleanup(self.context.close)
        self.served = set()
        self.context.route('**/*', self.serve)

    def serve(self, route):
        url = route.request.url
        self.served.add(url)
        if url == PAGE_URL:
            return route.fulfill(content_type='text/html', body=CARD_PAGE)
        if url == SITE_SCRIPT:
            return route.fulfill(content_type='application/javascript',
                                 body='document.querySelector("[data-testid=tweetText]").textContent = "Hi #topic"')
        if url == TRACKER:
            return route.fulfill(content_type='application/javascript', body='window.trackerLoaded = true')
        if url == PHOTO:
            return route.fulfill(content_type='image/svg+xml', body='<svg xmlns="http://www.w3.org/2000/svg"/>')
        if url in (VIDEO, SEGMENT, MANIFEST, API):
            return route.fulfill(headers={'access-control-allow-origin': '*'}, body='{}')
        return route.abort()

    @staticmethod
    def load_card(page):
        page.goto(PAGE_URL)
        page.evaluate('window.loaded')
        return cards.post_from_card(page.evaluate(cards.EXTRACT_SCRIPT)[0], 'now')

    def test_filter_skips_downloads_and_keeps_the_record_on_new_tabs(self):
        with mock.patch.dict('os.environ', {'SCRAPER_BLOCK_RESOURCES': '0'}):
            enable_resource_filter(self.context, mock.Mock())
        baseline = self.load_card(self.context.new_page())
        self.assertTrue({PHOTO, VIDEO, SEGMENT, TRACKER} <= self.served)
        self.served.clear()

        with mock.patch.dict('os.environ', {'SCRAPER_BLOCK_RESOURCES': '1'}):
            enable_resource_filter(self.context, mock.Mock())
        filtered = self.load_card(self.context.new_page())

        self.assertTrue({PAGE_URL, SITE_SCRIPT, MANIFEST, API} <= self.served)
        self.assertFalse({PHOTO, VIDEO, SEGMENT, TRACKER} & self.served)
        self.assertEqual(list(filtered), cards.POST_FIELDS)
        self.assertEqual(filtered, baseline)
        self.assertEqual(json.loads(filtered['media']), [PHOTO, VIDEO])

    def test_sign_in_tab_can_load_resources_then_resumes_filtering(self):
        @with_sign_in_resources
        def sign_in(test, page):
            test.load_card(page)
            test.assertIn(PHOTO, test.served)

        with mock.patch.dict('os.environ', {'SCRAPER_BLOCK_RESOURCES': '1'}):
            enable_resource_filter(self.context, mock.Mock())
        page = self.context.new_page()
        sign_in(self, page)
        self.served.clear()
        self.load_card(page)
        self.assertNotIn(PHOTO, self.served)
