"""The Reddit collector's browser side in real headless Chrome against fake old.reddit.com pages: reading search and
comment pages (markup copied from the live site on 2026-11-28), clicking "load more comments", deep threads, every
kind of problem page, the sign-in wall, and a whole search + comments pass.

Every request is answered by context.route: reddit.com addresses get local pages, everything else is aborted, so
nothing leaves the machine. Skipped when Chrome cannot be started."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import urllib.parse

from collectors.common import csvio
from collectors.common.browser import enable_resource_filter
from collectors.common.runtime import Progress
from collectors.reddit import api, session as session_module
from collectors.reddit.api import ApiClient
from collectors.reddit.comments import CommentFetcher
from collectors.reddit.search import PostSearch
from collectors.reddit.session import RedditSession
from collectors.reddit.settings import Settings
from collectors.reddit.store import CommentStore
from tests.ig_fakes import RecordingReporter, quiet_logger
from tests.reddit_fakes import FakeSession

try:
    from playwright.sync_api import sync_playwright
except ImportError:   # pragma: no cover
    sync_playwright = None


def search_result(post_id, title, comments, score, when, author, community, link=None, body=None):
    footer = (f'<div class="search-result-footer"><span class="search-result-icon search-result-icon-external"></span>'
              f'<a href="{link}" class="search-link may-blank">{link}</a></div>') if link else ''
    text = f'<div class="search-result-body"><div class="md"><p>{body}</p></div></div>' if body else ''
    href = f'https://old.reddit.com/r/{community}/comments/{post_id}/a_title/'
    return f"""<div class=" search-result search-result-link has-linkflair linkflair-Crime " data-fullname="t3_{post_id}">
      <div><header class="search-result-header"><a href="{href}" class="search-title may-blank">{title}</a>
      <span class="flairrichtext linkflairlabel " title="Crime"><span>Crime</span></span></header>
      <div class="search-result-meta"><span class="search-result-icon search-result-icon-score"></span><span class="search-score">{score}</span>
      <a href="{href}" class="search-comments may-blank">{comments}</a> <span class="search-time">submitted
      <time title="x" datetime="{when}">6 days ago</time></span> <span class="search-author">by
      <a href="https://old.reddit.com/user/{author}" class="author may-blank id-t2_x">{author}</a><span class="userattrs"></span></span>
      <span>to <a href="https://old.reddit.com/r/{community}/" class="search-subreddit-link may-blank">r/{community}</a></span></div>
      {text}{footer}</div></div>"""


SEARCH_PAGE = f"""<!doctype html><html><body>
<div class="search-result-group"><a href="https://old.reddit.com/search?q=neet&type=sr&count=3&after=t5_bzeenw" rel="nofollow next">more communities</a></div>
<div class="search-result-listing">
{search_result('p1', 'NEET leak: charges framed', '4 comments', '40 points', '2026-11-21T11:05:26+00:00', 'reporter', 'india', link='https://news.example/a')}
{search_result('p2', 'Ask: re-exam?', '1 comment', '1 point', '2026-11-20T08:00:00+00:00', 'student', 'NEET', body='Is there a re-exam?')}
{search_result('p3', 'No discussion yet', '0 comments', '0 points', '2026-11-19T08:00:00+00:00', 'quiet', 'NEET')}
</div>
<div class="nav-buttons"><span class="nextprev">view more: <span class="next-button">
<a href="https://old.reddit.com/search?q=neet&sort=new&t=all&type=link&limit=100&count=100&after=t3_p3" rel="nofollow next">next ›</a></span></span></div>
</body></html>"""

LAST_SEARCH_PAGE = f"""<!doctype html><html><body><div class="search-result-listing">
{search_result('p4', 'Older post', '0 comments', '2 points', '2026-11-01T08:00:00+00:00', 'old', 'india')}
</div></body></html>"""


def comment_html(comment_id, author, body, score='<span class="score dislikes" title="2">2 points</span><span class="score unvoted" title="3">3 points</span><span class="score likes" title="4">4 points</span>',
                 when='2026-11-21T12:00:00+00:00', extra_class='', author_class='', children='', tagline_extra=''):
    return f"""<div class=" thing id-t1_{comment_id} noncollapsed comment {extra_class}" id="thing_t1_{comment_id}" data-fullname="t1_{comment_id}"
      data-type="comment" data-subreddit="india" data-subreddit-prefixed="r/india" data-author="{author}"
      data-permalink="/r/india/comments/p1/a_title/{comment_id}/" data-replies="0">
      <p class="parent"><a name="{comment_id}"></a></p>
      <div class="entry unvoted"><p class="tagline"><a href="javascript:void(0)" class="expand">[–]</a>
        <a href="https://old.reddit.com/user/{author}" class="author may-blank {author_class}">{author}</a><span class="userattrs"></span>
        {score} <time title="x" datetime="{when}" class="live-timestamp">1 day ago</time>{tagline_extra}</p>
        <form action="#" class="usertext"><div class="usertext-body may-blank-within md-container "><div class="md">{body}</div></div></form>
        <ul class="flat-list buttons"><li class="first"><a href="#">permalink</a></li></ul></div>
      <div class="child">{f'<div id="siteTable_t1_{comment_id}" class="sitetable listing">{children}</div>' if children else ''}</div>
      <div class="clearleft"></div></div>"""


POST_THING = """<div id="siteTable" class="sitetable linklisting">
<div class=" thing id-t3_p1 odd link self linkflair " id="thing_t3_p1" data-fullname="t3_p1" data-type="link"
  data-subreddit="india" data-subreddit-prefixed="r/india" data-author="reporter" data-timestamp="1794562465000"
  data-score="74" data-comments-count="97" data-permalink="/r/india/comments/p1/a_title/" data-url="/r/india/comments/p1/a_title/"
  data-domain="self.india" data-nsfw="false">
  <div class="entry unvoted"><p class="title"><a class="title may-blank " href="/r/india/comments/p1/a_title/">NEET leak: charges framed</a>
  <span class="linkflairlabel " title="Crime">Crime</span></p>
  <div class="expando"><form action="#" class="usertext"><div class="usertext-body may-blank-within md-container "><div class="md">
  <p>The post body.</p><p>Second paragraph.</p></div></div></form></div></div>
</div></div>"""

MORE_SCRIPT = """<script>
function morechildren(link, linkId, sort, children, pv) {
    if (window.FAIL_LOAD_MORE) { link.textContent = 'loading...'; return false; }
    const stub = link.closest('div.thing.morechildren');
    link.textContent = 'loading...';
    setTimeout(() => {
        const ids = children.split(',').map(item => item.replace(/^d\\d+:t1_/, ''));
        stub.insertAdjacentHTML('beforebegin', ids.map(id => window.LOADED(id)).join(''));
        stub.remove();
    }, 120);
    return false;
}
</script>"""


def loaded_comment(comment_id):
    return comment_html(comment_id, 'later', f'<p>loaded {comment_id}</p>',
                        score='<span class="score unvoted" title="1">1 point</span>', when='2026-11-22T00:00:00+00:00')


COMMENT_AREA = f"""<div class="commentarea"><div class="sitetable nestedlisting">
{comment_html('c1', 'alice', '<p>=first comment</p><p>second paragraph</p>', author_class='submitter',
              tagline_extra='<time class="edited-timestamp" datetime="2026-11-21T13:00:00+00:00">*</time>',
              children=comment_html('c2', 'bob', '<p>a reply</p>', children='<div class=" thing noncollapsed morerecursion " data-type="morerecursion"><div class="entry unvoted"><span class="deepthread"><a href="/r/india/comments/p1/a_title/c2/">continue this thread</a></span></div></div>'))}
{comment_html('c3', 'AutoModerator', '<p>Please read the rules.</p>', score='<span class="score-hidden" title="scores for stickied comments are visible to mods only">[score hidden]</span>',
              extra_class='stickied', author_class='moderator', tagline_extra='<span class="stickied-tagline">stickied comment</span>')}
<div class=" thing id-t1_c4 noncollapsed comment deleted " data-fullname="t1_c4" data-type="comment" data-permalink="/r/india/comments/p1/a_title/c4/">
  <div class="entry unvoted"><p class="tagline"><em>[deleted]</em> <time datetime="2026-11-21T14:00:00+00:00">x</time></p>
  <form action="#" class="usertext"><div class="usertext-body"><div class="md"><p>[removed]</p></div></div></form></div></div>
<div class=" thing noncollapsed   deleted comment " onclick="click_thing(this)" data-gildings="0" data-subreddit="india"
  data-subreddit-prefixed="r/india" data-subreddit-type="public" data-replies="1" data-permalink="/r/india/comments/p1/a_title/cdel/">
  <div class="entry unvoted"><p class="tagline"><em>[deleted]</em> <time datetime="2026-11-21T15:00:00+00:00">x</time></p></div>
  <div class="child"><div class="sitetable listing">{comment_html('cdr', 'erin', '<p>a reply to a deleted comment</p>')}</div></div></div>
{comment_html('cgif', 'frank', '<p><a href="https://giphy.com/gifs/abc" target="_blank"><img src="https://external-preview.redd.it/x.gif?width=240" width="240" height="200"></a></p>')}
<div class=" thing id-t1_m1 morechildren " data-type="morechildren"><div class="entry unvoted"><span class="morecomments">
  <a class="button" href="javascript:void(0)" id="more_t1_m1" onclick="return morechildren(this, 't3_p1', 'confidence', 'd1:t1_m1,d1:t1_m2', 'False')">load more comments</a>
  <span class="gray">&nbsp;(2 replies)</span></span></div></div>
</div></div>"""

COMMENT_PAGE = f"""<!doctype html><html><body>{POST_THING}{COMMENT_AREA}
<script>window.LOADED = (id) => {json.dumps(loaded_comment('ID'))}.split('ID').join(id);</script>{MORE_SCRIPT}</body></html>"""

THREAD_PAGE = f"""<!doctype html><html><body>{POST_THING}<div class="commentarea"><div class="sitetable nestedlisting">
{comment_html('c2', 'bob', '<p>a reply</p>', children=comment_html('c2r', 'carol', '<p>deep reply</p>'))}
</div></div></body></html>"""

LOGIN_PAGE = '<!doctype html><html><body><h1>Log in to Reddit</h1></body></html>'


def sign_in_form(outcome, named=True):
    """Reddit's sign-in form as web components: each field's <input> lives in the shadow DOM of a custom element,
    like reddit.com's faceplate-text-input. Enter in a field records what was typed and runs `outcome` (JavaScript).
    named=False leaves out the inputs' name attributes, so only their labels identify them."""
    return f'''<!doctype html><html><body><h1>Log In</h1>
<fake-input id="login-username" name="username" label="Email or username"></fake-input>
<fake-input id="login-password" name="password" type="password" label="Password"></fake-input>
<script>
customElements.define('fake-input', class extends HTMLElement {{
  connectedCallback() {{
    const label = document.createElement('label');
    label.textContent = this.getAttribute('label');
    const input = document.createElement('input');
    if ({json.dumps(named)}) input.name = this.getAttribute('name');
    input.type = this.getAttribute('type') || 'text';
    label.appendChild(input);
    this.attachShadow({{mode: 'open'}}).appendChild(label);
    input.addEventListener('keydown', event => {{ if (event.key === 'Enter') window.submitLogin(); }});
  }}
}});
window.submitted = [];
window.submitLogin = () => {{
  const value = id => document.getElementById(id).shadowRoot.querySelector('input').value;
  const entry = {{username: value('login-username'), password: value('login-password')}};
  window.submitted.push(entry);
  if (window.recordLogin) window.recordLogin(entry);
  {outcome}
}};
</script></body></html>'''


SIGNED_IN = "document.cookie = 'reddit_session=from-the-form; domain=.reddit.com; path=/; secure';"
# The error text inside a web component too: found only if the check looks into shadow DOM.
REJECTED = ("const note = document.createElement('div'); document.body.appendChild(note);"
            "note.attachShadow({mode: 'open'}).innerHTML = '<span>Invalid username or password.</span>';")
ASKS_FOR_A_CODE = "document.body.insertAdjacentHTML('beforeend', '<p>Enter the 6-digit code</p>');"


def landed_on(path, body='redirected'):
    """A page that ends up at `path`, as after Reddit's redirect. A real 302 cannot be used: Playwright does not route
    the redirected request, so the browser would fetch it from the real reddit.com. Changing the address in the page
    makes no request at all."""
    return f'<!doctype html><html><head><script>history.replaceState(null, "", {json.dumps(path)});</script></head><body>{body}</body></html>'
BLOCK_PAGE = "<html><body><style>.x{}</style><p>You've been blocked by network security.</p></body></html>"


@unittest.skipIf(sync_playwright is None, 'Playwright is not installed')
class RedditBrowserTests(unittest.TestCase):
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
        self.wall = False          # like live old.reddit.com: signed-out visitors are sent to the sign-in page
        self.signed_in_name = ''
        self.fail_load_more = False
        self.login_page = LOGIN_PAGE
        self.context.route('**/*', self.serve)
        # Every request the browser makes, routed or not: a redirect's target bypasses context.route and would go to
        # the real site, so tearDown fails the test if anything was not answered here.
        self.routed, self.seen = set(), []
        self.filtered = set()
        self.context.on('request', lambda request: self.seen.append(request.url))
        self.page = self.context.new_page()
        self.reporter = RecordingReporter()
        self.progress = Progress(quiet_logger('test.reddit.browser'), reporter=self.reporter)
        self.progress.use_sleep(lambda seconds: self.page.wait_for_timeout(min(seconds, 0.05) * 1000))
        self.addCleanup(self.context.close)

    def tearDown(self):
        leaked = sorted({url for url in self.seen if url not in self.routed | self.filtered
                         and not url.startswith(('data:', 'about:'))})
        self.assertEqual(leaked, [], 'requests that bypassed the fake site (they would reach the real reddit.com)')

    def html(self, route, body, status=200):
        return route.fulfill(status=status, content_type='text/html; charset=utf-8', body=body)

    def serve(self, route):
        self.routed.add(route.request.url)
        url = urllib.parse.urlsplit(route.request.url)
        self.requests.append(url.path + ('?' + url.query if url.query else ''))
        if not (url.hostname or '').endswith('reddit.com'):
            return route.abort()
        path = url.path.rstrip('/')
        if self.wall and 'reddit_session=' not in route.request.headers.get('cookie', '') and not path.endswith('/login') \
                and not path.startswith('/api/'):
            return self.html(route, landed_on('/login/?reason=lor2&dest=https%3A%2F%2Fold.reddit.com%2F', LOGIN_PAGE))
        if path.endswith('/login'):
            return self.html(route, self.login_page)
        if path == '/search':
            after = urllib.parse.parse_qs(url.query).get('after', [None])[0]
            return self.html(route, LAST_SEARCH_PAGE if after == 't3_p3' else SEARCH_PAGE)
        if path in ('/r/india/comments/p1/a_title', '/comments/p1'):
            page = COMMENT_PAGE.replace('</body>', '<script>window.FAIL_LOAD_MORE = true;</script></body>') if self.fail_load_more else COMMENT_PAGE
            return self.html(route, page)
        if path == '/comments/p1/_/c2':
            return self.html(route, THREAD_PAGE)
        if path == '/r/NEET/comments/p2/a_title':
            return self.html(route, f'<html><body>{POST_THING.replace("t3_p1", "t3_p2")}<div class="commentarea"><div class="sitetable nestedlisting">'
                                    f'{comment_html("q1", "dave", "<p>yes</p>")}</div></div></body></html>')
        if path == '/r/gate/comments/g1/a_title':
            return self.html(route, landed_on('/over18?dest=https%3A%2F%2Fold.reddit.com%2Fr%2Fgate%2F', 'are you over eighteen?'))
        if path == '/r/gone/comments/x1/a_title':
            return self.html(route, '<html><body>page not found</body></html>', status=404)
        if path == '/r/secret/comments/s1/a_title':
            return self.html(route, '<html><body>This community is private</body></html>', status=403)
        if path == '/r/blocked/comments/b1/a_title':
            return self.html(route, BLOCK_PAGE, status=403)
        if path == '/r/busy/comments/r1/a_title':
            return self.html(route, '<html><body>whoa there, pardner!</body></html>', status=429)
        if path == '/r/odd/comments/o1/a_title':
            return self.html(route, '<html><body>a page without a post</body></html>')
        if path == '/api/me.json':
            return route.fulfill(status=200, content_type='application/json',
                                 body=json.dumps({'data': {'name': self.signed_in_name}} if self.signed_in_name else {}))
        return self.html(route, '<html><body>old reddit home</body></html>')

    def client(self, session=None):
        return ApiClient(self.page, session or FakeSession(signed=True), self.progress, self.progress.log)

    # ------------------------------------------------------------------ reading pages
    def test_search_page_reads_posts_and_follows_only_the_posts_cursor(self):
        answer = self.client().get(api.search_url('neet'))
        self.assertEqual(answer['status'], 200)
        listing = answer['data']
        self.assertEqual(listing['data']['after'], 't3_p3', 'the communities "next" link (t5_) is ignored')
        first, second, third = (child['data'] for child in listing['data']['children'])
        self.assertEqual((first['id'], first['title'], first['score'], first['num_comments']), ('p1', 'NEET leak: charges framed', 40, 4))
        self.assertEqual((first['author'], first['subreddit_name_prefixed'], first['subreddit']), ('reporter', 'r/india', 'india'))
        self.assertEqual((first['permalink'], first['url'], first['is_self'], first['link_flair_text']),
                         ('/r/india/comments/p1/a_title/', 'https://news.example/a', False, 'Crime'))
        self.assertEqual(first['created_utc'], 1795259126)
        self.assertEqual((second['num_comments'], second['score'], second['is_self'], second['selftext']), (1, 1, True, 'Is there a re-exam?'))
        self.assertEqual(third['num_comments'], 0)

    def test_comment_page_reads_the_post_and_the_whole_tree_after_loading_more(self):
        with mock.patch.dict('os.environ', {'SCRAPER_BLOCK_RESOURCES': '1'}):
            enable_resource_filter(self.context, self.progress.log)
        preview = 'https://external-preview.redd.it/x.gif?width=240'
        with self.page.expect_event('requestfailed', predicate=lambda request: request.url == preview) as failed:
            answer = self.client().get(api.comments_url('p1', 'https://www.reddit.com/r/india/comments/p1/a_title/'), expand_limit=0)
        self.assertNotIn(preview, self.routed, 'the GIF did not reach the fake server')
        self.filtered.add(failed.value.url)
        post_listing, comment_listing = answer['data']
        post = post_listing['data']['children'][0]['data']
        self.assertEqual((post['id'], post['score'], post['num_comments'], post['created_utc']), ('p1', 74, 97, 1794562465))
        self.assertEqual((post['selftext'], post['is_self'], post['over_18'], post['link_flair_text']),
                         ('The post body.\n\nSecond paragraph.', True, False, 'Crime'))
        things = comment_listing['data']['children']
        self.assertEqual([thing['data']['id'] for thing in things], ['c1', 'c3', 'c4', 'cdel', 'cgif', 'm1', 'm2'],
                         '"load more comments" was clicked and its comments read in place')
        c1 = things[0]['data']
        self.assertEqual((c1['author'], c1['score'], c1['is_submitter'], c1['parent_id'], c1['depth']), ('alice', 3, True, 't3_p1', 0))
        self.assertEqual((c1['body'], c1['created_utc'], c1['edited']), ('=first comment\n\nsecond paragraph', 1795262400, 1795266000))
        c2 = c1['replies']['data']['children'][0]['data']
        self.assertEqual((c2['id'], c2['parent_id'], c2['depth']), ('c2', 't1_c1', 1))
        self.assertEqual(c2['replies']['data']['children'], [{'kind': 'more', 'data': {'id': '_', 'parent_id': 't1_c2', 'children': [], 'count': 0}}])
        c3, c4, deleted, gif = (things[index]['data'] for index in (1, 2, 3, 4))
        self.assertEqual((c3['score'], c3['stickied'], c3['distinguished']), (None, True, 'moderator'))
        self.assertEqual((c4['author'], c4['body']), ('[deleted]', '[removed]'))
        # live: a deleted comment with replies has no data-fullname; its id comes from its permalink
        self.assertEqual((deleted['id'], deleted['author'], deleted['body']), ('cdel', '[deleted]', '[deleted]'))
        self.assertEqual(deleted['replies']['data']['children'][0]['data']['parent_id'], 't1_cdel')
        self.assertEqual((gif['body'], gif['media']), ('', ['https://giphy.com/gifs/abc']), 'a GIF-only comment keeps its link')
        self.assertEqual(things[5]['data']['body'], 'loaded m1')

    def test_a_load_more_link_that_never_loads_is_left_in_the_tree(self):
        self.fail_load_more = True
        with mock.patch.object(api, 'EXPAND_WAIT_MS', 400):
            answer = self.client().get(api.comments_url('p1'), expand_limit=0)
        things = answer['data'][1]['data']['children']
        self.assertEqual(things[-1], {'kind': 'more', 'data': {'id': 'm1', 'parent_id': 't3_p1', 'children': ['m1', 'm2'], 'count': 2}})

    def test_expanding_stops_at_the_limit(self):
        answer = self.client().get(api.comments_url('p1'), expand_limit=3)   # 7 comments already show
        self.assertEqual(answer['data'][1]['data']['children'][-1]['kind'], 'more', 'nothing clicked')

    def test_every_kind_of_problem_page(self):
        client = self.client()
        cases = {'gate/comments/g1': api.RESTRICTED, 'gone/comments/x1': api.GONE, 'secret/comments/s1': api.GONE,
                 'busy/comments/r1': api.RATE_LIMITED, 'odd/comments/o1': api.ERROR, 'blocked/comments/b1': api.BLOCKED}
        for path, expected in cases.items():
            answer = client.get(f'https://old.reddit.com/r/{path}/a_title/?limit=500')
            self.assertEqual(api.classify(answer)[0], expected, (path, answer))

    def test_the_signed_out_wall_is_recognised_and_gone_once_signed_in(self):
        self.wall = True
        folder = Path(tempfile.mkdtemp(prefix='reddit_wall_'))
        session = RedditSession(self.context, folder / 'auth.json', self.progress, self.progress.log)
        session.open_home(self.page)
        self.assertTrue(session.refused(self.page), self.page.url)
        answer = self.client(session).get(api.search_url('neet'))
        self.assertEqual(api.classify(answer)[0], api.LOGIN, 'never "gone"')
        self.context.add_cookies([{'name': 'reddit_session', 'value': 'signed', 'url': 'https://old.reddit.com/'}])
        session.open_home(self.page)
        self.assertFalse(session.refused(self.page))
        self.assertTrue(session.signed_in())
        self.assertEqual(api.classify(self.client(session).get(api.search_url('neet')))[0], api.OK)

    def test_sign_in_when_reddit_shows_its_sign_in_page_then_carry_on(self):
        self.wall = True
        folder = Path(tempfile.mkdtemp(prefix='reddit_signin_'))
        session = RedditSession(self.context, folder / 'auth.json', self.progress, self.progress.log)
        original = session.account_name

        def account_name(page):   # the person signs in while the collector waits
            self.context.add_cookies([{'name': 'reddit_session', 'value': 'fresh', 'url': 'https://old.reddit.com/'}])
            self.signed_in_name = 'collector_account'
            return original(page)

        with mock.patch.object(session, 'account_name', account_name), \
                mock.patch.object(session_module.random, 'uniform', lambda low, high: 0.01):
            kind, data, _ = self.client(session).request(api.search_url('neet'), 'search')
        self.assertEqual(kind, api.OK)
        self.assertEqual(len(data['data']['children']), 3)
        self.assertTrue(session.signed_in())
        self.assertTrue(self.reporter.kinds('needs_human'))
        self.assertTrue((folder / 'auth.json').exists(), 'the session was saved')

    # ------------------------------------------------------------------ automatic sign-in (REDDIT_USERNAME/PASSWORD)
    def auto_session(self):
        folder = Path(tempfile.mkdtemp(prefix='reddit_auto_'))
        for patcher in (mock.patch.object(session_module.random, 'uniform', lambda low, high: 0.01),
                        mock.patch.object(session_module.random, 'randint', lambda low, high: 1)):
            patcher.start()
            self.addCleanup(patcher.stop)
        return RedditSession(self.context, folder / 'auth.json', self.progress, self.progress.log,
                             'collector_account', 'not-a-real-password')

    def recorded_submissions(self):
        submissions = []
        self.context.expose_function('recordLogin', lambda entry: submissions.append(entry))
        return submissions

    def test_configured_credentials_are_typed_into_the_sign_in_form(self):
        self.login_page = sign_in_form(SIGNED_IN)
        submissions = self.recorded_submissions()
        session = self.auto_session()
        session.sign_in(self.page, reason='The saved Reddit session has expired')
        self.assertEqual(submissions, [{'username': 'collector_account', 'password': 'not-a-real-password'}])
        self.assertTrue(session.signed_in())
        self.assertTrue(session.auth_file.exists(), 'the new session was saved')
        self.assertEqual(self.reporter.kinds('needs_human'), [], 'nobody was asked')
        self.assertEqual(urllib.parse.urlsplit(self.page.url).hostname, 'old.reddit.com', 'back to old.reddit.com')
        output = self.progress.log.output.getvalue()
        self.assertIn('Submitted the sign-in for c***', output)
        self.assertNotIn('not-a-real-password', output)
        self.assertNotIn('collector_account', output)

    def test_fields_without_names_are_found_by_their_labels(self):
        self.login_page = sign_in_form(SIGNED_IN, named=False)
        submissions = self.recorded_submissions()
        self.auto_session().sign_in(self.page)
        self.assertEqual(submissions, [{'username': 'collector_account', 'password': 'not-a-real-password'}])

    def test_a_rejected_password_stops_at_once_and_is_not_tried_again(self):
        self.login_page = sign_in_form(REJECTED)
        submissions = self.recorded_submissions()
        session = self.auto_session()
        with self.assertRaises(session_module.LoginError) as caught:
            session.sign_in(self.page)
        self.assertIn('Reddit password in accounts.json', str(caught.exception))
        self.assertEqual(len(submissions), 1, 'sent once')
        self.assertFalse(session.auth_file.exists())

    def test_an_unrecognised_form_is_left_to_a_person(self):
        self.login_page = LOGIN_PAGE   # no fields at all
        session = self.auto_session()
        original = session.account_name

        def account_name(page):   # the person signs in while the collector waits
            self.context.add_cookies([{'name': 'reddit_session', 'value': 'by-hand', 'url': 'https://www.reddit.com/'}])
            return original(page)

        with mock.patch.object(session_module, 'FORM_TIMEOUT_MS', 300), mock.patch.object(session, 'account_name', account_name):
            session.sign_in(self.page)
        self.assertIn('not recognised', self.progress.log.output.getvalue())
        self.assertIn('accounts.json', self.reporter.kinds('needs_human')[0][1])
        self.assertTrue(session.signed_in())

    def test_a_code_after_the_form_is_left_to_a_person_and_the_run_carries_on(self):
        self.login_page = sign_in_form(ASKS_FOR_A_CODE)
        session = self.auto_session()

        def account_name(page):   # the person types the code once asked to
            if self.reporter.kinds('needs_human'):
                self.context.add_cookies([{'name': 'reddit_session', 'value': 'after-code', 'url': 'https://www.reddit.com/'}])
            return ''

        with mock.patch.object(session_module, 'HUMAN_AFTER_CHECKS', 3), mock.patch.object(session, 'account_name', account_name):
            session.sign_in(self.page)
        self.assertIn('did not finish the automatic sign-in', self.reporter.kinds('needs_human')[0][1])
        self.assertTrue(session.signed_in())
        self.assertTrue(session.auth_file.exists())

    # ------------------------------------------------------------------ a whole pass
    def test_search_and_every_comment_through_real_pages(self):
        folder = Path(tempfile.mkdtemp(prefix='reddit_browser_'))
        settings = Settings(topic='neet', output_dir=folder, pages=3)
        client = self.client()
        store = CommentStore(folder)
        fetcher = CommentFetcher(client, store, self.progress, self.progress.log)
        result = PostSearch(client, settings, self.progress, self.progress.log, on_posts=fetcher.fetch_now).run('neet')
        self.assertEqual(sorted(result.posts), ['p1', 'p2', 'p3', 'p4'])
        self.assertEqual(result.pages, 2, 'the last page has no next link')
        pages = [path.split('?')[0] for path in self.requests if path.startswith(('/search', '/r/', '/comments/'))]
        self.assertEqual(pages[:4], ['/search', '/r/india/comments/p1/a_title/', '/comments/p1/_/c2/', '/r/NEET/comments/p2/a_title/'],
                         'the first search page\'s posts get their comments before the next search page')
        self.assertEqual(pages[4], '/search', 'then the second search page')
        report = fetcher.fetch(list(result.posts.values()))
        rows = {row['comment_id']: row for row in csvio.read_rows(folder / 'comments.csv')}
        self.assertEqual(set(rows), {'c1', 'c2', 'c2r', 'c3', 'c4', 'cdel', 'cdr', 'cgif', 'm1', 'm2', 'q1'})
        self.assertEqual([rows[cid]['depth'] for cid in ('c1', 'c2', 'c2r', 'c3', 'cdel', 'cdr', 'm1')], ['1', '2', '3', '1', '1', '2', '1'])
        self.assertEqual((rows['c2r']['parent_comment_id'], rows['c2']['parent_comment_id'], rows['cdr']['parent_comment_id']),
                         ('c2', 'c1', 'cdel'))
        self.assertEqual((rows['cgif']['comment'], rows['cgif']['media']), ('', '["https://giphy.com/gifs/abc"]'))
        self.assertEqual((rows['c1']['comment'], rows['c1']['score'], rows['c3']['score']), ('=first comment\n\nsecond paragraph', '3', ''))
        self.assertEqual(rows['c4']['author'], '[deleted]')
        self.assertEqual(rows['c1']['comment_url'], 'https://www.reddit.com/r/india/comments/p1/a_title/c1/')
        self.assertEqual((sorted(report.finished), report.zero_comments), (['p1', 'p2'], 2))
        self.assertEqual(result.posts['p1']['text'], 'The post body.\n\nSecond paragraph.', 'filled from the comment page')
        self.assertIn('/comments/p1/_/c2/?limit=500&sort=confidence', self.requests)


if __name__ == '__main__':
    unittest.main()
