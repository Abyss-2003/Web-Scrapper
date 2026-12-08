"""Simulated collector for demos and tests. It never touches a real platform.

It writes platform-shaped CSVs (X, Instagram and Reddit each with their own columns, so the merger's
mapping is exercised) and reports progress the three ways real collectors can:
  --style x      prints the same lines and SDK events as collectors/x (parsed by its manifest's regexes)
  --style sdk    uses sdk/pipeline_sdk.py (structured events)
  --style plain  prints simple custom lines (parsed by manifest regexes)

Faults reproduce real failure output so diagnosis and healing can be watched:
  --fault "hang@1~0.5,network@1"   kind@attempt~probability (probability is decided per topic, reproducibly)
  kinds: none rate_limit hang crash_selector network login locked unknown parse blank_search no_results
"""

import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import random
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'sdk'))
from pipeline_sdk import Reporter  # noqa: E402

COLUMNS = {
    'x': ['comment_id', 'comment_url', 'parent_post_id', 'parent_post_url', 'depth', 'username', 'display_name', 'text',
          'posted_at_utc', 'posted_unix', 'collected_at_utc', 'likes_count', 'reposts_count', 'replies_count',
          'views_count', 'language', 'hashtags', 'mentions', 'media', 'text_truncated', 'csv_escaped_fields'],
    'instagram': ['shortcode', 'post_url', 'comment_pk', 'owner_username', 'comment_text', 'created_at', 'comment_like_count',
                  'child_comment_count', 'parent_comment_pk', 'is_verified', 'hashtags', 'mentions'],
    'reddit': ['submission_id', 'subreddit', 'permalink', 'name', 'parent_id', 'author', 'body', 'created_utc', 'score',
               'depth', 'is_submitter', 'controversiality', 'gilded'],
}
POST_COLUMNS = ['post_id', 'post_url', 'username', 'text', 'posted_at_utc', 'collected_at_utc', 'likes_count',
                'replies_count', 'reposts_count', 'views_count', 'language']
PHRASES = ['this is getting out of hand', 'nobody is talking about the real issue', 'source?', 'well said 👏',
           'मैं पूरी तरह सहमत हूँ', 'sab drama hai yaar', 'students deserve better', 'what a mess, honestly',
           'can someone explain the timeline?', 'agreed, but "facts" matter', 'ye toh hona hi tha', '-1 for this take',
           '=HYPERLINK("http://example.invalid","click")', 'great thread\nsecond line of the comment', 'lol', '🔥🔥🔥']


class FakePlaywrightError(Exception):
    pass


FakePlaywrightError.__module__ = 'playwright._impl._errors'
FakePlaywrightError.__qualname__ = 'Error'


class FakeTimeoutError(Exception):
    pass


FakeTimeoutError.__module__ = 'playwright._impl._errors'
FakeTimeoutError.__qualname__ = 'TimeoutError'


def faults_for(spec, attempt, topic):
    """'hang@1~0.5,network@2' -> the fault kinds that fire on this attempt for this topic."""
    active = []
    for part in [item.strip() for item in (spec or '').split(',') if item.strip()]:
        kind, _, rest = part.partition('@')
        when, _, chance = rest.partition('~')
        if kind == 'none':
            continue
        if when and int(when) != attempt:
            continue
        if chance:
            roll = int(hashlib.sha1(f'{kind}|{topic}'.encode()).hexdigest()[:8], 16) / 0xFFFFFFFF
            if roll > float(chance):
                continue
        active.append(kind)
    return active


def atomic_csv(path, header, rows):
    handle = io.StringIO(newline='')
    writer = csv.writer(handle)
    writer.writerow(header)
    writer.writerows(rows)
    temp = path.with_name(path.name + '.tmp')
    temp.write_text(handle.getvalue(), encoding='utf-8-sig', newline='')
    for pause in (0.2, 0.5, 1.0, 2.0, None):   # like the real collectors: a live merge may be copying the file
        try:
            os.replace(temp, path)
            return
        except PermissionError:
            if pause is None:
                raise
            time.sleep(pause)


def make_comment(platform, rng, post_id, index, topic, now):
    text = rng.choice(PHRASES)
    if rng.random() < 0.3:
        text += f' #{topic.split()[0]}'
    if rng.random() < 0.15:
        text = f'@sim_user_{rng.randint(1, 999)} ' + text
    created = now - timedelta(minutes=rng.randint(1, 5000))
    likes = rng.randint(0, 2500)
    comment_id = f'{post_id}{index:04d}'
    if platform == 'x':
        escaped = ['text'] if text.startswith(('=', '-', '+', '@')) else []
        user = f'sim_user_{rng.randint(1, 5000)}'
        return [comment_id, f'https://x.com/{user}/status/{comment_id}', post_id, f'https://x.com/sim/status/{post_id}', 1,
                user, f'Sim User {index}', ("'" + text) if escaped else text, created.strftime('%Y-%m-%d %H:%M:%S'),
                int(created.timestamp()), now.strftime('%Y-%m-%dT%H:%M:%SZ'), likes, rng.randint(0, 50), rng.randint(0, 20),
                '' if rng.random() < 0.3 else rng.randint(10, 90000), rng.choice(['en', 'hi', 'qme']),
                json.dumps(['#' + topic.split()[0]]) if '#' in text else '', '', '', 'false', json.dumps(escaped)]
    if platform == 'instagram':
        return [post_id, f'https://www.instagram.com/p/{post_id}/', comment_id, f'sim.user.{rng.randint(1, 5000)}', text,
                int(created.timestamp()), f'{likes / 1000:.1f}K' if likes > 1000 else likes, rng.randint(0, 9),
                '' if rng.random() < 0.8 else f'{post_id}{rng.randint(0, index):04d}', rng.random() < 0.05,
                ' '.join(word for word in text.split() if word.startswith('#')), '']
    depth = rng.choice([0, 0, 0, 1, 1, 2])
    return [post_id, f'r/sim_{topic.split()[0].lower()}', f'/r/sim/comments/{post_id}/_/{comment_id}/', f't1_{comment_id}',
            f't3_{post_id}' if depth == 0 else f't1_{post_id}{rng.randint(0, max(index - 1, 0)):04d}',
            f'sim_redditor_{rng.randint(1, 5000)}', text, f'{created.timestamp():.1f}', rng.randint(-20, 3000), depth,
            rng.random() < 0.05, rng.choice([0, 0, 0, 1]), 0]


def fail_with(kind, out_dir, platform):
    if kind == 'crash_selector':
        selector = {'x': 'article[data-testid="tweet"]', 'instagram': 'div[role="dialog"] ul li',
                    'reddit': 'shreddit-comment'}[platform]
        raise FakeTimeoutError(f'Locator.wait_for: Timeout 15000ms exceeded.\nCall log:\n'
                               f'  - waiting for locator("{selector}").first to be visible')
    if kind == 'network':
        raise FakePlaywrightError('Page.goto: net::ERR_INTERNET_DISCONNECTED at https://www.reddit.com/search/?q=sim\n'
                                  'Call log:\n  - navigating to "https://www.reddit.com/search/?q=sim", waiting until "load"')
    if kind == 'locked':
        raise PermissionError(13, 'Permission denied', str(Path(out_dir) / 'comments.csv'))
    if kind == 'parse':
        node = {'data': {}}
        return node['data']['edges']   # KeyError: 'edges'
    if kind == 'unknown':
        raise RuntimeError('graph cursor rejected with code 7342 (QVFIUkZAY2xNUzJ...)')
    raise RuntimeError(f'unknown simulated fault {kind}')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--platform', required=True, choices=sorted(COLUMNS))
    parser.add_argument('--topic', required=True)
    parser.add_argument('--out', required=True)
    parser.add_argument('--style', default='plain', choices=['x', 'sdk', 'plain'])
    parser.add_argument('--posts', type=int, default=10)
    parser.add_argument('--comments-per-post', type=int, default=40)
    parser.add_argument('--speed', type=float, default=1.0, help='higher is faster')
    parser.add_argument('--fault', default='none')
    parser.add_argument('--attempt', type=int, default=int(os.environ.get('PIPELINE_ATTEMPT') or 1))
    parser.add_argument('--growth', type=int, default=0,
                        help='new posts per later attempt, as if the topic kept getting posts (continuous demos)')
    args = parser.parse_args()
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    rep = Reporter()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(hashlib.sha1(f'{args.platform}|{args.topic}'.encode()).hexdigest())
    faults = faults_for(args.fault, args.attempt, args.topic)
    pause = lambda seconds: time.sleep(seconds / max(args.speed, 0.01))  # noqa: E731
    now = datetime.now(timezone.utc)
    say = lambda text: print(text, flush=True)  # noqa: E731

    line = lambda level, text: say(f'{datetime.now():%H:%M:%S} | {level:<7} | {text}')  # noqa: E731  (collectors/x)

    if 'login' in faults:
        if args.style == 'x':
            line('INFO', 'Starting the browser (saved X session: none yet).')
        else:
            say('Opening the login page...')
        pause(1)
        print('Collection stopped: Saved login is unavailable. Add login credentials to the config, or run with '
              '--login-only interactively first.', file=sys.stderr, flush=True)
        return 1

    if args.style == 'x' and ('blank_search' in faults or 'no_results' in faults):
        # What collectors/x does when X answers the search with its "Something went wrong" page every time
        # (blank_search: exit 1, an ERROR line), or when the topic really has no posts (no_results: exit 0).
        line('INFO', 'Signed in to X with the saved session.')
        rep.stage('search', total=args.posts)
        line('INFO', f'Opening the Latest search: {args.topic} -filter:replies -filter:retweets')
        pause(1)
        atomic_csv(out / 'posts.csv', POST_COLUMNS, [])
        atomic_csv(out / 'comments.csv', COLUMNS[args.platform], [])
        if 'blank_search' in faults:
            line('ERROR', 'Collection stopped: X search error page: X kept answering with "Something went wrong. Try '
                          'reloading." after 5 retries over about 8 min. The account\'s search is probably restricted for '
                          'a while; try again later.')
            return 1
        line('INFO', 'X showed "No results" for this search. Nothing to collect.')
        line('INFO', f"Topic summary: '{args.topic}' | 0 posts (0 new, 0 scrolls, stop: no_results)")
        return 0

    # Resume like the real collectors: keep what an earlier attempt saved, skip finished posts.
    comments_path, state_path = out / 'comments.csv', out / 'comments_state.json'
    rows, done_posts = [], set()
    if comments_path.exists():
        with open(comments_path, encoding='utf-8-sig', newline='') as handle:
            reader = csv.reader(handle)
            next(reader, None)
            rows = [row for row in reader if row]
    if state_path.exists():
        done_posts = set(json.loads(state_path.read_text(encoding='utf-8')))

    if args.style == 'x':
        line('INFO', 'Signed in to X with the saved session.')
        rep.stage('search', total=args.posts)
        line('INFO', f'Opening the Latest search: {args.topic} -filter:replies -filter:retweets')
    elif args.style == 'sdk':
        rep.stage('posts', total=args.posts)
    else:
        say(f'[{args.platform}] searching "{args.topic}"')
    # Stable ids across attempts (hash() is randomised per process), so a retry resumes instead of duplicating.
    posts = [f'{int(hashlib.sha1(f"{args.platform}|{args.topic}|{i}".encode()).hexdigest()[:12], 16) % 10**12:012d}'
             for i in range(args.posts + max(0, args.growth) * max(0, args.attempt - 1))]
    post_rows = []
    for index, post_id in enumerate(posts, 1):
        pause(0.25)
        post_rows.append([post_id, f'https://example.invalid/{args.platform}/{post_id}', f'sim_author_{index}',
                          f'Simulated post {index} about {args.topic}', now.strftime('%Y-%m-%dT%H:%M:%SZ'),
                          now.strftime('%Y-%m-%dT%H:%M:%SZ'), rng.randint(0, 9000), rng.randint(1, 400), rng.randint(0, 300),
                          rng.randint(100, 900000), 'en'])
        if args.style == 'x':
            line('INFO', f'Scroll {index}/{len(posts)}: {index} posts so far.')
            rep.progress(done=index, total=len(posts))
        elif args.style == 'sdk':
            rep.progress(done=index, total=len(posts))
        elif index % 4 == 0 or index == len(posts):
            say(f'[{args.platform}] found {index}/{len(posts)} posts')
        if 'rate_limit' in faults and index == max(2, len(posts) // 2):
            wait = 25
            resume_at = (datetime.now() + timedelta(seconds=wait / max(args.speed, 0.01))).strftime('%H:%M:%S')
            if args.style == 'x':
                line('WARNING', f'X rate limit reached during post collection (wait 1): continuing at {resume_at}. '
                                'Waiting 0m 25s...')
                rep.waiting(seconds=wait / max(args.speed, 0.01), reason='X rate limit reached during post collection')
            elif args.style == 'sdk':
                rep.waiting(seconds=wait / max(args.speed, 0.01), reason='Instagram asked to slow down (simulated rate limit)')
            else:
                say(f'[{args.platform}] RATELIMIT: sleeping until {resume_at}')
            pause(wait)
            if args.style in ('sdk', 'x'):
                rep.running()
    if args.platform == 'x':
        atomic_csv(out / 'posts.csv', POST_COLUMNS, post_rows)

    todo = [post_id for post_id in posts if post_id not in done_posts]
    if args.style == 'x':
        line('INFO', f'Collecting comments for {len(todo)} posts (0 threads were opened during the search).')
        rep.stage('comments', total=len(posts))
    elif args.style == 'sdk':
        rep.stage('comments', total=len(posts))
    total_new = 0
    for position, post_id in enumerate(posts, 1):
        if post_id not in todo:
            continue
        if rep.should_stop():
            atomic_csv(comments_path, COLUMNS[args.platform], rows)
            return 0
        if position == max(2, len(posts) * 2 // 5):
            for kind in ('hang', 'crash_selector', 'network', 'locked', 'unknown', 'parse'):
                if kind not in faults:
                    continue
                atomic_csv(comments_path, COLUMNS[args.platform], rows)
                state_path.write_text(json.dumps(sorted(done_posts)), encoding='utf-8')
                if kind == 'hang':
                    while True:          # silent forever: the worker's stall detector must catch this
                        time.sleep(1)
                fail_with(kind, out, args.platform)
        count = rng.randint(args.comments_per_post // 3, args.comments_per_post)
        for index in range(count):
            rows.append(make_comment(args.platform, rng, post_id, index, args.topic, now))
        total_new += count
        done_posts.add(post_id)
        pause(0.6)
        if position % 2 == 0 or position == len(posts):
            atomic_csv(comments_path, COLUMNS[args.platform], rows)
            state_path.write_text(json.dumps(sorted(done_posts)), encoding='utf-8')
        if args.style == 'x':
            line('INFO', f'Comments: thread {post_id} | {position}/{len(posts)} | new={count} | total={len(rows)} | '
                         'stop=thread_exhausted')
            rep.progress(done=position, total=len(posts), items=len(rows))
        elif args.style == 'sdk':
            rep.progress(done=position, total=len(posts), items=len(rows))
        else:
            say(f'[{args.platform}] submission {position}/{len(posts)}: {count} comments (total {len(rows)})')
    atomic_csv(comments_path, COLUMNS[args.platform], rows)
    state_path.write_text(json.dumps(sorted(done_posts)), encoding='utf-8')
    if args.style == 'x':
        line('INFO', f"Topic summary: '{args.topic}' | {len(posts)} posts ({len(posts)} new, {len(posts)} scrolls, stop: "
                     f'scrolls_done) | {total_new:,} new comments, {len(rows):,} in comments.csv')
    elif args.style == 'sdk':
        rep.log(f'done: {len(rows)} comments')
    else:
        say(f'[{args.platform}] finished with {len(rows)} comments')
    return 0


if __name__ == '__main__':
    sys.exit(main())
