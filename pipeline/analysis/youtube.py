"""Fetch public YouTube threads and replies for one scraper topic and its collection window."""

from dataclasses import dataclass, field
import re

from collectors.common.window import TimeWindow
from pipeline.util import iso_to_ts, redact, utc_now_iso
from .corpus import text_key, words
from .http import ApiError, request_json

BASE_URL = 'https://youtube.googleapis.com/youtube/v3/'
STOP_WORDS = set('a an and are as at by for from in into is it of on or that the their this to was were '
                 'with after over under about amid says said'.split())


def _queries(topic):
    tokens = words(topic)
    meaningful = [w for w in tokens if len(w) > 1 and w.casefold() not in STOP_WORDS]
    chosen = meaningful if len(meaningful) >= 2 else tokens
    primary = ' '.join(chosen[:10])[:100] or topic.strip()[:100]
    yield primary
    if len(primary.split()) > 4:
        names = [w for w in meaningful if w[0].isupper()]
        yield ' '.join((names if len(names) >= 3 else chosen)[:4])[:80]


def _dict(value):
    return value if isinstance(value, dict) else {}


def _number(value):
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError):
        return 0


def _eligible(video, query, max_seconds):
    snippet = _dict(video.get('snippet'))
    if snippet.get('liveBroadcastContent') in ('live', 'upcoming'):
        return False
    duration = str(_dict(video.get('contentDetails')).get('duration'))
    match = re.fullmatch(r'PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?', duration)
    if not match or _number(_dict(video.get('statistics')).get('commentCount')) <= 0:
        return False
    hours, minutes, seconds = map(_number, match.groups())
    if not 0 < hours * 3600 + minutes * 60 + seconds <= max_seconds:
        return False
    title = str(snippet.get('title') or '')
    text = (title + ' ' + str(snippet.get('description') or '')).casefold()
    tokens = {w.casefold() for w in query.split() if len(w) > 2 and w.casefold() not in STOP_WORDS}
    required = 2 if len(tokens) > 3 and title.isascii() else 1
    return not tokens or sum(word in text for word in tokens) >= required


@dataclass
class Collection:
    comments: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    requests: int = 0
    records: list = field(default_factory=list)


class YouTubeClient:
    def __init__(self, env, *, request=request_json):
        self.key = next((key.strip() for name in ('YOUTUBE_API_KEY', 'GOOGLE_API_KEY', 'GOOGLE_API_KEYS')
                         for key in env.get(name, '').split(',') if key.strip()), '')
        self.request = request
        self.unavailable = None

        def limit(name, default, maximum):
            value = _number(env.get('BHB_YOUTUBE_' + name))
            return min(maximum, value) if value > 0 else default

        self.max_videos = limit('MAX_VIDEOS', 25, 25)
        self.max_comments = limit('MAX_COMMENTS', 2000, 10000)
        self.per_video = limit('MAX_COMMENTS_PER_VIDEO', 400, self.max_comments)
        self.max_seconds = limit('MAX_DURATION_MIN', 90, 1440) * 60
        self.max_requests = limit('MAX_REQUESTS', 100, 500)

    def _get(self, result, resource, **params):
        if getattr(self, 'cancelled', None) is not None and self.cancelled.is_set():
            raise ApiError(reason='jobStopped')
        if result.requests >= self.max_requests:
            raise ApiError(reason='requestLimit')
        result.requests += 1
        response = self.request('GET', BASE_URL + resource, params=params, headers={'X-Goog-Api-Key': self.key})
        if not isinstance(response.get('items'), list):
            raise ApiError(reason='invalidData')
        return response

    def _videos(self, query, window, result):
        dates = {}
        if window.start:
            dates['publishedAfter'] = utc_now_iso(window.start)
        if window.end:
            dates['publishedBefore'] = utc_now_iso(window.end + 1)
        search = self._get(result, 'search', part='snippet', q=query, type='video', regionCode='IN',
                           order='relevance', maxResults=self.max_videos, **dates)
        ids = [_dict(_dict(item).get('id')).get('videoId') for item in search['items']]
        ids = list(dict.fromkeys(i for i in ids if isinstance(i, str) and i))[:self.max_videos]
        if not ids:
            return []
        metadata = self._get(result, 'videos', part='contentDetails,statistics,snippet', id=','.join(ids))
        eligible = {video['id'] for video in metadata['items'] if isinstance(video, dict)
                    and isinstance(video.get('id'), str) and _eligible(video, query, self.max_seconds)}
        return [video_id for video_id in ids if video_id in eligible]

    def _pages(self, result, resource, **params):
        tokens = set()
        while True:
            page = self._get(result, resource, maxResults=100, textFormat='plainText', **params)
            for item in page['items']:
                if isinstance(item, dict):
                    yield item
            token = page.get('nextPageToken')
            if not page['items'] or not isinstance(token, str) or not token:
                return
            if token in tokens:
                result.warnings.append('repeated YouTube page token')
                return
            tokens.add(token)
            params['pageToken'] = token

    def _comments(self, video_id, result):
        for item in self._pages(result, 'commentThreads', part='snippet,replies', videoId=video_id, order='relevance'):
            snippet = _dict(item.get('snippet'))
            top = _dict(snippet.get('topLevelComment'))
            yield top, None
            inline = _dict(item.get('replies')).get('comments')
            inline = inline if isinstance(inline, list) else []
            for reply in inline:
                yield _dict(reply), top.get('id')
            # Threads may embed just a few replies. comments.list starts at the first reply again.
            if isinstance(top.get('id'), str) and _number(snippet.get('totalReplyCount')) > len(inline):
                try:
                    for reply in self._pages(result, 'comments', part='snippet', parentId=top['id']):
                        yield reply, top['id']
                except ApiError as error:
                    if error.status != 404 and error.reason != 'commentNotFound':
                        raise
                    result.warnings.append('YouTube reply thread unavailable')

    def fetch(self, topic, window=TimeWindow()):
        result = Collection()
        if not self.key or self.unavailable:
            result.warnings.append(self.unavailable or 'missing YOUTUBE_API_KEY')
            return result
        videos, seen, ids = set(), set(), set()
        try:
            for query in _queries(redact(topic, hide_user_paths=True)):
                if not query or len(result.comments) >= 150:
                    break
                for video_id in self._videos(query, window, result):
                    if video_id in videos:
                        continue
                    videos.add(video_id)
                    count = 0
                    try:
                        for comment, parent in self._comments(video_id, result):
                            snippet = _dict(comment.get('snippet'))
                            text = snippet.get('textDisplay')
                            if not isinstance(text, str) or not text.strip():
                                continue
                            if not window.contains(iso_to_ts(snippet.get('publishedAt'))):
                                continue
                            comment_id = comment.get('id')
                            if isinstance(comment_id, str) and comment_id:
                                if comment_id in ids:
                                    continue
                                ids.add(comment_id)
                            # JSON may contain an unpaired surrogate. It cannot be written to UTF-8.
                            text = text.encode('utf-8', 'replace').decode()
                            key = text_key(text)
                            if key in seen:
                                continue
                            seen.add(key)
                            result.comments.append(text.strip())
                            metadata = {'videoId': video_id, 'commentId': comment_id, 'parentCommentId': parent,
                                        'publishedAt': snippet.get('publishedAt')}
                            record = {k: v.encode('utf-8', 'replace').decode() if isinstance(v, str) else None
                                      for k, v in metadata.items()}
                            result.records.append({**record, 'text': text.strip()})
                            count += 1
                            if len(result.comments) >= self.max_comments:
                                return result
                            if count >= self.per_video:
                                break
                    except ApiError as error:
                        if error.reason not in ('commentsDisabled', 'videoNotFound') and error.status != 404:
                            raise
                        result.warnings.append('YouTube video or thread unavailable')
                    if len(videos) >= self.max_videos:
                        return result
        except ApiError as error:
            if error.reason in ('quotaExceeded', 'dailyLimitExceeded') or error.status == 429:
                self.unavailable = 'YouTube quota exhausted'
                result.warnings.append(self.unavailable)
            elif error.reason == 'requestLimit':
                result.warnings.append('YouTube request limit reached')
            elif error.reason == 'invalidData':
                result.warnings.append('invalid YouTube response')
            else:
                result.warnings.append(f'YouTube request failed ({error})')
        return result
