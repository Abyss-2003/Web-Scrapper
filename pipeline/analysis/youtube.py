"""Fetch public YouTube threads and replies for one scraper topic and its collection window."""

from dataclasses import dataclass, field
import json
import re

from collectors.common.window import TimeWindow
from pipeline.util import iso_to_ts, redact, utc_now_iso
from .corpus import text_key, words
from .http import ApiError, request_json

BASE_URL = 'https://youtube.googleapis.com/youtube/v3/'
DEFAULT_OLLAMA_URL = 'http://127.0.0.1:11434'
DEFAULT_OLLAMA_MODEL = 'qwen2.5:3b'
STOP_WORDS = set('a an and are as at by for from in into is it of on or that the their this to was were '
                 'with after over under about amid says said'.split())

OLLAMA_PROMPT = """Generate concise YouTube search queries to find public commentary videos about the given topic.
Include synonyms, news phrasing, acronyms, or Hindi/Hinglish equivalents when natural for the topic.
Return only JSON matching {"queries": ["query 1", "query 2"]}.
Each query must be 2 to 6 words, plain search terms without quotes, hashtags, or explanations."""


def _queries(topic, related_topics=(), max_variants=4):
    tokens = words(topic)
    meaningful = [w for w in tokens if len(w) > 1 and w.casefold() not in STOP_WORDS]
    chosen = meaningful if len(meaningful) >= 2 else tokens
    primary = ' '.join(chosen[:10])[:100] or topic.strip()[:100]
    seen = set()
    candidates = []

    def add(query):
        cleaned = ' '.join(str(query or '').split())[:100]
        key = cleaned.casefold()
        if cleaned and key not in seen:
            seen.add(key)
            candidates.append(cleaned)

    add(primary)
    if len(primary.split()) > 4:
        names = [w for w in meaningful if w[0].isupper()]
        add(' '.join((names if len(names) >= 3 else chosen)[:4])[:80])
    for related in related_topics or ():
        rel_tokens = words(related)
        rel_meaningful = [w for w in rel_tokens if len(w) > 1 and w.casefold() not in STOP_WORDS]
        add(' '.join((rel_meaningful or rel_tokens)[:8])[:100])
    return candidates[:max(1, max_variants)]


def _dict(value):
    return value if isinstance(value, dict) else {}


def _number(value, default=0):
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError):
        return default


def _token_in_text(token, text):
    if token.isascii() and len(token) <= 3:
        return bool(re.search(rf'\b{re.escape(token)}\b', text))
    return token in text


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
    tokens = {w.casefold() for w in words(query) if len(w) > 1 and w.casefold() not in STOP_WORDS}
    required = 2 if len(tokens) >= 3 and title.isascii() else 1
    return not tokens or sum(_token_in_text(word, text) for word in tokens) >= required


def _ollama_content(response):
    message = _dict(response.get('message')).get('content')
    if isinstance(message, str) and message.strip():
        return message
    choices = response.get('choices')
    if isinstance(choices, list) and choices:
        content = _dict(_dict(choices[0]).get('message')).get('content')
        if isinstance(content, str) and content.strip():
            return content
    return ''


def _filter_ollama_queries(raw_queries, topic, existing, max_variants):
    anchors = {w.casefold() for w in words(topic) if len(w) > 1 and w.casefold() not in STOP_WORDS}
    seen = {q.casefold() for q in existing}
    accepted = []
    for item in raw_queries:
        if not isinstance(item, str):
            continue
        cleaned = ' '.join(item.strip(' "\'`-•*0123456789.)(').split())[:100]
        tokens = words(cleaned)
        if not cleaned or not 1 <= len(tokens) <= 8:
            continue
        key = cleaned.casefold()
        if key in seen:
            continue
        # Keep non-ASCII translations (e.g. Hindi) freely; require ASCII variants to stay anchored to the topic.
        if cleaned.isascii() and anchors:
            lowered = key
            if not any(_token_in_text(anchor, lowered) for anchor in anchors):
                continue
        seen.add(key)
        accepted.append(cleaned)
        if len(existing) + len(accepted) >= max_variants:
            break
    return accepted


@dataclass
class Collection:
    comments: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    requests: int = 0
    records: list = field(default_factory=list)
    video_ids: list = field(default_factory=list)


class YouTubeClient:
    def __init__(self, env, *, request=request_json):
        self.keys = list(dict.fromkeys(
            key.strip() for name in ('YOUTUBE_API_KEY', 'GOOGLE_API_KEY', 'GOOGLE_API_KEYS')
            for key in env.get(name, '').split(',') if key.strip()
        ))
        self._key_index = 0
        self.request = request
        self.unavailable = None
        self._query_cache = {}

        def limit(name, default, maximum, minimum=1):
            raw = env.get('BHB_YOUTUBE_' + name)
            if raw is None or not str(raw).strip():
                return default
            try:
                value = int(str(raw).strip())
            except ValueError:
                return default
            if value < minimum:
                return minimum if minimum == 0 and value == 0 else default
            return min(maximum, value)

        self.max_videos = limit('MAX_VIDEOS', 50, 50)
        self.max_comments = limit('MAX_COMMENTS', 2000, 10000)
        self.per_video = limit('MAX_COMMENTS_PER_VIDEO', 400, self.max_comments)
        self.max_seconds = limit('MAX_DURATION_MIN', 90, 1440) * 60
        self.max_requests = limit('MAX_REQUESTS', 200, 500)
        self.query_target = limit('QUERY_TARGET', min(1200, self.max_comments), self.max_comments)
        self.max_reply_requests = limit('MAX_REPLY_REQUESTS_PER_VIDEO', 15, 100, minimum=0)
        self.search_lookback_days = limit('SEARCH_LOOKBACK_DAYS', 7, 365, minimum=0)
        self.search_pages = limit('SEARCH_PAGES', 1, 3)
        self.search_seconds = limit('SEARCH_SECONDS', 1800, 86400, minimum=0)
        self.max_query_variants = limit('QUERY_VARIANTS', 4, 8)
        order = str(env.get('BHB_YOUTUBE_COMMENT_ORDER') or '').strip().lower()
        self.comment_order = order if order in ('time', 'relevance') else 'auto'

        ollama_url = (env.get('BHB_YOUTUBE_OLLAMA_URL') or env.get('OLLAMA_BASE_URL')
                      or env.get('OLLAMA_HOST') or '').strip().rstrip('/')
        ollama_model = (env.get('BHB_YOUTUBE_OLLAMA_MODEL') or env.get('OLLAMA_MODEL') or '').strip()
        if ollama_model and not ollama_url:
            ollama_url = DEFAULT_OLLAMA_URL
        elif ollama_url and not ollama_model:
            ollama_model = DEFAULT_OLLAMA_MODEL
        if ollama_url and not ollama_url.startswith(('http://', 'https://')):
            ollama_url = 'http://' + ollama_url
        self.ollama_url = ollama_url
        self.ollama_model = ollama_model

    @property
    def key(self):
        return self.keys[self._key_index] if self._key_index < len(self.keys) else ''

    def _is_quota_error(self, error):
        return error.reason in ('quotaExceeded', 'dailyLimitExceeded') or error.status == 429

    def _get(self, result, resource, **params):
        while True:
            if getattr(self, 'cancelled', None) is not None and self.cancelled.is_set():
                raise ApiError(reason='jobStopped')
            if result.requests >= self.max_requests:
                raise ApiError(reason='requestLimit')
            result.requests += 1
            try:
                response = self.request('GET', BASE_URL + resource, params=params,
                                        headers={'X-Goog-Api-Key': self.key})
            except ApiError as error:
                if self._is_quota_error(error) and self._key_index + 1 < len(self.keys):
                    self._key_index += 1
                    continue
                raise
            if not isinstance(response.get('items'), list):
                raise ApiError(reason='invalidData')
            return response

    def _expand_queries(self, topic, related_topics=()):
        base = _queries(topic, related_topics, self.max_query_variants)
        if not self.ollama_url or not self.ollama_model or len(base) >= self.max_query_variants:
            return base
        cache_key = (topic, tuple(related_topics or ()), self.ollama_model, self.max_query_variants)
        if cache_key in self._query_cache:
            return self._query_cache[cache_key]
        needed = self.max_query_variants - len(base)
        payload = {
            'model': self.ollama_model,
            'stream': False,
            'options': {'temperature': 0.2},
            'format': {
                'type': 'object',
                'properties': {'queries': {'type': 'array', 'items': {'type': 'string'}}},
                'required': ['queries'],
            },
            'messages': [
                {'role': 'system', 'content': OLLAMA_PROMPT},
                {'role': 'user', 'content': json.dumps({
                    'topic': topic[:200],
                    'already_included': base,
                    'count': needed,
                }, ensure_ascii=False)},
            ],
        }
        try:
            response = self.request('POST', f'{self.ollama_url}/api/chat', json=payload, timeout=(2, 15))
            raw = json.loads(_ollama_content(response))
            extra = _filter_ollama_queries(raw.get('queries') or [], topic, base, self.max_query_variants)
        except (ApiError, ValueError, TypeError, AttributeError):
            extra = []
        combined = (base + extra)[:self.max_query_variants]
        self._query_cache[cache_key] = combined
        return combined

    def _videos(self, query, window, result):
        dates = {}
        if window.start:
            search_start = max(1, window.start - self.search_lookback_days * 86400)
            dates['publishedAfter'] = utc_now_iso(search_start)
        if window.end:
            dates['publishedBefore'] = utc_now_iso(window.end + 1)
        ids = []
        token = None
        seen_tokens = set()
        for _ in range(self.search_pages):
            params = {'part': 'snippet', 'q': query, 'type': 'video', 'regionCode': 'IN',
                      'order': 'relevance', 'maxResults': self.max_videos, **dates}
            if token:
                params['pageToken'] = token
            search = self._get(result, 'search', **params)
            page_ids = [_dict(_dict(item).get('id')).get('videoId') for item in search['items']]
            ids.extend(i for i in page_ids if isinstance(i, str) and i)
            ids = list(dict.fromkeys(ids))[:self.max_videos * self.search_pages]
            token = search.get('nextPageToken')
            if not search['items'] or not isinstance(token, str) or not token or token in seen_tokens:
                break
            seen_tokens.add(token)
        ids = ids[:self.max_videos]
        if not ids:
            return []
        metadata = self._get(result, 'videos', part='contentDetails,statistics,snippet', id=','.join(ids))
        counts = {}
        for video in metadata['items']:
            if isinstance(video, dict) and isinstance(video.get('id'), str) and _eligible(video, query, self.max_seconds):
                counts[video['id']] = _number(_dict(video.get('statistics')).get('commentCount'))
        eligible_ids = [video_id for video_id in ids if video_id in counts]
        # Stable descending sort by commentCount so high-engagement discussions are collected first.
        return sorted(eligible_ids, key=lambda vid: counts[vid], reverse=True)

    def _pages(self, result, resource, **params):
        tokens = set()
        while True:
            page = self._get(result, resource, maxResults=100, textFormat='plainText', **params)
            items = [item for item in page['items'] if isinstance(item, dict)]
            yield items
            token = page.get('nextPageToken')
            if not page['items'] or not isinstance(token, str) or not token:
                return
            if token in tokens:
                result.warnings.append('repeated YouTube page token')
                return
            tokens.add(token)
            params['pageToken'] = token

    def _comments(self, video_id, result, window=TimeWindow()):
        order = ('time' if window.start else 'relevance') if self.comment_order == 'auto' else self.comment_order
        reply_requests = 0
        for page_items in self._pages(result, 'commentThreads', part='snippet,replies', videoId=video_id, order=order):
            saw_ts = False
            all_before_start = True
            for item in page_items:
                snippet = _dict(item.get('snippet'))
                top = _dict(snippet.get('topLevelComment'))
                top_ts = iso_to_ts(_dict(top.get('snippet')).get('publishedAt')) or 0
                if top_ts > 0:
                    saw_ts = True
                    if not window.before_start(top_ts):
                        all_before_start = False
                yield top, None
                inline = _dict(item.get('replies')).get('comments')
                inline = inline if isinstance(inline, list) else []
                for reply in inline:
                    reply_dict = _dict(reply)
                    reply_ts = iso_to_ts(_dict(reply_dict.get('snippet')).get('publishedAt')) or 0
                    if reply_ts > 0:
                        saw_ts = True
                        if not window.before_start(reply_ts):
                            all_before_start = False
                    yield reply_dict, top.get('id')
                # Threads may embed just a few replies. comments.list starts at the first reply again.
                if (isinstance(top.get('id'), str) and _number(snippet.get('totalReplyCount')) > len(inline)
                        and reply_requests < self.max_reply_requests):
                    reply_requests += 1
                    try:
                        for reply_page in self._pages(result, 'comments', part='snippet', parentId=top['id']):
                            for reply in reply_page:
                                yield reply, top['id']
                    except ApiError as error:
                        if error.status != 404 and error.reason != 'commentNotFound':
                            raise
                        result.warnings.append('YouTube reply thread unavailable')
            if order == 'time' and window.start and saw_ts and all_before_start:
                return

    def _collect_video(self, video_id, result, window, seen, ids):
        count = 0
        try:
            for comment, parent in self._comments(video_id, result, window):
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
                    return True
                if count >= self.per_video:
                    break
        except ApiError as error:
            if error.reason not in ('commentsDisabled', 'videoNotFound') and error.status != 404:
                raise
            result.warnings.append('YouTube video or thread unavailable')
        return False

    def fetch(self, topic, window=TimeWindow(), *, related_topics=(), known_videos=(), search_videos=True):
        result = Collection()
        if not self.key or self.unavailable:
            result.warnings.append(self.unavailable or 'missing YOUTUBE_API_KEY')
            return result
        videos, seen, ids = set(), set(), set()
        discovered = []
        try:
            if not search_videos and known_videos:
                for video_id in known_videos:
                    if video_id in videos:
                        continue
                    videos.add(video_id)
                    discovered.append(video_id)
                    if self._collect_video(video_id, result, window, seen, ids) or len(videos) >= self.max_videos:
                        break
                result.video_ids = discovered
                return result

            queries = self._expand_queries(redact(topic, hide_user_paths=True),
                                           [redact(r, hide_user_paths=True) for r in related_topics or ()])
            for query in queries:
                if not query or len(result.comments) >= self.query_target:
                    break
                for video_id in self._videos(query, window, result):
                    if video_id in videos:
                        continue
                    videos.add(video_id)
                    discovered.append(video_id)
                    if self._collect_video(video_id, result, window, seen, ids):
                        result.video_ids = discovered
                        return result
                    if len(videos) >= self.max_videos:
                        result.video_ids = discovered
                        return result
        except ApiError as error:
            if self._is_quota_error(error):
                self.unavailable = 'YouTube quota exhausted'
                result.warnings.append(self.unavailable)
            elif error.reason == 'requestLimit':
                result.warnings.append('YouTube request limit reached')
            elif error.reason == 'invalidData':
                result.warnings.append('invalid YouTube response')
            else:
                result.warnings.append(f'YouTube request failed ({error})')
        result.video_ids = discovered
        return result
