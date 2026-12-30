"""YouTube fixtures exercise pagination, filtering, de-duplication, limits and partial collection."""

import unittest
from unittest.mock import Mock

from collectors.common.window import TimeWindow
from pipeline.analysis.http import ApiError
from pipeline.analysis.youtube import BASE_URL, YouTubeClient
from pipeline.util import utc_now_iso


def search(*ids):
    return {'items': [{'id': {'videoId': i}} for i in ids]}


def video(ident, title='Exam result', duration='PT5M', live='none', count='100'):
    return {'id': ident, 'contentDetails': {'duration': duration}, 'statistics': {'commentCount': count},
            'snippet': {'title': title, 'liveBroadcastContent': live}}


def comment(text, when=None):
    return {'id': 'c-' + str(text), 'snippet': {'textDisplay': text, 'publishedAt': when}}


def thread(text, *replies, total=None, when=None):
    return {'snippet': {'topLevelComment': comment(text, when),
                        'totalReplyCount': len(replies) if total is None else total},
            'replies': {'comments': [comment(reply) for reply in replies]}}


class YouTube(unittest.TestCase):
    def client(self, responses, **limits):
        self.request = Mock(side_effect=responses)
        env = {'YOUTUBE_API_KEY': 'test', **{'BHB_YOUTUBE_' + k: str(v) for k, v in limits.items()}}
        return YouTubeClient(env, request=self.request)

    @property
    def params(self):
        return [c.kwargs['params'] for c in self.request.call_args_list]

    def test_no_key_and_google_key_aliases(self):
        request = Mock()
        self.assertIn('missing YOUTUBE_API_KEY', YouTubeClient({}, request=request).fetch('news').warnings)
        request.assert_not_called()
        self.assertEqual(YouTubeClient({'GOOGLE_API_KEYS': ' , primary, other'}).key, 'primary')
        self.assertEqual(YouTubeClient({'GOOGLE_API_KEYS': 'first', 'GOOGLE_API_KEY': 'second'}).key, 'second')

    def test_unicode_query_preserves_combining_marks_empty_search_skips_metadata(self):
        client = self.client([{'items': [None, {}, {'id': 'malformed'}, {'id': {'videoId': []}}]}])
        result = client.fetch('the भारत, परीक्षा and उत्तर')
        self.assertEqual(result.comments, [])
        self.assertEqual(result.requests, 1)
        self.assertEqual(self.params[0]['q'], 'भारत परीक्षा उत्तर')
        self.assertEqual(self.params[0]['regionCode'], 'IN')
        self.assertNotIn('publishedAfter', self.params[0])
        self.assertNotIn('key', self.params[0])
        self.assertEqual(self.request.call_args.kwargs['headers'], {'X-Goog-Api-Key': 'test'})

    def test_duration_relevance_statistics_live_filter_and_search_order(self):
        videos = [video('a', duration='PT1H30M'), video('b', duration='PT90M1S'), video('c', live='live'),
                  video('d', live='upcoming'), video('e', title='unrelated'), video('f', count='bad'),
                  video('g', duration='P1D'), video('h', count=0), video('i', duration='PT0S'), video('j')]
        client = self.client([search('j', 'j', *[v['id'] for v in videos]), {'items': videos + [None, {}]},
                              {'items': [thread('top')]}, {'items': [thread('second')]}])
        self.assertEqual(client.fetch('Exam result').comments, ['top', 'second'])
        self.assertEqual(self.params[1]['id'], 'j,a,b,c,d,e,f,g,h,i')
        self.assertEqual([p['videoId'] for p in self.params[2:]], ['j', 'a'])

    def test_sparse_long_query_retries_condensed_and_skips_already_fetched_videos(self):
        client = self.client([search('a', 'b'), {'items': [video('a', 'Exam Hindi'), video('b', 'Exam हिंदी')]},
                              {'items': [thread('one')]}, search('b', 'c'),
                              {'items': [video('b'), video('c')]}, {'items': [thread('two')]}])
        self.assertEqual(client.fetch('Exam Result after Delhi Board review').comments, ['one', 'two'])
        self.assertEqual(self.params[3]['q'], 'Exam Result Delhi Board')
        self.assertEqual([p['videoId'] for p in self.params if 'videoId' in p], ['b', 'c'])

    def test_sufficient_results_skip_condensed_query(self):
        client = self.client([search('a'), {'items': [video('a')]},
                              {'items': [thread(str(i), f'reply {i}') for i in range(75)]}],
                             QUERY_TARGET=150)
        result = client.fetch('Exam Result Delhi Board update')
        self.assertEqual(len(result.comments), 150)
        self.assertEqual(result.requests, 3)

    def test_default_query_target_continues_past_150_comments(self):
        client = self.client([search('a'), {'items': [video('a')]},
                              {'items': [thread(str(i), f'reply {i}') for i in range(75)]},
                              search('b'), {'items': [video('b')]},
                              {'items': [thread('extra')]}])
        result = client.fetch('Exam Result Delhi Board update')
        self.assertEqual(len(result.comments), 151)
        self.assertEqual(self.params[3]['q'], 'Exam Result Delhi Board')

    def test_deleted_reply_thread_leaves_other_comments_and_first_version_of_edited_reply(self):
        edited = thread('edited')
        edited['snippet']['topLevelComment']['id'] = 'c-first'
        client = self.client([search('a'), {'items': [video('a')]},
                              {'items': [thread('one', 'first', total=4), edited, thread('next\ud800'), thread('last')]},
                              ApiError(404)])
        result = client.fetch('Exam')
        self.assertEqual(result.comments, ['one', 'first', 'next?', 'last'])
        self.assertIn('YouTube reply thread unavailable', result.warnings)

    def test_reply_quota_failure_preserves_top_level_comment(self):
        client = self.client([search('a'), {'items': [video('a')]},
                              {'items': [thread('one', total=1)]}, ApiError(403, reason='quotaExceeded')])
        result = client.fetch('Exam')
        self.assertEqual(result.comments, ['one'])
        self.assertIn('YouTube quota exhausted', result.warnings)

    def test_replies_second_page_dedup_and_bad_items(self):
        no_id = thread('fine')
        del no_id['snippet']['topLevelComment']['id']
        client = self.client([search('a'), {'items': [video('a')]},
                              {'items': [None, {}, thread('Hello', 'reply', total=3)], 'nextPageToken': 'threads2'},
                              {'items': [comment('reply'), comment('another')], 'nextPageToken': 'more'},
                              {'items': [comment('third')]},
                              {'items': [thread(' hELLO ', '  ', 'AnoTHer'), no_id, thread(None)]}])
        result = client.fetch('Exam result')
        self.assertEqual(result.comments, ['Hello', 'reply', 'another', 'third', 'fine'])
        self.assertFalse(result.warnings)
        self.assertEqual([call.args[1].removeprefix(BASE_URL) for call in self.request.call_args_list],
                         ['search', 'videos', 'commentThreads', 'comments', 'comments', 'commentThreads'])
        self.assertEqual(self.params[3]['parentId'], 'c-Hello')
        self.assertEqual(self.params[4]['pageToken'], 'more')
        self.assertEqual(self.params[5]['pageToken'], 'threads2')
        self.assertTrue(all(p['textFormat'] == 'plainText' for p in self.params[2:]))

    def test_window_applies_to_search_comments_and_replies_including_endpoints(self):
        start, end = 1700000000, 1700000200
        items = [thread('early', when=utc_now_iso(start - 1)), thread('late', when=utc_now_iso(end + 1)),
                 thread('inside', when=utc_now_iso(start)), thread('unknown')]
        items[0]['replies']['comments'] = [comment('reply', utc_now_iso(end)), comment('old', utc_now_iso(start - 1))]
        client = self.client([search('a'), {'items': [video('a')]}, {'items': items}])
        self.assertEqual(client.fetch('Exam', TimeWindow(start, end)).comments, ['reply', 'inside', 'unknown'])
        self.assertEqual(self.params[0]['publishedAfter'], utc_now_iso(start - 7 * 86400))
        self.assertEqual(self.params[0]['publishedBefore'], utc_now_iso(end + 1))

        exact = self.client([search('a'), {'items': [video('a')]}, {'items': items}], SEARCH_LOOKBACK_DAYS=0)
        exact.fetch('Exam', TimeWindow(start, end))
        self.assertEqual(self.params[0]['publishedAfter'], utc_now_iso(start))

    def test_caps_apply_within_replies_without_fetching_unused_pages(self):
        client = self.client([search('a', 'b', 'c'), {'items': [video('a'), video('b'), video('c')]},
                              {'items': [thread('1', '1', '2', 'excess', total=9)], 'nextPageToken': 'more'},
                              {'items': [thread('2', '3', '4')]}], MAX_COMMENTS_PER_VIDEO=2, MAX_COMMENTS=3)
        self.assertEqual(client.fetch('Exam').comments, ['1', '2', '3'])
        self.assertEqual(self.request.call_count, 4)

    def test_video_cap_prevents_extra_search(self):
        client = self.client([search('a', 'b'), {'items': [video('a'), video('b')]},
                              {'items': [thread('one')]}], MAX_VIDEOS=1)
        self.assertEqual(client.fetch('Exam Result Delhi Board update').comments, ['one'])
        self.assertEqual(self.params[0]['maxResults'], 1)
        self.assertEqual(self.params[1]['id'], 'a')

    def test_repeated_page_token_and_request_budget_bound_duplicate_pages(self):
        for limit, warning in ((5, 'repeated YouTube page token'), (3, 'YouTube request limit reached')):
            with self.subTest(limit=limit):
                page = {'items': [thread('one')], 'nextPageToken': 'cycle'}
                client = self.client([search('a'), {'items': [video('a')]}, page, page], MAX_REQUESTS=limit)
                result = client.fetch('Exam')
                self.assertEqual(result.comments, ['one'])
                self.assertIn(warning, result.warnings)
                self.assertLessEqual(result.requests, limit)

    def test_disabled_comments_skip_one_video_then_quota_stops_all_topics(self):
        client = self.client([search('a', 'b', 'c'), {'items': [video('a'), video('b'), video('c')]},
                              ApiError(403, reason='commentsDisabled'), {'items': [thread('one')]},
                              ApiError(403, reason='quotaExceeded')])
        result = client.fetch('Exam Result Delhi Board update')
        self.assertEqual(result.comments, ['one'])
        self.assertEqual(len(result.warnings), 2)
        self.assertIn('quota', result.warnings[-1])
        self.assertEqual(client.fetch('another').requests, 0)

    def test_invalid_metadata_and_partial_failure_are_reported(self):
        client = self.client([search('a'), {'items': 1}])
        self.assertIn('invalid YouTube response', client.fetch('Exam').warnings)
        client = self.client([search('a'), {'items': [video('a')]},
                              {'items': [thread('one')], 'nextPageToken': 'more'}, ApiError(503)])
        result = client.fetch('Exam')
        self.assertEqual(result.comments, ['one'])
        self.assertEqual(result.warnings, ['YouTube request failed (HTTP 503)'])

    def test_multi_key_rotation_recovers_from_quota_exhaustion(self):
        self.request = Mock(side_effect=[
            ApiError(403, reason='quotaExceeded'),
            search('a'),
            {'items': [video('a')]},
            {'items': [thread('recovered')]},
        ])
        client = YouTubeClient({'GOOGLE_API_KEYS': 'k1, k2'}, request=self.request)
        result = client.fetch('Exam')
        self.assertEqual(result.comments, ['recovered'])
        self.assertEqual(result.warnings, [])
        self.assertEqual(self.request.call_args_list[0].kwargs['headers']['X-Goog-Api-Key'], 'k1')
        self.assertEqual(self.request.call_args_list[1].kwargs['headers']['X-Goog-Api-Key'], 'k2')

    def test_videos_sorted_by_comment_count_and_reply_requests_capped(self):
        videos = [video('low', count='5'), video('high', count='5000')]
        threads = [thread('t1', 'inline1', total=5), thread('t2', 'inline2', total=5)]
        client = self.client([
            search('low', 'high'),
            {'items': videos},
            {'items': threads},
            {'items': [comment('expanded')]},
            {'items': [thread('from low')]},
        ], MAX_REPLY_REQUESTS_PER_VIDEO=1)
        result = client.fetch('Exam result')
        self.assertEqual([p['videoId'] for p in self.params[2:] if 'videoId' in p], ['high', 'low'])
        self.assertEqual(result.comments, ['t1', 'inline1', 'expanded', 't2', 'inline2', 'from low'])

    def test_time_order_stops_paging_once_comments_fall_before_window_start(self):
        start = 1700000000
        page1 = {'items': [thread('old1', when=utc_now_iso(start - 10)),
                           thread('old2', when=utc_now_iso(start - 20))],
                 'nextPageToken': 'page2'}
        client = self.client([search('a'), {'items': [video('a')]}, page1])
        result = client.fetch('Exam', TimeWindow(start, 0))
        self.assertEqual(result.comments, [])
        self.assertEqual(self.params[2]['order'], 'time')
        self.assertEqual(result.requests, 3)

    def test_ollama_query_expansion_filtering_caching_and_fallback(self):
        ollama_resp = {'message': {'content': '{"queries": ["Exam leak update", "completely unrelated", "परीक्षा लीक", "Exam result"]}'}}
        self.request = Mock(side_effect=[
            ollama_resp,
            search('a'), {'items': [video('a', title='Exam result')]}, {'items': [thread('first')]},
            search('b'), {'items': [video('b', title='Exam leak')]}, {'items': [thread('second')]},
            search('c'), {'items': [video('c', title='परीक्षा लीक')]}, {'items': [thread('third')]},
        ])
        client = YouTubeClient({
            'YOUTUBE_API_KEY': 'test',
            'OLLAMA_MODEL': 'qwen2.5:3b',
            'BHB_YOUTUBE_QUERY_VARIANTS': '4',
        }, request=self.request)
        result = client.fetch('Exam result')
        self.assertEqual(result.comments, ['first', 'second', 'third'])
        self.assertEqual(result.warnings, [])
        self.assertEqual(self.request.call_args_list[0].args[0], 'POST')
        self.assertIn('/api/chat', self.request.call_args_list[0].args[1])
        searched = [c.kwargs['params']['q'] for c in self.request.call_args_list if 'params' in c.kwargs and 'q' in c.kwargs['params']]
        self.assertEqual(searched, ['Exam result', 'Exam leak update', 'परीक्षा लीक'])
        # Cached on client across subsequent calls; fallback works when Ollama errors.
        self.request.side_effect = [ApiError(503), search(), search()]
        fallback = YouTubeClient({'YOUTUBE_API_KEY': 'test', 'OLLAMA_MODEL': 'qwen2.5:3b'}, request=self.request)
        fb_result = fallback.fetch('Exam result', related_topics=['Exam news'])
        self.assertEqual(fb_result.warnings, [])
        self.assertEqual(self.request.call_args_list[-1].kwargs['params']['q'], 'Exam news')

    def test_known_videos_skip_search_and_allow_50_max_videos(self):
        client = self.client([
            {'items': [thread('fresh')]},
        ], MAX_VIDEOS=50)
        self.assertEqual(client.max_videos, 50)
        result = client.fetch('Exam', known_videos=['v1'], search_videos=False)
        self.assertEqual(result.comments, ['fresh'])
        self.assertEqual(result.requests, 1)
        self.assertEqual(result.video_ids, ['v1'])
