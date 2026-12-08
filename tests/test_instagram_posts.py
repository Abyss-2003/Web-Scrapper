"""collectors/instagram/posts.py: post records from Instagram's JSON, merging, CSV rows (no browser)."""

import unittest

from collectors.instagram import posts as records

V1_NODE = {   # web API v1 shape (search results, /api/v1/ responses)
    'code': 'Df1-VeCPfcS', 'pk': '3712345678901234567_123', 'media_type': 2, 'product_type': 'clips',
    'user': {'username': 'newsdesk', 'full_name': 'News Desk', 'pk': 123, 'is_verified': True},
    'caption': {'text': 'NEET row #NEETPaperLeak #नीट with @ministry.'},
    'like_count': 1500, 'comment_count': 42, 'play_count': 90000, 'view_count': 0, 'video_duration': 31.456,
    'taken_at': 1795700000, 'location': {'name': 'Delhi', 'pk': 77},
    'image_versions2': {'candidates': [{'url': 'https://cdn/img.jpg'}]},
    'video_versions': [{'url': 'https://cdn/video.mp4'}],
}
GRAPHQL_NODE = {   # GraphQL shape (older web pages)
    'shortcode': 'CxGraphQL01', 'id': '999', '__typename': 'GraphSidecar',
    'owner': {'username': 'archive', 'id': '55'},
    'edge_media_to_caption': {'edges': [{'node': {'text': 'Old caption'}}]},
    'edge_liked_by': {'count': 7}, 'edge_media_to_comment': {'count': 3}, 'taken_at_timestamp': 1795600000,
    'edge_sidecar_to_children': {'edges': [{}, {}, {}]}, 'display_url': 'https://cdn/g.jpg',
}


class FromJsonTests(unittest.TestCase):
    def test_v1_node(self):
        post = records.post_from_node(V1_NODE, 'neet')
        self.assertEqual(post['shortcode'], 'Df1-VeCPfcS')
        self.assertEqual(post['post_id'], '3712345678901234567')
        self.assertEqual((post['media_type'], post['product_type']), ('Video/Reel', 'clips'))
        self.assertEqual((post['owner_username'], post['owner_full_name'], post['owner_id'], post['is_verified']),
                         ('newsdesk', 'News Desk', '123', True))
        self.assertEqual((post['likes'], post['comments'], post['video_play_count'], post['video_duration_sec']),
                         (1500, 42, 90000, 31.46))
        self.assertEqual((post['timestamp_unix'], post['date_utc']), (1795700000, '2026-11-26 13:33:20'))
        self.assertEqual((post['location_name'], post['location_id']), ('Delhi', '77'))
        self.assertEqual((post['display_url'], post['video_url']), ('https://cdn/img.jpg', 'https://cdn/video.mp4'))
        self.assertEqual(post['matched_keyword'], 'neet')
        self.assertEqual(post['post_url'], 'https://www.instagram.com/p/Df1-VeCPfcS/')

    def test_graphql_node(self):
        post = records.post_from_node(GRAPHQL_NODE)
        self.assertEqual((post['media_type'], post['carousel_slide_count']), ('Carousel', 3))
        self.assertEqual((post['owner_username'], post['owner_id']), ('archive', '55'))
        self.assertEqual((post['caption'], post['likes'], post['comments']), ('Old caption', 7, 3))
        self.assertEqual(post['timestamp_unix'], 1795600000)
        self.assertEqual(post['display_url'], 'https://cdn/g.jpg')

    def test_carousel_from_v1_slides_and_slide_image(self):
        post = records.post_from_node({'code': 'Carousel001', 'carousel_media': [
            {'image_versions2': {'candidates': [{'url': 'https://cdn/first.jpg'}]}}, {}]})
        self.assertEqual((post['media_type'], post['carousel_slide_count'], post['display_url']),
                         ('Carousel', 2, 'https://cdn/first.jpg'))
        counted = records.post_from_node({'code': 'Carousel002', 'media_type': 8, 'carousel_media_count': 5})
        self.assertEqual((counted['media_type'], counted['carousel_slide_count']), ('Carousel', 5))

    def test_media_type_is_inferred_and_unhashable_values_do_not_crash(self):
        self.assertEqual(records.post_from_node({'code': 'Clip0000001', 'product_type': 'clips'})['media_type'], 'Video/Reel')
        self.assertEqual(records.post_from_node({'code': 'Video000001', 'video_url': 'v.mp4'})['media_type'], 'Video/Reel')
        self.assertEqual(records.post_from_node({'code': 'Image000001', 'thumbnail_src': 'i.jpg'})['media_type'], 'Image')
        self.assertEqual(records.post_from_node({'code': 'Weird000001', 'media_type': {'odd': 1}})['media_type'], 'Unknown')
        self.assertEqual(records.post_from_node({'code': 'Weird000002', 'media_type': [2]})['media_type'], 'Unknown')

    def test_malformed_fields_fall_back_to_defaults(self):
        post = records.post_from_node({
            'code': 'Broken00001', 'edge_media_to_caption': {'edges': [{'node': None}]}, 'like_count': -1,
            'comment_count': True, 'play_count': 'many', 'video_duration': 'long', 'taken_at': 'yesterday',
            'user': 'not a dict', 'owner': None, 'location': 'Delhi', 'caption': None})
        self.assertEqual(post['caption'], '')
        self.assertEqual((post['likes'], post['comments'], post['video_play_count'], post['video_duration_sec']), (0, 0, 0, 0.0))
        self.assertEqual((post['timestamp_unix'], post['owner_username'], post['location_name']), (0, 'Unknown', ''))

    def test_string_like_count_falls_through_to_the_edge_count(self):
        post = records.post_from_node({'code': 'Counts00001', 'like_count': '5', 'edge_liked_by': {'count': 9}})
        self.assertEqual(post['likes'], 9)

    def test_timestamp_in_milliseconds_and_alt_text_date(self):
        self.assertEqual(records.post_from_node({'code': 'Millis00001', 'taken_at': 1795700000000})['timestamp_unix'], 1795700000)
        alt = records.post_from_node({'code': 'AltText0001', 'accessibility_caption': 'Photo by X on June 5, 2026. May be text.'})
        self.assertEqual((alt['timestamp_unix'], alt['date_utc']), (1780617600, '2026-06-05 00:00:00'))
        self.assertTrue(alt['caption'].startswith('Photo by X'))


class WalkTests(unittest.TestCase):
    def test_finds_nested_posts_in_document_order_once(self):
        payload = {'data': {'sections': [
            {'layout_content': {'medias': [{'media': {'code': 'FirstPost01', 'like_count': 1}},
                                           {'media': {'code': 'SecondPos02', 'taken_at': 1795700000}}]}},
            {'items': [{'code': 'short', 'media_type': 1}, {'code': 'ThirdPost03', 'caption': None},
                       {'code': 'NoMarkers04', 'title': 'x'}, {'code': 'bad code!!!', 'like_count': 1}]}]}}
        codes = [node.get('code') for node in records.iter_media_nodes(payload)]
        self.assertEqual(codes, ['FirstPost01', 'SecondPos02', 'ThirdPost03'])

    def test_deep_nesting_does_not_hit_the_recursion_limit(self):
        payload = node = {}
        for _ in range(5000):
            node['child'] = {}
            node = node['child']
        node.update(code='DeepPost001', like_count=3)
        self.assertEqual([found['code'] for found in records.iter_media_nodes(payload)], ['DeepPost001'])

    def test_grid_first_then_json_merged_by_shortcode(self):
        grid = [{'code': 'Df1-VeCPfcS', 'url': 'https://www.instagram.com/reel/Df1-VeCPfcS/',
                 'caption': 'Video by newsdesk on November 26, 2026.', 'img_url': 'https://cdn/thumb.jpg'},
                {'code': 'GridOnly001', 'url': 'https://www.instagram.com/p/GridOnly001/', 'caption': '', 'img_url': ''},
                {'code': '', 'url': 'x'}, 'not a dict', {'code': 'x/y'}]
        found = records.posts_from_payloads([{'items': [V1_NODE]}], grid, keyword='neet')
        self.assertEqual(list(found), ['Df1-VeCPfcS', 'GridOnly001'])
        merged = found['Df1-VeCPfcS']
        self.assertEqual(merged['caption'], V1_NODE['caption']['text'], 'the real caption replaces the alt text')
        self.assertEqual(merged['timestamp_unix'], 1795700000, 'the exact time replaces the alt-text date')
        self.assertEqual(merged['post_url'], 'https://www.instagram.com/reel/Df1-VeCPfcS/')
        self.assertEqual(merged['display_url'], 'https://cdn/thumb.jpg')
        self.assertEqual(merged['hashtags'], '#NEETPaperLeak, #नीट')
        self.assertEqual(merged['mentions'], '@ministry')


class MergeTests(unittest.TestCase):
    def base(self, **fields):
        post = records.empty_post('Merge000001', 'neet')
        post.update(fields)
        return post

    def test_image_never_replaces_video_or_carousel(self):
        post = self.base(media_type='Video/Reel')
        records.merge_post(post, self.base(media_type='Image'))
        self.assertEqual(post['media_type'], 'Video/Reel')
        records.merge_post(post, self.base(media_type='Carousel'))
        self.assertEqual(post['media_type'], 'Carousel')
        unknown = self.base()
        records.merge_post(unknown, self.base(media_type='Image'))
        self.assertEqual(unknown['media_type'], 'Image')

    def test_exact_time_replaces_a_date_but_not_the_other_way(self):
        post = self.base(timestamp_unix=1780617600, date_utc='2026-06-05 00:00:00')
        records.merge_post(post, self.base(timestamp_unix=1780650000, date_utc=''))
        self.assertEqual((post['timestamp_unix'], post['date_utc']), (1780650000, '2026-06-05 09:00:00'))
        records.merge_post(post, self.base(timestamp_unix=1780617600, date_utc='2026-06-05 00:00:00'))
        self.assertEqual(post['timestamp_unix'], 1780650000)

    def test_highest_counts_and_first_values_win(self):
        post = self.base(likes=10, comments=5, post_id='1', collected_at_utc='2026-11-27T10:00:00Z')
        records.merge_post(post, self.base(likes=8, comments=9, post_id='2', owner_full_name='Full Name',
                                           collected_at_utc='2026-11-27T11:00:00Z'))
        self.assertEqual((post['likes'], post['comments'], post['post_id'], post['owner_full_name']),
                         (10, 9, '1', 'Full Name'))
        self.assertEqual(post['collected_at_utc'], '2026-11-27T10:00:00Z')

    def test_caption_preference(self):
        post = self.base(caption='Photo by someone on June 5, 2026.')
        records.merge_post(post, self.base(caption='short'))
        self.assertEqual(post['caption'], 'short', 'a real caption replaces alt text')
        records.merge_post(post, self.base(caption='Video by someone else, much longer alt text'))
        self.assertEqual(post['caption'], 'short', 'alt text never replaces a real caption')
        records.merge_post(post, self.base(caption='a longer real caption #tag'))
        self.assertEqual((post['caption'], post['hashtags']), ('a longer real caption #tag', '#tag'))

    def test_keywords_are_collected_once_each(self):
        post = self.base(matched_keyword='neet | NEET leak')
        records.merge_post(post, self.base(matched_keyword='NEET leak | ReNEET'))
        self.assertEqual(post['matched_keyword'], 'neet | NEET leak | ReNEET')
        self.assertEqual(records.merge_keywords('', ' a |  | b '), 'a | b')

    def test_unknown_owner_never_replaces_a_known_one(self):
        post = self.base(owner_username='known')
        records.merge_post(post, self.base())
        self.assertEqual(post['owner_username'], 'known')


class PageTextTests(unittest.TestCase):
    def test_meta_description(self):
        parsed = records.parse_meta_description('1.2K likes, 34 comments - newsdesk on June 7, 2026: "Paper leak: what we know"')
        self.assertEqual(parsed, {'likes': 1200, 'comments': 34, 'owner_username': 'newsdesk',
                                  'caption': 'Paper leak: what we know', 'timestamp_unix': 1780790400,
                                  'date_utc': '2026-06-07 00:00:00'})
        single = records.parse_meta_description('1 like, 1 comment - a.b on Jan 2, 2026: plain caption')
        self.assertEqual((single['likes'], single['comments'], single['caption']), (1, 1, 'plain caption'))

    def test_meta_description_with_an_unreadable_date_keeps_the_counts(self):
        parsed = records.parse_meta_description('5 likes, 0 comments - x on someday: hi')
        self.assertEqual((parsed['likes'], parsed['timestamp_unix']), (5, 0))

    def test_meta_description_that_does_not_match(self):
        for text in ('', None, 'Instagram photos and videos', '12 likes'):
            self.assertIsNone(records.parse_meta_description(text))

    def test_alt_text_date(self):
        self.assertEqual(records.date_from_alt_text('Photo by A on March 3, 2026. May be an image'), (1772496000, '2026-03-03 00:00:00'))
        self.assertEqual(records.date_from_alt_text('Photo by A on Smarch 3, 2026.'), (0, ''))
        self.assertEqual(records.date_from_alt_text(None), (0, ''))


class HelperTests(unittest.TestCase):
    def test_shortcode_to_media_id(self):
        alphabet = records.SHORTCODE_ALPHABET
        self.assertEqual(records.shortcode_to_media_id('AAAAAAAAAAB'), '1')
        self.assertEqual(records.shortcode_to_media_id('AAAAAAAAABA'), '64')
        code = 'Df1-VeCPfcS'
        expected = 0
        for char in code:
            expected = expected * 64 + alphabet.index(char)
        self.assertEqual(records.shortcode_to_media_id(code), str(expected))
        for bad in ('', 'AAAAAAAAAAAA', 'bad code!', None):
            self.assertEqual(records.shortcode_to_media_id(bad), '')

    def test_media_id_prefers_the_post_id(self):
        self.assertEqual(records.media_id_of({'post_id': '123_456', 'shortcode': 'AAAAAAAAAAB'}), '123')
        self.assertEqual(records.media_id_of({'post_id': '', 'shortcode': 'AAAAAAAAAAB'}), '1')
        self.assertEqual(records.media_id_of({'post_id': '', 'shortcode': 'TooLongShortcode'}), '')

    def test_needs_details_and_zero_comments(self):
        complete = records.empty_post('Complete001')
        complete.update(timestamp_unix=1795700000, owner_username='x', likes=1)
        self.assertFalse(records.needs_details(complete))
        self.assertTrue(records.needs_details(records.empty_post('Empty000001')))
        self.assertTrue(records.shows_no_comments({'comments': 0, 'likes': 5}))
        self.assertFalse(records.shows_no_comments({'comments': 0, 'likes': 0}), 'counts that never loaded')
        self.assertFalse(records.shows_no_comments({'comments': '3', 'likes': 5}))

    def test_sort_by_engagement(self):
        posts = [{'likes': 1, 'comments': 9, 'video_play_count': 0}, {'likes': 5, 'comments': 0, 'video_play_count': 0},
                 {'likes': 5, 'comments': 1, 'video_play_count': 0}]
        self.assertEqual([(p['likes'], p['comments']) for p in records.sort_by_engagement(posts)], [(5, 1), (5, 0), (1, 9)])

    def test_csv_row_round_trip(self):
        post = records.post_from_node(V1_NODE, 'neet')
        post['caption'] = 'line one\nline two'
        post['collected_at_utc'] = '2026-11-27T12:00:00Z'
        row = records.post_to_row(post)
        self.assertEqual(row['caption'], 'line one line two')
        back = records.post_from_row({key: str(value) for key, value in row.items()})
        for key in ('shortcode', 'post_id', 'media_type', 'owner_username', 'is_verified', 'timestamp_unix', 'date_utc',
                    'likes', 'comments', 'video_play_count', 'video_duration_sec', 'location_name', 'collected_at_utc'):
            self.assertEqual(back[key], post[key], key)
        self.assertEqual(back['caption'], 'line one line two')

    def test_unknown_owner_is_written_empty_and_read_back_as_unknown(self):
        row = records.post_to_row(records.empty_post('Unknown0001'))
        self.assertEqual(row['owner_username'], '')
        self.assertEqual(records.post_from_row(row)['owner_username'], 'Unknown')

    def test_rows_from_the_original_scraper_are_read(self):
        row = {'shortcode': 'Df1znyCs5fS', 'date_utc': 'N/A', 'timestamp_unix': '0', 'likes': '1,2', 'is_verified': 'False',
               'carousel_slide_count': '0', 'video_duration_sec': 'nan', 'media_type': ''}
        post = records.post_from_row(row)
        self.assertEqual((post['date_utc'], post['timestamp_unix'], post['likes'], post['is_verified']), ('', 0, 0, False))
        self.assertEqual((post['carousel_slide_count'], post['video_duration_sec'], post['media_type']), (1, 0.0, 'Unknown'))
        self.assertIsNone(records.post_from_row({'shortcode': '  '}))


if __name__ == '__main__':
    unittest.main()
