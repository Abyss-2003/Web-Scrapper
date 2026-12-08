"""collectors/instagram/api.py: answer classification, retries, sign-in and block handling (fake page)."""

import unittest
from unittest import mock

from playwright.sync_api import Error as PlaywrightError

from collectors.instagram import api
from collectors.instagram.api import ApiClient, InstagramBlockedError, classify
from pipeline.diagnosis import Diagnoser, build_context
from tests.ig_fakes import FakeSession, TIMEOUT, failure, make_progress, page


class ClassifyTests(unittest.TestCase):
    def test_every_kind(self):
        cases = [
            (page([]), api.OK),
            ({'status': 200, 'data': {'comments': []}}, api.OK),                        # no status field means ok
            ({'status': 200, 'data': {'status': 'fail', 'message': 'challenge_required'}}, api.BLOCKED),
            (failure(400, 'checkpoint_required'), api.BLOCKED),
            ({'status': 400, 'data': {'checkpoint_url': '/challenge/'}}, api.BLOCKED),
            (failure(403, 'login_required'), api.LOGIN),
            ({'status': 200, 'data': {'status': 'fail', 'require_login': True}}, api.LOGIN),
            (failure(401), api.LOGIN),
            (failure(403), api.LOGIN),                                                  # bare 403: check the session
            (failure(429), api.RATE_LIMITED),
            (failure(400, 'Please wait a few minutes before you try again.'), api.RATE_LIMITED),
            (failure(403, 'Please wait a few minutes before you try again.'), api.RATE_LIMITED),
            ({'status': 400, 'data': {'status': 'fail', 'feedback_title': 'Try Again Later'}}, api.RATE_LIMITED),
            (failure(404, 'Media not found'), api.GONE),
            (failure(400, 'Invalid media_id'), api.GONE),
            (TIMEOUT, api.ERROR),
            ({'status': 500, 'data': None}, api.ERROR),
            ({'status': 200, 'data': None}, api.ERROR),                                 # a web page instead of JSON
            ({'status': 200, 'data': ['list']}, api.ERROR),
            ({}, api.ERROR),
        ]
        for answer, expected in cases:
            self.assertEqual(classify(answer)[0], expected, answer)

    def test_message_comes_from_the_answer_or_the_error(self):
        self.assertEqual(classify(failure(404, 'Media not found'))[1], 'Media not found')
        self.assertEqual(classify(TIMEOUT)[1], 'timed out after 30s')

    def test_urls(self):
        self.assertEqual(api.comments_url('42'), '/api/v1/media/42/comments/?can_support_threading=true&permalink_enabled=false')
        self.assertEqual(api.comments_url('42', 'min_id=abc'), api.comments_url('42') + '&min_id=abc')

    def test_block_message_is_recognised_by_the_pipeline(self):
        message = f'Collection stopped: {InstagramBlockedError("challenge_required")}'
        context = build_context(platform='instagram', error_lines=[message])
        diagnosis = Diagnoser().diagnose(context)
        self.assertEqual((diagnosis['rule_id'], diagnosis['action']), ('instagram_flagged', 'pause_platform'))


class GetManyTests(unittest.TestCase):
    def client(self):
        progress, *_ = make_progress()
        return ApiClient(page=object(), session=FakeSession(), progress=progress, log=progress.log)

    def test_a_broken_page_gives_error_answers(self):
        client = self.client()
        with mock.patch.object(api, 'fetch_json_many', side_effect=PlaywrightError('Execution context was destroyed')):
            answers = client.get_many(['/a', '/b'])
        self.assertEqual([classify(answer)[0] for answer in answers], [api.ERROR, api.ERROR])
        self.assertIn('Execution context was destroyed', answers[0]['error'])

    def test_a_closed_browser_raises(self):
        client = self.client()
        with mock.patch.object(api, 'fetch_json_many', side_effect=PlaywrightError('Target page, context or browser has been closed')):
            with self.assertRaises(PlaywrightError):
                client.get_many(['/a'])

    def test_sends_the_instagram_headers(self):
        client = self.client()
        with mock.patch.object(api, 'fetch_json_many', return_value=[page([])]) as fetch:
            client.get_many(['/a'])
        args = fetch.call_args.args
        self.assertEqual(args[2]['X-IG-App-ID'], api.IG_APP_ID)
        self.assertEqual(args[3:5], ('csrftoken', 'X-CSRFToken'))


if __name__ == '__main__':
    unittest.main()
