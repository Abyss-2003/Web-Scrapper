"""collectors/common/store.py (shared by Instagram and Reddit) and the helpers moved into common: folder names
and the saved-session browser context."""

from pathlib import Path
import tempfile
import unittest
from unittest import mock

from playwright.sync_api import Error as PlaywrightError

from collectors.common import csvio
from collectors.common.browser import close_quietly, is_storage_state_error, new_context_with_session
from collectors.common.store import DONE, UNAVAILABLE, RecordFile, RowBuffer, RowStore
from collectors.common.textutil import folder_name
from tests.ig_fakes import quiet_logger


def temp_dir():
    return Path(tempfile.mkdtemp(prefix='common_store_'))


class RowStoreTests(unittest.TestCase):
    def store(self, folder):
        return RowStore(folder / 'rows.csv', ['row_id', 'text'], ['text'], 'row_id', folder / 'state.json')

    def test_appends_each_id_once_across_runs(self):
        folder = temp_dir()
        store = self.store(folder)
        self.assertEqual(csvio.read_header(folder / 'rows.csv'), ['row_id', 'text', 'csv_escaped_fields'])
        self.assertEqual(store.save([{'row_id': 'a', 'text': '-x'}, {'row_id': ' a ', 'text': 'dupe'},
                                     {'row_id': '', 'text': 'no id'}, {'row_id': None}]), 1)
        self.assertEqual(store.save([]), 0)
        again = self.store(folder)
        self.assertEqual((again.seen_ids, again.total), ({'a'}, 1))
        self.assertEqual(again.save([{'row_id': 'a'}, {'row_id': 'b', 'text': 't'}]), 1)
        self.assertEqual([row['text'] for row in csvio.read_rows(folder / 'rows.csv')], ['-x', 't'])

    def test_a_locked_file_saves_nothing_and_says_so(self):
        store = self.store(temp_dir())
        with mock.patch.object(csvio, 'append_rows', return_value=False):
            self.assertIsNone(store.save([{'row_id': 'a'}]))
        self.assertEqual(store.total, 0, 'the row is offered again later')

    def test_item_state(self):
        folder = temp_dir()
        store = self.store(folder)
        store.mark_done('p1', captured=3)
        store.mark_unavailable('p2', 'private')
        again = self.store(folder)
        self.assertTrue(again.is_finished('p1') and again.is_finished('p2'))
        self.assertFalse(again.is_finished('p3'))
        self.assertEqual((again.details('p1')['status'], again.details('p1')['captured']), (DONE, 3))
        self.assertEqual(again.details('p2')['status'], UNAVAILABLE)
        self.assertEqual(again.details('p3'), {})
        details = again.details('p1')
        details['captured'] = 99
        self.assertEqual(again.details('p1')['captured'], 3, 'details() is a copy')


class RecordFileTests(unittest.TestCase):
    def test_load_save_order_and_unreadable_rows(self):
        folder = temp_dir()
        records = RecordFile(folder / 'posts.csv', ['key', 'n'], [], 'key',
                             from_row=lambda row: {'key': row['key'], 'n': int(row['n'] or 0)} if row.get('key') != 'bad' else None,
                             to_row=dict, order=lambda items: sorted(items, key=lambda r: -r['n']))
        self.assertEqual(records.load(), {}, 'a new folder')
        records.save({'a': {'key': 'a', 'n': 1}, 'b': {'key': 'b', 'n': 5}})
        self.assertEqual([row['key'] for row in csvio.read_rows(folder / 'posts.csv')], ['b', 'a'])
        csvio.append_rows(folder / 'posts.csv', ['key', 'n'], [{'key': 'bad', 'n': 1}, {'key': '', 'n': 2}, {'key': 'a', 'n': 7}])
        self.assertEqual(records.load(), {'b': {'key': 'b', 'n': 5}, 'a': {'key': 'a', 'n': 1}})
        records.save([{'key': 'c', 'n': 0}])
        self.assertEqual(list(records.load()), ['c'], 'a list of records works too')


class RowBufferTests(unittest.TestCase):
    def test_limit_dedupe_and_retry_after_a_failed_save(self):
        attempts = []
        buffer = RowBuffer('post', 2, lambda rows: attempts.append(list(rows)) or len(attempts) > 1, progress_every=2)
        self.assertTrue(buffer.add({'comment_id': 'a'}))
        self.assertFalse(buffer.add({'comment_id': 'a'}))
        self.assertFalse(buffer.add({'comment_id': ''}))
        self.assertFalse(buffer.page_done(), 'first page: no progress line yet')
        self.assertFalse(buffer.all_saved, 'the first save failed')
        self.assertTrue(buffer.add({'comment_id': 'b'}))
        self.assertTrue(buffer.full)
        self.assertFalse(buffer.add({'comment_id': 'c'}))
        self.assertTrue(buffer.page_done())
        self.assertEqual(attempts[-1], [{'comment_id': 'a'}, {'comment_id': 'b'}], 'unsaved rows are offered again')
        self.assertTrue(buffer.all_saved)

    def test_no_limit(self):
        buffer = RowBuffer('post', None, lambda rows: True)
        for n in range(500):
            buffer.add({'comment_id': str(n)})
        self.assertFalse(buffer.full)


class HelperTests(unittest.TestCase):
    def test_folder_names(self):
        self.assertEqual(folder_name('NEET paper leak'), 'NEET_paper_leak')
        self.assertEqual(folder_name('a<b>:c/d\\e|f?g*h "i". '), 'abcdefgh_i')
        self.assertEqual(folder_name('  ...  '), 'topic')
        self.assertEqual(folder_name(None, fallback='x'), 'x')
        self.assertEqual(folder_name('a' * 100), 'a' * 60)
        self.assertEqual(folder_name('ab ' + 'c' * 70), 'ab_' + 'c' * 57)
        self.assertEqual(folder_name('#नीट'), '#नीट')

    def test_saved_session_context(self):
        folder = temp_dir()
        log = quiet_logger('test.common.browser')
        browser = mock.Mock()
        new_context_with_session(browser, folder / 'none.json', log, 'Reddit', viewport={'w': 1})
        browser.new_context.assert_called_once_with(viewport={'w': 1})
        saved = folder / 'auth.json'
        saved.write_text('{}', encoding='utf-8')
        browser = mock.Mock()
        new_context_with_session(browser, saved, log, 'Reddit')
        browser.new_context.assert_called_once_with(storage_state=str(saved))
        browser = mock.Mock()
        browser.new_context.side_effect = [PlaywrightError(f'Error reading storage state from {saved}'), 'fresh']
        self.assertEqual(new_context_with_session(browser, saved, log, 'Reddit'), 'fresh')
        self.assertIn('saved Reddit session file could not be read', log.output.getvalue())
        browser = mock.Mock()
        browser.new_context.side_effect = PlaywrightError('Browser crashed')
        with self.assertRaises(PlaywrightError):
            new_context_with_session(browser, saved, log, 'Reddit')

    def test_storage_state_errors_and_quiet_close(self):
        self.assertTrue(is_storage_state_error(Exception('Error reading storage state from C:\\x\\auth.json'), 'C:\\x\\auth.json'))
        self.assertFalse(is_storage_state_error(Exception('Browser closed unexpectedly'), 'C:\\x\\auth.json'))
        browser = mock.Mock()
        browser.close.side_effect = PlaywrightError('Target closed')
        close_quietly(browser)
        browser.close.side_effect = None
        close_quietly(browser)
        self.assertEqual(browser.close.call_count, 2)


if __name__ == '__main__':
    unittest.main()
