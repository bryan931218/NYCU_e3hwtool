import os
import tempfile
import unittest
from unittest.mock import Mock, patch

from e3_tracker.assignments.domain.course_exams import course_exam_schedule
from e3_tracker.platform.application import create_app
from tests.security_helpers import csrf_client


BASE = 'https://e3p.nycu.edu.tw'
COURSE = {'id': 42, 'title': '【115上】123456 資料結構', 'semester_key': '115-1'}


def source(key, title, lines, version=0):
    return {
        'key': key, 'title': title, 'lines': lines, 'text': ' '.join([title, *lines]),
        'kind': 'announcements' if version else 'syllabus', 'url': BASE,
        'version': version, 'published': version,
    }


class CourseExamTests(unittest.TestCase):
    def test_course_exams_use_updated_date_and_separate_uncertain_notices(self):
        entries, review = course_exam_schedule([
            source('outline', '官方課綱', ['12/19 期末考', '期中考：2026-10-30 09:00']),
            source('change', '期末考改期公告', ['期末考原訂 12/19 改至 12/23 下午 ２：００'], 100),
            source('quiz1', '小考通知', ['小考將於 12/18 13:00'], 120),
            source('quiz2', '小考通知', ['小考時間：12/21 15:00'], 130),
            source('tentative', '補考公告', ['補考日期暫定 12/25'], 140),
            source('grades', '小考成績', ['小考成績於 12/29 公告'], 150),
        ], '115-1')
        self.assertEqual([row['date'] for row in entries], [
            '2026-10-30T09:00:00+08:00', '2026-12-18T13:00:00+08:00',
            '2026-12-21T15:00:00+08:00', '2026-12-23T14:00:00+08:00',
        ])
        self.assertEqual(entries[-1]['origin']['title'], '期末考改期公告')
        self.assertEqual([row['title'] for row in review], ['補考'])

    def test_time_only_change_and_cancel_have_explicit_source_evidence(self):
        entries, _ = course_exam_schedule([
            source('outline', '官方課綱', ['期末考 12 月 18 日 09:00', '期中考 11 月 26 日 14:10']),
            source('cancel', '期中考取消通知', ['期中考取消。'], 100),
            source('change', '期末考時間調整', ['期末考時間改為 14:30'], 110),
            source('unchanged', '期末考公告', ['期末考不會取消。'], 120),
        ], '115-1')
        self.assertEqual(entries[0]['date'], '2026-12-18T14:30:00+08:00')
        self.assertTrue(entries[1]['cancelled'])

    def test_clicked_course_reads_only_its_announcements_with_overview_disabled(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
            'E3_CACHE_DIR': folder, 'E3_DATABASE_URL': '', 'DATABASE_URL': '',
            'E3_ENV': 'development', 'E3_CANONICAL_HOST': '', 'E3_SESSION_COOKIE_SECURE': '0',
            'RAILWAY_ENVIRONMENT_ID': '', 'RAILWAY_ENVIRONMENT_NAME': '', 'E3_NOTIFICATIONS_WORKER': '0',
            'E3_YOUTUBE_AUTO_SYNC_ENABLED': '0', 'E3_SESSION_PROFILE_WORKER': '0',
            'E3_COURSE_OVERVIEW_ENABLED': '0', 'E3_BASE_URL': BASE,
        }):
            app = create_app()
            files = app.extensions['e3_course_files']
            storage = app.extensions['e3_storage']
            try:
                storage.save_user_profile('exam-user', 'Exam Student', 'Exam')
                storage.save_web_session('exam-reader', 'exam-user', moodle_session='c' * 32)
                files.storage.save_catalog('exam-user', [COURSE, {**COURSE, 'id': 43}])
                client = csrf_client(app)
                with client.session_transaction() as session:
                    session['session_token'] = 'exam-reader'
                anonymous = csrf_client(app)
                self.assertEqual(anonymous.post('/courses/42/exams', data={'semester': '115-1'}).status_code, 302)
                self.assertEqual(client.post('/courses/99/exams', data={'semester': '115-1'}).status_code, 404)
                self.assertEqual(client.post('/courses/42/exams', data={'semester': '114-2'}).status_code, 404)
                raw_client = app.test_client()
                with raw_client.session_transaction() as session:
                    session['session_token'] = 'exam-reader'
                self.assertEqual(raw_client.post('/courses/42/exams', data={'semester': '115-1'}).status_code, 400)

                moodle = Mock(base_url=BASE)
                path = '/mod/forum/discuss.php?d=7'
                moodle.get.side_effect = [
                    '<a href="/mod/forum/view.php?id=3">公告</a>',
                    '<table><tr class="discussion"><td class="topic"><a href="discuss.php?d=7">期末考時間</a></td></tr></table>',
                    '<div class="forumpost firstpost"><header><time data-timestamp="1794000000"></time></header>'
                    '<div class="post-content-container"><p>期末考 12 月 23 日 09:30</p></div></div>',
                ]
                with (
                    patch('e3_tracker.assignments.services.course_exams.news_client', return_value=moodle) as connect,
                    patch('e3_tracker.assignments.services.course_exams.outline_sources', return_value=([], False)),
                ):
                    response = client.post('/courses/42/exams', data={'semester': '115-1'})
                self.assertEqual(response.status_code, 200)
                self.assertIn('no-store', response.headers['Cache-Control'])
                page = response.get_data(as_text=True)
                self.assertIn('資料結構', page)
                self.assertIn('2026-12-23T09:30:00+08:00', page)
                self.assertIn(BASE + path, page)
                self.assertEqual(moodle.get.call_args_list[0].args, (BASE + '/course/view.php?id=42',))
                self.assertEqual([course['id'] for course in connect.call_args.kwargs['courses']], [42])
                moodle.close.assert_called_once()
            finally:
                storage._engine.dispose()
