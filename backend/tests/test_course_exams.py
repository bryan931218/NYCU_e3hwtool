import os
import tempfile
import unittest
from unittest.mock import Mock, patch

from e3_tracker.assignments.domain.course_exams import course_exam_schedule
from e3_tracker.assignments.services.course_exams import _quiz_sources, organize_course_exams
from e3_tracker.assignments.services.course_insights import CourseAIError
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
    def test_ai_extracts_two_exams_on_one_line_with_independent_evidence(self):
        material = source('outline', '課程綱要', [
            '期中考 2026-10-21 13:20、期末考 2026-12-23 10:10。',
            '期中考考卷查閱 2026-10-28 15:30。',
        ])
        self.assertEqual(course_exam_schedule([material], '115-1')[0], [])
        proposals = [
            {'source': '0', 'title': '期中考', 'kind': 'midterm', 'quote': '期中考 2026-10-21 13:20', 'date_phrase': '2026-10-21 13:20'},
            {'source': '0', 'title': '期末考', 'kind': 'final', 'quote': '期末考 2026-12-23 10:10', 'date_phrase': '2026-12-23 10:10'},
            {'source': '0', 'title': '期中考', 'kind': 'midterm', 'quote': '期中考考卷查閱 2026-10-28 15:30', 'date_phrase': '2026-10-28 15:30'},
            {'source': '0', 'title': '補考', 'kind': 'exam', 'quote': '補考 2026-12-30 09:00', 'date_phrase': '2026-12-30 09:00'},
        ]
        entries, _ = course_exam_schedule([material], '115-1', suggestions=proposals)
        self.assertEqual([(row['id'], row['date']) for row in entries], [
            ('midterm', '2026-10-21T13:20:00+08:00'), ('final', '2026-12-23T10:10:00+08:00'),
        ])

    def test_ai_outage_preserves_verified_schedule(self):
        ai = Mock()
        ai.suggest.side_effect = CourseAIError('quota')
        sources = [source('notice', '期末考公告', ['期末考 2026-12-23 09:30'], 100)]
        result = organize_course_exams(sources, {'username': 'student'}, COURSE,
                                      partial=False, expired=False, ai=ai)
        self.assertEqual(result['ai_status'], 'unavailable')
        self.assertEqual(result['entries'][0]['date'], '2026-12-23T09:30:00+08:00')

    def test_numbered_midterms_keep_each_announced_start_time(self):
        entries, review = course_exam_schedule([
            source('first', 'Midterm Exam (1) Announcement', [
                'Our first midterm exam will be held on October 14 (Tuesday), from 1:20 PM to 3:10 PM during class time.',
            ], 100),
            source('second', 'Midterm Exam (2) Announcement', [
                'Our second midterm exam will be held on Tuesday, November 18, from 1:20 PM to 3:10 PM during class time.',
                'Focus your preparation on the core skills below.', 'Practice these ideas at a conceptual level.',
            ], 110),
        ], '114-1')
        self.assertEqual([(row['id'], row['date']) for row in entries], [
            ('midterm:1', '2025-10-14T13:20:00+08:00'), ('midterm:2', '2025-11-18T13:20:00+08:00'),
        ])
        self.assertEqual([row['ends_at'] for row in entries], ['2025-10-14T15:10:00+08:00', '2025-11-18T15:10:00+08:00'])
        self.assertEqual(review, [])

    def test_exam_published_as_a_moodle_quiz(self):
        client = Mock(base_url=BASE)
        client.course_quiz_activities.return_value = [{'id': 7, 'name': '期中考', 'dates': [
            {'dataid': 'timeopen', 'timestamp': 1764041700}, {'dataid': 'timeclose', 'timestamp': 1764045000},
        ]}]
        entries, _ = course_exam_schedule(list(_quiz_sources(client, 42)), '114-1')
        self.assertEqual(entries[0]['date'], '2025-11-25T11:35:00+08:00')
        self.assertEqual(entries[0]['ends_at'], '2025-11-25T12:30:00+08:00')
        self.assertEqual(entries[0]['origin']['url'], BASE + '/mod/quiz/view.php?id=7')

    def test_past_exam_review_never_uses_paper_review_time_as_exam_time(self):
        entries, review = course_exam_schedule([
            source('results', '第二次小考成績公告', ['第二次小考已經批改完成。'], 100),
            source('review', '期中考考卷查閱', ['明天發期中考卷，下午 2:00 可查閱。'], 110),
            source('final', '期末考公告', ['時間：Dec 17nd 10:10AM ~ 12:00NN (同課堂時間)'], 120),
        ], '114-1')
        self.assertEqual([row['date'] for row in entries], ['2025-12-17T10:10:00+08:00'])
        self.assertEqual(entries[0]['ends_at'], '2025-12-17T12:00:00+08:00')
        self.assertEqual([row['title'] for row in review], ['第二次小考', '期中考'])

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
            'E3_COURSE_OVERVIEW_ENABLED': '0', 'E3_BASE_URL': BASE, 'E3_GEMINI_TRANSLATION_KEY': '',
        }):
            app = create_app()
            files = app.extensions['e3_course_files']
            storage = app.extensions['e3_storage']
            try:
                storage.save_user_profile('exam-user', 'Exam Student', 'Exam')
                storage.save_web_session('exam-reader', 'exam-user', moodle_session='c' * 32)
                courses = [{**COURSE, 'assignments': []}, {**COURSE, 'id': 43, 'assignments': []}]
                files.storage.save_catalog('exam-user', courses)
                storage.save_user_cache('exam-user', {'ts': 1, 'result': {'courses': courses, 'all_assignments': []}})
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

                self.assertIn('/settings/course-exam-ai', page)
                settings = '/settings/course-exam-ai'
                self.assertEqual(client.get(settings).status_code, 200)
                selection = {'action': 'connect', 'api_key': 'synthetic-gemini-exam-key'}
                self.assertEqual(client.post(settings, data=selection).status_code, 400)
                self.assertEqual(client.post(settings, data={**selection, 'consent': 'yes'}).status_code, 303)
                material = {**source('file', '考試安排', ['期中考 2026-10-21 13:20、期末考 2026-12-23 10:10。']),
                            'kind': 'file', 'url': BASE + '/pluginfile.php/42/mod_resource/content/1/plan.pdf'}
                with (
                    patch('e3_tracker.assignments.routes.course_exams.collect_exam_sources', return_value=([material], False, False)) as read,
                    patch('e3_tracker.assignments.services.course_exams.gemini', return_value={'events': [
                        {'source': '0', 'title': '期中考', 'kind': 'midterm', 'quote': '期中考 2026-10-21 13:20', 'date_phrase': '2026-10-21 13:20'},
                    ]}) as model,
                ):
                    dashboard = client.get('/').get_data(as_text=True)
                    self.assertIn('AI 整理考試日程', dashboard)
                    response = client.post('/courses/42/exams', data={'semester': '115-1', 'assist': '1'})
                    self.assertEqual(response.status_code, 200)
                    page = response.get_data(as_text=True)
                    self.assertIn('Gemini 協助', page)
                    self.assertIn('2026-10-21T13:20:00+08:00', page)
                    self.assertIn(material['url'], page)
                    self.assertIs(read.call_args.kwargs['mail'], files.message_services['mail'])
                    self.assertEqual(model.call_args.args[0], 'synthetic-gemini-exam-key')
                    self.assertNotIn('url', model.call_args.args[2]['sources'][0])
                    self.assertNotIn('username', repr(model.call_args.args[2]))
            finally:
                storage._engine.dispose()
