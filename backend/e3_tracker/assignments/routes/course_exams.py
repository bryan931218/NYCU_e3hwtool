"""Show a one-off exam schedule for an enrolled course."""

from flask import abort, render_template, request

from e3_tracker.assignments.domain.course_files import course_display_name
from e3_tracker.assignments.services.course_exams import organize_course_exams


def register_course_exam_route(app, current_user, login_required, files):
    @app.post('/courses/<int:course_id>/exams')
    @login_required
    def course_exam_schedule(course_id):
        user = current_user()
        if user.get('is_guest'):
            abort(403)
        semester = request.form.get('semester', '')
        if not semester or len(semester) > 16 or not 0 < course_id <= 9999999999:
            abort(404)
        try:
            semester, courses, _ = files.scope(user['username'], semester, max_courses=None)
        except ValueError:
            abort(404)
        course = next((row for row in courses if int(row['id']) == course_id), None)
        if course is None:
            abort(404)

        def render(*, schedule=None, error='', status=200):
            return render_template(
                'assignments/pages/course_exams.html',
                course_name=course_display_name(course['title']),
                course_id=course_id, semester=semester,
                e3_course_url=f'{files.base_url}/course/view.php?id={course_id}',
                schedule=schedule, error=error,
            ), status

        if not files.slots.acquire(blocking=False):
            return render(error='目前正在讀取其他課程，請稍後再試。', status=429)
        try:
            if not files.storage.owner.consume_security_limit(f"course-exams:{user['username']}", 8, 300):
                return render(error='短時間內整理次數過多，請稍後再試。', status=429)
            schedule = organize_course_exams(files.news, user, course)
        finally:
            files.slots.release()
        return render(schedule=schedule)
