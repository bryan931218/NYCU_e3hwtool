"""Own-account file library. Browser input cannot select another account or fetch URL."""

import re
from urllib.parse import quote, urlsplit

import requests
from flask import Response, render_template, request, url_for

from ..services.course_announcements import AnnouncementSessionExpired
from ..services.file_preview import preview_item, with_preview
from ..services.office_preview import office_pdf
from ..services.line_documents import FileUnavailable, fetch_course_document
from .line_reading import attachment


def register_course_file_routes(app, storage, current_user, login_required, service, record_activity):
    def response(body, status=200):
        return body, status, {'Cache-Control': 'no-store'}

    @app.get('/courses/files')
    @login_required
    def course_files_page():
        user = current_user()
        result = service.navigation_catalog(user['username'])
        selected = request.args.get('semester')
        if selected not in {semester['key'] for semester in result.get('available_semesters', [])}:
            selected = (result.get('selected_semesters') or [''])[0]
        course = request.args.get('course', '')
        if not re.fullmatch(r'[1-9][0-9]{0,9}', course):
            course = ''
        return render_template('assignments/pages/course_files.html', user=user,
            semesters=result.get('available_semesters') or [], selected_semester=selected,
            files_config={'dataUrl': url_for('course_files_data'), 'refreshUrl': url_for('course_files_refresh'),
                          'course': course, 'query': request.args.get('q', '')[:120], 'guest': bool(user.get('is_guest'))})

    @app.get('/api/course-files')
    @login_required
    def course_files_data():
        user = current_user()
        if user.get('is_guest'):
            return response({'ok': False, 'error': '訪客模式無法讀取 E3 附件。'}, 403)
        try:
            library = service.library(user['username'], request.args.get('semester'))
            library['items'] = [with_preview(user, service.base_url, item) for item in library['items']]
            return response(library)
        except ValueError as error:
            return response({'ok': False, 'error': str(error)}, 400)

    @app.post('/courses/files/viewer')
    @login_required
    def attachment_window():
        ticket = request.form.get('ticket', '')
        if current_user().get('is_guest') or not 1 <= len(ticket) <= 4096:
            return response({'error': '無法開啟附件'}, 403)
        return render_template('assignments/pages/attachment_window.html', ticket=ticket), 200, {'Cache-Control': 'no-store'}

    @app.post('/api/course-files/preview')
    @login_required
    def course_file_preview():
        user = current_user()
        payload = request.get_json(silent=True)
        if user.get('is_guest') or request.args or not isinstance(payload, dict) or set(payload) != {'ticket'}:
            return response({'error': '無法存取附件。'}, 403)
        item = preview_item(user, service.base_url, payload['ticket'])
        if not item:
            return response({'error': '附件連結已失效，請重新整理頁面。'}, 403)
        if not storage.consume_security_limit(f"file-preview:{user['username']}", 60, 300):
            return response({'error': '開啟次數過多，請稍後再試。'}, 429)
        if not any(int(c['id']) == item['course_id'] for c in service.navigation_catalog(user['username']).get('courses', [])):
            return response({'error': '這門課已不在你的課程清單。'}, 403)
        if not (user.get('moodle_session') or user.get('moodle_token')):
            return response({'error': '請重新登入後再開啟附件。'}, 409)
        direct = item['url'] if urlsplit(item['url']).path.startswith('/pluginfile.php/') else None
        try:
            name, body = fetch_course_document(service, user, item, verified_direct=direct)
        except AnnouncementSessionExpired:
            return response({'error': 'E3 登入已失效，請重新登入。'}, 409)
        except FileUnavailable as exc:
            return response({'error': str(exc) or '檔案已移除或目前無法讀取。'}, 422)
        except (ValueError, KeyError, TimeoutError, requests.RequestException):
            return response({'error': '暫時無法讀取 E3 檔案，請稍後重試。'}, 502)
        # The viewer consumes the PDF prefix only. Downloads always use the untouched suffix.
        pdf = office_pdf(name, body)
        if pdf:
            result = Response([pdf, body], content_type='application/octet-stream',
                              headers={'X-Preview-Format': 'pdf', 'X-Preview-Bytes': str(len(pdf))})
        else:
            result = attachment(name, body)
        result.headers['X-File-Name'] = quote(name, safe='')
        result.headers['Content-Disposition'] = 'attachment'
        result.headers['Content-Security-Policy'] = "default-src 'none'; sandbox"
        return result

    @app.post('/api/course-files/refresh')
    @login_required
    def course_files_refresh():
        user = current_user()
        if user.get('is_guest'):
            return response({'ok': False, 'error': '訪客模式無法更新 E3 附件。'}, 403)
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or not isinstance(payload.get('semester'), str):
            return response({'ok': False, 'error': '請選擇學期。'}, 400)
        try:
            semester, courses, _ = service.scope(user['username'], payload['semester'])
        except ValueError:
            return response({'ok': False, 'error': '找不到該學期課程，請先更新作業。'}, 400)
        if not storage.consume_security_limit(f"course-files:{user['username']}", 12, 600):
            return response({'ok': False, 'error': '更新過於頻繁，請稍後再試。'}, 429)
        status = service.start(app, user, semester, courses, service.messages(user['username'], semester, courses))
        if status in {'busy', 'session_expired'}:
            return response({'ok': False, 'error': '整理人數較多，請稍後再試。' if status == 'busy' else 'E3 登入已失效，請重新登入。'}, 429 if status == 'busy' else 409)
        if status == 'running':
            try:
                record_activity('course_files_refresh', status='success', metadata={'username': user['username'], 'site': 'assignments'})
            except Exception:
                app.logger.warning('Course attachment activity unavailable')
        return response({'ok': True, 'status': status}, 202 if status == 'running' else 200)
