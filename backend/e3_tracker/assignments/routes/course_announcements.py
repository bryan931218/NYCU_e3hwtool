"""Private course announcements; never accept an account or remote URL from the browser."""

import time
import re

from flask import render_template, request, url_for
from ..services.file_preview import message_previews

from e3_tracker.assignments.services.collector import normalize_semester_selection
from e3_tracker.assignments.services.course_announcements import AnnouncementSessionExpired
from e3_tracker.assignments.services.course_insights import CourseAIError


MESSAGE_KEY = re.compile(r'[1-9][0-9]{0,9}:[1-9][0-9]{0,9}')


def register_course_message_entry(app, login_required, current_user, catalog, sources, show_unread_counts):
    def scope(user, requested):
        result = catalog(user['username'])
        semester = requested or (result.get('selected_semesters') or [''])[0]
        courses = {int(course['id']) for course in result.get('courses', []) if course.get('semester_key') == semester}
        return semester, courses

    @app.get('/courses/messages')
    @login_required
    def course_messages_page():
        endpoint = 'course_mail_page' if request.args.get('tab') == 'mail' else 'course_announcements_page'
        return app.view_functions[endpoint]()

    @app.get('/api/course-messages/unread')
    @login_required
    def course_messages_unread():
        user = current_user()
        if user.get('is_guest'):
            return {'ok': False, 'error': '訪客模式無法讀取課程訊息。'}, 403
        semester, courses = scope(user, request.args.get('semester'))
        items = {kind: [item for item in source.storage.load_course_announcements(user['username'], semester)['items']
                       if item['course_id'] in courses] if courses else [] for kind, source in sources.items()}
        counts = {kind: sum(not item.get('read_at') for item in entries) for kind, entries in items.items()}
        unseen = {kind: sum(not item.get('seen_at', item.get('read_at', 0)) for item in entries) for kind, entries in items.items()}
        extra = {'show_unread_counts': show_unread_counts(user['username'])}
        if request.args.get('preview') == 'hub':
            # Bounded summaries for the course cards, with no bodies, attachments or read side effects.
            grouped = {}
            for kind, entries in items.items():
                for item in sorted(entries, key=lambda row: row.get('updated_ts') or 0, reverse=True):
                    course = grouped.setdefault(item['course_id'], {})
                    summary = course.setdefault(kind, {'unread': 0, 'items': []})
                    summary['unread'] += int(not item.get('read_at'))
                    if len(summary['items']) < 3:
                        summary['items'].append({k: item.get(k) for k in ('key', 'title', 'author', 'updated_ts', 'read_at')})
            extra['by_course'] = grouped
        elif request.args.get('preview') == '1':
            fields = ('key', 'course_title', 'title', 'updated_ts', 'read_at')
            extra['preview'] = {
                kind: [{key: item.get(key) for key in fields} for item in
                       sorted(entries, key=lambda row: row.get('updated_ts') or 0, reverse=True)[:4]]
                for kind, entries in items.items()
            }
        return {'ok': True, 'semester': semester, **counts, **extra, 'total': sum(counts.values()),
                'unseen': {**unseen, 'total': sum(unseen.values())}}, 200, {'Cache-Control': 'no-store'}

    @app.post('/api/course-messages/seen')
    @login_required
    def course_messages_seen():
        user = current_user()
        if user.get('is_guest'):
            return {'ok': False, 'error': '訪客模式無法讀取課程訊息。'}, 403
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or not isinstance(payload.get('semester'), str) or len(payload['semester']) > 16:
            return {'ok': False, 'error': '請選擇學期。'}, 400
        semester, courses = scope(user, payload['semester'])
        if not courses:
            return {'ok': False, 'error': '找不到該學期課程。'}, 400
        kind = payload.get('kind')
        if kind is not None and (not isinstance(kind, str) or kind not in sources):
            return {'ok': False, 'error': '請選擇訊息類型。'}, 400
        # Legacy clients presented a combined badge.
        for source in ([sources[kind]] if kind else sources.values()):
            source.storage.acknowledge_course_messages(user['username'], semester, courses)
        return {'ok': True}, 200, {'Cache-Control': 'no-store'}


def register_course_announcement_routes(app, storage, current_user, login_required, course_catalog, service,
                                        record_activity, *, translation, kind='announcements'):
    is_mail = kind == 'mail'
    noun = '信件' if is_mail else '公告'
    prefix = 'course_mail' if is_mail else 'course_announcements'
    item_endpoint = 'course_mail_item' if is_mail else 'course_announcement_item'
    translate_endpoint = f'{prefix}_translate'
    api_path = '/api/course-mail' if is_mail else '/api/course-announcements'
    cache_storage = service.storage
    def catalog(user):
        return course_catalog(user['username'])

    def selected_courses(user, requested):
        if requested is not None and (not isinstance(requested, str) or len(requested) > 16):
            return None, []
        result = catalog(user)
        semesters = normalize_semester_selection([requested]) if requested else result.get('selected_semesters') or []
        semester = semesters[0] if semesters else ''
        courses = [course for course in result.get('courses', []) if course.get('semester_key') == semester]
        if not semester or not courses or len(courses) > 30:
            return None, []
        return semester, courses

    def resolve_message(user, payload):
        semester, courses = selected_courses(user, payload.get('semester'))
        if not semester:
            return None, None
        valid_ids = {int(course['id']) for course in courses}
        item = next((item for item in cache_storage.load_course_announcements(user['username'], semester)['items']
                     if item['key'] == payload['key'] and item['course_id'] in valid_ids), None)
        return semester, item

    @app.get('/courses/mail' if is_mail else '/courses/announcements', endpoint=f'{prefix}_page')
    @login_required
    def course_announcements_page():
        user = current_user()
        result = catalog(user)
        semesters = result.get('available_semesters') or []
        selected = request.args.get('semester')
        if selected not in {semester['key'] for semester in semesters}:
            selected = (result.get('selected_semesters') or [''])[0]
        item_key = request.args.get('item', '')
        if not MESSAGE_KEY.fullmatch(item_key):
            item_key = ''
        return render_template('assignments/pages/course_announcements.html', user=user, message_noun=noun, message_kind=kind,
            semesters=semesters, selected_semester=selected,
            announcement_config={'dataUrl': url_for(f'{prefix}_data'), 'unreadUrl': url_for('course_messages_unread'), 'seenUrl': url_for('course_messages_seen'), 'refreshUrl': url_for(f'{prefix}_refresh'),
                'itemUrl': url_for(item_endpoint),
                'translateUrl': url_for(translate_endpoint) if not user.get('is_guest') and translation.available() else '',
                'kind': kind, 'noun': noun, 'itemKey': item_key, 'autoOpen': not is_mail, 'guest': bool(user.get('is_guest'))})

    @app.get(api_path, endpoint=f'{prefix}_data')
    @login_required
    def course_announcements_data():
        user = current_user()
        if user.get('is_guest'):
            return {'ok': False, 'error': f'訪客模式無法連線至 E3 {noun}。'}, 403
        semester, courses = selected_courses(user, request.args.get('semester'))
        if not semester:
            return {'ok': False, 'error': '請先更新作業以取得課程。'}, 400
        cache = cache_storage.load_course_announcements(user['username'], semester)
        valid_ids = {int(course['id']) for course in courses}
        # Fetch the formatting tree only for opened messages, not the whole semester.
        items = [{k: v for k, v in item.items() if k != 'rich_content'}
                 for item in cache['items'] if item['course_id'] in valid_ids]
        running = cache['status'] == 'running' and time.time() - cache['attempt'] < 90
        return {'ok': True, 'semester': semester, 'courses': [{'id': course['id'], 'title': course['title']} for course in courses],
            'items': [message_previews(user, service.base_url, i) for i in items], 'fetched_at': cache['fetched_at'], 'running': running,
            'error': cache['error'] or ('更新逾時，請重試。' if cache['status'] == 'running' and not running else ''),
            'stale': time.time() - cache['fetched_at'] > 600}

    @app.post(api_path + '/refresh', endpoint=f'{prefix}_refresh')
    @login_required
    def course_announcements_refresh():
        user = current_user()
        if user.get('is_guest'):
            return {'ok': False, 'error': f'訪客模式無法連線至 E3 {noun}。'}, 403
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return {'ok': False, 'error': '請選擇學期。'}, 400
        semester, courses = selected_courses(user, payload.get('semester'))
        if not semester:
            return {'ok': False, 'error': '找不到該學期課程，請先更新作業。'}, 400
        if not storage.consume_security_limit(f"{prefix}-refresh:{user['username']}", 12, 600):
            return {'ok': False, 'error': '更新過於頻繁，請稍後再試。'}, 429
        result = service.start(app, user, semester, courses)
        if result in {'busy', 'session_expired'}:
            return {'ok': False, 'error': '更新人數較多，請稍後再試。' if result == 'busy' else '請重新登入 E3。'}, 429 if result == 'busy' else 409
        if result == 'running':
            try:
                record_activity(f'{prefix}_refresh', status='success', metadata={'username': user['username'], 'site': 'assignments'})
            except Exception:
                app.logger.warning('Course %s activity unavailable', kind)
        return {'ok': True, 'status': result}, 202 if result == 'running' else 200

    @app.post(api_path + '/item', endpoint=item_endpoint)
    @login_required
    def course_announcement_item():
        user = current_user()
        if user.get('is_guest'):
            return {'ok': False, 'error': f'訪客模式無法讀取課程{noun}。'}, 403
        payload = request.get_json(silent=True)
        if (not isinstance(payload, dict) or not isinstance(payload.get('key'), str)
            or not MESSAGE_KEY.fullmatch(payload['key'])
            or type(payload.get('read')) is not bool or type(payload.get('load_content', True)) is not bool):
            return {'ok': False, 'error': f'{noun}資料無效。'}, 400
        semester, item = resolve_message(user, payload)
        if not item:
            return {'ok': False, 'error': f'{noun}不存在。'}, 404
        content = None
        # Upgrade old plain-text caches on first open without losing offline access.
        if payload['read'] and payload.get('load_content', True) and 'rich_content' not in item:
            if storage.consume_security_limit(f"{prefix}-read:{user['username']}", 60, 600):
                try:
                    fetched = service.content(user, item)
                    if 'content' not in item or fetched.get("content") or fetched.get("links"):
                        content = {**fetched, 'rich_content': fetched.get('rich_content', [])}
                except AnnouncementSessionExpired:
                    if 'content' not in item:
                        return {'ok': False, 'error': 'E3 登入已失效，請重新登入。'}, 409
                except BlockingIOError:
                    if 'content' not in item:
                        return {'ok': False, 'error': f'{noun}讀取中，請稍後再試。'}, 429
                except Exception as error:
                    app.logger.warning('Course %s content unavailable (%s)', kind, type(error).__name__)
                    if 'content' not in item:
                        return {'ok': False, 'error': '內文暫時無法讀取，請重新讀取或前往 E3。'}, 502
            elif 'content' not in item:
                return {'ok': False, 'error': '讀取過於頻繁，請稍後再試。'}, 429
        updated = cache_storage.update_course_announcement(user['username'], semester, item['key'], content=content, read=payload['read'],
            expected_version=(item.get('title'), item.get('updated_ts')) if content is not None else None)
        if not updated:
            return {'ok': False, 'error': f'{noun}已更新，請重新整理列表。'}, 409
        actions = app.extensions.get('e3_assignment_actions')
        if actions and 'content' in updated:
            updated = {**updated, 'deadline_proposals': actions.proposals(user['username'], kind, semester, updated, notify=True)}
        return {'ok': True, 'item': message_previews(user, service.base_url, updated)}

    @app.post(api_path + '/translate', endpoint=translate_endpoint)
    @login_required
    def course_message_translate():
        user = current_user()
        if user.get('is_guest'):
            return {'ok': False, 'error': '訪客模式無法翻譯課程訊息。'}, 403
        payload = request.get_json(silent=True)
        if (not isinstance(payload, dict) or not isinstance(payload.get('key'), str)
                or not MESSAGE_KEY.fullmatch(payload['key'])):
            return {'ok': False, 'error': f'{noun}資料無效。'}, 400
        _, item = resolve_message(user, payload)
        if not item:
            return {'ok': False, 'error': f'{noun}不存在。'}, 404
        if 'content' not in item:
            return {'ok': False, 'error': f'請先讀取{noun}原文。'}, 409
        try:
            result = translation.translate(user['username'], item)
        except CourseAIError as error:
            messages = {
                'quota': ('翻譯用量已達上限，請稍後再試。', 429),
                'busy': ('翻譯使用人數較多，請稍後再試。', 429),
                'key': ('Gemini 目前無法驗證翻譯服務的金鑰。', 503),
                'unavailable': ('翻譯服務尚未啟用。', 503),
            }
            message, status = messages.get(str(error), ('暫時無法翻譯，請稍後再試。', 502))
            return {'ok': False, 'error': message}, status
        except Exception as error:
            app.logger.warning('Course message translation unavailable (%s)', type(error).__name__)
            return {'ok': False, 'error': '暫時無法翻譯，請稍後再試。'}, 502
        return {'ok': True, 'translation': result}, 200, {'Cache-Control': 'no-store'}
