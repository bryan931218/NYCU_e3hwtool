"""Resumable attachment discovery, isolated from assignment-page startup."""

import threading
import time
from urllib.parse import parse_qs, urlsplit

import requests

from e3_tracker.assignments.domain.course_announcements import discussion_summaries, moodle_url
from e3_tracker.assignments.domain.course_files import assignment_files, course_display_name, course_materials, file_index, folder_files
from e3_tracker.assignments.persistence.course_files import CourseFileStorage
from .collector import _semester_catalog, annotate_result_semesters, current_semester_key, gather_my_courses
from .course_announcements import AnnouncementSessionExpired, news_client
from .moodle_api import collect_api_course_catalog


class CourseFileService:
    def __init__(self, storage, base_url, news_service, message_services=None):
        self.storage = CourseFileStorage(storage)
        self.base_url = base_url.rstrip('/')
        self.news = news_service
        self.slots = news_service.slots
        self.catalog_slots = threading.BoundedSemaphore(2)
        self.message_services = message_services or {'announcements': news_service}

    def navigation_catalog(self, username):
        return self.catalog(username, self.storage.owner.load_course_index(username))

    def catalog(self, username, result=None):
        result = result if result is not None else (self.storage.owner.load_user_cache(username) or {}).get('result') or {}
        combined = {int(course['id']): course for course in result.get('courses', [])}
        for course in self.storage.load_catalog(username):
            cached = combined.get(course['id'], {})
            if cached and course['semester_key'] == 'other':
                continue
            combined[course['id']] = {'assignments': [], **cached, **course}
        # Only offer terms with course IDs. An assignment-cache term can be
        # listed even when its assignments and course rows were never loaded.
        result = {**result, 'courses': list(combined.values()), 'available_semesters': []}
        return annotate_result_semesters(result, selected_keys=self.storage.owner.load_user_preferences(username).get('semester_filter'))

    def refresh_catalog(self, user):
        if not (user.get('moodle_session') or user.get('moodle_token')):
            raise AnnouncementSessionExpired()
        if not self.catalog_slots.acquire(blocking=False):
            return None
        try:
            if user.get('moodle_token'):
                with requests.Session() as session:
                    _, courses = collect_api_course_catalog(session, self.base_url, user['moodle_token'],
                        user.get('moodle_user_id'), username=user['username'], timeout=6)
            else:
                deadline = time.monotonic() + 18
                client = news_client(self.base_url, user, timeout=5, deadline=deadline)
                try:
                    dashboard = client.get(f'{self.base_url}/my/')
                    courses = gather_my_courses(client.session, self.base_url, timeout=3, only_current_term=False,
                                                dashboard_html=dashboard, deadline=deadline)
                finally:
                    client.close()
            if courses:
                for course in courses:
                    course['url'] = f"{self.base_url}/course/view.php?id={course['id']}"
                _semester_catalog(courses)
                self.storage.save_catalog(user['username'], courses)
            return courses
        finally:
            self.catalog_slots.release()

    def scope(self, username, semester=None, *, result=None, prefer_current=False, max_courses=30):
        result = self.catalog(username, result)
        semesters = result.get('available_semesters') or []
        valid = {entry['key'] for entry in semesters}
        if semester is None:
            semester = current_semester_key() if prefer_current and current_semester_key() in valid else (result.get('selected_semesters') or [''])[0]
        if not isinstance(semester, str) or semester not in valid:
            raise ValueError('請先更新作業以取得該學期課程。')
        courses = [course for course in result.get('courses', []) if course.get('semester_key') == semester]
        if not courses or (max_courses is not None and len(courses) > max_courses):
            raise ValueError('請先更新作業以取得該學期課程。')
        return semester, courses, semesters

    def message_snapshot(self, username, semester, courses):
        valid = {int(course['id']) for course in courses}
        messages, incomplete = {}, []
        for kind, source in self.message_services.items():
            cache = source.storage.load_course_announcements(username, semester)
            messages[kind] = [item for item in cache['items'] if item['course_id'] in valid]
            if not cache.get('fetched_at') or cache.get('status') != 'success':
                incomplete.append(kind)
        return messages, incomplete

    def messages(self, username, semester, courses):
        return self.message_snapshot(username, semester, courses)[0]

    def library(self, username, semester=None, *, result=None, prefer_current=False):
        if result is None:
            result = self.storage.owner.load_course_index(username)
        semester, courses, semesters = self.scope(username, semester, result=result, prefer_current=prefer_current)
        cache = self.storage.load(username, semester)
        running = cache['status'] == 'running' and time.time() - cache['attempt'] < 90
        items = file_index(cache['sources'], courses, self.messages(username, semester, courses), self.base_url, limit=3001)
        return {'ok': True, 'semester': semester, 'semesters': semesters,
            'courses': [{'id': course['id'], 'title': course['title'], 'name': course_display_name(course['title'])} for course in courses],
            'items': items[:3000], 'limited': len(items) > 3000, 'fetched_at': cache['fetched_at'],
            'running': running, 'remaining': len(cache['pending']), 'initialized': bool(cache['attempt']),
            'error': cache['error'] or ('整理逾時，請重新更新。' if cache['status'] == 'running' and not running else '')}

    def start(self, app, user, semester, courses, messages):
        if not (user.get('moodle_session') or user.get('moodle_token')):
            return 'session_expired'
        if not self.slots.acquire(blocking=False):
            return 'busy'
        try:
            attempt = self.storage.claim(user['username'], semester)
            if attempt is None:
                self.slots.release()
                return 'cooldown'
            threading.Thread(target=self._refresh, args=(app, dict(user), semester, courses, messages, attempt), daemon=True).start()
            return 'running'
        except Exception:
            self.slots.release()
            raise

    def _plan(self, previous, courses, messages):
        valid_ids = {int(course['id']) for course in courses}
        sources = {key: dict(source) for key, source in previous['sources'].items() if source['course_id'] in valid_ids}
        seeds, cached = {}, set()
        for course in courses:
            course_id = int(course['id'])
            seeds[f'course:{course_id}'] = {'kind': 'course', 'course_id': course_id, 'title': course['title'],
                'url': f'{self.base_url}/course/view.php?id={course_id}'}
            for assignment in course.get('assignments', [])[:120]:
                url = moodle_url(assignment.get('url'), self.base_url, '/mod/assign/view.php', 'id')
                if url:
                    key = 'assignment:' + parse_qs(urlsplit(url).query)['id'][0]
                    seeds[key] = {'kind': 'assignment', 'course_id': course_id, 'title': assignment['title'], 'url': url}
        for item in messages.get('announcements', []):
            if int(item['course_id']) not in valid_ids:
                continue
            url = self.news.item_url(item)
            if not url:
                continue
            key = 'announcements:' + item['key']
            seeds[key] = {**item, 'kind': 'announcements', 'url': url}
            if 'links' in item:
                cached.add(key)
        for key, source in seeds.items():
            sources[key] = {**sources.get(key, {}), **source}
        sources = {key: source for key, source in sources.items() if source['kind'] != 'announcements'
                   or key in seeds or source.get('parent') in sources}
        queue = [key for key in previous['pending'] if key in sources and key not in cached]
        if not previous['pending']:
            queue = [key for key in sources if key not in cached]
        else:
            queue.extend(key for key in seeds if key not in previous['sources'] and key not in cached and key not in queue)
        return sources, queue

    def collect(self, client, courses, messages, previous, *, max_pages=60):
        sources, queue = self._plan(previous, courses, messages)
        course_map = {int(course['id']): course for course in courses}
        attempted, failures = set(), []
        successful = 0
        def remove_source(key):
            for child in [entry for entry, value in sources.items() if value.get('parent') == key]:
                remove_source(child)
            sources.pop(key, None)

        while queue and len(attempted) < max_pages and time.monotonic() < client.deadline - 1:
            key = queue.pop(0)
            if key in attempted or key not in sources:
                continue
            attempted.add(key)
            source = sources[key]
            try:
                html = client.get(source['url'])
                children = None
                if source['kind'] == 'course':
                    links, children = course_materials(html, self.base_url, course_map[source['course_id']])
                elif source['kind'] == 'forum':
                    links = []
                    children = {f"announcements:{source['course_id']}:{item['id']}": {
                        **item, 'key': f"{source['course_id']}:{item['id']}", 'kind': 'announcements'}
                        for item in discussion_summaries(html, self.base_url)}
                elif source['kind'] == 'assignment':
                    links = assignment_files(html, source['url'])
                elif source['kind'] == 'folder':
                    links = folder_files(html, source['url'])
                else:
                    links = self.news.parse_content(html)['links']
                if children is not None:
                    # Only a successfully fetched parent can invalidate its old children.
                    for child_key in list(sources):
                        if child_key in sources and sources[child_key].get('parent') == key and child_key not in children:
                            remove_source(child_key)
                    for child_key, child in list(children.items())[:150]:
                        sources[child_key] = {**sources.get(child_key, {}), **child,
                            'course_id': source['course_id'], 'parent': key}
                        if child_key not in attempted and child_key not in queue:
                            queue.append(child_key)
                source['limited'] = len(links) > 100 or (children is not None and len(children) > 150)
                source['links'] = links[:100]
                source['fetched_at'] = time.time()
                successful += 1
            except AnnouncementSessionExpired:
                return sources, [key, *queue, *failures], 'E3 登入已失效，請重新登入後繼續整理。', successful
            except (requests.RequestException, ValueError, TimeoutError):
                failures.append(key)
        pending = list(dict.fromkeys(key for key in [*queue, *failures] if key in sources))
        error = '部分來源尚未完成，已保留先前附件，可繼續整理。' if pending else ''
        if not error and any(source.get('limited') for source in sources.values()):
            error = '部分來源的附件或活動較多，目前僅整理部分資料，完整內容請前往 E3。'
        return sources, pending, error, successful

    def _refresh(self, app, user, semester, courses, messages, attempt):
        previous = None
        client = None
        try:
            previous = self.storage.load(user['username'], semester)
            client = news_client(self.base_url, user, deadline=time.monotonic() + 55, courses=courses)
            sources, pending, error, successful = self.collect(client, courses, messages, previous)
            self.storage.finish(user['username'], semester, attempt, sources, pending, error, fetched=bool(successful))
        except Exception:
            app.logger.warning('Course attachment indexing failed')
            if previous is not None:
                self.storage.finish(user['username'], semester, attempt, previous['sources'], previous['pending'],
                    '整理失敗，已保留先前附件，請稍後重試。', fetched=False)
        finally:
            if client is not None:
                client.close()
            self.slots.release()
