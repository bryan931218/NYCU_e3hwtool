"""Read exam-schedule evidence on demand, with one course per request."""

import threading
import time
import unicodedata
from datetime import datetime

import requests
from bs4 import BeautifulSoup
from cryptography.fernet import InvalidToken

from e3_tracker.assignments.domain.course_announcements import _timestamp
from e3_tracker.assignments.domain.course_exams import EXAM_TITLE, course_exam_schedule
from e3_tracker.assignments.domain.course_insights import compact_text
from e3_tracker.platform.constants import TAIPEI_TZ
from .course_announcements import AnnouncementSessionExpired, news_client
from .course_insight_outline import outline_sources
from .course_insight_sources import SYLLABUS, exam_document_sources
from .course_insights import RULES, CourseAIError, gemini, public_sources
from .message_translation import PRIVATE_TEXT
from .moodle_api_news import MoodleApiNewsClient


EXAM_INSTRUCTION = RULES + """
只整理正式考試、期中考、期末考、小考與補考。逐場辨識，保留考試編號及筆試或上機等區別。
從課綱、公告、課程信件及教材找出明確日期。排除作業、專題繳交、閱卷、成績公告、模擬試題和未確定的考試。
輸出 {"events":[{"source":"來源 id","kind":"midterm、final、quiz 或 exam",
"title":"原文稱呼","quote":"逐字引用包含考試及日期的最短完整片段，包含時段結尾（若有）",
"date_phrase":"quote 內逐字的日期與開始時間","cancelled":false}]}。
一段內容包含多場考試時，逐場引用各自的文字。保留新版公告的改期語句，日期填改期後的原文。
只有明確取消該考試才填 cancelled=true。日期無法核實或只寫第幾週時省略。"""


class CourseExamAI:
    def __init__(self, credentials):
        self.credentials = credentials
        self.slots = threading.BoundedSemaphore(2)

    def available(self, username):
        return self.credentials.available(username)

    def suggest(self, username, course, sources):
        model_sources = []
        remaining = {'announcements': 6500, 'syllabus': 2400, 'mail': 3000, 'file': 4200}
        for index, source in enumerate(sources):
            kind = source['kind']
            budget = remaining.get(kind, 0)
            if budget < 200:
                continue
            value = compact_text(unicodedata.normalize('NFKC', source['text']), min(2500, budget))
            if not value:
                continue
            remaining[kind] -= len(value)
            model_sources.append({**source, 'id': str(index), 'text': PRIVATE_TEXT.sub('[已隱藏]', value),
                                  'title': PRIVATE_TEXT.sub('[已隱藏]', source['title'])})
        if not model_sources:
            return None
        if not self.slots.acquire(blocking=False):
            raise CourseAIError('busy')
        try:
            key = self.credentials.api_key(username)
            if not key or not self.credentials.storage.consume_security_limit('course-exams-ai:all', 20, 60):
                raise CourseAIError('unavailable')
            result = gemini(key, EXAM_INSTRUCTION, {
                'semester': course['semester_key'], 'sources': public_sources(model_sources),
            }, timeout=9)
            if not isinstance(result.get('events'), list):
                raise CourseAIError('output')
            return result['events'][:40]
        finally:
            self.slots.release()


def _message_source(news, client, item, *, kind='announcements'):
    url = news.item_url(item)
    if not url:
        return None
    html = client.get(url)
    parsed = news.parse_content(html, page_url=url)
    content = parsed.get('content', '')
    if not content:
        return None
    post = BeautifulSoup(html, 'html.parser').select_one('.forumpost.firstpost, .forumpost')
    version = item.get('updated_ts') or 0
    published = version if kind == 'mail' or '/blocks/dcpc_news/' in url else 0
    if post:
        published = _timestamp(post.select_one('header, .author')) or published
        modified = str(post.get('data-post-modified') or '')
        version = int(modified) if modified.isdecimal() and len(modified) <= 12 else published or version
    title = compact_text(item['title'], 180)
    lines = [compact_text(line, 600) for line in str(content)[:10000].splitlines()[:60]]
    lines = [line for line in [title, *lines] if line][:35]
    attachments = [(link['url'], compact_text(link.get('title'), 180)) for link in parsed.get('links', [])
                   if link.get('url') and (EXAM_TITLE.search(item['title'])
                                           or EXAM_TITLE.search(link.get('title') or '')
                                           or SYLLABUS.search(link.get('title') or ''))][:3]
    key = f"mail:{item['key']}" if kind == 'mail' else item['key']
    return {'key': key, 'kind': kind, 'title': title, 'url': url, 'attachments': attachments,
            'text': ' '.join(lines), 'lines': lines, 'version': version, 'published': published}


def _quiz_sources(client, course_id):
    for activity in client.course_quiz_activities(course_id):
        module_id = activity.get('id')
        if type(module_id) is not int or not 0 < module_id <= 9999999999:
            continue
        name = compact_text(activity.get('name'), 120)
        title = name if EXAM_TITLE.search(name) else f'小考 {name}'.strip()
        dates = {row.get('dataid'): row.get('timestamp') for row in activity.get('dates') or []}

        def date(field):
            value = dates.get(field)
            if type(value) is int and 946684800 <= value < 4102444800:
                return datetime.fromtimestamp(value, TAIPEI_TZ)
            return None

        start, close = date('timeopen'), date('timeclose')
        line = f'{title} {start:%Y-%m-%d %H:%M}' if start else f'{title} 日期未定'
        yield {'key': f'quiz:{module_id}', 'kind': 'activity', 'title': f'E3 測驗活動：{name}',
               'url': f'{client.base_url}/mod/quiz/view.php?id={module_id}',
               'text': line, 'lines': [line], 'version': 0, 'published': 0,
               'ends_at': close.isoformat() if start and close and close > start else ''}


def collect_exam_sources(news, user, course, *, mail=None):
    deadline = time.monotonic() + 18
    outlines, outline_failed = outline_sources(news.base_url, course, [], min(deadline, time.monotonic() + 5))
    sources = list(outlines)
    if not (user.get('moodle_session') or user.get('moodle_token')):
        return sources, True, True

    partial = outline_failed
    expired = False
    client = news_client(news.base_url, user, timeout=4, deadline=deadline, courses=[course])
    try:
        notices, _, failed = news.collect(client, [course])
        partial |= bool(failed)
        if isinstance(client, MoodleApiNewsClient):
            sources.extend(_quiz_sources(client, int(course['id'])))
        recent = sorted(notices, key=lambda row: row.get('updated_ts', 0) or 0, reverse=True)
        priority = [item for item in recent if EXAM_TITLE.search(item['title'])]
        partial |= len(priority) > 12
        selected = {item['key']: item for item in [*priority[:12], *recent[:4]]}
        for item in selected.values():
            if time.monotonic() >= deadline:
                partial = True
                break
            try:
                if source := _message_source(news, client, item):
                    sources.append(source)
                else:
                    partial = True
            except (requests.RequestException, TimeoutError, ValueError):
                partial = True
        if mail is not None:
            client.deadline = time.monotonic() + 7
            messages, _, mail_failed = mail.collect(client, [course])
            exam_messages = [item for item in messages if EXAM_TITLE.search(item['title'])]
            partial |= bool(mail_failed) or len(exam_messages) > 3
            for item in exam_messages[:3]:
                if time.monotonic() >= client.deadline:
                    partial = True
                    break
                try:
                    if source := _message_source(mail, client, item, kind='mail'):
                        sources.append(source)
                    else:
                        partial = True
                except (requests.RequestException, TimeoutError, ValueError):
                    partial = True
            if time.monotonic() < client.deadline:
                attachments = [link for source in sources for link in source.get('attachments', [])]
                documents, incomplete = exam_document_sources(client, user, int(course['id']), EXAM_TITLE, attachments)
                sources.extend(documents)
                partial |= incomplete
            else:
                partial = True
    except AnnouncementSessionExpired:
        partial = expired = True
    except (requests.RequestException, TimeoutError, ValueError):
        partial = True
    finally:
        client.close()
    return sources, partial, expired


def organize_course_exams(sources, user, course, *, partial, expired, ai=None):
    suggestions = []
    ai_status = ''
    if ai is not None and not expired:
        try:
            proposed = ai.suggest(user['username'], course, sources)
            if proposed is not None:
                suggestions = proposed
                ai_status = 'used'
        except (CourseAIError, InvalidToken, ValueError):
            ai_status = 'unavailable'
    entries, review = course_exam_schedule(sources, course['semester_key'], suggestions=suggestions)
    return {'entries': entries, 'review': review, 'partial': partial, 'expired': expired, 'ai_status': ai_status}
