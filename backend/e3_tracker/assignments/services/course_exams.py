"""Read exam-schedule evidence on demand, with one course per request."""

import time
from datetime import datetime

import requests
from bs4 import BeautifulSoup

from e3_tracker.assignments.domain.course_announcements import _timestamp
from e3_tracker.assignments.domain.course_exams import EXAM_TITLE, course_exam_schedule
from e3_tracker.assignments.domain.course_insights import compact_text
from e3_tracker.platform.constants import TAIPEI_TZ
from .course_announcements import AnnouncementSessionExpired, news_client
from .course_insight_outline import outline_sources
from .moodle_api_news import MoodleApiNewsClient


def _announcement_source(news, client, item):
    url = news.item_url(item)
    if not url:
        return None
    html = client.get(url)
    content = news.parse_content(html, page_url=url).get('content', '')
    if not content:
        return None
    post = BeautifulSoup(html, 'html.parser').select_one('.forumpost.firstpost, .forumpost')
    version = item.get('updated_ts') or 0
    published = version if '/blocks/dcpc_news/' in url else 0
    if post:
        published = _timestamp(post.select_one('header, .author')) or published
        modified = str(post.get('data-post-modified') or '')
        version = int(modified) if modified.isdecimal() and len(modified) <= 12 else published or version
    title = compact_text(item['title'], 180)
    lines = [compact_text(line, 600) for line in str(content)[:10000].splitlines()[:60]]
    lines = [line for line in [title, *lines] if line][:35]
    return {'key': item['key'], 'kind': 'announcements', 'title': title, 'url': url,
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


def organize_course_exams(news, user, course):
    deadline = time.monotonic() + 18
    outlines, outline_failed = outline_sources(news.base_url, course, [], min(deadline, time.monotonic() + 5))
    sources = list(outlines)
    if not (user.get('moodle_session') or user.get('moodle_token')):
        entries, review = course_exam_schedule(sources, course['semester_key'])
        return {'entries': entries, 'review': review, 'partial': True, 'expired': True}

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
                if source := _announcement_source(news, client, item):
                    sources.append(source)
                else:
                    partial = True
            except (requests.RequestException, TimeoutError, ValueError):
                partial = True
    except AnnouncementSessionExpired:
        partial = expired = True
    except (requests.RequestException, TimeoutError, ValueError):
        partial = True
    finally:
        client.close()
    entries, review = course_exam_schedule(sources, course['semester_key'])
    return {'entries': entries, 'review': review, 'partial': partial, 'expired': expired}
