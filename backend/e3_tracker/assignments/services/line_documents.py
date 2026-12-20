"""Fetch one selected Moodle file with the bound user's session. Never proxy arbitrary URLs."""
import posixpath
import re
import time
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup

from e3_tracker.assignments.domain.course_files import safe_file_link
from e3_tracker.platform.constants import HEADERS
from .course_announcements import AnnouncementSessionExpired, news_client
from .mobile_auth import E3LoginError, verified_site_info

MAX_BYTES = 24 * 1024 * 1024
FILE = re.compile(r'^/pluginfile\.php/[1-9]\d*/(?:mod_(?:resource|folder|page)/content|course/(?:section|overviewfiles)|mod_forum/(?:attachment|post)|mod_assign/(?:introattachment|intro|activityattachment)|mod_book/chapter)/.+')
RESOURCE = '/mod/resource/view.php'


class FileUnavailable(Exception):
    pass


def direct_file(value, base):
    url = safe_file_link(value, base)
    if not url:
        return None
    parts = urlsplit(url)
    path = unquote(parts.path)
    if (parts.netloc != urlsplit(base).netloc or not FILE.fullmatch(path)
            or any(p in {'.', '..'} for p in path.split('/'))
            or re.search(r'[\x00-\x1f\\?#]|%[a-fA-F0-9]{2}', path)):
        return None
    return urlunsplit((parts.scheme, parts.netloc, parts.path, '', ''))


def resource(value, base):
    url = safe_file_link(value, base)
    if url and urlsplit(url).netloc == urlsplit(base).netloc and urlsplit(url).path == RESOURCE:
        return url
    return None


def eligible(item, base):
    return bool(item.get('origins') and all(o['kind'] in ('course','announcements','assignment')
                for o in item['origins']) and (direct_file(item['url'], base) or resource(item['url'], base)))


def _resolve(client, user, url, base):
    if direct := direct_file(url, base):
        return direct
    module = resource(url, base)
    if not module:
        raise FileUnavailable()
    if user.get('moodle_token'):
        html = client.get(module)
    else:
        with client.session.get(module, headers=HEADERS, timeout=8, stream=True,
                                allow_redirects=False) as response:
            if response.is_redirect:
                target = urljoin(module, response.headers.get('Location', ''))
                if '/login/' in urlsplit(target).path:
                    raise AnnouncementSessionExpired()
                return direct_file(target, base)
            if response.status_code != 200:
                raise FileUnavailable()
            html = _read(response, client.deadline, 2 * 1024 * 1024)
    soup = BeautifulSoup(html, 'html.parser')
    if soup.select_one('input[name="logintoken"], body#page-login-index'):
        raise AnnouncementSessionExpired()
    content = soup.select_one('.resourcecontent, .resourceworkaround, #region-main') or soup
    for node in content.select('a[href], iframe[src], embed[src], object[data]'):
        value = node.get('href') or node.get('src') or node.get('data')
        candidate = direct_file(urljoin(module, value), base)
        if candidate and '/mod_resource/content/' in candidate:
            return candidate
    return None


def _read(response, deadline, limit):
    too_big = '附件超過 24 MB，請改從原始課程頁下載。' if limit == MAX_BYTES else '教材頁面過大。'
    if int(response.headers.get('Content-Length') or 0) > limit:
        raise FileUnavailable(too_big)
    data = bytearray()
    for block in response.iter_content(65536):
        if time.monotonic() > deadline:
            raise FileUnavailable('讀取時間過長，請重新查詢附件。')
        if len(data) + len(block) > limit:
            raise FileUnavailable(too_big)
        data.extend(block)
    return bytes(data)


def fetch_document(files, user, item):
    if not eligible(item, files.base_url):
        raise FileUnavailable()
    return fetch_course_document(files, user, item)


def fetch_course_document(files, user, item, *, verified_direct=None):
    """Use a validated resource or an already authorized direct file from the web viewer."""
    if verified_direct and (urlsplit(verified_direct).netloc != urlsplit(files.base_url).netloc
                            or not verified_direct.startswith(files.base_url.rstrip('/') + '/pluginfile.php/')):
        raise FileUnavailable()
    if not files.slots.acquire(blocking=False):
        raise FileUnavailable('目前有其他教材讀取中，請稍後重新查詢。')
    try:
        client = news_client(files.base_url, user, deadline=time.monotonic()+25,
                             courses=[{'id': item['course_id']}])
        try:
            url = verified_direct or _resolve(client, user, item['url'], files.base_url)
            if not url:
                raise FileUnavailable()
            parts = urlsplit(url)
            token = user.get('moodle_token')
            if token:
                if not client.verified:
                    verified_site_info(client.session, files.base_url, token, username=user['username'],
                                       user_id=user['moodle_user_id'], timeout=8)
                url = urlunsplit((parts.scheme, parts.netloc, '/webservice'+parts.path, '', ''))
            with client.session.get(url, headers=HEADERS, params={'token':token} if token else None,
                    stream=True, allow_redirects=False, timeout=10) as response:
                if response.status_code in (401,403) or '/login/' in response.headers.get('Location',''):
                    raise AnnouncementSessionExpired()
                mime = response.headers.get('Content-Type','').split(';')[0].strip().lower()
                if response.status_code != 200 or mime in ('text/html','application/xhtml+xml','application/json','application/xml'):
                    raise FileUnavailable()
                data = _read(response, client.deadline, MAX_BYTES)
                if not data or re.match(br'\s*<(?:!doctype html|html|script)', data, re.I):
                    raise FileUnavailable()
                name = posixpath.basename(unquote(parts.path)) or 'attachment'
                return re.sub(r'[\x00-\x1f\x7f\u202a-\u202e\u2066-\u2069]', '', name)[-190:], data
        except E3LoginError:
            raise AnnouncementSessionExpired() from None
        finally:
            client.close()
    finally:
        files.slots.release()
