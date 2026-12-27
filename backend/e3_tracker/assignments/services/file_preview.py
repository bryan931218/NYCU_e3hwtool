"""Short-lived, session-bound references issued only for the user's own E3 results."""
import hashlib
import hmac
import re
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

from flask import current_app, session
from itsdangerous import BadData, URLSafeTimedSerializer

from .line_documents import direct_file, resource


def _signer(user):
    binding = f"{user['username']}\0{session['session_token']}".encode()
    key = hmac.digest(current_app.secret_key.encode() if isinstance(current_app.secret_key, str)
                      else current_app.secret_key, binding, hashlib.sha256)
    return URLSafeTimedSerializer(key, salt="e3-file-preview-v1")


def preview_url(value, base, submission=False):
    if not isinstance(value, str) or not value or len(value) > 2000:
        return None
    try:
        parts = urlsplit(urljoin(base, value))
        if (parts.scheme != 'https' or parts.netloc != urlsplit(base).netloc or parts.username
                or parts.password or re.search(r'[\x00-\x20\x7f\\]', value)):
            return None
        path = parts.path.removeprefix('/webservice') if parts.path.startswith('/webservice/pluginfile.php/') else parts.path
        decoded = unquote(path, errors='strict')
        if (any(p in {'.', '..'} for p in decoded.split('/'))
                or re.search(r'[\x00-\x1f\x7f\\?#]|%[a-fA-F0-9]{2}', decoded)):
            return None
        clean = urlunsplit((parts.scheme, parts.netloc, path, '', ''))
        if submission:
            return clean if re.fullmatch(r'/pluginfile\.php/[1-9]\d*/assignsubmission_file/submission_files/[1-9]\d*/.+', decoded) else None
        # Some older E3 messages link a filename directly below the context ID.
        if re.fullmatch(r'/pluginfile\.php/[1-9]\d*/(?:[^/]+\.[A-Za-z0-9]{1,10}|'
                        r'(?:local_dcpcmail|block_dcpc_news)/(?:attachment|attachments|message|content)/.+)', decoded):
            return clean
        return direct_file(clean, base) or resource(value, base)
    except ValueError:
        return None


def reading_ref(base, url):
    # Match a file from a message, its download link and its course entry.
    # Keep the original outline hash for pages and other non-preview links.
    canonical = (preview_url(url, base) or url) if "/pluginfile.php/" in url else url
    return hashlib.sha256(canonical.encode()).hexdigest()[:24]


def preview_ticket(user, base, course_id, value, *, submission=False):
    url = preview_url(value, base, submission)
    if not url or not str(course_id).isdigit() or not session.get('session_token') or user.get('is_guest'):
        return None
    return _signer(user).dumps([int(course_id), url, submission])


def preview_item(user, base, ticket):
    if not isinstance(ticket, str) or not 1 <= len(ticket) <= 4096 or not session.get('session_token'):
        return None
    try:
        course, url, submission = _signer(user).loads(ticket, max_age=6 * 3600)
    except (BadData, ValueError, TypeError):
        return None
    if type(course) is int and course > 0 and url and preview_url(url, base, submission) == url:
        return {'course_id': course, 'url': url}
    return None


def with_preview(user, base, item, course_id=None):
    ticket = preview_ticket(user, base, course_id or item.get('course_id'), item.get('url'))
    return {**item, 'preview': ticket} if ticket else item


def message_previews(user, base, item):
    if not item.get('links'):
        return item
    return {**item, 'links': [with_preview(user, base, link, item['course_id']) for link in item['links']]}
