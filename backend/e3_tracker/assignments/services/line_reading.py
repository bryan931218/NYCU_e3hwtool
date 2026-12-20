"""Private, short-lived LINE reading actions. No user-supplied file URLs."""
import base64
import hmac
import json
import re
import secrets
import threading
import time
from urllib.parse import urljoin

from cryptography.fernet import Fernet, InvalidToken
from itsdangerous import BadData, URLSafeTimedSerializer

from e3_tracker.assignments.domain.course_announcements import announcement_url
from e3_tracker.assignments.domain.notifications import digest
from .collector import current_semester_key
from .course_announcements import AnnouncementSessionExpired
from .line_documents import eligible, fetch_document, FileUnavailable
from .line_file_menu import line_text

EXPIRED = '連結已失效或已使用，請在 LINE 重新查詢。'
DEVICE_TTL = 7 * 86400


class RecentDocuments:
    """Brief, per-process handoff between verified preview and download requests."""
    def __init__(self):
        self.entries = {}
        self.lock = threading.Lock()

    def get(self, key):
        with self.lock:
            entry = self.entries.get(key)
            if entry and entry[0] > time.monotonic():
                return entry[1]

    def discard(self, key, expiry):
        with self.lock:
            if key in self.entries and self.entries[key][0] == expiry:
                del self.entries[key]

    def put(self, key, value):
        expiry = time.monotonic() + 120
        with self.lock:
            self.entries.pop(key, None)
            self.entries[key] = (expiry,value)
            while len(self.entries)>12 or sum(len(v[1][1]) for v in self.entries.values())>32*1024*1024:
                del self.entries[next(iter(self.entries))]
        timer = threading.Timer(120,self.discard,(key,expiry))
        timer.daemon = True
        timer.start()


def pages(text):
    parts = []
    while text:
        cut = min(1900, len(text))
        if len(text) > cut:
            cut = max(text.rfind('\n', 1200, cut)+1, 0) or cut
        parts.append(text[:cut])
        text = text[cut:]
    return parts or ['這則公告沒有文字內容。']


class LineReading:
    def __init__(self, assistant, secret):
        self.bot = assistant
        self.menu = assistant.files
        self.files = self.menu.files
        self.storage = assistant.storage
        key = secret if isinstance(secret,bytes) else secret.encode()
        self.grants = Fernet(base64.urlsafe_b64encode(hmac.digest(key,b'line-attachment-v1','sha256')))
        self.devices = URLSafeTimedSerializer(secret, salt='line-reader-device-v1')
        self.news = URLSafeTimedSerializer(secret, salt='line-news-v1')
        self.recent = RecentDocuments()

    def identity(self, owner, recipient):
        if not self.bot.available(owner) or self.storage.line_reminder_owner(recipient) != owner:
            return None
        rev, ctx = self.bot.state.read(owner, recipient)
        return ctx.get('conversation',rev) if rev else None

    def issue(self, owner, target, semester):
        recipient = digest(target)
        group = self.identity(owner, recipient)
        if not group:
            return None
        return dict(r=recipient, g=group, s=semester, pin=f'{secrets.randbelow(1000000):06d}')

    def file_link(self, batch, item):
        if not batch or not eligible(item,self.files.base_url):
            return None
        payload = json.dumps({**batch, 'i':item['id']},separators=(',',':'))
        grant = self.grants.encrypt(payload.encode()).decode()
        hint = '?pdf=1' if item.get('type')=='pdf' else ''
        return urljoin(self.bot.service.home_url,'/line/attachment')+hint+'#'+grant

    def redeem(self, grant, pin, cookie, viewer, *, download=False, check=False):
        try:
            if base64.urlsafe_b64encode(base64.urlsafe_b64decode(grant)).decode() != grant:
                raise InvalidToken()
            data = json.loads(self.grants.decrypt(grant.encode(), ttl=300))
        except (InvalidToken, ValueError):
            raise FileUnavailable(EXPIRED) from None
        owner, recipient = self.bot.admin_user_id, data['r']
        if self.identity(owner, recipient) != data['g']:
            raise FileUnavailable(EXPIRED)
        device = self.storage.line_binding_version(owner,recipient)
        if not device:
            raise FileUnavailable(EXPIRED)
        try:
            trusted = self.devices.loads(cookie, max_age=DEVICE_TTL) == device
        except BadData:
            trusted = False
        if viewer and (viewer.get('username') != owner or viewer.get('is_guest')):
            raise FileUnavailable('目前登入的網站帳號不同，請用原帳號開啟。')
        if not trusted and not viewer:
            if not pin:
                return None
            if not self.storage.consume_security_limit('line-read-code:'+digest(grant), 5, 360):
                raise FileUnavailable(EXPIRED)
            if not re.fullmatch('[0-9]{6}',pin) or not hmac.compare_digest(pin,data['pin']):
                return None
        if check:
            return True
        purpose = 'line-download-once:' if download else 'line-read-once:'
        if not self.storage.consume_security_limit(purpose+digest(grant),1,420):
            raise FileUnavailable(EXPIRED)
        if not self.storage.consume_security_limit(f'line-read-files:{owner}',30,600):
            raise FileUnavailable('開啟附件次數較多，請稍後再查詢。')
        snapshot = self.files.library(owner,data['s'])
        item = next((x for x in snapshot['items'] if x['id']==data['i'] and eligible(x,self.files.base_url)),None)
        if not item:
            raise FileUnavailable(EXPIRED)
        user = self.files.storage.line_user(owner, recipient)
        if not user:
            raise AnnouncementSessionExpired()
        key = digest([device,data['g'],data['s'],item['id'],item.get('updated_ts'),snapshot.get('fetched_at'),
                      user.get('moodle_token'),user.get('moodle_session'),user.get('moodle_user_id')])
        cached = self.recent.get(key)
        name, body = cached or fetch_document(self.files,user,item)
        if self.identity(owner, recipient) != data['g']:
            raise FileUnavailable(EXPIRED)
        if not cached:
            self.recent.put(key,(name,body))
        # Remember only devices that actually proved access to the private chat.
        return name, body, self.devices.dumps(device) if not trusted and not viewer else None

    def news_button(self, owner, target, post, label, page=0):
        group = self.identity(owner,digest(target))
        if not group:
            raise ValueError(EXPIRED)
        key = self.post_key(post)
        token = self.news.dumps([group,key,page])
        return {'type':'postback','label':label,'displayText':label,'data':'la:news:'+token}

    @staticmethod
    def post_key(post):
        return digest([post.get(k) for k in ('key','course_id','updated_ts','title','url')])[:32]

    def open_post(self, owner, target, action):
        try:
            group, key, page = self.news.loads(action.removeprefix('la:news:'), max_age=600)
        except BadData:
            raise ValueError(EXPIRED) from None
        recipient = digest(target)
        if not group or group != self.identity(owner,recipient):
            raise ValueError(EXPIRED)
        semester = current_semester_key()
        result, _ = self.bot.service.actions.snapshot(owner)
        scope = {str(c['id']) for c in result.get('courses',[]) if c.get('semester_key') == semester}
        posts = self.storage.load_course_announcements(owner,semester)['items']
        post = next((p for p in posts if self.post_key(p)==key and str(p['course_id']) in scope),None)
        if not post or not announcement_url(post['url'],self.files.base_url):
            raise ValueError(EXPIRED)
        if 'content' not in post:
            user = self.files.storage.line_user(owner,recipient)
            if not user:
                raise AnnouncementSessionExpired()
            content = self.files.news.content(user,post)
            if self.identity(owner,recipient) != group:
                raise ValueError(EXPIRED)
            post = self.storage.update_course_announcement(owner,semester,post['key'],content=content,
                expected_version=(post.get('title'),post.get('updated_ts')))
            if not post:
                raise ValueError(EXPIRED)
        chunks = pages(post.get('content') or '')
        def button(label,index):
            return self.news_button(owner,target,post,label,index)
        if page < 0:
            snapshot = self.files.library(owner,semester)
            origin = f"/courses/messages?semester={semester}&item={post['key']}"
            selected = [f for f in snapshot['items'] if all(o['kind']!='mail' for o in f['origins'])
                        and any(o['kind']=='announcements' and o['url']==origin for o in f['origins'])]
            return self.menu.results(owner,target,{**snapshot,'items':selected},assistant=True,
                                     offset=(-page-1)*self.menu.PAGE_SIZE,
                                     page_action=lambda label,offset: button(label,-1-offset//self.menu.PAGE_SIZE))
        if page >= len(chunks):
            raise ValueError(EXPIRED)
        choices = []
        if page:
            choices.append(button('上一段',page-1))
        if page+1 < len(chunks):
            choices.append(button('下一段',page+1))
        if post.get('links'):
            choices.append(button('查看附件與連結',-1))
        choices.append({'type':'message','label':'最新公告','text':'最新公告'})
        header = line_text(post['title'],150)+'\n'+line_text(post.get('course_title'),90)
        if len(chunks)>1:
            header += f' · {page+1}／{len(chunks)}'
        suffix = '\n\n同步內容有截短，完整內容請查 E3。' if post.get('truncated') else ''
        if self.identity(owner,recipient) != group:
            raise ValueError(EXPIRED)
        return self.bot.reply(header+'\n\n'+chunks[page]+suffix,choices)
