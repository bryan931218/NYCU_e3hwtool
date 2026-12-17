"""Install a versioned LINE default menu for this production account only."""
import hashlib
import os
import re
import threading
import time
from urllib.parse import urljoin, urlsplit

import requests
from e3_tracker.platform.paths import ROOT_DIR

IMAGE = ROOT_DIR/'docs'/'line-official-account'/'rich-menu.png'
API = 'https://api.line.me/v2/bot'
CONTENT = 'https://api-data.line.me/v2/bot'
ACTIONS = (
    {'type':'postback','data':'lm:work','displayText':'我的作業'},
    {'type':'message','text':'找附件'},
    {'type':'postback','data':'lm:news','displayText':'最新公告'},
    {'type':'message','text':'設定作業提醒'},
)


def menu_spec(image):
    version = hashlib.sha256(image).hexdigest()[:12]
    return {'size':{'width':2500,'height':843},'selected':True,'name':'E3 shortcuts '+version,
            'chatBarText':'課程捷徑','areas':[
                {'bounds':{'x':i*625,'y':0,'width':625,'height':843},'action':action}
                for i,action in enumerate(ACTIONS)]}


def web_shortcuts(menu, service, work):
    """The public buttons retain the website login boundary outside the private pilot."""
    def link(label,path):
        return {'type':'uri','label':label,'uri':urljoin(service.home_url,path)}
    if work:
        choices = [link('查看作業','/'),link('作業計畫','/assignments/plan'),
                   {'type':'message','label':'設提醒','text':'設定作業提醒'}]
    else:
        choices = [link('課程公告','/courses/announcements'),link('課程信件','/courses/mail'),
                   {'type':'message','label':'找附件','text':'找附件'}]
    choices.extend([{'type':'message','label':'今日日報','text':'日報'},
                    link('通知設定','/settings/notifications'),link('回報問題','/feedback')])
    return menu.reply('選擇要查看的作業或安排提醒。' if work else '選擇要查看的課程訊息或搜尋附件。',choices)


class RichMenuRelease:
    """Only a new, unpublished asset can change the default. Never delete old menus."""
    def __init__(self, service):
        self.service = service
        self.state = 'idle'
        self.pending = None
        self.uploaded = False

    def _call(self, session, method, path, *, stage, content=False, **kwargs):
        self.state = stage
        response = session.request(method,(CONTENT if content else API)+path,timeout=(4,12),
                                   allow_redirects=False,**kwargs)
        if method=='GET' and path=='/user/all/richmenu':
            # Only this lookup uses 403 for an existing Manager-managed default.
            # Its ID cannot be read through Messaging API. Keep it as the fallback.
            if response.status_code == 403:
                return {'richMenuId':'manager'}
            if response.status_code == 404:
                return {}
        if response.status_code != 200:
            self.state = stage+'-'+str(response.status_code)
            raise ValueError('LINE API request failed')
        return response.json() if method=='GET' or stage=='create' else {}

    def install(self, session):
        service = self.service
        image = IMAGE.read_bytes()
        spec = menu_spec(image)
        info = self._call(session,'GET','/info',stage='account')
        ids = [info.get('basicId') or '',info.get('premiumId') or '']
        if service.line_bot_id.lstrip('@') not in [v.lstrip('@') for v in ids]:
            self.state = 'account-mismatch'
            return
        def current():
            return self._call(session,'GET','/user/all/richmenu',stage='default').get('richMenuId')
        active = current()
        menus = self._call(session,'GET','/richmenu/list',stage='list')['richmenus']
        found = next((row['richMenuId'] for row in menus if row.get('name')==spec['name']),None)
        if found and found==active:
            self.state = 'verified'
            return
        if found and found!=self.pending:
            self.state = 'not-default'
            return
        if not self.pending:
            # A shared lock protects the web and scheduler containers during rollout.
            if not service.storage.consume_security_limit('line-menu:'+spec['name'],1,120):
                self.state = 'waiting'
                return
            self._call(session,'POST','/richmenu/validate',stage='validate',json=spec)
            self.pending = self._call(session,'POST','/richmenu',stage='create',json=spec)['richMenuId']
        if not re.fullmatch(r'richmenu-[A-Za-z0-9_-]{1,100}',self.pending):
            raise ValueError('Invalid menu id')
        if not self.uploaded:
            self._call(session,'POST',f'/richmenu/{self.pending}/content',stage='image',content=True,
                       headers={'Content-Type':'image/png'},data=image)
            self.uploaded = True
        if current()!=active:
            self.state = 'default-changed'
            return
        self._call(session,'POST',f'/user/all/richmenu/{self.pending}',stage='activate')
        self.state = 'verified' if current()==self.pending else 'pending'

    def start(self):
        revision = os.getenv('RAILWAY_GIT_COMMIT_SHA','')
        if (os.getenv('E3_ENV')!='production' or not re.fullmatch('[a-f0-9]{40}',revision)
                or os.getenv('E3_LINE_RICH_MENU','1').lower() in ('false','off','0')
                or urlsplit(self.service.home_url).hostname not in ('www.e3hwtool.space','e3hwtool.space')
                or not self.service.line_ready):
            return

        def publish():
            # The scheduler may start before the public web container. Wait for the new webhook.
            for delay in (8,12,20,30,45):
                time.sleep(delay)
                try:
                    self.state = 'deploying'
                    health = requests.get('https://www.e3hwtool.space/healthz',timeout=6)
                    if health.json().get('release') != revision[:12]:
                        continue
                    with requests.Session() as session:
                        session.headers['Authorization'] = 'Bearer '+self.service.line_token
                        self.install(session)
                    if self.state in ('verified','account-mismatch','default-changed'):
                        return
                except (OSError,KeyError,TypeError,ValueError,requests.RequestException):
                    continue
        threading.Thread(target=publish,daemon=True,name='line-menu-release').start()
