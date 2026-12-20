"""Bound-account daily previews and opt-in management independent of the AI pilot."""
import time
from datetime import datetime
from urllib.parse import urljoin

from itsdangerous import BadData, URLSafeTimedSerializer

from e3_tracker.assignments.domain.line_daily import brief, message, DAILY_KEYS
from e3_tracker.assignments.domain.notifications import digest
from e3_tracker.platform.constants import TAIPEI_TZ
from .collector import current_semester_key


def build_report(service, username, now):
    storage = service.storage
    result, stamp = service.actions.snapshot(username)
    semester = current_semester_key(datetime.fromtimestamp(now,TAIPEI_TZ))
    ignored = storage.load_user_preferences(username).get('ignored_assignment_uids',[])
    return brief(result,semester,storage.assignment_uid,ignored,storage.list_custom_todos(username),
                 storage.load_course_announcements(username,semester),stamp,now,
                 storage.notification_preferences(username)['sync_error'])


class LineDaily:
    commands = {'日報','今日報告','今日摘要','今日日報','我的日報','預覽日報','日報設定',
                '開啟日報','關閉日報','取消日報','每日報告'}

    def __init__(self, app, service, reminders):
        self.service = service
        self.storage = service.storage
        self.menu = reminders
        self.signer = URLSafeTimedSerializer(app.secret_key,salt='line-daily-controls-v1')

    def handle(self, target, text, params=None):
        recipient = digest(target)
        owner = self.storage.line_reminder_owner(recipient)
        settings = {'type':'uri','label':'通知設定','uri':urljoin(self.service.home_url,'/settings/notifications#lineDaily')}
        if not owner:
            return self.menu.reply('請先在通知設定綁定 LINE，即可預覽自己的日報。',[settings])
        version = self.storage.line_binding_version(owner,recipient)
        if not version or not self.storage.consume_security_limit('line-daily:'+owner,30,600):
            raise ValueError('請稍後重新傳送「日報」。')
        prefs = self.storage.notification_preferences(owner)['preferences']
        def state():
            return digest([version,prefs['line_enabled'],*[prefs[k] for k in DAILY_KEYS]])[:32]
        def button(label,action):
            token = 'ld:'+self.signer.dumps([state(),action])
            if action=='time':
                return {'type':'datetimepicker','label':label,'data':token,'mode':'time','initial':prefs['daily_time']}
            return {'type':'postback','label':label,'data':token,'displayText':label}
        if text.startswith('ld:'):
            try:
                key, action = self.signer.loads(text[3:],max_age=900)
            except BadData:
                raise ValueError('這個按鈕已失效，請傳送「日報設定」。') from None
            if key!=state():
                raise ValueError('設定或綁定已變更，請重新傳送「日報設定」。')
        else:
            action = {'開啟日報':'on','關閉日報':'off','取消日報':'off','日報設定':'settings'}.get(text,'preview')
        if action=='preview':
            report = build_report(self.service,owner,time.time())
            reply = message(report,self.service.home_url,preview=True)
        else:
            notice = ''
            if action!='settings' and prefs['line_enabled']:
                changes = {'on':{'line_daily':True},'off':{'line_daily':False},
                           'quiet':{'daily_quiet':True},'every':{'daily_quiet':False},
                           'time':{'daily_time':params.get('time') if isinstance(params,dict) else None}}
                if action not in changes:
                    raise ValueError('請重新開啟日報設定。')
                prefs = self.storage.change_line_daily(owner,recipient,version,changes[action])
                notice = '已更新設定。\n'
            enabled = prefs['line_daily']
            frequency = '只在有重點時傳送' if prefs['daily_quiet'] else '每天傳送'
            status = '已開啟' if enabled else '已關閉'
            body = (f"{notice}E3 日報 · {status}\n台灣時間 {prefs['daily_time']} · {frequency}\n\n"
                    "看今天最急的作業、待辦、七天內到期分布和已同步的未讀公告。\n"
                    "選「只傳重點」後，僅在今明後天有到期項目，或近 24 小時有逾期項目或未讀公告時傳送。\n"
                    "每天最多一份，不補發已過的時段。")
            choices = [{'type':'message','label':'預覽日報','text':'預覽日報'}]
            if prefs['line_enabled']:
                choices.extend([button('關閉日報','off') if enabled else button('開啟日報','on'),
                                button('調整時間','time'),
                                button('每天傳送','every') if prefs['daily_quiet'] else button('只傳重點','quiet')])
            else:
                body += '\n\n請先在通知設定開啟 LINE 通知，再選擇日報。'
            reply = self.menu.reply(body,[*choices,settings])
        if self.storage.line_binding_version(owner,recipient)!=version:
            raise ValueError('綁定已變更，請重新查詢。')
        return reply
