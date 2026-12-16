"""Opt-in LINE assistant. Only local, account-scoped lookups; no model or E3 fetches."""
import os
import re
import secrets
import time
from urllib.parse import urljoin

from e3_tracker.assignments.domain import line_assistant as language
from e3_tracker.assignments.domain.assignment_actions import safe_assignment_url
from e3_tracker.assignments.domain.course_announcements import announcement_url
from e3_tracker.assignments.domain.line_announcement_search import search as search_announcements
from e3_tracker.assignments.domain.notifications import (
    digest, is_assignment_graded, notification_time, semester_assignments,
)
from e3_tracker.assignments.persistence.line_assistant import AssistantState
from e3_tracker.assignments.services.collector import current_semester_key
from e3_tracker.assignments.services.line_file_menu import line_text


def say(label, text=None):
    return {'type': 'message', 'label': label, 'text': text or label}


def link(label, url):
    return {'type': 'uri', 'label': label, 'uri': url}


def button(label, verb, reference):
    return {'type': 'postback', 'label': label, 'displayText': label, 'data': f'la:{verb}:{reference}'}


def due_text(item):
    due = notification_time(item['due_ts']) if item.get('due_ts') else '未標期限'
    if item.get('personal_due'):
        original = item.get('original_due_ts')
        return f"個人 {due}｜E3 {notification_time(original) if original else '未標期限'}"
    return due


def done(item):
    return item.get('completed') or is_assignment_graded(item)


def status(item, now):
    if item.get('todo'):
        return '自訂待辦'
    if done(item):
        return '已完成'
    if item.get('due_ts') and item['due_ts'] <= now:
        return '逾期未交'
    return '待處理'


def freshness(stamp, now, partial=False):
    if not stamp:
        return '尚無同步時間，請先回網站更新。'
    notice = '・資料不完整' if partial else ''
    if now - stamp > 1800:
        notice += '・已超過 30 分鐘，請到 E3 確認最新狀態'
    return f'台灣時間，最近同步 {notification_time(stamp)}{notice}'


class LineAssistant:
    PAGE = 6

    def __init__(self, reminders, files):
        self.menu = reminders
        self.storage = reminders.storage
        self.service = reminders.service
        self.files = files
        self.e3_base_url = files.files.base_url
        self.state = AssistantState(self.storage)
        self.reply = reminders.reply
        self.enabled = os.getenv('E3_LINE_ASSISTANT', '1').lower() not in ('0', 'off', 'false')
        self.allow = {s.strip() for s in os.getenv('E3_LINE_ASSISTANT_USERS', '').split(',') if s.strip()}

    def available(self, owner):
        return self.enabled and (not self.allow or owner in self.allow)

    def welcome(self):
        return self.reply('E3 個人助理｜試用版\n\n'
            '「今天還有什麼作業？」\n「第一份有幾個人交了？」\n「今晚八點提醒我」\n'
            '也可以問「幫我找微積分的講義」或「資料結構有延期公告嗎？」\n\n'
            '只查已同步的資料。輸入「清除對話」或「關閉助理」即可停止追問或停用。',
            [say('今天的作業'), say('本週作業'), say('逾期未交'), say('找附件'), say('最新公告'), say('關閉助理')])

    def handle(self, text, target, *, postback=False, unsend=False):
        target_hash = digest(target)
        owner = self.storage.line_reminder_owner(target_hash)
        if not owner:
            if self.enabled and (text in language.HELP or text == '開啟助理'):
                return self.reply('請先綁定 E3 帳號，再使用個人助理。', [say('綁定教學')])
            return None
        rev, ctx = self.state.read(owner, target_hash)
        if unsend or text in ('關閉助理', '清除對話'):
            if rev:
                self.state.save(target_hash, rev, None if text == '關閉助理' else {})
            if unsend:
                return None
            return self.reply('助理已關閉，不影響已安排的提醒。' if text == '關閉助理' else '已清除追問與未確認的草稿。')
        if not self.available(owner):
            return None
        if not self.storage.consume_security_limit(f'line-assistant:{owner}', 60, 600):
            return self.reply('查詢較頻繁，請稍後再試。')
        if text == '開啟助理' and not postback:
            self.state.enable(owner, target_hash)
            return self.welcome()
        if not rev:
            if postback or text.isdecimal():
                return None
            return self.reply('E3 個人助理能查你的作業、公告、個人待辦與附件，並在確認後設定提醒。'
                '可引用已同步的公告原文。啟用後以站內資料處理提問，不送外部 AI。追問所需的項目代號暫存 10 分鐘，'
                '啟用設定保留至關閉或解除綁定。可隨時輸入「關閉助理」。',
                [say('開啟助理'), link('隱私權政策', urljoin(self.service.home_url, '/privacy'))])
        if text in language.HELP:
            return self.welcome()
        if ctx.get('semester') != current_semester_key():
            ctx = {}
        if postback:
            parts = text.split(':')
            if len(parts) != 3 or not ctx.get('ref') or parts[2] != ctx['ref']:
                return self.reply('這個選項已失效，請重新查詢。', [say('我的作業')])
            text = parts[1]
            if text in ('confirm', 'cancel'):
                return self.confirm(owner, target, rev, ctx, text)
            if not re.fullmatch('next|[1-6]', text):
                return None
        if text == '取消這次設定':
            self.state.save(target_hash, rev, {})
            return self.reply('已清除草稿。')
        files = language.FILES.fullmatch(text)
        if files:
            self.state.save(target_hash, rev, {})
            return self.files.assistant_search(owner, target, files[1])
        result, stamp = self.service.actions.snapshot(owner)
        semester = current_semester_key()
        ignore = self.storage.load_user_preferences(owner).get('ignored_assignment_uids', [])
        items = semester_assignments(result, semester, self.storage.assignment_uid, ignore)
        for todo in self.storage.list_custom_todos(owner):
            items[digest('todo:' + todo['uid'])] = {
                'todo': True, 'title': todo['title'], 'course_title': todo['course'],
                'due_ts': todo['due_ts']}
        now = time.time()
        fresh = freshness(stamp, now, bool(result.get('errors')))
        courses = {str(c['id']): c.get('title', '') for c in result.get('courses', [])
                   if c.get('semester_key') == semester}
        if not courses:
            fresh += '\n缺少當期 E3 課程，請回網站確認學期與同步狀態。'
        if not items and not courses:
            return self.reply(fresh, [link('前往網站', self.service.home_url)])

        def remember(keys, **extra):
            context = dict(keys=keys, ref=secrets.token_hex(12), semester=semester, **extra)
            self.state.save(target_hash, rev, context)
            return context['ref']

        keys = ctx.get('keys', [])
        if postback and text == 'next':
            if 'heading' not in ctx:
                return None
            return self.page([k for k in keys[self.PAGE:] if k in items], items, now, ctx['heading'], fresh, remember)
        position = language.ordinal(text)
        remind = '提醒我' in text or '幫我提醒' in text
        news = language.NEWS.search(text)
        matched_courses = {cid for cid, name in courses.items() if language.course_matches(text, name)}
        number = language.HW.search(text)
        specific = bool(number or matched_courses)
        named = [k for k, item in items.items() if len(language.compact(item['title'])) >= 3
                 and language.compact(item['title']) in language.compact(text)]
        follow = (language.POINTING.search(text) or remind or language.SUBMISSIONS.search(text)
                  or (news and keys and re.search('遲交|晚交|補交|延期|改期|格式', text))
                  or re.search('幾點|何時|什麼時候', text))
        if position is not None or (follow and not specific and not named):
            visible = keys[:self.PAGE]
            if position is None and len(visible) > 1:
                return self.reply('請指定哪一份，例如「第二份有幾個人交了？」。', [say('我的作業')])
            index = 1 if position is None else position
            if not 1 <= index <= len(visible) or visible[index-1] not in items:
                return self.reply('找不到對應的作業，請重新查詢後再選。', [say('我的作業')])
            selected = [visible[index-1]]
            if news:
                item = items[selected[0]]
                remember(selected)
                return self.announcements(owner, courses, text, now, item)
        elif news:
            matches = [k for k, row in items.items() if number and language.hw_match(text, row['title'])
                       and (not matched_courses or str(row.get('course_id')) in matched_courses)]
            if len(matches) == 1:
                remember(matches)
                return self.announcements(owner, courses, text, now, items[matches[0]])
            if len(matches) > 1:
                return self.page(matches, items, now, '有多份同名作業，請先選擇再查相關公告', fresh, remember)
            remember([])
            return self.announcements(owner, courses, text, now)
        else:
            label, start, end = language.period('' if remind else text, now)
            selected = []
            missing = 0
            for key, item in items.items():
                if matched_courses and str(item.get('course_id')) not in matched_courses:
                    continue
                if number and not language.hw_match(text, item['title']):
                    continue
                if named and not number and key not in named:
                    continue
                due = item.get('due_ts')
                if '待辦' in text and not item.get('todo'):
                    continue
                if '逾期' in text:
                    if not due or due > now or done(item):
                        continue
                elif '未標期限' in text or '未設定期限' in text:
                    if due or done(item):
                        continue
                elif re.search('已完成|已繳|已交', text):
                    if not done(item):
                        continue
                elif not (number or named or language.SUBMISSIONS.search(text)):
                    if done(item) or (due and due <= now):
                        continue
                if start is not None:
                    if not due:
                        missing += 1
                        continue
                    if not start <= due < end:
                        continue
                selected.append(key)
            selected.sort(key=lambda k: (items[k].get('due_ts') or float('inf'), k))
            if len(selected) != 1 or (missing and not remind):
                heading = label + ('・符合條件的項目' if selected else '・目前資料未找到符合的項目')
                if remind and len(selected) > 1:
                    heading = '請先選擇作業再設定提醒，尚未排程'
                if missing:
                    heading += f'（另有 {missing} 筆未標期限）'
                return self.page(selected, items, now, heading, fresh, remember)
        key = selected[0]
        item = items[key]
        if remind and not item.get('todo'):
            return self.reminder(owner, target, item, key, text, now, remember)
        remember(selected)
        return self.detail(owner, target, item, key, fresh, now)

    def page(self, keys, items, now, heading, fresh, remember):
        ref = remember(keys, heading=heading)
        rows = [f'{heading} · {len(keys)} 筆']
        choices = []
        for index, key in enumerate(keys[:self.PAGE], 1):
            item = items[key]
            name = line_text(item.get('title'), 70)
            rows.append(f"{index}. {name}｜{line_text(item.get('course_title'), 45)}\n"
                        f"{status(item, now)} · {due_text(item)}")
            choices.append(button(line_text(f'{index}. {name}', 20), str(index), ref))
        if len(keys) > self.PAGE:
            choices.append(button('下一頁', 'next', ref))
        if keys:
            rows.append('點選作業，或追問「第一份有幾個人交了？」')
        rows.append(fresh)
        choices.extend([say('本週作業'), say('未標期限'), say('逾期未交')])
        return self.reply('\n\n'.join(rows), choices)

    def detail(self, owner, target, item, key, fresh, now):
        rows = [line_text(item.get('title'), 110), line_text(item.get('course_title'), 80),
                f'{status(item, now)} · {due_text(item)}']
        choices = []
        if not item.get('todo'):
            count, total = item.get('submitted_count'), item.get('participant_count')
            if count is not None and total and 0 <= count <= total:
                rows.append(f'已繳交 {count}／{total} 人（{count/total:.0%}）')
            else:
                rows.append('目前沒有繳交人數資料。')
            url = safe_assignment_url(item.get('url'))
            if url and len(url) <= 1000:
                choices.append(link('開啟作業', url))
            if not done(item) and (not item.get('due_ts') or item['due_ts'] > now):
                choices.append(self.menu.postback(owner, target, '選擇提醒時間', 'pick', key))
            choices.append(say('相關公告', '這份作業的公告'))
        else:
            rows.append('自訂待辦請回網站管理。')
            choices.append(link('前往網站', self.service.home_url))
        rows.append(fresh)
        return self.reply('\n'.join(rows), choices + [say('我的作業')])

    def reminder(self, owner, target, item, key, text, now, remember):
        if done(item) or (item.get('due_ts') and item['due_ts'] <= now):
            return self.reply('這份作業已完成或期限已過，無法安排提醒。', [say('我的作業')])
        if not self.storage.notification_preferences(owner)['preferences']['line_enabled']:
            return self.menu.list(owner, target)
        picker = self.menu.postback(owner, target, '改選時間', 'pick', key)
        start = language.reminder_time(text, now)
        if not start or start <= now or (item.get('due_ts') and start >= item['due_ts']):
            remember([key])
            return self.reply('請選擇明確的未來時間，並早於作業期限。尚未安排提醒。', [picker])
        ref = remember([key], start=start, due=item.get('due_ts'))
        stamp = notification_time(start)
        return self.reply(f"要在 {stamp}（台灣時間）提醒你嗎？\n"
            f"{line_text(item.get('course_title'), 70)} · {line_text(item['title'], 100)}\n"
            f"截止時間 {due_text(item)}\n確認後才會安排，10 分鐘內有效。",
            [button('確認提醒', 'confirm', ref), button('取消', 'cancel', ref)])

    def confirm(self, owner, target, rev, ctx, action):
        if not ctx.get('start'):
            return self.reply('沒有待確認的提醒。')
        self.state.save(digest(target), rev, {})
        if action == 'cancel':
            return self.reply('已取消這次設定，沒有新增提醒。')
        if not self.storage.notification_preferences(owner)['preferences']['line_enabled']:
            return self.menu.list(owner, target)
        key = ctx['keys'][0]
        item = self.service.actions.item(owner, key)
        if item.get('due_ts') != ctx['due'] or ctx['start'] <= time.time():
            return self.reply('截止時間已變更或提醒時間已過，請重新設定。', [say('設定提醒')])
        return self.menu.schedule(owner, target, key, item, ctx['start'])

    def announcements(self, owner, courses, text, now, item=None):
        """Cite cached announcements without opening mail or guessing permission to submit late."""
        cache = self.storage.load_course_announcements(owner, current_semester_key())
        selection = {k for k, v in courses.items() if language.course_matches(text, v)}
        if item:
            selection = {str(item.get('course_id'))}
        scope = set(courses)
        if selection:
            scope &= selection
        rows, choices = [], []
        for post, quote in search_announcements(cache['items'], text, scope, item):
            title = line_text(post.get('title'), 120)
            url = announcement_url(post.get('url'), self.e3_base_url)
            if not url:
                continue
            num = len(rows)+1
            stamp = notification_time(post['updated_ts']) if post.get('updated_ts') else ''
            rows.append(f"{num}. {title}\n{line_text(post.get('course_title'), 60)} {stamp}")
            if quote:
                rows[-1] += f'\n「{quote}」'
            choices.append(link(f'公告 {num} 原文', url))
            if num == 3:
                break
        if not rows:
            rows.append('已同步的公告中找不到相關資料，部分公告可能只有標題。')
        if item:
            rows.append(f"作業清單 · {due_text(item)}")
        rows.append('只查已同步的公告，請核對原文及作業頁。未更動期限。')
        rows.append(freshness(cache.get('fetched_at'), now, cache.get('status') != 'success'))
        choices.append(link('課程訊息', urljoin(self.service.home_url, '/courses/announcements')))
        return self.reply('\n\n'.join(rows), choices)
