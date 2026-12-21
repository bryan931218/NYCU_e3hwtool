"""Opt-in LINE assistant. Local inference and account-scoped lookups, without E3 fetches."""
import os
import re
import secrets
import time
from urllib.parse import urljoin

from e3_tracker.assignments.domain import line_assistant as language
from e3_tracker.assignments.domain import line_conversation as conversation
from e3_tracker.assignments.domain.assignment_actions import assignment_link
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

    def __init__(self, reminders, files, *, admin_user_id):
        self.menu = reminders
        self.storage = reminders.storage
        self.service = reminders.service
        self.files = files
        self.e3_base_url = files.files.base_url
        self.state = AssistantState(self.storage)
        self.reply = reminders.reply
        self.enabled = os.getenv('E3_LINE_ASSISTANT', '1').lower() not in ('0', 'off', 'false')
        # Use exactly the principal selected by the login flow, never a display name
        # or a list that could expand this private pilot to additional accounts.
        self.admin_user_id = (admin_user_id or '').strip()

    def available(self, owner):
        return self.enabled and bool(self.admin_user_id) and owner == self.admin_user_id

    def welcome(self):
        return self.reply('E3 個人助理｜試用版\n\n'
            '「最近哪個最急？」\n「那第二份呢？」\n「還剩多久？」\n「今晚八點提醒我」\n'
            '也可以問「幫我找微積分的講義」或「資料結構有延期公告嗎？」\n\n'
            '點「閱讀公告」可在聊天室看內文，附件可在 LINE 內開啟。輸入「清除對話」或「關閉助理」即可停止追問或停用。',
            [say('今日日報','日報'),say('今天的作業'), say('本週作業'), say('逾期未交'), say('找附件'), say('最新公告'), say('關閉助理')])

    def handle(self, text, target, *, postback=False, unsend=False):
        target_hash = digest(target)
        owner = self.storage.line_reminder_owner(target_hash)
        if not self.available(owner):
            return None
        rev, ctx = self.state.read(owner, target_hash)
        if unsend or text in ('關閉助理', '清除對話'):
            if rev:
                self.state.save(target_hash, rev, None if text == '關閉助理' else {})
            if unsend:
                return None
            return self.reply('助理已關閉，不影響已安排的提醒。' if text == '關閉助理' else '已清除追問與未確認的草稿。')
        if not self.storage.consume_security_limit(f'line-assistant:{owner}', 60, 600):
            return self.reply('查詢較頻繁，請稍後再試。')
        if text == '開啟助理' and not postback:
            self.state.enable(owner, target_hash)
            return self.welcome()
        if not rev:
            if postback or not language.explicit(text):
                return None
            return self.reply('E3 個人助理能查你的作業、公告、個人待辦與附件，並在確認後設定提醒。'
                '點開公告或附件時可使用本站現有的 E3 登入狀態讀取內容。提問不送外部 AI。追問所需的項目代號暫存 10 分鐘，'
                '啟用設定保留至關閉或解除綁定。可隨時輸入「關閉助理」。',
                [say('開啟助理'), link('隱私權政策', urljoin(self.service.home_url, '/privacy'))])
        if text in language.HELP:
            return self.welcome()
        semester = current_semester_key()
        if ctx.get('semester') != semester:
            ctx = {}
        if postback:
            if text.startswith('la:news:'):
                return self.files.reader.open_post(owner,target,text)
            parts = text.split(':')
            if len(parts) != 3 or not ctx.get('ref') or parts[2] != ctx['ref']:
                return self.reply('這個選項已失效，請重新查詢。', [say('我的作業')])
            text = parts[1]
            if text in ('confirm', 'cancel'):
                return self.confirm(owner, target, rev, ctx, text)
            if not re.fullmatch('next|[1-6]', text):
                return None
        if text == '取消這次設定' or (ctx.get('start') and text in ('算了','取消','不用了','先不要')):
            self.state.save(target_hash, rev, {})
            return self.reply('已清除草稿，沒有新增提醒。')
        if ctx.get('start') and text in ('好','好的','好啊','確認','確定','可以','沒問題','就這樣'):
            return self.reply(f"要安排 {notification_time(ctx['start'])} 的提醒，請按下方確認。",
                              [button('確認提醒', 'confirm', ctx['ref']), button('取消', 'cancel', ctx['ref'])])
        social = conversation.social(text)
        if social == 'help':
            return self.welcome()
        if social == 'hello':
            return self.reply('嗨，想先看看最近哪份最急，還是查一門課？也可以直接打課名。', self.shortcuts())
        if social == 'thanks':
            return self.reply('不客氣！還想看別的課程或下一份作業，直接告訴我就好。', self.shortcuts())
        now = time.time()
        period = language.period(text, now)
        intent = 'more' if postback and text == 'next' else conversation.intent(text, ctx)
        if intent == 'help':
            return self.welcome()
        if intent == 'long':
            return self.reply('這段訊息比較長，可以先告訴我最想查哪一件事嗎？', self.shortcuts())
        if intent == 'unsupported':
            return self.reply('我目前能查 E3 作業、課程公告和附件，也可以幫你排提醒。這個問題我還無法可靠回答。',
                              self.shortcuts())

        result, stamp = self.service.actions.snapshot(owner)
        ignore = self.storage.load_user_preferences(owner).get('ignored_assignment_uids', [])
        items = semester_assignments(result, semester, self.storage.assignment_uid, ignore)
        for todo in self.storage.list_custom_todos(owner):
            items[digest('todo:' + todo['uid'])] = {
                'todo': True, 'title': todo['title'], 'course_title': todo['course'],
                'due_ts': todo['due_ts']}
        fresh = freshness(stamp, now, bool(result.get('errors')))
        courses = {str(c['id']): c.get('title', '') for c in result.get('courses', [])
                   if c.get('semester_key') == semester}
        if not courses:
            fresh += '\n缺少當期 E3 課程，請回網站確認學期與同步狀態。'
        matched = {cid for cid, name in courses.items() if language.course_matches(text, name)}
        number = language.HW.search(text)
        query = language.compact(text)
        named = [k for k, row in items.items() if len(language.compact(row['title'])) >= 3
                 and language.compact(row['title']) in query]
        if intent == 'files':
            return self.files.assistant_search(owner, target, conversation.filename(
                text, {k:courses[k] for k in matched}))
        if not items and not courses:
            return self.reply(fresh, [link('前往網站', self.service.home_url)])

        keys = ctx.get('keys', [])
        focus = ctx.get('focus') or (keys[0] if len(keys) == 1 else None)
        position = language.ordinal(text)
        # Carry the previous filter only for a continuation, not an unrelated new question.
        continuing = text.startswith(('那','換','改看','再看','只看')) or text.endswith(('呢','的咧'))
        scope = set(matched)
        if continuing and not matched and (period[1] or number):
            scope = set(ctx.get('courses', [])) & set(courses)
        if (period[1] or matched) and (intent in ('', 'other') or re.fullmatch(
                r'(?:那|換|改看|再看|只看)?(?:大?後天|[今明][天早晚日]|[本這下]?(?:個)?(?:星期|禮拜|週|周)[一二三四五六日天末1-7]?)(?:呢|的咧)?',text)):
            intent = ctx.get('filter', 'pending') if continuing else 'pending'
        if intent in ('', 'other'):
            if number or named or matched or period[1]:
                intent = 'pending'
            else:
                return self.clarify(items, focus)
        if intent == 'more':
            if len(keys) <= self.PAGE:
                return self.reply('目前沒有下一頁了。想改看另一個日期或課程嗎？', self.shortcuts())
            scope = set(ctx.get('courses', []))
        if intent in ('next_item','previous'):
            current = keys.index(focus) if focus in keys else 0
            position = current + (2 if intent == 'next_item' else 0)
            if position < 1 or position > len(keys):
                return self.reply('已到這份清單的開頭或結尾了。', self.shortcuts())

        def remember(ordered, **extra):
            context = dict(keys=ordered, ref=secrets.token_hex(12), semester=semester,
                           conversation=ctx.get('conversation', rev),
                           courses=sorted(scope), **extra)
            if intent in ('pending', 'completed', 'overdue', 'urgent','progress'):
                context['filter'] = intent
            elif ctx.get('filter'):
                context['filter'] = ctx['filter']
            self.state.save(target_hash, rev, context)
            return context['ref']

        if intent == 'more':
            return self.page([k for k in keys[self.PAGE:] if k in items], items, now,
                             ctx.get('heading','其他項目'), fresh, remember)
        remind = intent == 'remind'
        news = intent == 'news'
        specific = bool(number or matched or named)
        follow = intent in ('selected','submissions','remind','due') or (
            news and keys and (language.POINTING.search(text) or re.search('遲交|晚交|補交|延期|改期|格式',text)))
        selecting = position is not None or (follow and not specific)
        if selecting:
            if position is not None:
                window = keys if intent in ('next_item','previous') else keys[:self.PAGE]
                focus = window[position-1] if 1 <= position <= len(window) else None
            if position is None and not focus and keys:
                return self.reply('你指的是哪一份？直接點選，或說「第二份有幾個人交了？」。',
                    [say(line_text(f'{i}. {items[k]["title"]}',20),f'第{i}份')
                     for i,k in enumerate(keys[:self.PAGE],1) if k in items])
            if focus not in items:
                return self.reply('找不到對應的作業，請重新查詢後再選。可以直接告訴我課名或作業名稱。',
                                  self.shortcuts())
            selected = [focus]
            scope = set(ctx.get('courses', []))
            if news:
                remember(keys, focus=focus)
                return self.announcements(owner, target, courses, text, now, items[focus])
        elif news:
            matches = [k for k, row in items.items() if number and language.hw_match(text, row['title'])
                       and (not matched or str(row.get('course_id')) in matched)]
            if len(matches) == 1:
                remember(matches)
                return self.announcements(owner, target, courses, text, now, items[matches[0]])
            if len(matches) > 1:
                return self.page(matches, items, now, '有多份同名作業，請先選擇再查相關公告', fresh, remember)
            remember([])
            return self.announcements(owner, target, courses, text, now)
        else:
            label, start, end = language.period('', now) if remind else period
            selected = []
            missing = 0
            for key, item in items.items():
                if scope and str(item.get('course_id')) not in scope:
                    continue
                if number and not language.hw_match(text, item['title']):
                    continue
                if named and not number and key not in named:
                    continue
                due = item.get('due_ts')
                if '待辦' in text and not item.get('todo'):
                    continue
                if intent == 'progress':
                    if item.get('todo'):
                        continue
                elif intent == 'overdue':
                    if not due or due > now or done(item):
                        continue
                elif '未標期限' in text or '未設定期限' in text:
                    if due or done(item):
                        continue
                elif intent == 'completed':
                    if not done(item):
                        continue
                elif not (number or named or intent in ('submissions','due')):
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
            if scope:
                label = '、'.join(line_text(courses[c], 32) for c in sorted(scope)[:2] if c in courses) + ' · ' + label
            if intent == 'progress':
                return self.progress(selected,items,now,label,fresh,remember,missing)
            if intent == 'urgent' and selected:
                return self.priority(selected,items,now,label,fresh,remember,missing)
            if len(selected) != 1 or (missing and not remind):
                category = {'pending':'待處理','completed':'已完成','overdue':'逾期未交'}.get(intent,'符合條件的項目')
                if number or named:
                    category = '符合條件的項目'
                heading = label + ('・'+category if selected else '・目前資料未找到符合的項目')
                if remind and len(selected) > 1:
                    heading = '請先選擇作業再設定提醒，尚未排程'
                if missing:
                    heading += f'（另有 {missing} 筆未標期限）'
                return self.page(selected, items, now, heading, fresh, remember)
        key = selected[0]
        item = items[key]
        if remind and not item.get('todo'):
            return self.reminder(owner, target, item, key, text, now, remember)
        remember(keys if selecting else selected, focus=key)
        return self.detail(owner, target, item, key, fresh, now)

    @staticmethod
    def shortcuts():
        return [say('哪份最急？'), say('我還有哪些沒做？'), say('這週進度'), say('最新公告'), say('找附件')]

    def clarify(self, items, focus):
        if focus in items:
            name = line_text(items[focus]['title'], 60)
            return self.reply(f'你是在問「{name}」嗎？想查期限、同學繳交情況，還是老師的公告？',
                [say('還剩多久？'), say('大家都交了嗎？'), say('相關公告','這份的公告'), say('其他作業','我的作業')])
        return self.reply('我還沒弄清楚你想查什麼。是想知道先做哪份、還有幾份沒交，還是老師最近說了什麼？',
                          self.shortcuts())

    def progress(self, keys, items, now, label, fresh, remember, missing):
        complete = sum(bool(done(items[k])) for k in keys)
        late = sum(status(items[k],now) == '逾期未交' for k in keys)
        pending = [k for k in keys if not done(items[k]) and status(items[k],now) != '逾期未交']
        remember(pending, focus=pending[0] if pending and items[pending[0]].get('due_ts') else None)
        if not keys:
            return self.reply(f'{label} 沒有可計算進度的作業。\n{fresh}', self.shortcuts())
        rows = [f'{label} · 已完成 {complete}／{len(keys)} 份（{complete/len(keys):.0%}）',
                f'還有 {len(pending)} 份待處理，{late} 份逾期未交。']
        if pending:
            first = items[pending[0]]
            rows.append(f"接下來是「{line_text(first['title'], 65)}」 · {due_text(first)}")
        if missing:
            rows.append(f'另外有 {missing} 份未標期限，未列入這段期間。')
        return self.reply('\n'.join([*rows, fresh]), self.shortcuts())

    def priority(self, keys, items, now, label, fresh, remember, missing):
        dated = [k for k in keys if items[k].get('due_ts')]
        if not dated:
            return self.page(keys, items, now, '這些項目都沒有期限，暫時無法排序', fresh, remember)
        first = items[dated[0]]
        ref = remember(dated, focus=dated[0])
        rows = [f"{label} · 建議先處理「{line_text(first['title'],70)}」",
                f"{line_text(first['course_title'],55)} · {due_text(first)}",
                '這份最早到期，' + conversation.relative_time(first['due_ts'],now) + '。']
        choices = []
        for index,key in enumerate(dated[:3],1):
            row = items[key]
            if index > 1:
                rows.append(f"{index}. {line_text(row['title'],60)} · {due_text(row)}")
            choices.append(button(line_text(f"{index}. {row['title']}",20),str(index),ref))
        if missing + len(keys) > len(dated):
            rows.append('未標期限的項目未列入排序。')
        return self.reply('\n'.join([*rows, fresh]), choices + [say('全部待處理','我的作業')])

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
        if not done(item) and item.get('due_ts'):
            rows.append(conversation.relative_time(item['due_ts'],now))
        if not item.get('todo'):
            count, total = item.get('submitted_count'), item.get('participant_count')
            if count is not None and total and 0 <= count <= total:
                rows.append(f'已繳交 {count}／{total} 人（{count/total:.0%}），還有 {total-count} 人未交。')
            else:
                rows.append('目前沒有繳交人數資料。')
            url = assignment_link(self.service.home_url, item)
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

    def announcements(self, owner, target, courses, text, now, item=None):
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
            choices.append(self.files.reader.news_button(owner,target,post,f'閱讀公告 {num}'))
            if num == 3:
                break
        if not rows:
            rows.append('已同步的公告中找不到相關資料，部分公告可能只有標題。')
        if item:
            rows.append(f"作業清單 · {due_text(item)}")
        if choices:
            rows.append('點下方「閱讀公告」在聊天室看內文及附件。未更動期限。')
        rows.append(freshness(cache.get('fetched_at'), now, cache.get('status') != 'success'))
        choices.append(link('課程訊息', urljoin(self.service.home_url, '/courses/announcements')))
        return self.reply('\n\n'.join(rows), choices)
