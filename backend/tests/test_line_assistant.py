"""Synthetic accounts and fake transports only. No school, model or LINE traffic."""
import json
import os
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from sqlalchemy import select, update
from tests import test_line_reminder_menu as reminders
from e3_tracker.assignments.domain import line_semantics
from e3_tracker.assignments.domain.line_assistant import command, reminder_time
from e3_tracker.assignments.domain.notifications import digest
from e3_tracker.assignments.persistence.assignment_actions import work_plans
from e3_tracker.assignments.persistence.notification_schema import line_assistant
from e3_tracker.assignments.services.collector import current_semester_key
from e3_tracker.platform.constants import TAIPEI_TZ


class AssistantTests(unittest.TestCase):
    fixture = reminders.LineReminderMenuTests
    tearDown = fixture.tearDown
    menu = fixture.menu
    seed = fixture.seed
    item = fixture.item
    result = fixture.result
    webhook = fixture.webhook
    choices = fixture.choices

    def setUp(self):
        with patch.dict(os.environ, {'E3_ADMIN_USER_ID': 'student', 'E3_LINE_ASSISTANT': '1',
                                     'E3_LINE_ASSISTANT_USERS': 'other,second-admin'}):
            self.fixture.setUp(self)
        self.service.home_url = 'https://www.e3hwtool.space/'
        self.delivery = self.app.extensions['e3_line_assistant']
        self.bot = self.delivery.assistant
        _, self.hw, self.key, self.target = self.menu()
        self.ask('開啟助理')

    def ask(self, text):
        return self.bot.handle(command(text), self.target)

    def click(self, msg, index=0):
        return self.bot.handle(self.choices(msg)[index]['data'], self.target, postback=True)

    def save(self, *items, stale=False):
        self.storage.save_user_cache('student', {'ts': self.now-3600 if stale else self.now,
                                                'result': self.result(*items)})

    def plans(self):
        return self.storage.assignment_action_records('student', work_plans)

    def test_webhook_opt_in_controls_legacy_keywords_and_retries(self):
        self.ask('關閉助理')
        def send(text, **kw):
            event = {'source': {'type': 'user', 'userId': self.target}, 'replyToken': 'fake',
                     'type': 'message', 'message': {'type': 'text', 'text': text}, **kw}
            self.assertEqual(self.webhook(event).status_code, 200)
        with patch.object(self.service, 'line_request') as reply, patch.object(
                self.delivery.pool, 'submit', side_effect=lambda fn,*args: fn(*args)):
            send('通知說明')
            send('我有問題要回報')
            send('我今天有什麼作業？', source={'type': 'group','userId':self.target})
            reply.assert_not_called()
            send('今天有什麼作業？')
            self.assertIn('隱私權政策', str(reply.call_args))
            self.assertNotIn('HW1', str(reply.call_args))
            send('開啟助理')
            send('我的作業', webhookEventId='same')
            self.assertIn('HW1', str(reply.call_args))
            send('我的作業', webhookEventId='same')
            send('我的作業', deliveryContext={'isRedelivery': True})
            self.assertEqual(reply.call_count, 3)
            self.assertTrue(all(call.args[0] == 'reply' for call in reply.call_args_list))
            send('設定提醒')
            self.assertIn('選擇要提醒',str(reply.call_args))
            send('關閉助理')
            self.assertTrue(self.storage.notification_preferences('student')['preferences']['line_enabled'])
        self.assertIsNone(self.bot.state.read('student',digest(self.target))[0])

    def test_followup_reloads_numbers_but_never_reorders_previous_page(self):
        self.save(self.hw, self.item('HW2', days=1), self.item('HW3', days=2))
        page = self.ask('還有哪些作業沒寫？')
        self.assertIn('1. HW2', page['text'])
        self.save(self.hw, self.item('HW2', days=3, submitted_count=42, participant_count=60),
                  self.item('HW3',days=2))
        detail = self.ask('第一個有多少人交了？')
        self.assertIn('HW2',detail['text'])
        self.assertIn('42／60 人（70%）',detail['text'])
        self.assertIn('已失效', self.click(page)['text'])
        self.save(self.hw)
        self.assertIn('重新查詢',self.ask('那份繳交狀態')['text'])

    def test_state_expiration_unsend_rebind_and_no_message_storage(self):
        self.ask('我的作業')
        with self.storage._engine.begin() as conn:
            content = conn.execute(select(line_assistant.c.context)).scalar_one()
            self.assertNotIn('HW1', content)
            self.assertEqual(json.loads(content)['keys'], [self.key])
            conn.execute(update(line_assistant).values(expires_at=self.now-1))
        self.assertIn('重新查詢',self.ask('第一份')['text'])
        self.ask('我的作業')
        self.bot.handle('', self.target, unsend=True)
        self.assertIn('重新查詢', self.ask('第一份')['text'])
        self.ask('我的作業')
        self.storage.unlink_line(username='student')
        self.assertIsNone(self.ask('我的作業'))
        self.storage.consume_line_link_code(self.storage.create_line_link_code('student'), self.target)
        self.assertIn('啟用',self.ask('第一份')['text'])

    def test_effective_due_stale_cache_completion_overdue_and_undated(self):
        self.save(self.hw, self.item('HW2',days=-2),self.item('Done',completed=True),
                  self.item('HW3',due_ts=None), self.item('Graded',grade_text='100'), stale=True)
        self.storage.set_personal_deadline('student',self.key,self.now+3600)
        page = self.ask('我的作業')['text']
        self.assertIn('個人',page)
        self.assertIn('E3 ',page)
        self.assertIn('30 分鐘',page)
        for field in ('HW2', 'Graded', 'Done','100'):
            self.assertNotIn(field,page)
        self.assertIn('HW2',self.ask('逾期未交')['text'])
        self.assertIn('HW3',self.ask('未標期限')['text'])
        self.assertIn('Done',self.ask('已完成')['text'])

    def test_date_boundaries_in_taipei(self):
        start = datetime.fromtimestamp(self.now,TAIPEI_TZ).replace(hour=0,minute=0,second=0,microsecond=0)
        tomorrow = int((start+timedelta(days=1)).timestamp())
        self.save(self.item('HW8',due_ts=tomorrow),self.item('HW9',due_ts=tomorrow+86400))
        text = self.ask('明天有什麼要交的？')['text']
        self.assertIn('HW8', text)
        self.assertNotIn('HW9',text)
        self.assertIn('HW9',self.ask('後天作業')['text'])

    def test_clock_is_explicit_and_never_guesses(self):
        now = TAIPEI_TZ.localize(datetime(2026,12,17,8,0)).timestamp()
        for text, expected in [('今天晚上八點提醒我', '17 20:00'), ('那明晚八點半提醒我','18 20:30'),
                               ('後天早上9點提醒我','19 09:00'), ('明天19:30提醒我','18 19:30')]:
            with self.subTest(text=text):
                stamp = reminder_time(text,now)
                self.assertIsNotNone(stamp)
                self.assertEqual(datetime.fromtimestamp(stamp,TAIPEI_TZ).strftime('%d %H:%M'), expected)
        for text in ('八點提醒我','下週五晚上八點提醒我','20:90提醒我','兩小時後提醒我',
                     '提醒我','晚上八點或九點提醒我','晚上八點一刻提醒我','大後天晚上八點提醒我',
                     '每天晚上八點提醒我', '明天或後天晚上八點提醒我'):
            self.assertIsNone(reminder_time(text,now),text)

    def test_reminder_draft_confirmation_and_replay(self):
        self.ask('HW1 幾點截止？')
        draft = self.ask('那明天晚上八點提醒我')
        self.assertIn('20:00', draft['text'])
        self.assertEqual(self.plans(),{})
        self.assertIn('已設定',self.click(draft)['text'])
        self.assertIn('失效',self.click(draft)['text'])
        self.assertEqual(len(self.plans()),1)
        self.assertIn('已安排過',self.click(self.ask('明晚八點提醒我寫HW1'))['text'])
        self.assertEqual(len(self.plans()),1)

    def test_change_before_confirmation_and_cancel(self):
        draft = self.ask('明晚八點提醒我寫HW1')
        self.click(draft,1)
        self.assertIn('失效', self.click(draft)['text'])
        draft = self.ask('明晚八點提醒我寫HW1')
        self.storage.set_personal_deadline('student', self.key, self.now+600)
        self.assertIn('變更', self.click(draft)['text'])
        self.assertEqual(self.plans(),{})

    def test_announcement_lookup_is_scoped_to_course_and_title(self):
        semester = current_semester_key()
        attempt = self.storage.claim_course_announcement_refresh('student',semester)
        posts = [dict(key=f'{cid}:{i}', course_id=cid, course_title='Test', title=title, content='PRIVATE BODY',
                      updated_ts=self.now, url=f'https://e3p.nycu.edu.tw/mod/forum/discuss.php?d={i}')
                 for i,(cid,title) in enumerate([(1,'HW1 延長期限'),(2,'HW1 延期其他班'),(1,'HW10 延期')],1)]
        self.storage.finish_course_announcement_refresh('student', semester, attempt, posts, {1,2})
        reply = self.ask('老師有說 HW1 可以晚交嗎')
        self.assertIn('HW1 延長期限', reply['text'])
        self.assertNotIn('其他班',reply['text'])
        self.assertNotIn('HW10',reply['text'])
        self.assertNotIn('PRIVATE',reply['text'])
        self.assertEqual(self.choices(reply)[0]['type'], 'postback')
        self.assertNotIn('discuss.php', str(self.choices(reply)))
        self.assertIn('PRIVATE BODY',self.click(reply)['text'])
        self.assertEqual(self.plans(),{})

    def test_no_external_requests_and_pagination(self):
        self.save(*[self.item(f'HW{i}',days=i) for i in range(1,10)])
        with patch('requests.sessions.Session.request', side_effect=AssertionError('unexpected network')):
            page = self.ask('我的作業')
            self.assertEqual(len(self.choices(page)),10)
            self.assertIn('HW7', self.click(page,6)['text'])
            self.assertIn('HW8', self.ask('第二份')['text'])
            with patch.object(self.bot.files,'assistant_search',return_value={'ok':True}) as find:
                self.ask('幫我找微積分的講義')
                find.assert_called_once_with('student', self.target, '微積分')

    def test_natural_attachment_search_excludes_private_mail(self):
        data = dict(semester=current_semester_key(), courses=[], running=False, initialized=True, items=[
            dict(course_id=1,course_title='微積分', title=name, filename=name, type='pdf', id=index,
                 url=f'https://e3p.nycu.edu.tw/pluginfile.php/42/{index}.pdf',
                 origins=[{'kind':kind,'title':'微積分'}])
            for index,(name,kind) in enumerate([('notes.pdf','course'),('private.pdf','mail')])])
        with patch.object(self.bot.files, '_snapshot',return_value=data):
            answer = str(self.ask('幫我找微積分的講義'))
        self.assertIn('notes.pdf',answer)
        self.assertNotIn('private.pdf',answer)
        self.assertNotIn('lf:',answer)

    def test_disable_and_restrict_pilot(self):
        self.assertTrue(self.bot.available('student'))
        self.assertFalse(self.bot.available('other'))
        self.assertFalse(self.bot.available(None))
        self.bot.admin_user_id = ''
        self.assertFalse(self.bot.available(''))
        self.assertIsNone(self.ask('我的作業'))
        self.bot.enabled = False
        self.bot.admin_user_id = 'student'
        self.assertIsNone(self.ask('我的作業'))

    def test_same_hw_in_two_courses_and_explicit_course_disambiguation(self):
        ds = self.item('HW1', course_title='資料結構')
        calc = self.item('HW1', course_id=2, course_title='微積分')
        result = self.result(ds)
        result['courses'][0]['title'] = '資料結構'
        result['courses'].append({'id': 2, 'title': '微積分', 'semester_key': current_semester_key(),
                                  'assignments': [calc]})
        result['all_assignments'].append(calc)
        self.storage.save_user_cache('student', {'ts': self.now, 'result': result})
        for query in ('HW1幾點截止','幫我提醒明晚八點寫HW1','老師有說HW1可以晚交嗎'):
            response = self.ask(query)
            self.assertIn('微積分',response['text'])
            self.assertIn('資料結構',response['text'])
            self.assertNotIn('確認提醒',str(response))
        answer = self.ask('資結HW1幾點截止')['text']
        self.assertIn('資料結構',answer)
        self.assertNotIn('微積分',answer)
        self.assertEqual(self.plans(),{})

    def test_announcement_excerpts_preserve_negation_and_real_deadline(self):
        semester = current_semester_key()
        attempt = self.storage.claim_course_announcement_refresh('student',semester)
        post = dict(key='1:31',course_id=1,course_title='Test',title='HW1 作業說明',
                    content='本次不接受遲交。\n同學資料不要引用。',updated_ts=self.now,
                    url='https://e3p.nycu.edu.tw/mod/forum/discuss.php?d=31')
        self.storage.finish_course_announcement_refresh('student', semester, attempt, [post], {1})
        reply = self.ask('HW1可以晚交嗎？')
        self.assertIn('「本次不接受遲交。」', reply['text'])
        self.assertNotIn('同學資料',reply['text'])
        self.assertIn('作業清單',reply['text'])
        self.assertEqual(self.storage.personal_deadline_overrides('student'),{})
        self.assertEqual(self.plans(),{})

    def test_custom_todos_have_no_assignment_actions(self):
        self.storage.upsert_custom_todo('student',dict(uid='custom:abc', title='帶實驗衣',
                                                       course='實驗',due_ts=self.now+3600))
        response = self.ask('我的待辦')
        self.assertIn('帶實驗衣', response['text'])
        self.assertNotIn('開啟作業', str(response))
        self.assertNotIn('確認提醒', str(self.ask('明晚八點提醒我')))
        self.assertEqual(self.plans(),{})

    def test_cross_binding_buttons_and_concurrent_answers(self):
        draft = self.ask('明晚八點提醒我寫HW1')
        self.storage.save_web_session('other-session','other')
        target = 'U'+'b'*32
        self.storage.consume_line_link_code(self.storage.create_line_link_code('other'), target)
        self.bot.handle('開啟助理',target)
        bad = self.bot.handle(self.choices(draft)[0]['data'],target,postback=True)
        self.assertIsNone(bad)
        self.assertEqual(self.plans(),{})
        rev, state = self.bot.state.read('student',digest(self.target))
        self.ask('清除對話')
        with self.assertRaises(ValueError):
            self.bot.state.save(digest(self.target),rev,state)
        self.assertEqual(self.bot.state.read('student',digest(self.target))[1],{})

    def test_reminder_webhook_confirm_delivers_exactly_once(self):
        event = {'type':'message','source':{'type':'user','userId':self.target},
                 'message':{'type':'text','text':'明晚八點提醒我寫HW1'},'replyToken':'test'}
        with patch.object(self.service, 'line_request') as send, patch.object(
                self.delivery.pool,'submit',side_effect=lambda fn,*args: fn(*args)):
            self.webhook(event)
            draft = send.call_args.args[1]['messages'][0]
            data = self.choices(draft)[0]['data']
            self.assertEqual(self.plans(),{})
            click = dict(event, type='postback',postback={'data':data})
            self.webhook(click)
            self.assertIn('已設定', str(send.call_args))
            self.webhook(click)
            self.assertIn('失效', str(send.call_args))
            self.assertEqual(len(self.plans()),1)

    def test_discoverable_on_settings_only_for_allowed_accounts(self):
        self.assertIn('E3 助理', self.client.get('/settings/notifications').get_data(as_text=True))
        self.bot.admin_user_id = 'not-student'
        self.assertNotIn('E3 助理', self.client.get('/settings/notifications').get_data(as_text=True))

    def test_exclusive_pilot_ignores_other_accounts_and_keeps_existing_menu(self):
        draft = self.ask('明晚八點提醒我寫HW1')
        data = self.choices(draft)[0]['data']
        with patch.object(self.delivery.pool, 'submit') as submit, patch.object(self.service, 'line_request') as send:
            for i, name in enumerate(('other', 'second-admin', None)):
                target = 'U' + 'bcd'[i] * 32
                if name:
                    self.storage.save_web_session('session-' + name, name, is_admin=name == 'second-admin')
                    self.storage.consume_line_link_code(self.storage.create_line_link_code(name), target)
                    self.assertEqual(self.storage.line_reminder_owner(digest(target)), name)
                    with self.client.session_transaction() as session:
                        session['session_token'] = 'session-' + name
                    page = self.client.get('/settings/notifications')
                    self.assertEqual(page.status_code, 200)
                    self.assertNotIn('E3 助理', page.get_data(as_text=True))
                base = {'type':'message', 'source':{'type':'user','userId':target}, 'replyToken':'fake'}
                for text in ('E3 助理','開啟助理','今天作業','清除對話','關閉助理','第一份','幫我找微積分的講義'):
                    self.assertEqual(self.webhook(dict(base, message={'type':'text','text':text})).status_code, 200)
                self.webhook(dict(base, type='postback', postback={'data':data}))
                self.webhook(dict(base, type='unsend'))
                if name:
                    self.assertEqual(self.bot.state.read(name,digest(target)), (None,{}))
            submit.assert_not_called()
            send.assert_not_called()
            self.assertEqual(self.plans(), {})
            self.webhook({'type':'message','source':{'type':'user','userId':'U'+'b'*32},
                          'replyToken':'fake','message':{'type':'text','text':'設定提醒'}})
            send.assert_called_once()
            self.assertIn('LINE 通知目前關閉', str(send.call_args))

    def test_do_not_send_pending_private_answers_after_opt_out(self):
        event = {'replyToken':'test', 'type':'message','source':{'type':'user','userId':self.target},
                 'message':{'type':'text','text':'我的作業'}}
        with patch.object(self.service,'line_request') as send, patch.object(self.delivery.pool,'submit') as submit:
            self.webhook(event)
            fn, *args = submit.call_args.args
            self.ask('關閉助理')
            fn(*args)
            send.assert_not_called()

    def test_free_form_webhook_and_rapid_followups(self):
        self.save(self.item('HW1', days=1), self.item('HW2', days=2))
        with patch.object(self.service, 'line_request') as send, patch.object(
                self.delivery.pool, 'submit') as submit:
            for text in ('我還欠老師什麼？', '那第二個呢', '還剩多久？', '嗨'):
                self.webhook({'replyToken':'fake', 'type':'message',
                              'source':{'type':'user','userId':self.target},
                              'message':{'type':'text','text':text}})
            self.assertEqual(submit.call_count, 4)
            for call in submit.call_args_list:
                fn, *args = call.args
                fn(*args)
            self.assertEqual(send.call_count,4)
            self.assertIn('HW1', str(send.call_args_list[0]))
            self.assertIn('HW2', str(send.call_args_list[1]))
            self.assertIn('還剩', str(send.call_args_list[2]))
            self.assertIn('嗨', str(send.call_args_list[3]))

    def test_priority_scope_detail_and_progress(self):
        self.save(self.item('HW1',days=1), self.item('HW2',days=2,submitted_count=12,participant_count=30),
                  self.item('HW3',completed=True))
        self.assertIn('建議先處理「HW1」', self.ask('我現在該優先處理哪個')['text'])
        self.assertIn('HW2', self.ask('那第二個呢')['text'])
        self.assertIn('12／30', self.ask('其他同學交了嗎')['text'])
        self.assertIn('HW2', self.ask('剩多少時間')['text'])
        self.assertIn('HW1', self.ask('上一份')['text'])
        self.assertIn('1／3', self.ask('這學期的進度如何')['text'])
        self.assertIn('HW2', self.ask('你可以幫我看看我有什麼要交嗎')['text'])
        tomorrow = self.ask('那明天呢')['text']
        self.assertIn('HW1', tomorrow)
        self.assertNotIn('HW2', tomorrow)
        self.assertIn('無法可靠回答',self.ask('今天天氣如何')['text'])
        self.assertEqual(self.plans(), {})

    def test_unclear_question_preserves_selection_without_model(self):
        with patch('e3_tracker.assignments.domain.line_conversation.predict',return_value=''):
            self.ask('我的作業')
            self.assertIn('你是在問「HW1」', self.ask('嗯嗯所以咧')['text'])
            self.assertIn('HW1', self.ask('還剩多久')['text'])
            self.ask('清除對話')
            self.assertIn('還沒弄清楚', self.ask('嗯嗯所以咧')['text'])

    def test_week_is_not_a_reference_to_previous_assignment(self):
        self.save(self.item('HW1', days=8))
        self.ask('我的作業')
        week = self.ask('這個星期要忙什麼')['text']
        self.assertIn('本週', week)
        self.assertIn('本週', self.ask('這週做了多少了')['text'])
        self.assertIn('建議先處理', self.ask('我該先把哪門搞定')['text'])

    @unittest.skipUnless((line_semantics.ROOT/'intent_vectors.npy').is_file(), 'requires offline model')
    def test_offline_paraphrase_without_keyword(self):
        question = '我剛到家該從哪裡開始寫'
        self.assertEqual(line_semantics.predict(question), 'urgent')
        self.assertIn('建議先處理「HW1」', self.ask(question)['text'])
        self.assertEqual(self.plans(), {})

    def test_help_and_customer_support_never_pass_as_queries(self):
        self.assertEqual(command('E3 助理'),'E3助理')
        for text in ('綁定教學','通知說明','回報問題','作業提醒收不到','這個有錯誤',
                     '登入失敗','作業異常','我的作業密碼','取消提醒','不要提醒我了','麻煩幫忙'):
            self.assertFalse(command(text),text)
