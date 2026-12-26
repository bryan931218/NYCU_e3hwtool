"""Local time, real notification queue and simulated LINE transport."""
import json
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from tests import test_assignment_notifications as notifications, test_line_reminder_menu as reminders
from e3_tracker.assignments.domain.line_daily import brief, window
from e3_tracker.assignments.domain.notifications import digest,validate_preferences
from e3_tracker.assignments.services.collector import current_semester_key
from e3_tracker.platform.constants import TAIPEI_TZ

SETTINGS='/api/notifications/settings'


class DailyTests(unittest.TestCase):
    fixture=notifications.NotificationTests
    tearDown=fixture.tearDown
    item,result,save,job_rows=fixture.item,fixture.result,fixture.save,fixture.job_rows
    webhook=reminders.LineReminderMenuTests.webhook

    def setUp(self):
        self.fixture.setUp(self)
        self.target='U'+'a'*32
        self.link()
        self.morning=datetime.fromtimestamp(self.now,TAIPEI_TZ).replace(hour=8,minute=0,second=0,microsecond=0)
        self.tick=self.morning.timestamp()
        self.save(self.result(self.item('project',due_ts=self.tick+3600)))

    def link(self):
        self.storage.consume_line_link_code(self.storage.create_line_link_code('student'),self.target)

    def enable(self,**extra):
        prefs=validate_preferences({'line_enabled':True,'line_daily':True,**extra})
        with patch('time.time',return_value=self.tick-500):
            self.storage.save_notification_preferences('student',prefs)

    def incoming(self,question,*,params=None,target=None,source='user',**kw):
        event={'type':'message','source':{'type':source,'userId':target or self.target},'replyToken':'fake',
               'message':{'type':'text','text':question},**kw}
        if question.startswith('ld:'):
            event.update(type='postback',postback={'data':question,'params':params or {}})
        with patch.object(self.service,'line_request') as send:
            self.assertEqual(self.webhook(event).status_code,200)
            if not send.called:
                return None
            self.assertEqual(send.call_args.args[0],'reply')
            return send.call_args.args[1]['messages'][0]

    def current_prefs(self):
        return self.storage.notification_preferences('student')['preferences']

    def test_defaults_web_validation_old_settings_and_master_off(self):
        self.assertFalse(self.current_prefs()['line_daily'])
        self.assertEqual(self.current_prefs()['daily_time'],'08:00')
        self.assertEqual(self.client.get('/api/notifications/daily').status_code,200)
        self.assertFalse(self.job_rows())
        for invalid in ('24:00','9:00','09:60','00:01:00',False,{}):
            self.assertEqual(self.client.post(SETTINGS,json={'daily_time':invalid}).status_code,400)
        prefs={'line_enabled':True,'line_daily':True,'daily_time':'07:45','daily_quiet':True}
        self.assertEqual(self.client.post(SETTINGS,json=prefs).status_code,200)
        self.client.post(SETTINGS,json={'line_enabled':True,'new_assignment':True})
        self.assertTrue(self.current_prefs()['line_daily'])
        self.assertEqual(self.current_prefs()['daily_time'],'07:45')
        self.assertTrue(self.current_prefs()['daily_quiet'])
        self.client.post(SETTINGS,json={'line_enabled':False})
        self.assertFalse(self.current_prefs()['line_daily'])
        self.assertNotIn('_daily_since',self.current_prefs())

    def test_local_midnight_end_and_catch_up(self):
        self.assertIsNone(window({},self.tick))
        prefs={'line_enabled':True,'line_daily':True,'daily_time':'08:00'}
        self.assertIsNone(window(prefs,self.tick-1))
        self.assertEqual(window(prefs,self.tick)[0],str(self.morning.date()))
        self.assertTrue(window(prefs,self.tick+3599))
        self.assertIsNone(window(prefs,self.tick+3600))
        self.assertIsNone(window({**prefs,'_daily_since':self.tick+240},self.tick+250))
        late={**prefs,'daily_time':'23:59'}
        midnight=self.morning.replace(hour=0)+timedelta(days=1)
        self.assertEqual(window(late,midnight.timestamp()-1)[1],midnight.timestamp())
        self.assertIsNone(window(late,midnight.timestamp()))

    def test_scope_deadlines_unread_news_and_busy_day(self):
        local=self.morning.replace(hour=23,minute=30)
        now=local.timestamp()
        semester=current_semester_key()
        items=[self.item('focus',due_ts=now+300),self.item('tomorrow',due_ts=now+1800),
               self.item('done',completed=True),self.item('marked',grade_text='85'),
               self.item('old',semester_key='old'),self.item('secret'),self.item('no due',due_ts=None),
               self.item('late',due_ts=now-30),self.item('earlier',due_ts=now-86400)]
        posts=[{'title':title,'course_id':cid,'read_at':read,'updated_ts':now-3600}
               for title,cid,read in [('release',1,0),('private',2,0),('seen',1,now)]]
        report=brief(self.result(*items),semester,lambda cid,title,url:title,['secret'],
                     [dict(title='notes',due_ts=now+3600,course='Stats')],{'items':posts},now-4000,now)
        self.assertEqual(report['counts'],[1,2,0,0,0,0,0])
        self.assertEqual([i['title'] for i in report['highlights']],['focus','tomorrow','notes'])
        self.assertIn('明天有 2 件',report['insight'])
        self.assertTrue(report['stale'])
        self.assertIn('late',str(report))
        self.assertIn('release',str(report))
        self.assertIn('1 份作業未標期限',str(report))
        for value in ('earlier','secret','private','seen','marked','done'):
            self.assertNotIn(value,str(report))

    def test_preview_no_subscription_chat_controls_and_binding(self):
        self.assertEqual(self.incoming('日報')['type'],'flex')
        self.assertFalse(self.current_prefs()['line_daily'])
        self.assertIsNone(self.incoming('日報',source='group'))
        self.assertIsNone(self.incoming('開啟日報',deliveryContext={'isRedelivery':True}))
        self.assertIn('綁定',self.incoming('日報',target='U'+'b'*32)['text'])
        self.storage.save_notification_preferences('student',validate_preferences({'line_enabled':True,'new_assignment':True}))
        def action(reply,label):
            return next(row['action'] for row in reply['quickReply']['items'] if row['action']['label']==label)
        button=action(self.incoming('日報設定'),'開啟日報')['data']
        self.assertIn('失效',self.incoming(button+'!')['text'])
        on=self.incoming(button)
        self.assertTrue(self.current_prefs()['line_daily'])
        picker=action(on,'調整時間')
        self.assertEqual(picker['mode'],'time')
        self.incoming(picker['data'],params={'time':'09:15'})
        self.assertEqual(self.current_prefs()['daily_time'],'09:15')
        self.assertIn('變更',self.incoming(picker['data'],params={'time':'15:40'})['text'])
        self.incoming('關閉日報')
        self.assertFalse(self.current_prefs()['line_daily'])
        self.assertTrue(self.current_prefs()['new_assignment'])
        self.assertTrue(self.current_prefs()['line_enabled'])
        self.assertFalse(self.job_rows())

    def test_once_per_date_live_data_and_retry(self):
        self.enable()
        self.storage.queue_line_daily(self.tick-1)
        self.assertFalse(self.job_rows())
        self.storage.queue_line_daily(self.tick)
        self.storage.queue_line_daily(self.tick+1)
        self.assertEqual(len(self.job_rows()),1)
        self.assertNotIn('project',self.job_rows()[0]['payload'])
        self.save(self.result(self.item('fresh',due_ts=self.tick+1200)))
        with patch.object(self.service,'line_request',side_effect=[TimeoutError(),None]) as send:
            self.service.dispatch(now=self.tick)
            self.assertEqual(self.job_rows()[0]['state'],'pending')
            self.service.dispatch(now=self.tick+121)
            self.assertEqual(self.job_rows()[0]['state'],'sent')
            self.assertEqual(send.call_count,2)
            self.assertEqual(send.call_args_list[0].args[2],send.call_args.args[2])
            body=send.call_args.args[1]
            self.assertEqual(body['to'],self.target)
            self.assertEqual(len(body['messages']),1)
            card=body['messages'][0]
            self.assertEqual(card['type'],'flex')
            self.assertIn('fresh',str(card))
            self.assertNotIn('fresh',card['altText'])
            self.assertNotIn('project',str(card))
            self.assertLess(len(json.dumps(card).encode()),30000)
            self.storage.queue_line_daily(self.tick+180)
            self.service.dispatch(now=self.tick+181)
            self.assertEqual(send.call_count,2)
            self.storage.queue_line_daily(self.tick+86400)
            self.assertEqual(len(self.job_rows()),2)

    def test_worker_sends_nothing_before_opt_in_and_one_card_after(self):
        self.storage.save_notification_preferences('student',validate_preferences({'line_enabled':True}))
        with patch.object(self.service,'line_request') as send:
            self.service.scan_once()
            send.assert_not_called()
            self.assertEqual(self.job_rows(),[])
            now=datetime.now(TAIPEI_TZ)
            self.storage.save_notification_preferences('student',validate_preferences({
                'line_enabled':True,'line_daily':True,'daily_time':now.strftime('%H:%M')}))
            self.service.scan_once()
            self.service.scan_once()
            send.assert_called_once()
            self.assertEqual(send.call_args.args[0],'push')
            self.assertEqual(self.job_rows()[0]['state'],'sent')

    def test_clock_change_and_disable_during_composition_stop_delivery(self):
        self.enable()
        self.storage.queue_line_daily(self.tick)
        with patch.object(self.service,'line_request') as send:
            self.enable(daily_time='08:30')
            self.service.dispatch(now=self.tick)
            send.assert_not_called()
            tomorrow = self.tick+86400+1800
            self.storage.queue_line_daily(tomorrow)
            def unsubscribe(*args):
                self.storage.save_notification_preferences('student',validate_preferences({'line_enabled':True}))
                return {'available':True,'important':True}
            with patch('e3_tracker.assignments.services.notifications.build_report',side_effect=unsubscribe) as compose:
                self.service.dispatch(now=tomorrow)
                compose.assert_called_once()
            send.assert_not_called()

    def test_quiet_skips_empty_day_but_manual_preview_works(self):
        self.enable(daily_quiet=True)
        self.save(self.result(self.item('later',due_ts=self.tick+5*86400)))
        with patch.object(self.service,'line_request') as send:
            self.storage.queue_line_daily(self.tick)
            self.service.dispatch(now=self.tick)
            send.assert_not_called()
        self.assertEqual(self.job_rows()[0]['state'],'cancelled')
        self.assertIn('later',str(self.incoming('日報')))

    def test_disable_after_queue_rebind_and_stale_buttons(self):
        self.enable()
        self.storage.queue_line_daily(self.tick)
        controls=self.incoming('日報設定')
        self.incoming('關閉日報')
        with patch.object(self.service,'line_request') as send:
            self.service.dispatch(now=self.tick+1)
            send.assert_not_called()
        self.enable()
        self.link()
        self.assertFalse(self.current_prefs()['line_daily'])
        self.enable()
        old=controls['quickReply']['items'][1]['action']['data']
        self.assertIn('變更',self.incoming(old)['text'])
        self.storage.unlink_line(username='student')
        self.assertFalse(self.current_prefs()['line_daily'])

    def test_personal_due_and_unrelated_pending_job_are_preserved(self):
        self.storage.save_notification_preferences('student',validate_preferences({
            'line_enabled':True,'due_reminder':True,'days_before':[1]}))
        task=self.item('later',due_ts=self.tick+3*86400)
        self.save(self.result(task))
        key=digest(self.storage.assignment_uid(1,task['title'],task['url']))
        self.storage.set_personal_deadline('student',key,self.tick+600)
        self.storage.observe_notification_assignments('student',self.result(task),current_semester_key(),now=self.tick)
        self.assertEqual(self.job_rows()[0]['state'],'pending')
        self.client.post(SETTINGS,json={'line_enabled':True,'due_reminder':True,'days_before':[1],'line_daily':True})
        self.assertEqual(self.job_rows()[0]['state'],'pending')
        pending = self.job_rows()
        response = self.client.post(SETTINGS, json={'show_unread_counts': False})
        self.assertTrue(response.json['preferences']['line_daily'])
        self.assertEqual(self.job_rows(), pending)
        from e3_tracker.assignments.services.line_daily import build_report
        report=build_report(self.service,'student',self.tick)
        self.assertTrue(report['highlights'][0]['personal'])
