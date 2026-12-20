"""Synthetic LINE, Moodle and attachment transport tests."""
import re
import unittest
from unittest.mock import patch, MagicMock
from urllib.parse import urlsplit

from tests import test_line_assistant as fixtures
from tests.security_helpers import csrf_client
from e3_tracker.assignments.services.collector import current_semester_key
from e3_tracker.assignments.services import line_documents as docs

BASE = 'https://e3p.nycu.edu.tw'
FILE = BASE+'/pluginfile.php/321/mod_forum/attachment/123/%E8%AC%9B%E7%BE%A9.pdf?forcedownload=1'
VIEW = '/line/attachment'


class ReadingTests(unittest.TestCase):
    fake = fixtures.AssistantTests
    fixture = fake.fixture
    menu, seed, webhook = fake.menu, fake.seed, fake.webhook
    ask, click, choices = fake.ask, fake.click, fake.choices
    result, item = fake.result, fake.item
    tearDown = fake.tearDown

    def setUp(self):
        self.fake.setUp(self)
        self.term = current_semester_key()
        self.guest = csrf_client(self.app)
        self.reader = self.bot.files.reader

    def post(self, cached=True):
        attempt = self.storage.claim_course_announcement_refresh('student',self.term)
        post = dict(key='1:31',course_id=1,course_title='Test',title='HW1 作業說明',
                    updated_ts=self.now,url=BASE+'/mod/forum/discuss.php?d=31')
        if cached:
            post.update(content='課程內容\n'+'中文'*1040+'最後一行',links=[dict(title='教材',url=FILE)])
        self.storage.finish_course_announcement_refresh('student',self.term,attempt,[post],{1})
        return self.ask('最新公告')

    def card(self):
        news = self.post()
        detail = self.click(news)
        self.assertIn('課程內容',detail['text'])
        self.assertIn('最後一行',self.click(detail)['text'])
        return self.click(detail,1)

    def parse_card(self,card):
        rows = card['contents']['body']['contents']
        self.assertNotIn('pluginfile.php',str(card))
        url = urlsplit(rows[0]['action']['uri'])
        self.assertEqual(url.path,VIEW)
        self.assertEqual(url.query,'pdf=1')
        download = urlsplit(rows[1]['action']['uri'])
        self.assertEqual(download.fragment,url.fragment)
        self.assertEqual(download.query,'openExternalBrowser=1&download=1')
        self.assertLess(len(url.geturl()),1000)
        return dict(grant=url.fragment,pin=re.search('[0-9]{6}',rows[-1]['text'])[0])

    def test_inline_announcement_links_and_file_once(self):
        with patch.object(self.reader.files.news,'content',side_effect=AssertionError):
            payload = self.parse_card(self.card())
        self.assertEqual(self.guest.get(VIEW).status_code,200)
        with patch('e3_tracker.assignments.services.line_reading.fetch_document',
                   return_value=('HW.pdf',b'%PDF-test')) as fetch:
            self.assertEqual(self.guest.post(VIEW,json={**payload,'pin':''}).status_code,401)
            self.assertEqual(self.guest.post(VIEW,json={**payload,'grant':payload['grant']+'!'}).status_code,410)
            fetch.assert_not_called()
            response = self.guest.post(VIEW,json=payload)
            self.assertEqual(response.status_code,200,response.data)
            self.assertEqual(response.data,b'%PDF-test')
            self.assertIn('no-store',response.headers['Cache-Control'])
            self.assertIn('HttpOnly',response.headers['Set-Cookie'])
            self.assertEqual(self.guest.post(VIEW,json=payload).status_code,410)
            fetch.assert_called_once()
            self.assertEqual(fetch.call_args.args[1]['username'],'student')
            later = self.parse_card(self.bot.files.handle_text('找附件 講義',self.target))
            self.assertEqual(self.guest.post(VIEW,json={**later,'pin':''}).status_code,200)

    def test_separate_download_rechecks_access_and_uses_the_original_bytes(self):
        payload = self.parse_card(self.card())
        browser = csrf_client(self.app)
        with patch('e3_tracker.assignments.services.line_reading.fetch_document',
                   return_value=('題目.pdf',b'%PDF-original')) as fetch:
            self.assertEqual(self.guest.post(VIEW,json=payload).status_code,200)
            self.assertEqual(browser.post(VIEW,json={**payload,'pin':'','check':True}).status_code,401)
            self.assertEqual(browser.post(VIEW,data={**payload,'pin':'x'}).status_code,401)
            saved = browser.post(VIEW,data=payload)
            self.assertEqual(saved.data,b'%PDF-original')
            self.assertIn('attachment;',saved.headers['Content-Disposition'])
            self.assertIn('%E9%A1%8C%E7%9B%AE.pdf',saved.headers['Content-Disposition'])
            self.assertEqual(browser.post(VIEW,data=payload).status_code,410)
            fetch.assert_called_once()
            new = self.parse_card(self.bot.files.handle_text('找附件 講義',self.target))
            self.assertTrue(browser.post(VIEW,json={**new,'pin':'','check':True}).json['ok'])
            self.ask('關閉助理')
            self.assertEqual(browser.post(VIEW,data=new).status_code,410)

    def test_unseen_announcement_fetch_on_explicit_click_only(self):
        with patch.object(self.reader.files.news,'content',return_value={'content':'完整內文','links':[]}) as fetch:
            news = self.post(False)
            fetch.assert_not_called()
            action = self.choices(news)[0]['data']
            with patch.object(self.delivery.pool,'submit',side_effect=lambda fn,*args:fn(*args)),patch.object(
                    self.service,'line_request') as send:
                self.webhook(dict(type='postback',replyToken='fake',postback={'data':action},
                                  source={'type':'user','userId':self.target}))
                self.assertIn('完整內文',str(send.call_args))
            self.assertIn('完整內文',self.click(news)['text'])
            fetch.assert_called_once()
            self.assertFalse(self.storage.load_course_announcements('student',self.term)['items'][0].get('read_at'))
            self.ask('清除對話')
            with self.assertRaises(ValueError):
                self.click(news)

    def test_menu_uses_private_answers_only_for_enabled_admin(self):
        self.post()
        def tap(button):
            self.webhook(dict(type='postback',replyToken='fake',postback={'data':button},
                              source={'type':'user','userId':self.target}))
            return str(send.call_args)
        with patch.object(self.delivery.pool,'submit',side_effect=lambda fn,*args:fn(*args)),patch.object(
                self.service,'line_request') as send:
            self.assertIn('HW1',tap('lm:work'))
            self.assertIn('閱讀公告',tap('lm:news'))
            self.ask('關閉助理')
            self.assertNotIn('HW1',tap('lm:work'))
            self.assertIn('/courses/announcements',tap('lm:news'))
            self.assertNotIn('閱讀公告',str(send.call_args))
        response = self.guest.get('/line/menu.png')
        self.assertEqual(response.headers['X-Line-Menu'],'idle')
        response.close()

    def test_disabling_unlink_expiration_wrong_viewer_and_wrong_pin(self):
        payload = self.parse_card(self.card())
        with patch('e3_tracker.assignments.services.line_reading.fetch_document') as fetch:
            with patch('cryptography.fernet.time.time',return_value=self.now+360):
                self.assertEqual(self.guest.post(VIEW,json=payload).status_code,410)
            self.storage.save_web_session('other-web','other')
            with self.client.session_transaction() as session:
                session['session_token']='other-web'
            self.assertEqual(self.client.post(VIEW,json=payload).status_code,410)
            for i in range(5):
                self.assertEqual(self.guest.post(VIEW,json={**payload,'pin':'x'}).status_code,401)
            self.assertEqual(self.guest.post(VIEW,json=payload).status_code,410)
            another = self.parse_card(self.ask('請找講義'))
            self.ask('關閉助理')
            self.assertEqual(self.guest.post(VIEW,json=another).status_code,410)
            self.ask('開啟助理')
            self.assertEqual(self.guest.post(VIEW,json=another).status_code,410)
            self.storage.unlink_line(username='student')
            self.assertEqual(self.guest.post(VIEW,json=another).status_code,410)
            fetch.assert_not_called()

    def test_file_allowlist(self):
        self.assertTrue(docs.direct_file(FILE,BASE))
        for url in [FILE.replace('mod_forum','user'),FILE+'&token=secret',FILE.replace('e3p.','attacker.'),
                    FILE.replace('123/','../'),FILE.replace('123/','%252e%252e/'),
                    BASE+'/login/index.php',BASE+'/pluginfile.php/321/assignsubmission_file/submission_files/1/a']:
            self.assertIsNone(docs.direct_file(url,BASE),url)
        self.assertFalse(docs.eligible({'url':FILE,'origins':[{'kind':'course'},{'kind':'mail'}]},BASE))

    def test_moodle_resource_redirects_and_api_verification(self):
        item = {'course_id':1,'url':BASE+'/mod/resource/view.php?id=17','origins':[{'kind':'course'}]}
        client = MagicMock()
        client.deadline = float('inf')
        redirect, response = MagicMock(), MagicMock()
        redirect.is_redirect=True
        redirect.headers={'Location':FILE}
        response.status_code=200
        response.headers={'Content-Type':'application/pdf'}
        response.iter_content.return_value=[b'%PDF-test']
        def get(*args,**kwargs):
            cm = MagicMock()
            cm.__enter__.return_value=redirect if args[0]==item['url'] else response
            return cm
        client.session.get.side_effect=get
        with patch.object(docs,'news_client',return_value=client):
            self.assertEqual(docs.fetch_document(self.reader.files,{'moodle_session':'fake'},item),('講義.pdf',b'%PDF-test'))
            redirect.headers={'Location':'https://example.com/x'}
            with self.assertRaises(docs.FileUnavailable):
                docs.fetch_document(self.reader.files,{'moodle_session':'fake'},item)
            client.verified=False
            with patch.object(docs,'verified_site_info') as verify:
                docs.fetch_document(self.reader.files,{'username':'student','moodle_token':'fake','moodle_user_id':2},
                                    {**item,'url':FILE})
                verify.assert_called_once()
                self.assertIn('/webservice/pluginfile',client.session.get.call_args.args[0])
                self.assertFalse(client.session.get.call_args.kwargs['allow_redirects'])
                self.assertNotIn('fake',client.session.get.call_args.args[0])
