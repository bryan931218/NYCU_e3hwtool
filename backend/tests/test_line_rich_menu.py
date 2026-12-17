"""Offline rich menu publication contract, with no real LINE calls."""
import unittest
from unittest.mock import Mock

from e3_tracker.assignments.services.line_rich_menu import API,CONTENT,IMAGE,RichMenuRelease,menu_spec


class RichMenuTests(unittest.TestCase):
    def setUp(self):
        self.release = RichMenuRelease(Mock(line_bot_id='@account'))
        self.session = Mock()
        self.session.request.side_effect=self.call
        self.active = None
        self.manager = False
        self.items = []
        self.key = 'richmenu-'+'a'*32
        self.account = '@account'
        self.upload = 200

    def call(self,method,url,**kwargs):
        self.assertFalse(kwargs['allow_redirects'])
        status,body = 200,{}
        if url==API+'/info':
            body={'basicId':self.account}
        elif url==API+'/user/all/richmenu':
            if self.active:
                body={'richMenuId':self.active}
            elif self.manager:
                status=403
            else:
                status=404
        elif url==API+'/richmenu/list':
            body={'richmenus':self.items}
        elif url==API+'/richmenu/validate':
            self.assertEqual(kwargs['json']['size'],{'width':2500,'height':843})
        elif url==API+'/richmenu':
            self.items.append({**kwargs['json'],'richMenuId':self.key})
            body={'richMenuId':self.key}
        elif url==CONTENT+'/richmenu/'+self.key+'/content':
            self.assertEqual(kwargs['data'],IMAGE.read_bytes())
            status=self.upload
        elif url==API+'/user/all/richmenu/'+self.key:
            self.active=self.key
        else:
            raise AssertionError('Unexpected LINE request')
        response=Mock(status_code=status)
        response.json.return_value=body
        return response

    def test_matching_areas_and_safe_restarts(self):
        image=IMAGE.read_bytes()
        self.assertLess(len(image),1000000)
        self.assertEqual(int.from_bytes(image[16:20],'big'),2500)
        self.assertEqual(int.from_bytes(image[20:24],'big'),843)
        areas=menu_spec(image)['areas']
        self.assertEqual([a['bounds']['x'] for a in areas],[0,625,1250,1875])
        self.assertEqual([a['action'].get('data',a['action'].get('text')) for a in areas],
                         ['lm:work','找附件','lm:news','設定作業提醒'])
        self.release.install(self.session)
        self.assertEqual(self.release.state,'verified')
        self.assertEqual(self.active,self.key)
        self.release.install(self.session)
        self.assertEqual(len(self.items),1)
        self.active=None
        other=RichMenuRelease(self.release.service)
        other.install(self.session)
        self.assertEqual(other.state,'not-default')
        self.assertIsNone(self.active)

    def test_manager_default_is_preserved_as_fallback(self):
        self.manager=True
        self.release.install(self.session)
        self.assertEqual(self.active,self.key)
        self.assertEqual(self.release.state,'verified')
        self.assertNotIn('DELETE',[c.args[0] for c in self.session.request.call_args_list])

    def test_upload_forbidden_is_still_an_error(self):
        self.manager=True
        self.upload=403
        with self.assertRaises(ValueError):
            self.release.install(self.session)
        self.assertEqual(self.release.state,'image-403')
        self.assertIsNone(self.active)

    def test_wrong_bot_or_failed_upload_keeps_old_default(self):
        self.active = 'original'
        self.account = '@another'
        self.release.install(self.session)
        self.assertEqual(self.release.state,'account-mismatch')
        self.assertEqual(self.items,[])
        self.account = '@account'
        self.upload = 400
        with self.assertRaises(ValueError):
            self.release.install(self.session)
        self.assertEqual(self.active,'original')
