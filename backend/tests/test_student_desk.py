"""Student desk reads use only the caller's courses and Moodle identity."""
import io
import json
import os
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.parse import urljoin

from bs4 import BeautifulSoup
from flask import url_for

from e3_tracker.platform.application import create_app
from e3_tracker.assignments.services import moodle_api_news
from e3_tracker.assignments.services.desk_context import _related, module_id, _note
from e3_tracker.assignments.services.course_announcements import MoodleNewsClient
from tests.security_helpers import csrf_client

BASE = "https://e3p.nycu.edu.tw"
TASK = {"course_id": 10, "title": "HW1", "course_title": "【115上】資料結構",
        "url": BASE + "/mod/assign/view.php?id=100&scope=assignment", "semester_key": "115-1"}
COURSE = {"id": 10, "title": TASK["course_title"], "semester_key": "115-1", "assignments": [TASK]}


class StudentDeskTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.enterContext(patch.dict(os.environ, {
            "E3_ENV": "development", "RAILWAY_ENVIRONMENT_ID": "", "RAILWAY_ENVIRONMENT_NAME": "",
            "E3_CACHE_DIR": directory.name, "E3_DATABASE_URL": "", "DATABASE_URL": "",
            "E3_CANONICAL_HOST": "", "E3_SESSION_COOKIE_SECURE": "0", "E3_COURSE_OVERVIEW_ENABLED": "1",
            "E3_SESSION_PROFILE_WORKER": "0", "E3_NOTIFICATIONS_WORKER": "0", "E3_YOUTUBE_AUTO_SYNC_ENABLED": "0",
        }))
        with patch("e3_tracker.platform.assets.production_mode", return_value=True):
            self.app = create_app(default_base_url=BASE)
        self.storage = self.app.extensions["e3_storage"]
        self.addCleanup(self.storage._engine.dispose)
        self.client = csrf_client(self.app)
        self.storage.save_web_session("desk", "student", moodle_token="synthetic-test-token", moodle_user_id=15)
        with self.client.session_transaction() as browser:
            browser["session_token"] = "desk"
        self.storage.save_user_cache("student", {"ts": time.time(), "excel_data": "cHJldmlldw==", "result": {
            "courses": [COURSE], "all_assignments": [TASK], "selected_semesters": ["115-1"], "errors": []}})
        self.verify = self.enterContext(patch.object(moodle_api_news, "verified_site_info"))
        self.api = self.enterContext(patch.object(moodle_api_news, "api_call"))

    def read(self, panel, **values):
        return self.client.post("/api/student-desk", json={"panel": panel, "semester": "115-1", **values})

    def context(self, **values):
        return self.client.post("/api/student-desk/context", json={"semester": "115-1", **values})

    def submission_fixture(self, draft=1):
        self.verify.return_value = {"functions": [{"name": "mod_assign_save_submission"},
                                                  {"name": "mod_assign_submit_for_grading"}], "uploadfiles": True}
        self.assignment = dict(id=55, cmid=100, course=10, submissiondrafts=draft, teamsubmission=0, configs=[
            dict(subtype="assignsubmission", plugin=plugin, name=name, value=value)
            for plugin, name, value in [("file", "enabled", "1"), ("file", "filetypeslist", ".pdf, .zip"),
                                         ("onlinetext", "enabled", "1")]])
        self.attempt = dict(canedit=True, caneditowner=True, cansubmit=True, submissionsenabled=True, locked=False,
                            submission=dict(userid=15, assignment=55, status="new", plugins=[]))

        def read(session, base, token, function, **params):
            return {"core_course_get_contents": [{"modules": [{"id": 100, "modname": "assign"}]}],
                    "mod_assign_get_assignments": {"courses": [{"id": 10, "assignments": [self.assignment]}]},
                    "mod_assign_get_submission_status": {"lastattempt": self.attempt, "assignmentdata": {
                        "activity": "<p>繳交規範</p>", "attachments": {"activity": [
                            {"fileurl": BASE + "/pluginfile.php/1/mod_assign/activity/1/spec.pdf", "filename": "spec.pdf"}
                        ]}}}}[function]

        self.api.side_effect = read
        self.write = self.enterContext(patch("e3_tracker.assignments.services.assignment_submission.api_call"))
        self.post = self.enterContext(patch("requests.Session.post"))
        self.upload = self.post.return_value.__enter__.return_value
        self.upload.status_code = 200
        self.upload.json.return_value = [dict(filename="hw.pdf", filesize=3, itemid=222, userid=15, filearea="draft")]
        return self.options()["revision"]

    def options(self):
        result = self.read("assignment", course=10, module=100)
        self.assertEqual(result.status_code, 200, result.json)
        self.assertIn("繳交規範", result.json["content"])
        self.assertIn("spec.pdf", str(result.json["links"]))
        self.assertNotIn("_manifest", result.json)
        return result.json["submission"]

    def send(self, version, **changes):
        return self.client.post("/api/student-desk/submission", data={
            "course": "10", "module": "100", "semester": "115-1", "revision": version,
            "confirm": "1", "action": "save", **changes})

    def test_receipt_has_no_files_content_or_write_authority(self):
        self.submission_fixture()
        self.assignment["duedate"] = 1000
        self.attempt["extensionduedate"] = 2000
        self.attempt["submission"].update(status="draft", timemodified=300, plugins=[
            {"type": "file", "fileareas": [{"files": [{"filename": "private.pdf"}]}]}])
        result = self.read("receipt", course=10, module=100)
        self.assertEqual(result.json, {"ok": True, "state": "draft", "team": False,
                                      "requires_confirmation": False, "modified": 300,
                                      "file_count": 1, "due": 2000})
        self.assertIn("no-store", result.headers["Cache-Control"])
        self.attempt.update(teamsubmission={"status": "submitted", "assignment": 55},
                            submissiongroupmemberswhoneedtosubmit=[15])
        result = self.read("receipt", course=10, module=100)
        self.assertTrue(result.json["team"] and result.json["requires_confirmation"])
        self.assertEqual(self.read("receipt", course=10, module=999).status_code, 404)
        self.assertEqual(self.read("receipt", course=99, module=100).status_code, 404)
        self.attempt["submission"]["userid"] = 16
        self.assertEqual(self.read("receipt", course=10, module=100).status_code, 502)
        self.write.assert_not_called()
        self.post.assert_not_called()

    def test_session_receipt_uses_only_own_submission_table(self):
        self.storage.save_web_session("desk", "student", moodle_session="synthetic-test-cookie")
        table = "<table><tr><th>Submission status</th><td>Submitted for grading</td></tr></table>"
        with patch.object(MoodleNewsClient, "get", return_value=table) as read:
            self.assertEqual(self.read("receipt", course=10, module=100).json["status"], "無法確認繳交狀態")
            read.return_value = table + '<div class="submissionstatustable">' + table.replace(
                "Submitted for grading", "Draft") + '</div>'
            self.assertEqual(self.read("receipt", course=10, module=100).json["status"], "Draft")
        self.api.assert_not_called()

    def test_save_and_confirm_separately(self):
        version = self.submission_fixture()
        sub = self.attempt["submission"]

        def write(session, base, token, function, **params):
            self.assertEqual(params["assignmentid"], 55)
            if function == "mod_assign_save_submission":
                self.assertEqual(params["plugindata[files_filemanager]"], 222)
                self.assertEqual(params["plugindata[onlinetext_editor][text]"], "A < B")
                sub.update(status="draft", timemodified=123, plugins=[
                    {"type": "file", "fileareas": [{"files": [{"filename": "hw.pdf", "filesize": 3}]}]},
                    {"type": "onlinetext", "editorfields": [{"text": "A < B", "format": 2}]}])
            else:
                self.assertEqual(function, "mod_assign_submit_for_grading")
                self.assertNotIn("plugindata[files_filemanager]", params)
                sub.update(status="submitted")
            return []

        self.write.side_effect = write
        result = self.send(version, files=(io.BytesIO(b"abc"), "hw.pdf"), text="A < B")
        self.assertEqual(result.status_code, 200, result.json)
        self.assertEqual(result.json["state"], "draft")
        self.assertEqual(self.write.call_count, 1)
        self.assertFalse(self.post.call_args.kwargs["allow_redirects"])
        self.assertEqual(self.send(version, action="submit").status_code, 409)
        opts = self.options()
        self.assertTrue(opts["replace"] and opts["finalize"])
        self.assertEqual(self.send(opts["revision"], text="changed").status_code, 409)
        self.assertEqual(self.send(opts["revision"], action="submit").json["state"], "submitted")
        self.assertEqual(self.write.call_count, 2)
        self.assertEqual(self.post.call_count, 1)
        self.assertIsNone(self.options())

    def test_submission_authority_and_scope(self):
        version = self.submission_fixture()
        self.assertEqual(self.send(version, module="101").status_code, 404)
        self.assertEqual(self.send(version, course="11").status_code, 404)
        self.assertEqual(self.send(version, draftid="22").status_code, 400)
        self.assertEqual(self.send(version, confirm="0", text="answer").status_code, 409)
        self.assertEqual(self.send(version, files=(io.BytesIO(b"abc"), "hw.exe")).status_code, 409)
        self.assertEqual(self.send(version, action="submit").status_code, 409)
        self.attempt["locked"] = True
        self.assertIsNone(self.options())
        self.assertEqual(self.send(version, text="answer").status_code, 409)
        self.storage.save_web_session("desk", "student", moodle_session="test-only")
        self.assertEqual(self.send(version, text="answer").status_code, 403)
        self.write.assert_not_called()
        self.post.assert_not_called()

    def test_upload_rechecks_owner_and_revision(self):
        version = self.submission_fixture()
        row = self.upload.json.return_value[0]
        row["userid"] = 18
        self.assertEqual(self.send(version, files=(io.BytesIO(b"abc"), "hw.pdf")).status_code, 409)
        row["userid"] = 15

        def changed():
            self.assignment["intro"] = "Changed while uploading"
            return [row]

        self.upload.json.side_effect = changed
        self.assertEqual(self.send(version, files=(io.BytesIO(b"abc"), "hw.pdf")).status_code, 409)
        self.write.assert_not_called()

    def test_same_filename_stale_result_and_duplicate_blocked(self):
        self.submission_fixture(draft=0)
        self.attempt["submission"].update(status="submitted", timemodified=15, plugins=[
            {"type": "file", "fileareas": [{"files": [{"filename": "hw.pdf", "filesize": 3}]}]}])
        version = self.options()["revision"]
        self.write.return_value = []
        for _ in range(2):
            result = self.send(version, files=(io.BytesIO(b"abc"), "hw.pdf"), replace="1")
            self.assertEqual(result.status_code, 409)
        self.write.assert_called_once()

    def test_direct_text_and_no_retries_after_timeout(self):
        version = self.submission_fixture(draft=0)

        def write(*args, **params):
            self.attempt["submission"].update(status="submitted", plugins=[
                {"type": "onlinetext", "editorfields": [{"text": "測試", "format": 2}]}])
            return []

        self.write.side_effect = write
        self.assertEqual(self.send(version, text="測試").json["state"], "submitted")
        self.write.side_effect = TimeoutError("private error")
        version = self.options()["revision"]
        result = self.send(version, text="新內容", replace="1")
        self.assertEqual(result.status_code, 502)
        self.assertNotIn("private", str(result.json))
        self.assertEqual(self.send(version, text="新內容", replace="1").status_code, 409)
        self.assertEqual(self.write.call_count, 2)

    def test_formatted_draft_is_never_flattened_or_submitted_with_unseen_media(self):
        self.submission_fixture()
        field = {"text": "<p>Hello</p>", "format": 1}
        self.attempt["submission"].update(status="draft", plugins=[{"type": "onlinetext", "editorfields": [field]}])
        opts = self.options()
        self.assertTrue(opts["finalize"])
        self.assertFalse(opts["edit"])
        field["text"] += '<img src="example">'
        self.assertIsNone(self.options())
        self.write.assert_not_called()

    def test_team_and_statement_consent_and_warnings(self):
        self.submission_fixture()
        self.assignment.update(teamsubmission=1, requiresubmissionstatement=1, submissionstatement="<b>同意</b>")
        self.assertIsNone(self.options())
        self.attempt.update(submissiongroup=2, teamsubmission={"status": "draft", "groupid": 2})
        version = self.options()["revision"]
        self.assertEqual(self.send(version, text="test", accept="1").status_code, 409)
        self.assertEqual(self.send(version, text="test", team="1").status_code, 409)
        self.write.assert_not_called()
        self.write.return_value = [{"message": "private"}]
        result = self.send(version, text="test", team="1", accept="1")
        self.assertEqual(result.status_code, 409)
        self.assertNotIn("private", str(result.json))
        self.write.assert_called_once()

    def test_activity_details_are_read_only_and_scoped(self):
        self.api.side_effect = [[{"modules": [{"id": 40, "modname": "page"}]}],
                                {"pages": [{"course": 10, "coursemodule": 40, "content": "<p>教材說明</p>"}]}]
        result = self.read("page", course=10, module=40)
        self.assertIn("教材說明", result.json["content"])
        quiz = {"quizzes": [{"course": 10, "coursemodule": 30, "id": 4}]}
        record = dict(userid=15, quiz=4, state="finished", attempt=1, sumgrades=8)
        self.api.side_effect = [quiz, {"attempts": [record]}, quiz, {"attempts": [dict(record, userid=12)]}]
        result = self.read("quiz", course=10, module=30)
        self.assertEqual(result.json["attempts"][0]["state"], "finished")
        self.assertNotIn("sumgrades", str(result.json))
        self.assertEqual(self.read("quiz", course=10, module=30).status_code, 502)

    def test_context_requires_current_course_and_never_uses_foreign_accounts(self):
        self.assertEqual(self.context(course=10, module=111).status_code, 404)
        self.assertEqual(self.context(course=11, module=100).status_code, 404)
        self.assertEqual(self.context(semester="114-1", query="HW").status_code, 404)
        for payload in ({"query": " -- "}, {"query": "HW", "username": "other"}, {"query": "x"*81},
                        {"module": 100, "course": 10, "query": "test"}):
            self.assertEqual(self.context(**payload).status_code, 400)
        self.storage.save_web_session("desk", "student", is_guest=True)
        self.assertEqual(self.context(query="hw").status_code, 403)
        self.api.assert_not_called()

    def test_context_uses_only_matching_evidence_and_does_not_mark_read(self):
        store = self.app.extensions["e3_course_announcements"].storage
        attempt = store.claim_course_announcement_refresh("student", "115-1", now=time.time()-120)
        items = [dict(id=str(i), key=f"10:{i}", course_id=10, course_title=COURSE["title"],
                      semester="115-1", title=title, url=BASE + f"/mod/forum/discuss.php?d={i}",
                      author="助教", updated_ts=int(time.time()), e3_read=False)
                 for i, title in enumerate(["Update for HW-01", "Lab1", "HW10", "課程提醒"], 1)]
        store.finish_course_announcement_refresh("student", "115-1", attempt, items, [10])
        store.update_course_announcement("student", "115-1", "10:1", content={
            "content": "第二班延期，第一班期限不變。請看附檔。", "links": [{"title": "spec.pdf",
                "url": BASE+"/pluginfile.php/12/mod_forum/attachment/1/spec.pdf"}]})
        store.update_course_announcement("student", "115-1", "10:4", content={
            "content": "請繳交", "links": [{"title": "作業", "url": TASK["url"]}]})
        before = store.load_course_announcements("student", "115-1")["items"]
        response = self.context(course=10, module=100)
        self.assertEqual(response.status_code, 200, response.json)
        self.assertIn("no-store", response.headers["Cache-Control"])
        groups = response.json["groups"]
        self.assertEqual({i["title"]: i["direct"] for i in groups["announcements"]},
                         {"Update for HW-01": False, "課程提醒": True})
        self.assertTrue(next(i for i in groups["announcements"] if not i["direct"])["conditional"])
        self.assertNotIn("mentioned", str(groups))
        self.assertIn("spec.pdf", [f["title"] for f in groups["files"]])
        for query in ("作業 01", "ＨＷ１", "Homework-1"):
            results = self.context(query=query).json["groups"]
            self.assertEqual([t["module"] for t in results["tasks"]], [100])
            self.assertEqual(len(results["announcements"]), 1)
        self.assertEqual(len(self.context(query="第二班").json["groups"]["announcements"]), 1)
        self.assertEqual(len(self.context(query="spec").json["groups"]["files"]), 1)
        self.assertEqual(before, store.load_course_announcements("student", "115-1")["items"])
        self.api.assert_not_called()

    def test_context_handles_ambiguous_references_and_changed_deadline_without_updating_it(self):
        first = dict(TASK, title="HW 01 Part A")
        second = dict(TASK, title="Homework 1 Part B")
        self.assertFalse(_related(first, "HW-1", [first, second]))
        self.assertFalse(_related(first, "HW10/ Lab1", [first]))
        self.assertTrue(_related(first, "Please review HW #01", [first]))
        self.assertIsNone(module_id("https://external.test/mod/assign/view.php?id=100", BASE))
        self.assertIsNone(module_id(TASK["url"] + "&id=101", BASE))
        later = time.time() + 86400*2
        title = time.strftime("HW1 deadline extended to %Y/%m/%d 23:59", time.localtime(later))
        message = {"title": title, "updated_ts": time.time()}
        note = {}
        _note(note, message, title, None)
        self.assertIn("mentioned", note)
        self.assertNotIn("due_ts", message)
        self.assertNotIn("due_ts", note)

    def test_private_reads_and_grades(self):
        self.api.return_value = {"usergrades": [{"userid": 15, "courseid": 10, "gradeitems": [
            {"itemname": "Lab", "gradeformatted": "<b>0</b>", "feedback": "<p>補交</p>"},
            {"itemname": "Hidden", "gradeishidden": True, "gradeformatted": "secret"},
            {"itemname": "Hidden", "ishidden": True, "gradeformatted": "secret"},
            {"itemtype": "course", "gradeformatted": "80"},
        ]}]}
        response = self.read("grades", course=10)
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response.headers["Cache-Control"])
        self.assertEqual([g["grade"] for g in response.json["grades"]], ["0", "80"])
        self.assertEqual(response.json["grades"][0]["feedback"], "補交")
        self.assertTrue(response.json["grades"][1]["total"])
        self.assertEqual(self.verify.call_args.kwargs["user_id"], 15)
        self.assertEqual(self.api.call_args.args[3], "gradereport_user_get_grade_items")
        self.assertEqual(self.api.call_args.kwargs["userid"], 15)
        self.api.return_value["usergrades"][0]["userid"] = 16
        self.assertEqual(self.read("grades", course=10).status_code, 502)

    def test_weekly_uses_only_my_cached_catalog(self):
        self.assertEqual(self.read("weekly", course=20).status_code, 400)
        self.assertEqual(self.read("weekly", semester="114-2").status_code, 404)
        response = self.read("weekly")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["meetings"], {})
        self.assertEqual(response.json["unavailable"], 1)
        self.assertTrue(response.cache_control.private and response.cache_control.no_store)
        self.storage.save_web_session("desk", "student", is_guest=True)
        self.assertEqual(self.read("weekly").status_code, 403)
        self.verify.assert_not_called()
        self.api.assert_not_called()

    def test_unknown_scope_rejected_before_network(self):
        self.assertEqual(self.read("grades", course=20).status_code, 404)
        self.assertEqual(self.read("grades", course=10, username="other").status_code, 400)
        self.assertEqual(self.read("quizzes", semester="114-2").status_code, 404)
        self.assertEqual(self.read("assignment", course=10, module=111).status_code, 404)
        self.assertEqual(self.read("materials", course=10, url=BASE).status_code, 400)
        self.storage.save_web_session("desk", "student", is_guest=True)
        self.assertEqual(self.read("quizzes").status_code, 403)
        self.verify.assert_not_called()
        self.api.assert_not_called()

    def test_quiz_and_material_links_are_scoped_and_constructed_locally(self):
        self.api.return_value = {"warnings": ["partial"], "quizzes": [
            {"name": "Q1", "course": 10, "coursemodule": 110, "timeclose": 123, "timelimit": 600},
            {"name": "hidden", "course": 10, "coursemodule": 111, "visible": False},
        ]}
        data = self.read("quizzes").json
        self.assertTrue(data["partial"])
        self.assertEqual([row["url"] for row in data["quizzes"]], [BASE + "/mod/quiz/view.php?id=110"])
        self.assertEqual(self.api.call_args.kwargs["courseids[0]"], 10)
        self.api.return_value = [{"name": "Week 1", "modules": [
            {"id": 102, "name": "課綱", "modname": "resource", "url": "https://example.test/private",
             "contents": [{"timemodified": 125}, {"timemodified": 127, "fileurl": "secret"}]},
            {"id": 103, "name": "hidden", "modname": "page", "uservisible": False},
            {"id": 104, "modname": "unknown"}]}]
        result = self.read("materials", course=10).json["materials"]
        self.assertEqual(result[0]["modified"], 127)
        self.assertNotIn("secret", str(result))
        self.assertEqual([r["url"] for r in result], [BASE + "/mod/resource/view.php?id=102"])

    def test_submission_separates_draft_and_team_without_file_credentials(self):
        for team in (True, False):
            entry = {"assignment": 55, "userid": 0 if team else 15, "timemodified": 100,
                     "status": "submitted" if team else "draft",
                     "plugins": [{"type": "file", "fileareas": [{"files": [
                         {"filename": "HW1.pdf", "fileurl": BASE + "/file?token=private"}]}]}]}
            self.api.side_effect = [
                [{"modules": [{"id": 100, "modname": "assign"}]}],
                {"courses": [{"id": 10, "assignments": [{"id": 55, "cmid": 100, "intro": "<p>說明</p>"}]}]},
                {"lastattempt": {"teamsubmission" if team else "submission": entry,
                                 "submissiongroupmemberswhoneedtosubmit": [15]}},
            ]
            response = self.read("assignment", course=10, module=100)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json["files"], ["HW1.pdf"])
            self.assertEqual(response.json["content"], "說明")
            self.assertIn("小組" if team else "草稿", response.json["status"])
            self.assertEqual(response.json["requires_confirmation"], team)
            self.assertEqual(response.json["modified"], 100)
            self.assertEqual(response.json["personal"], "待確認" if team else "")
            self.assertNotIn("token", response.get_data(as_text=True))

    def test_session_login_has_read_only_assignment_fallback(self):
        self.storage.save_web_session("desk", "student", moodle_session="synthetic-test-cookie")
        with patch.object(MoodleNewsClient, "get", return_value='<div id="intro">Class</div>') as read:
            self.assertTrue(self.read("grades", course=10).json["requires_api"])
            self.assertEqual(self.read("assignment", course=10, module=100).json["content"], "Class")
            read.assert_called_once_with(BASE + "/mod/assign/view.php?id=100")
        self.api.assert_not_called()

    def test_materials_keep_original_sections_folders_and_filenames(self):
        self.api.return_value = [{"name": "Week 2", "modules": [
            {"id": 33, "modname": "folder", "name": "Lab", "contents": [
                {"type": "file", "filename": "Guide.pdf", "fileurl": BASE + "/pluginfile.php/21/mod_folder/content/0/Guide.pdf"}]},
            {"id": 34, "modname": "resource", "name": "Slides", "contents": [
                {"type": "file", "filename": "Part2.pptx", "fileurl": "secret"}]},
        ]}]
        rows = self.read("materials", course=10).json["materials"]
        self.assertEqual([row["section"] for row in rows], ["Week 2", "Week 2"])
        self.assertEqual(rows[0]["section_index"], rows[1]["section_index"])
        self.assertEqual((rows[0]["folder"], rows[0]["title"]), ("Lab", "Guide.pdf"))
        self.assertEqual(rows[1]["filename"], "Part2.pptx")
        self.assertNotIn("secret", str(rows))

    def test_overview_and_navigation(self):
        with patch.object(self.storage, "load_user_cache", wraps=self.storage.load_user_cache) as load:
            home = self.client.get("/")
        load.assert_called_once_with("student")
        self.assertNotIn("synthetic-test-token", home.get_data(as_text=True))
        page = BeautifulSoup(home.data, "html.parser")
        self.assertEqual(page.body["data-work-mode"], "overview")
        self.assertIsNone(page.select_one("#deskFind, #deskFindDialog, #detailMore"))
        self.assertIsNotNone(page.select_one("#detailShortcuts"))
        self.assertEqual(page.select_one("#viewOverview")["data-mobile-api"], "1")
        self.assertEqual(len(page.select("#workspaceNav [aria-current]")), 1)
        self.assertEqual(page.select_one(".rail-toggle")["aria-controls"], "workspaceNav")
        self.assertEqual(self.client.post("/preferences", json={"viewMode": "calendar"}).json["preferences"]["view_mode"], "calendar")
        self.assertEqual(self.client.post("/preferences", json={"viewMode": "overview"}).json["preferences"]["view_mode"], "overview")

    def test_release_history_matches_sidebar(self):
        home = BeautifulSoup(self.client.get("/").data, "html.parser")
        link = home.select_one("a#workspaceRelease")
        response = self.client.get(link["href"])
        self.assertEqual(response.status_code, 200)
        page = BeautifulSoup(response.data, "html.parser")
        self.assertEqual(page.select_one(".release-meta h2").text, link.b.text)
        jumps = page.select(".release-title nav a")
        entries = page.select(".release-feed article")
        if len(entries) > 1:
            self.assertEqual([a["href"] for a in jumps], ["#" + article["id"] for article in entries])
            self.assertEqual(jumps[0].text, link.b.text)
        else:
            self.assertIsNone(page.select_one(".release-title nav"))
        self.assertIsNotNone(page.select_one("#releaseViewer #releaseForward"))
        self.assertGreaterEqual(len(page.find(id="v1.0.0").select(".release-shot")), 4)
        self.api.assert_not_called()

    def test_course_hub_private_snapshot(self):
        result = self.client.get("/courses?semester=115-1&course=10")
        self.assertEqual(result.status_code, 200)
        self.assertIn("no-store", result.headers["Cache-Control"])
        self.assertNotIn(b"synthetic-test-token", result.data)
        soup = BeautifulSoup(result.data, "html.parser")
        self.assertEqual([tab["data-section"] for tab in soup.select("#hubNav button")], [
            "home", "tasks", "materials", "announcements", "mail", "grades",
            "outline", "syllabus", "quizzes", "forums", "members"])
        self.assertIsNotNone(soup.select_one("#courseShelf #courseCards"))
        self.assertIsNotNone(soup.select_one("#courseHub .hub-surface[hidden]"))
        self.assertIsNone(soup.select_one("#courseShelf img, #hubCover"))
        self.assertRegex(soup.select_one("#courseHub")["data-account"], "^[a-f0-9]{24}$")
        courses = json.loads(soup.select_one("#hubData").string)
        self.assertEqual(courses[0]["tasks"][0]["module"], 100)
        self.api.assert_not_called()
        self.storage.save_web_session("desk", "student", is_guest=True)
        self.assertEqual(self.client.get("/courses").status_code, 403)

    def test_course_cards_preserve_ignored_tasks_and_course_number(self):
        uid = self.storage.assignment_uid(10, TASK["title"], TASK["url"])
        self.storage.save_user_preferences("student", {"ignored_assignment_uids": [uid]})
        self.storage.save_user_cache("student", {"ts": time.time(), "excel_data": "", "result": {
            "courses": [dict(COURSE, title="1151.535650.資料結構 Data Structures")],
            "all_assignments": [TASK], "selected_semesters": ["115-1"], "errors": []}})
        page = BeautifulSoup(self.client.get("/courses?semester=115-1").data, "html.parser")
        course = json.loads(page.select_one("#hubData").string)[0]
        self.assertEqual((course["code"], course["title"]), ("535650", "資料結構 Data Structures"))
        self.assertTrue(course["tasks"][0]["ignored"])
        self.api.assert_not_called()

    def test_material_bookmarks_are_stable_across_preview_tickets(self):
        self.api.return_value = [{"name": "第一週", "modules": [
            {"id": 100, "modname": "resource", "name": "講義"},
            {"id": 101, "modname": "resource", "name": "講義"}]}]
        first = self.read("outline", course=10).json["materials"]
        second = self.read("outline", course=10).json["materials"]
        self.assertRegex(first[0]["ref"], "^[a-f0-9]{24}$")
        self.assertEqual(first[0]["ref"], second[0]["ref"])
        self.assertNotEqual(first[0]["ref"], first[1]["ref"])
        self.storage.save_web_session("desk", "student", moodle_session="session-only")
        self.assertTrue(self.read("outline", course=10).json["requires_api"])

    def test_hub_checks_membership_and_minimizes_roster(self):
        for panel in ("members", "outline", "syllabus", "quizzes", "forum", "discussion"):
            args = {"module": 7} if panel in ("forum", "discussion") else {}
            self.assertEqual(self.read(panel, course=12, **args).status_code, 404)
        self.assertEqual(self.read("members", course=10, page=-1).status_code, 400)
        self.api.assert_not_called()
        self.api.return_value = [{"fullname": "同學", "roles": [{"name": "學生"}],
                                  "email": "hidden@example.org", "id": 43}] * 41
        result = self.read("members", course=10, page=1).json
        self.assertTrue(result["more"])
        self.assertEqual(result["members"], [{"name": "同學", "roles": ["學生"]}] * 40)
        self.assertEqual(self.api.call_args.kwargs["options[0][value]"], 40)

    def test_hub_distinguishes_public_syllabus_and_visible_modules(self):
        source = {"location": "評量方式", "lines": ["期末考 50%", "報告 50%"], "url": "https://timetable.nycu.edu.tw/"}
        with patch("e3_tracker.assignments.services.student_desk.outline_sources", return_value=([source], False)):
            result = self.read("syllabus", course=10).json
        self.assertEqual(result["outline"][0]["content"].splitlines(), source["lines"])
        self.api.return_value = [{"name": "第一週", "summary": "<p>課程說明</p>", "modules": [
            {"id": 100, "modname": "assign", "name": "HW1"},
            {"id": 101, "modname": "quiz", "name": "測驗"},
            {"id": 102, "modname": "label", "description": "提醒"},
            {"id": 103, "modname": "resource", "uservisible": False}]},
            {"name": "尚未開放", "visible": False}]
        data = self.read("outline", course=10).json
        self.assertEqual([i["title"] for i in data["materials"]], ["HW1", "測驗", "提醒"])
        self.assertEqual(data["sections"], [{"section": "第一週", "section_index": 0, "summary": "課程說明"}])

    def test_hub_forum_and_discussion_scoped_to_course(self):
        post = {"courseid": 10, "posts": [{"discussionid": 99, "message": "<p>請先閱讀</p>"}]}
        self.api.side_effect = [[{"id": 22, "course": 10, "cmid": 31}],
                                {"discussions": [{"discussion": 99, "name": "分組"}]}, post, dict(post, courseid=12)]
        forum = self.read("forum", course=10, module=31).json
        self.assertEqual(forum["threads"][0]["title"], "分組")
        self.assertIn("請先閱讀", self.read("discussion", course=10, module=99).json["content"])
        self.assertEqual(self.read("discussion", course=10, module=99).status_code, 502)

    def test_timetable_is_private_and_scoped_to_the_selected_semester(self):
        home = BeautifulSoup(self.client.get("/").data, "html.parser")
        self.assertIsNotNone(home.select_one("#arrangeHome"))
        self.assertEqual(len(home.select(".desk-grid > [data-tile]:not(.tile-off)")), 5)
        self.assertEqual({node["data-tile"] for node in home.select(".desk-grid > .tile-off")},
                         {"exams", "scores", "deadlines", "month", "recent", "saved"})
        self.assertIsNone(home.select_one("#openReview,#deliveryReview,#detailZip,#zipTemplate"))
        self.assertIsNotNone(home.find(id="submissionTemplate").find(class_="send-audit"))
        self.assertIsNone(home.select_one("#deskWeekly"))
        self.assertIsNotNone(home.select_one('[data-destination="timetable"]'))
        response = self.client.get("/timetable?semester=115-1&view_user=other")
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response.headers["Cache-Control"])
        self.assertNotIn("synthetic-test-token", response.get_data(as_text=True))
        page = BeautifulSoup(response.data, "html.parser")
        self.assertEqual(page.select_one("#workspaceNav [aria-current]")["data-destination"], "timetable")
        self.assertEqual(page.select_one("#weeklyPage [data-course-id]")["data-course-id"], "10")
        self.assertIsNotNone(page.select_one("#deskWeekly"))
        periods = json.loads(page.select_one("#weeklyPage")["data-periods"])
        self.assertEqual("".join(period[0] for period in periods), "YZ1234N56789ABCD")
        self.assertEqual(periods[0][1], "06:00")
        self.assertEqual(periods[-1][-1], "22:20")
        empty = BeautifulSoup(self.client.get("/timetable?semester=114-1").data, "html.parser")
        self.assertEqual(json.loads(empty.select_one("#weeklyPage")["data-periods"]), periods)
        self.assertIsNotNone(empty.select_one("table#weekGrid"))
        self.assertNotIn("data-course-id", self.client.get("/timetable?semester=114-1").get_data(as_text=True))
        self.storage.save_web_session("desk", "student", is_guest=True)
        self.assertEqual(self.client.get("/timetable").status_code, 403)
        self.api.assert_not_called()

    def test_sidebar_preserves_term_without_overwriting_saved_preferences(self):
        old = dict(COURSE, id=20, title="【114下】線性代數", semester_key="114-2", assignments=[])
        self.storage.save_user_cache("student", {"ts": time.time(), "excel_data": "cHJldmlldw==",
            "result": {"courses": [COURSE, old], "all_assignments": [TASK], "errors": []}})
        self.storage.save_user_preferences("student", {"semester_filter": ["115-1"]})
        page = BeautifulSoup(self.client.get("/courses/messages?semester=114-2&tab=mail").data, "html.parser")
        self.assertEqual(page.select_one("#workspaceNav [aria-current]")["data-destination"], "mail")
        hub_url = page.select_one('[data-destination="hub"]')["href"]
        self.assertIn("semester=114-2", hub_url)
        hub = BeautifulSoup(self.client.get(hub_url).data, "html.parser")
        self.assertEqual([c["id"] for c in json.loads(hub.select_one("#hubData").string)], [20])
        settings = page.select_one('[data-destination="notifications"]')["href"]
        self.assertIn("semester=114-2", settings)
        page = BeautifulSoup(self.client.get(settings).data, "html.parser")
        home = page.select_one('[data-destination="tasks"]')["href"]
        for url, term in [(home, "114-2"), ("/?semester=999-2", "115-1"), ("/", "115-1")]:
            page = BeautifulSoup(self.client.get(url).data, "html.parser")
            self.assertEqual(page.select_one("[data-semester-filter][checked]")["value"], term)
        self.assertEqual(self.storage.load_user_preferences("student")["semester_filter"], ["115-1"])

    def test_only_versioned_public_dependencies_use_long_cache(self):
        with self.app.test_request_context("/"):
            entry = url_for("frontend_asset", filename="assignments/js/workbench/index.js")
        self.assertRegex(entry, r"^/assets/v-[a-f0-9]{16}/assignments/")
        with patch.object(self.storage, "purge_expired_guest_data") as purge:
            for url in (entry, urljoin(entry, "overview.js"), urljoin(entry, "../course-message-unread.js"),
                        urljoin(entry, "../../vendor/fullcalendar-6.1.21.min.js")):
                with self.client.get(url) as response:
                    self.assertEqual(response.status_code, 200)
                    self.assertIn("immutable", response.headers["Cache-Control"])
            purge.assert_not_called()
        for url in (entry.replace("/v-", "/v-old"), "/assets/assignments/js/workbench/index.js"):
            with self.client.get(url) as response:
                self.assertNotIn("immutable", response.headers["Cache-Control"])
        denied = self.client.get(urljoin(entry, "../../e3-navigation-extension/manifest.json"))
        self.assertIn(denied.status_code, (403, 404))
        self.assertNotIn("immutable", denied.headers["Cache-Control"])

