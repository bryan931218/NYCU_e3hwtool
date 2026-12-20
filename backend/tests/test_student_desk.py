"""Student desk reads use only the caller's courses and Moodle identity."""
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
            {"id": 102, "name": "課綱", "modname": "resource", "url": "https://example.test/private"},
            {"id": 103, "name": "hidden", "modname": "page", "uservisible": False},
            {"id": 104, "modname": "unknown"}]}]
        result = self.read("materials", course=10).json["materials"]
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
                {"lastattempt": {"teamsubmission" if team else "submission": entry}},
            ]
            response = self.read("assignment", course=10, module=100)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json["files"], ["HW1.pdf"])
            self.assertEqual(response.json["content"], "說明")
            self.assertIn("小組" if team else "草稿", response.json["status"])
            self.assertEqual(response.json["submitted"], 100 if team else None)
            self.assertNotIn("token", response.get_data(as_text=True))

    def test_session_login_has_read_only_assignment_fallback(self):
        self.storage.save_web_session("desk", "student", moodle_session="synthetic-test-cookie")
        with patch.object(MoodleNewsClient, "get", return_value='<div id="intro">Class</div>') as read:
            self.assertTrue(self.read("grades", course=10).json["requires_api"])
            self.assertEqual(self.read("assignment", course=10, module=100).json["content"], "Class")
            read.assert_called_once_with(BASE + "/mod/assign/view.php?id=100")
        self.api.assert_not_called()

    def test_overview_and_navigation(self):
        with patch.object(self.storage, "load_user_cache", wraps=self.storage.load_user_cache) as load:
            home = self.client.get("/")
        load.assert_called_once_with("student")
        self.assertNotIn("synthetic-test-token", home.get_data(as_text=True))
        page = BeautifulSoup(home.data, "html.parser")
        self.assertEqual(page.body["data-work-mode"], "overview")
        self.assertEqual(page.select_one("#viewOverview")["data-mobile-api"], "1")
        self.assertEqual(len(page.select("#workspaceNav [aria-current]")), 1)
        self.assertEqual(page.select_one(".rail-toggle")["aria-controls"], "workspaceNav")
        self.assertEqual(self.client.post("/preferences", json={"viewMode": "calendar"}).json["preferences"]["view_mode"], "calendar")
        self.assertEqual(self.client.post("/preferences", json={"viewMode": "overview"}).json["preferences"]["view_mode"], "overview")

    def test_sidebar_preserves_term_without_overwriting_saved_preferences(self):
        old = dict(COURSE, id=20, title="【114下】線性代數", semester_key="114-2", assignments=[])
        self.storage.save_user_cache("student", {"ts": time.time(), "excel_data": "cHJldmlldw==",
            "result": {"courses": [COURSE, old], "all_assignments": [TASK], "errors": []}})
        self.storage.save_user_preferences("student", {"semester_filter": ["115-1"]})
        page = BeautifulSoup(self.client.get("/courses/messages?semester=114-2&tab=mail").data, "html.parser")
        self.assertEqual(page.select_one("#workspaceNav [aria-current]")["data-destination"], "mail")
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

