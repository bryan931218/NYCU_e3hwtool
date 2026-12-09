import os
import tempfile
import time
import unittest
from unittest.mock import patch

from bs4 import BeautifulSoup

from e3_tracker.platform.application import create_app
from e3_tracker.platform.services.traffic import is_assignment_event, traffic_event_site
from e3_tracker.platform.services.traffic import QUIET_ACTIVITY_ACTIONS
from tests.security_helpers import csrf_client


class TrafficEventSiteTests(unittest.TestCase):
    def test_legacy_study_actions_are_excluded(self):
        for action in (
            "study_plan_video_record_saved",
            "public_study_recall_search",
            "study_recall_note_analyzed",
            " STUDY_ASSISTANT_ACTION_APPLIED ",
        ):
            with self.subTest(action=action):
                self.assertFalse(is_assignment_event({"action": action}))

    def test_assignment_events_and_old_records_remain_visible(self):
        for action in (
            "login_success",
            "logout",
            "google_sync",
            "export_calendar",
            "guest_import",
        ):
            with self.subTest(action=action):
                self.assertTrue(is_assignment_event({"action": action, "meta": {}}))
                self.assertTrue(
                    is_assignment_event(
                        {"action": action, "meta": {"site": "assignments"}}
                    )
                )

    def test_study_site_tag_excludes_generic_actions(self):
        self.assertFalse(
            is_assignment_event({"action": "video_played", "meta": {"site": "study"}})
        )
        self.assertFalse(
            is_assignment_event(
                {"action": "study_plan_saved", "meta": {"site": "assignments"}}
            )
        )
        self.assertEqual(
            traffic_event_site("video_played", "e3_tracker.study.routes.video"), "study"
        )
        self.assertEqual(
            traffic_event_site(
                "login_success", "e3_tracker.assignments.routes.assignments"
            ),
            "assignments",
        )


class TrafficActivityTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.environment = patch.dict(
            os.environ,
            {
                "E3_CACHE_DIR": self.directory.name,
                "E3_DATABASE_URL": "",
                "E3_CANONICAL_HOST": "",
                "E3_SESSION_COOKIE_SECURE": "0",
            },
        )
        self.environment.start()
        self.app = create_app()
        self.storage = self.app.extensions["e3_storage"]
        self.client = csrf_client(self.app)
        self.storage.save_web_session("activity-test", "test-admin", is_admin=True)
        with self.client.session_transaction() as session:
            session.update(username="test-admin", session_token="activity-test")

    def tearDown(self):
        self.storage._engine.dispose()
        self.environment.stop()
        self.directory.cleanup()

    def record(self, action, meta=None):
        return self.client.post(
            "/ui-event", json={"action": action, "meta": meta or {}}
        )

    def activity_text(self):
        response = self.client.get("/admin/traffic")
        self.assertEqual(response.status_code, 200)
        return (
            BeautifulSoup(response.get_data(as_text=True), "html.parser")
            .select_one(".events")
            .get_text()
        )

    def test_recent_activity_only_displays_assignments_and_keeps_study_records(self):
        self.assertEqual(self.record("login_success").status_code, 200)
        self.record("study_plan_video_record_saved", {"info": "study video details"})
        self.record("public_study_recall_search", {"info": "study search details"})
        self.record("google_sync", {"info": "assignment calendar details"})
        text = self.activity_text()
        self.assertIn("登入成功", text)
        self.assertIn("assignment calendar details", text)
        self.assertNotIn("study video details", text)
        self.assertNotIn("study search details", text)
        stored = self.storage.recent_traffic_events(500)
        study = [
            event
            for event in stored
            if event["action"] == "study_plan_video_record_saved"
        ]
        self.assertEqual(len(study), 1)
        self.assertEqual(study[0]["meta"]["site"], "study")

    def test_client_cannot_override_event_site(self):
        self.record("study_recall_cards_rated", {"site": "assignments"})
        self.record("google_sync", {"site": "study"})
        stored = {
            event["action"]: event for event in self.storage.recent_traffic_events(500)
        }
        self.assertEqual(stored["study_recall_cards_rated"]["meta"]["site"], "study")
        self.assertEqual(stored["google_sync"]["meta"]["site"], "assignments")

    def test_existing_events_are_filtered_after_reload_without_rewriting_them(self):
        for index, action in enumerate(
            (
                "export_calendar",
                "study_recall_note_analyzed",
                "public_study_recall_search",
            )
        ):
            self.storage.append_traffic_event(
                {
                    "ts": time.time() + index,
                    "action": action,
                    "status": "success",
                    "meta": {"username": "test-admin"},
                },
                max_events=500,
            )
        reloaded_app = create_app()
        try:
            client = csrf_client(reloaded_app)
            with client.session_transaction() as session:
                session.update(username="test-admin", session_token="activity-test")
            response = client.get("/admin/traffic")
            text = (
                BeautifulSoup(response.get_data(as_text=True), "html.parser")
                .select_one(".events")
                .get_text()
            )
            self.assertIn("匯出日曆", text)
            self.assertNotIn("study recall", text)
            self.assertEqual(len(self.storage.recent_traffic_events(500)), 3)
        finally:
            reloaded_app.extensions["e3_storage"]._engine.dispose()

    def test_study_only_history_has_an_empty_activity_list(self):
        self.record("study_plan_replanned")
        self.assertIn("尚無操作紀錄", self.activity_text())

    def test_activity_refresh_reads_new_records_without_loading_reports(self):
        self.assertIn("尚無操作紀錄", self.activity_text())
        self.record("usage_ignore", {"info": "new operation"})
        self.record("usage_calendar")
        self.record("study_plan_replanned")
        with patch.object(self.storage, "assignment_usage_snapshot", side_effect=AssertionError):
            response = self.client.get("/admin/traffic/activity")
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response.headers["Cache-Control"])
        html = BeautifulSoup(response.get_data(as_text=True), "html.parser")
        self.assertEqual(len(html.select(".events li")), 1)
        self.assertIn("new operation", html.select_one(".events").get_text())
        self.assertFalse(html.select_one(".admin-shell"))

    def test_activity_refresh_is_admin_only(self):
        user = csrf_client(self.app)
        self.storage.save_web_session("activity-user", "test-user", is_admin=False)
        with user.session_transaction() as session:
            session["session_token"] = "activity-user"
        for path in ("/admin/traffic/activity", "/admin/traffic/accounts"):
            with self.subTest(path=path):
                self.assertEqual(self.app.test_client().get(path).status_code, 302)
                self.assertEqual(user.get(path).status_code, 403)

    def test_account_refresh_uses_live_activity_without_loading_reports(self):
        self.storage.save_user_profile("test-admin", "Test", "T")
        path = "/admin/traffic/accounts"
        with patch.object(self.storage, "assignment_usage_snapshot", side_effect=AssertionError):
            first = self.client.get(path)
            self.assertEqual(first.status_code, 200)
            self.assertIn("private", first.headers["Cache-Control"])
            self.assertIn("no-store", first.headers["Cache-Control"])
            html = BeautifulSoup(first.get_data(as_text=True), "html.parser")
            self.assertEqual(html.select_one("[data-account-results] .badge.offline").get_text(), "離線")

            self.assertEqual(self.record("heartbeat").status_code, 200)
            second = self.client.get(path)
            html = BeautifulSoup(second.get_data(as_text=True), "html.parser")
            self.assertEqual(html.select_one("[data-account-results] .badge.online").get_text(), "在線")
            self.assertIsNone(html.select_one(".admin-shell"))

    def test_activity_pages_are_bounded_stable_and_preserve_filters(self):
        now = time.time()
        for index in range(105):
            self.storage.append_traffic_event({"ts": now, "action": "login_success", "meta": {
                "username": "test-admin", "info": f"history-{index:03d}", "site": "assignments",
            }}, 2)
        response = self.client.get("/admin/traffic?range=30d&trend=day&usage_range=90d")
        page = BeautifulSoup(response.get_data(as_text=True), "html.parser")
        self.assertEqual(len(page.select(".events li")), 100)
        self.assertIn("history-104", page.select_one(".events").get_text())
        self.assertNotIn("history-004", page.select_one(".events").get_text())
        older = page.select_one(".activity-pagination a")['href']
        fragment = self.client.get("/admin/traffic/activity?range=30d&trend=day&usage_range=90d&source_days=30")
        refreshed_page = BeautifulSoup(fragment.get_data(as_text=True), "html.parser")
        self.assertEqual(refreshed_page.select_one(".activity-pagination a")["href"], older)
        self.assertIn("range=30d", older)
        self.assertIn("usage_range=90d", older)
        self.storage.append_traffic_event({"ts": now, "action": "login_success", "meta": {"info": "newest"}}, 2)
        page = BeautifulSoup(self.client.get(older).get_data(as_text=True), "html.parser")
        self.assertEqual(len(page.select(".events li")), 5)
        self.assertIn("history-004", page.select_one(".events").get_text())
        self.assertNotIn("history-005", page.select_one(".events").get_text())
        self.assertNotIn("newest", page.select_one(".events").get_text())
        self.assertNotIn("activity_before", page.select_one(".activity-pagination a")['href'])
        for cursor in ("bad", "-1", "0", "9999999999999999999999999"):
            self.assertEqual(self.client.get('/admin/traffic?activity_before=' + cursor).status_code, 200)
        self.assertEqual(self.app.test_client().get(older).status_code, 302)

    def test_browsing_telemetry_keeps_feature_statistics_without_filling_activity_history(self):
        self.storage.save_user_profile("test-admin", "Test", "T")
        for action in QUIET_ACTIVITY_ACTIONS:
            self.assertEqual(self.record(action).status_code, 200)
        self.assertEqual(self.storage.recent_traffic_events(500), [])
        window = {"start": "2000-01-01", "end": "2100-01-01"}
        snapshot = self.storage.assignment_usage_snapshot(**window)
        self.assertEqual({row["feature"] for row in snapshot["usage"]},
                         {"due_view", "course_view", "calendar", "search", "filters", "notification_settings"})
        self.record("usage_ignore")
        self.assertIn("忽略／恢復作業", self.activity_text())

    def test_old_browsing_events_are_hidden_on_reload_without_rewriting_stored_history(self):
        for index, action in enumerate(["usage_calendar", "usage_due_view", "notification_line_linked"]):
            self.storage.append_traffic_event({"ts": time.time() + index, "action": action, "status": "success", "meta": {"username": "test-admin", "site": "assignments"}}, max_events=500)
        app = create_app()
        try:
            client = csrf_client(app)
            with client.session_transaction() as session:
                session["session_token"] = "activity-test"
            activity = BeautifulSoup(client.get("/admin/traffic").get_data(as_text=True), "html.parser").select_one(".events").get_text()
            self.assertIn("LINE 綁定成功", activity)
            self.assertNotIn("作業日曆", activity)
            self.assertNotIn("到期日列表", activity)
            self.assertEqual(len(self.storage.recent_traffic_events(500)), 3)
        finally:
            app.extensions["e3_storage"]._engine.dispose()

    def test_traffic_and_login_pages_never_reload_for_traffic_versions(self):
        for path in ["/admin/traffic", "/login"]:
            client = self.app.test_client() if path == "/login" else self.client
            response = client.get(path)
            html = response.get_data(as_text=True)
            self.assertNotIn("location.reload", html)
            self.assertIn("shared/js/traffic-stats.js", html)
            self.assertIn('data-traffic-stat="online"', html)
            self.assertIn('data-traffic-stat="total"', html)

    def test_monitoring_filters_and_manual_refresh_keep_both_analytics_date_ranges(self):
        response = self.client.get("/admin/traffic?usage_range=90d&range=30d&trend=day")
        page = BeautifulSoup(response.get_data(as_text=True), "html.parser")
        self.assertIn("usage_range=90d", page.select_one('a[aria-label="更新監控資料"]')['href'])
        self.assertIn("range=30d", page.select_one('a[aria-label="更新監控資料"]')['href'])
        for link in page.select('.trend-presets a, .trend-toggle a'):
            self.assertIn("usage_range=90d", link['href'])
        self.assertEqual(page.select_one('.trend-dates input[name=usage_range]')['value'], '90d')
        self.assertEqual(page.select_one('.analytics-range input[name=range]')['value'], '30d')

    def test_guest_login_remains_visible_after_logout_and_reload_without_identity(self):
        guest = csrf_client(self.app)
        self.assertEqual(guest.post("/guest-login").status_code, 302)
        with guest.session_transaction() as cookie:
            token = cookie["session_token"]
        name = self.storage.load_web_session(token)["username"]
        guest.post("/logout")
        text = self.activity_text()
        self.assertIn("訪客登入", text)
        self.assertNotIn(name, text)
        events = self.storage.recent_traffic_events(500)
        self.assertEqual([event["action"] for event in events], ["guest_login"])
        self.assertIsNone(events[0]["ip"])
        self.assertEqual(events[0]["meta"], {"is_guest": True, "site": "assignments"})
        reloaded_app = create_app()
        try:
            client = csrf_client(reloaded_app)
            with client.session_transaction() as session:
                session["session_token"] = "activity-test"
            response = client.get("/admin/traffic")
            activity = BeautifulSoup(response.get_data(as_text=True), "html.parser").select_one(".events")
            self.assertIn("訪客登入", activity.get_text())
            self.assertNotIn(name, activity.get_text())
        finally:
            reloaded_app.extensions["e3_storage"]._engine.dispose()

    def test_study_guest_login_is_still_excluded_after_reload(self):
        self.storage.append_traffic_event({
            "ts": 1, "action": "guest_login", "ip": "guest-ip",
            "meta": {"is_guest": True, "site": "study"},
        }, max_events=500)
        reloaded_app = create_app()
        try:
            client = csrf_client(reloaded_app)
            with client.session_transaction() as session:
                session["session_token"] = "activity-test"
            response = client.get("/admin/traffic")
            text = BeautifulSoup(response.get_data(as_text=True), "html.parser").select_one(".events").get_text()
            self.assertNotIn("訪客登入", text)
            self.assertIn("尚無操作紀錄", text)
        finally:
            reloaded_app.extensions["e3_storage"]._engine.dispose()


if __name__ == "__main__":
    unittest.main()
