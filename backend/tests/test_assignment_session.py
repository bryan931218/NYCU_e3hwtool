"""Exercise signed cookies and persistent records together without contacting E3."""

import hashlib
import os
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from bs4 import BeautifulSoup
from sqlalchemy import select

from e3_tracker.platform.application import create_app
from e3_tracker.platform.assignment_session import DAY
from e3_tracker.platform.persistence.core_schema import web_sessions_table
from tests.security_helpers import csrf_client


class AssignmentSessionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        env = patch.dict(os.environ, {
            "E3_ENV": "development", "RAILWAY_ENVIRONMENT_ID": "", "RAILWAY_ENVIRONMENT_NAME": "",
            "E3_CACHE_DIR": directory.name, "E3_DATABASE_URL": "", "DATABASE_URL": "",
            "E3_CANONICAL_HOST": "", "E3_SESSION_COOKIE_SECURE": "0", "E3_ADMIN_USER_ID": "112550001",
            "E3_SESSION_PROFILE_WORKER": "0", "E3_NOTIFICATIONS_WORKER": "0",
            "E3_YOUTUBE_AUTO_SYNC_ENABLED": "0",
        })
        env.start()
        self.addCleanup(env.stop)
        self.app = create_app()
        self.client = csrf_client(self.app)
        self.storage = self.app.extensions["e3_storage"]
        self.addCleanup(self.storage._engine.dispose)
        self.cookie = self.app.config["SESSION_COOKIE_NAME"]
        self.start = int(time.time())
        clock = patch("time.time", return_value=self.start)
        self.clock = clock.start()
        self.addCleanup(clock.stop)

    def login(self, username="112550002", keep="1"):
        self.storage.save_user_cache(username, {"ts": self.start, "result": {"courses": [], "all_assignments": []}})
        def authenticate(sess, *args, **kwargs):
            sess.cookies.set("MoodleSession", "fixture-cookie")
        with patch("e3_tracker.assignments.routes.assignments.login_with_password", side_effect=authenticate):
            result = self.client.post("/login", data={"username":username, "password":"fixture-password",
                                                      "keep_login":keep, "remember_me":"on"})
        self.assertEqual(result.status_code, 302)
        with self.client.session_transaction() as state:
            self.token = state["session_token"]
            self.assertNotIn("fixture-cookie", str(state))
            self.assertNotIn("fixture-password", str(state))

    def expiry(self):
        with self.storage._engine.connect() as conn:
            return conn.scalar(select(web_sessions_table.c.expires_at).where(
                web_sessions_table.c.session_token == hashlib.sha256(self.token.encode()).hexdigest()))

    def visit(self, day):
        self.clock.return_value = self.start + DAY * day
        return self.client.get("/login", headers={"Accept":"text/html","Sec-Fetch-Dest":"document"})

    def test_opt_in_renews_on_page_visits_and_stops_at_one_year(self):
        login = BeautifulSoup(self.client.get("/login").data, "html.parser")
        self.assertFalse(login.select_one("#loginForm [name=keep_login]").has_attr("checked"))
        self.login()
        initial = self.client.get_cookie(self.cookie)
        self.assertTrue(initial.http_only)
        self.assertEqual(initial.expires.timestamp(), self.start + 90*DAY)
        self.assertEqual(self.expiry(), self.start + 90*DAY)
        self.clock.return_value = self.start + 5*DAY
        self.assertEqual(self.client.get("/session/status").status_code, 200)
        self.assertEqual(self.expiry(), self.start + 90*DAY)
        for day in (60, 120, 180, 240, 300, 364):
            self.assertEqual(self.visit(day).status_code, 302)
            until = self.start + min(day+90,365)*DAY
            self.assertEqual(self.expiry(), until)
            self.assertEqual(self.client.get_cookie(self.cookie).expires.timestamp(), until)
        self.assertEqual(self.visit(365).status_code, 200)
        self.assertIsNone(self.storage.load_web_session(self.token))

    def test_remembering_username_alone_does_not_extend_login(self):
        self.login(keep="")
        self.assertEqual(self.expiry(), self.start + DAY)
        self.assertEqual(self.visit(2).status_code, 200)

    def test_admin_and_inactivity_limits(self):
        self.login("112550001")
        self.assertEqual(self.expiry(), self.start + 30*DAY)
        for day in (25, 50, 75):
            self.assertEqual(self.visit(day).status_code, 302)
        self.assertEqual(self.expiry(), self.start + 90*DAY)
        self.assertEqual(self.visit(90).status_code, 200)

    def test_background_requests_cannot_keep_an_inactive_login_alive(self):
        self.login()
        self.clock.return_value = self.start + 89*DAY
        response = self.client.get("/session/status", headers={"Accept":"text/html","Sec-Fetch-Dest":"empty"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.visit(91).status_code, 200)
        self.assertFalse(self.storage.extend_web_session(self.token, "112550002", self.start + 180*DAY))

    def test_logout_revokes_old_cookie_and_stale_renewals(self):
        self.login()
        cookie = self.client.get_cookie(self.cookie)
        self.assertEqual(self.client.post("/logout").status_code, 302)
        self.assertFalse(self.storage.extend_web_session(self.token, "112550002", self.start + 180*DAY))
        self.client.set_cookie(self.cookie, cookie.value)
        self.assertEqual(self.visit(2).status_code, 200)

    def test_guest_cannot_opt_in(self):
        self.client.post("/guest-login", data={"keep_login":"1"})
        with self.client.session_transaction() as state:
            self.assertNotIn("trusted_until", state)
            self.assertFalse(state.permanent)

    def test_moodle_login_rechecks_cached_session_for_long_term_access(self):
        raw = "synthetic-session-abc"
        name = "Session-" + hashlib.sha1(raw.encode()).hexdigest()[:10]
        self.storage.save_user_cache(name, {"ts":self.start, "result":{"courses":[],"all_assignments":[]}})
        form = {"login_type":"session", "moodle_session":raw, "keep_login":"1"}
        with patch("e3_tracker.assignments.services.http.safe_request") as fetch:
            def dashboard(_sess, _method, url, **kwargs):
                return Mock(url=url, status_code=200, text=markup)
            fetch.side_effect = dashboard
            markup = '<input name="password">'
            self.assertEqual(self.client.post("/login", data=form).status_code, 200)
            with self.client.session_transaction() as state:
                self.assertNotIn("session_token", state)
            markup = """<div class="usermenu"><a href="/user/profile.php?id=123">User</a>
                        <a href="/login/logout.php?sesskey=fixture">Logout</a></div>"""
            with patch.object(self.app.extensions["e3_session_identity"], "refresh_user"):
                self.assertEqual(self.client.post("/login", data=form).status_code, 302)
            self.assertEqual(fetch.call_count, 2)
        self.assertEqual(self.visit(5).status_code, 302)
