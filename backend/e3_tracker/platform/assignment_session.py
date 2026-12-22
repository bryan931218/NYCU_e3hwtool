"""Bounded, opt-in persistence for the assignment site only."""

import time
from datetime import datetime, timezone

from flask import request, session
from flask.sessions import SecureCookieSessionInterface
from itsdangerous import BadSignature

DAY = 86400
IDLE = 90 * DAY
LIMIT = 365 * DAY
ADMIN_IDLE = 30 * DAY
ADMIN_LIMIT = 90 * DAY


class AssignmentCookieSessionInterface(SecureCookieSessionInterface):
    def open_session(self, app, request):
        # The framework's one-day signature age still applies to ordinary cookies.
        raw = request.cookies.get(self.get_cookie_name(app))
        serializer = self.get_signing_serializer(app)
        if not raw or not serializer:
            return self.session_class()
        try:
            data, signed = serializer.loads(raw, max_age=IDLE, return_timestamp=True)
        except BadSignature:
            return self.session_class()
        now = time.time()
        if data.get("trusted_until"):
            if not data.get("session_token") or now >= min(data["trusted_until"], data["trusted_expires"]):
                return self.session_class()
        elif int(now) - signed.timestamp() > app.permanent_session_lifetime.total_seconds():
            return self.session_class()
        return self.session_class(data)

    def get_expiration_time(self, app, browser_session):
        if browser_session.get("trusted_until"):
            return datetime.fromtimestamp(browser_session["trusted_expires"], timezone.utc)
        return super().get_expiration_time(app, browser_session)

    def should_set_cookie(self, app, browser_session):
        if browser_session.get("trusted_until"):
            # Background polling must not prolong a login or overwrite a renewed cookie.
            return browser_session.modified
        return super().should_set_cookie(app, browser_session)


def initial_lifetime(trusted, admin):
    if not trusted:
        return DAY
    now = int(time.time())
    idle = ADMIN_IDLE if admin else IDLE
    session["trusted_until"] = now + (ADMIN_LIMIT if admin else LIMIT)
    session["trusted_expires"] = now + idle
    return idle


def renew_on_visit(storage, user):
    limit = session.get("trusted_until")
    if not limit or user["is_guest"] or request.method != "GET":
        return
    # Only a page navigation counts, never an open tab's periodic API requests.
    if (request.headers.get("Sec-Fetch-Dest", "document") != "document"
            or "text/html" not in request.headers.get("Accept", "")
            or request.headers.get("Sec-Fetch-Site") == "cross-site"
            or request.headers.get("Sec-Purpose") == "prefetch"):
        return
    now = int(time.time())
    idle = ADMIN_IDLE if user["is_admin"] else IDLE
    expires = min(now + idle, limit)
    if expires - session["trusted_expires"] < DAY:
        return
    if storage.extend_web_session(session["session_token"], user["username"], expires):
        session["trusted_expires"] = expires
