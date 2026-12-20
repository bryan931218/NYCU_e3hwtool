"""Private, same-account student reads. E3 credentials never go into a response."""
import threading

import requests
from flask import request

from ..services.course_announcements import AnnouncementSessionExpired
from ..services.student_desk import cached_module, read_student_desk


def register_student_desk(app, storage, current_user, login_required, catalog):
    slots = threading.BoundedSemaphore(4)

    def reply(http_code, **body):
        return {"ok": http_code == 200, **body}, http_code, {"Cache-Control": "private, no-store"}

    @app.post("/api/student-desk")
    @login_required
    def student_desk():
        user = current_user()
        if user.get("is_guest") or request.args:
            return reply(403, error="僅可查詢自己的課程。")
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or payload.keys() - {"semester", "panel", "course", "module"}:
            return reply(400, error="請重新選擇課程。")
        panel, semester = payload.get("panel"), payload.get("semester")
        course, mid = payload.get("course"), payload.get("module")
        if panel not in ("grades", "quizzes", "materials", "assignment") or not isinstance(semester, str):
            return reply(400, error="請重新選擇學期。")
        if not storage.consume_security_limit(f"desk:{user['username']}", 60, 300):
            return reply(429, error="查詢過於頻繁，請稍後再試。")
        try:
            _, courses, _ = catalog.scope(user["username"], semester)
        except ValueError:
            return reply(404, error="請先更新這學期的課程。")
        if panel != "quizzes":
            courses = [c for c in courses if type(course) is int and int(c["id"]) == course]
            if not courses or (panel == "assignment" and (
                    type(mid) is not int or mid <= 0 or not cached_module(courses[0], mid))):
                return reply(404, error="請先更新作業，再重新選擇。")
        if not slots.acquire(blocking=False):
            return reply(503, error="目前查詢人數較多，請稍後再試。")
        try:
            result = read_student_desk(catalog.base_url, user, courses, panel, mid)
            return reply(200, **result)
        except AnnouncementSessionExpired:
            return reply(409, error="E3 登入已失效，請重新登入。")
        except (requests.RequestException, TimeoutError, ValueError, KeyError, TypeError, AttributeError, IndexError):
            return reply(502, error="E3 暫時無法提供這項資料，可重試或前往 E3 查看。")
        finally:
            slots.release()
