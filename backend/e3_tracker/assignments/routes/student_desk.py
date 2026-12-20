"""Private, same-account student reads. E3 credentials never go into a response."""
import hashlib
import hmac
import threading

import requests
from flask import abort, render_template, request

from ..services.course_announcements import AnnouncementSessionExpired
from ..services.desk_context import desk_context
from ..services.file_preview import preview_ticket, with_preview
from ..services.weekly_schedule import END, PERIODS, START, WeeklySchedule
from ..services.student_desk import cached_module, read_student_desk


def desk_storage_key(app, username):
    return hmac.new(str(app.secret_key).encode(), str(username).encode(), hashlib.sha256).hexdigest()[:24]


def register_student_desk(app, storage, current_user, login_required, catalog):
    slots = threading.BoundedSemaphore(4)
    weekly = WeeklySchedule()

    def reply(http_code, **body):
        return {"ok": http_code == 200, **body}, http_code, {"Cache-Control": "private, no-store"}

    @app.get("/timetable")
    @login_required
    def timetable():
        user = current_user()
        if user.get("is_guest"):
            abort(403)
        username = user["username"]
        try:
            term, courses, semesters = catalog.scope(username, request.args.get("semester") or None)
        except ValueError:
            term, courses, semesters = "", [], []
        return render_template(
            "assignments/pages/timetable.html", course_page="timetable", course_page_title="週課表",
            workspace_semester=term, courses=courses, semesters=semesters,
            periods=list(zip(PERIODS, START, END, strict=True)),
            onboarding_key=desk_storage_key(app, username),
        ), 200, {"Cache-Control": "private, no-store"}

    @app.post("/api/student-desk/context")
    @login_required
    def student_context():
        user = current_user()
        if user.get("is_guest") or request.args:
            return reply(403, error="僅可查詢自己的課程。")
        data = request.get_json(silent=True)
        if not isinstance(data, dict) or set(data) not in (
                {"semester", "query"}, {"semester", "course", "module"}):
            return reply(400, error="請輸入關鍵字或選擇作業。")
        term, query = data["semester"], data.get("query", "")
        if not isinstance(term, str) or len(term) > 16 or not isinstance(query, str) or len(query) > 80:
            return reply(400, error="請檢查學期與關鍵字。")
        username = user["username"]
        if not storage.consume_security_limit(f"desk-context:{username}", 90, 60):
            return reply(429, error="查詢過於頻繁，請稍後再試。")
        try:
            semester, courses, _ = catalog.scope(username, term or None)
        except ValueError:
            return reply(404, error="請先同步這學期的課程。")
        if "module" in data:
            course, mid = data["course"], data["module"]
            courses = [c for c in courses if type(course) is int and int(c["id"]) == course]
            if not courses or type(mid) is not int or mid <= 0 or not cached_module(courses[0], mid):
                return reply(404, error="找不到這份作業。")
        if not slots.acquire(blocking=False):
            return reply(503, error="目前查詢人數較多，請稍後再試。")
        try:
            result = desk_context(catalog, storage, username, semester, courses, query=query,
                                  module=data.get("module"))
            result["groups"]["files"] = [with_preview(user, catalog.base_url, row)
                                         for row in result["groups"]["files"]]
            return reply(200, **result)
        except (ValueError, TypeError, KeyError, IndexError, OverflowError):
            return reply(400, error="無法查詢，請更換關鍵字或更新資料。")
        finally:
            slots.release()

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
        if panel not in ("grades", "quizzes", "materials", "assignment", "weekly") or not isinstance(semester, str):
            return reply(400, error="請重新選擇學期。")
        if not storage.consume_security_limit(f"desk:{user['username']}", 60, 300):
            return reply(429, error="查詢過於頻繁，請稍後再試。")
        try:
            _, courses, _ = catalog.scope(user["username"], semester)
        except ValueError:
            return reply(404, error="請先更新這學期的課程。")
        if panel == "weekly":
            if set(payload) != {"panel", "semester"}:
                return reply(400, error="請重新選擇學期。")
            return reply(200, **weekly.snapshot(catalog.base_url, courses))
        if panel != "quizzes":
            courses = [c for c in courses if type(course) is int and int(c["id"]) == course]
            if not courses or (panel == "assignment" and (
                    type(mid) is not int or mid <= 0 or not cached_module(courses[0], mid))):
                return reply(404, error="請先更新作業，再重新選擇。")
        if not slots.acquire(blocking=False):
            return reply(503, error="目前查詢人數較多，請稍後再試。")
        try:
            result = read_student_desk(catalog.base_url, user, courses, panel, mid)
            for field in ("materials", "links"):
                if field in result:
                    result[field] = [with_preview(user, catalog.base_url, row, course) for row in result[field]]
            if "_submissions" in result:
                result["submission_previews"] = [
                    preview_ticket(user, catalog.base_url, course, url, submission=True)
                    for url in result.pop("_submissions")
                ]
            return reply(200, **result)
        except AnnouncementSessionExpired:
            return reply(409, error="E3 登入已失效，請重新登入。")
        except (requests.RequestException, TimeoutError, ValueError, KeyError, TypeError, AttributeError, IndexError):
            return reply(502, error="E3 暫時無法提供這項資料，可重試或前往 E3 查看。")
        finally:
            slots.release()
