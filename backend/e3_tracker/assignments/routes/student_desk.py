"""Private, same-account student actions. E3 credentials never go into a response."""
from contextlib import closing
import hashlib
import hmac
import threading
import re
import time

import requests
from flask import abort, redirect, render_template, request, url_for

from ..releases import RELEASES
from ..services.course_announcements import AnnouncementSessionExpired, news_client
from ..services.assignment_submission import SubmissionError, perform_submission
from ..services.collector import current_semester_key
from ..domain.assignment_actions import effective_result
from ..domain.course_files import course_display_name
from ..services.desk_context import desk_context, module_id
from ..services.file_preview import preview_ticket, reading_ref, with_preview
from ..services.weekly_schedule import END, PERIODS, START, WeeklySchedule
from ..services.student_desk import cached_module, read_student_desk, assignment_snapshot


def desk_storage_key(app, username):
    return hmac.new(str(app.secret_key).encode(), str(username).encode(), hashlib.sha256).hexdigest()[:24]


def register_student_desk(app, storage, current_user, login_required, catalog):
    slots = threading.BoundedSemaphore(4)
    weekly = WeeklySchedule()
    write_slots = threading.BoundedSemaphore(2)

    def reply(http_code, **body):
        return {"ok": http_code == 200, **body}, http_code, {"Cache-Control": "private, no-store"}

    app.jinja_env.globals["workspace_version"] = RELEASES[0]["version"]

    @app.get("/releases")
    @login_required
    def release_history():
        return render_template("assignments/pages/releases.html", course_page="releases",
                               course_page_title="版本紀錄", releases=RELEASES,
                               workspace_semester=request.args.get("semester", "")), 200, {
                                   "Cache-Control": "private, no-store"}

    @app.get("/courses")
    @login_required
    def course_hub():
        user = current_user()
        if user.get("is_guest"):
            abort(403)
        name = user["username"]
        try:
            term, courses, semesters = catalog.scope(name, request.args.get("semester") or None)
        except ValueError:
            if request.args.get("semester"):
                return redirect(url_for("course_hub"))
            term, courses, semesters = "", [], []
        courses = effective_result({"courses": courses}, storage.personal_deadline_overrides(name),
                                   storage.assignment_uid)["courses"]
        ignored = set(storage.load_user_preferences(name).get("ignored_assignment_uids", []))
        entries = []
        for course in courses:
            tasks = []
            for row in course.get("assignments", []):
                mid = module_id(row.get("url"), catalog.base_url)
                uid = storage.assignment_uid(course["id"], row.get("title", ""), row.get("url"))
                tasks.append({"module": mid, "ignored": uid in ignored, **{key: row.get(key) for key in (
                    "title", "due_ts", "due_at", "personal_due", "completed", "grade_text")}})
            code = re.match(r"^\s*(?:[【\[]\d{2,3}[上下暑](?:學期)?[】\]]\s*|"
                            r"\d{3}(?:[12X]|[-_](?:[12]|summer))[.\s]+)?(\d{6})(?!\d)", course["title"], re.I)
            entries.append({"id": int(course["id"]), "title": course_display_name(course["title"]),
                            "code": code[1] if code else "",
                            "url": f"{catalog.base_url}/course/view.php?id={int(course['id'])}", "tasks": tasks})
        return render_template("assignments/pages/course_hub.html", course_page="hub",
                               course_page_title="課程專區", workspace_semester=term, semesters=semesters,
                               onboarding_key=desk_storage_key(app, name), courses=entries, mobile_api=bool(user.get("moodle_token"))), 200, {
                                   "Cache-Control": "private, no-store"}

    @app.get("/timetable")
    @login_required
    def timetable():
        user = current_user()
        if user.get("is_guest"):
            abort(403)
        username = user["username"]
        try:
            term, courses, semesters = catalog.scope(username, request.args.get("semester") or None,
                                                     result=storage.load_course_index(username))
        except ValueError:
            term, courses, semesters = "", [], []
        return render_template(
            "assignments/pages/timetable.html", course_page="timetable", course_page_title="週課表",
            current_semester=current_semester_key(), workspace_semester=term, courses=courses, semesters=semesters,
            periods=list(zip(PERIODS, START, END, strict=True)),
            onboarding_key=desk_storage_key(app, username), mobile_api=bool(user.get("moodle_token")),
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

    @app.post("/api/student-desk/submission")
    @login_required
    def student_submission():
        user = current_user()
        if (user.get("is_guest") or not user.get("moodle_token") or type(user.get("moodle_user_id")) is not int
                or user["moodle_user_id"] <= 0 or request.args or not catalog.base_url.startswith("https://")):
            return reply(403, error="請用帳號密碼登入自己的帳號後再繳交。")
        allowed = {"semester", "course", "module", "revision", "action", "text", "confirm", "replace", "team", "accept"}
        fields = request.form
        if (set(fields) - allowed or any(len(fields.getlist(k)) != 1 for k in fields)
                or set(request.files) - {"files"} or fields.get("action") not in ("save", "submit")
                or not re.fullmatch(r"[a-f0-9]{64}", fields.get("revision", ""))
                or not all(re.fullmatch(r"[1-9][0-9]{0,9}", fields.get(k, "")) for k in ("course", "module"))
                or not 0 < len(fields.get("semester", "")) <= 16):
            return reply(400, error="請重新開啟作業。")
        course, mid = int(fields["course"]), int(fields["module"])
        username = user["username"]
        if not storage.consume_security_limit(f"submit:{username}", 12, 60):
            return reply(429, error="操作過於頻繁，請稍後再試。")
        try:
            term, courses, _ = catalog.scope(username, fields["semester"])
        except ValueError:
            return reply(404, error="請重新同步這學期的課程。")
        scoped = [c for c in courses if int(c["id"]) == course and cached_module(c, mid)]
        if term != fields["semester"] or len(scoped) != 1:
            return reply(404, error="找不到這份作業。")

        def claim(aid, group):
            # Shared across workers. Different revisions allow a newly saved draft to be finalized.
            if group and not storage.consume_security_limit(f"team-edit:{aid}:{group}", 1, 10):
                return False
            return storage.consume_security_limit(f"submit-once:{aid}:{fields['revision']}", 1, 45)

        if not write_slots.acquire(blocking=False):
            return reply(503, error="目前繳交人數較多，請稍後再試。")
        try:
            with closing(news_client(catalog.base_url, user, courses=scoped, timeout=8,
                                     deadline=time.monotonic() + 25)) as client:
                result = perform_submission(client, course, mid, fields, request.files.getlist("files"),
                                            assignment_snapshot, claim)
            return reply(200, state=result["state"], status=result["status"], personal=result.get("personal"),
                         modified=result.get("modified"))
        except SubmissionError as error:
            return reply(409, error=str(error))
        except AnnouncementSessionExpired:
            return reply(409, error="E3 登入已失效，請重新登入並核對作業。")
        except (requests.RequestException, RuntimeError, TimeoutError, ValueError, KeyError, TypeError,
                AttributeError, IndexError, OSError):
            return reply(502, error="無法確認結果，請先重新核對繳交狀態，避免重複送出。")
        finally:
            write_slots.release()

    @app.post("/api/student-desk")
    @login_required
    def student_desk():
        user = current_user()
        if user.get("is_guest") or request.args:
            return reply(403, error="僅可查詢自己的課程。")
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or payload.keys() - {"semester", "panel", "course", "module", "page"}:
            return reply(400, error="請重新選擇課程。")
        panel, semester = payload.get("panel"), payload.get("semester")
        course, mid = payload.get("course"), payload.get("module")
        if panel not in ("grades", "quizzes", "materials", "assignment", "receipt", "weekly", "page", "quiz",
                         "syllabus", "outline", "forum", "discussion", "members") or not isinstance(semester, str):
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
        if panel == "members":
            mid = payload.get("page", 0)
            if "module" in payload or type(mid) is not int or not 0 <= mid <= 1000:
                return reply(400, error="請重新選擇頁碼。")
        elif "page" in payload:
            return reply(400, error="請重新選擇頁面。")
        if panel != "quizzes" or "course" in payload:
            courses = [c for c in courses if type(course) is int and int(c["id"]) == course]
            if panel in ("page", "quiz", "forum", "discussion") and (type(mid) is not int or mid <= 0):
                return reply(404, error="請重新選擇活動。")
            if not courses or (panel in ("assignment", "receipt") and (
                    type(mid) is not int or mid <= 0 or not cached_module(courses[0], mid))):
                return reply(404, error="請先更新作業，再重新選擇。")
        if not slots.acquire(blocking=False):
            return reply(503, error="目前查詢人數較多，請稍後再試。")
        try:
            result = read_student_desk(catalog.base_url, user, courses, panel, mid)
            for field in ("materials", "links"):
                if field in result:
                    result[field] = [with_preview(user, catalog.base_url, row, course) if row.get("url") else row
                                     for row in result[field]]
            if panel in ("outline", "materials", "assignment"):
                # Store only opaque, stable references on this device, never preview tickets or URLs.
                for item in result.get("links" if panel == "assignment" else "materials", ()):
                    if item.get("url"):
                        item["ref"] = reading_ref(catalog.base_url, item["url"])
            result.pop("_warnings", None)
            result.pop("_manifest", None)
            result.pop("_group", None)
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
